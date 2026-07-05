// Package ratelimiter implements a distributed token-bucket rate limiter
// backed by HydraCache — PLAN.md §4.10's demo application, built to
// exercise the cache under a realistic access pattern (a hot,
// frequently-contended key per API caller) rather than the simple
// GET/SET traffic the rest of the test suite drives.
//
// The bucket state for one API key lives in HydraCache as a single JSON
// value. Two concurrent requests for the same key racing to read the
// current token count, decide "yes I have a token", and write back the
// decremented count is a textbook lost-update bug under plain
// GET-then-SET — which is exactly why CAS exists on the cache API at
// all (see PLAN.md §11 Q13, and internal/store's CAS doc comments): this
// package is the reason, not an afterthought bolted on for its own sake.
package ratelimiter

import (
	"encoding/json"
	"fmt"
	"time"
)

// Store is the minimal cache interface Limiter needs, satisfied by
// *pkg/client.Client. Kept as an interface so the bucket math here is
// unit-testable against an in-memory fake without a running cache
// server or network.
type Store interface {
	Get(key string) ([]byte, error)
	SetNX(key string, val []byte, ttl time.Duration) (bool, error)
	CompareAndSwap(key string, expected, newVal []byte, ttl time.Duration) (bool, error)
}

// bucketState is the JSON value stored per API key. Tokens is a float so
// fractional refill amounts between requests aren't lost to rounding.
type bucketState struct {
	Tokens         float64 `json:"tokens"`
	LastRefillNano int64   `json:"last_refill_nano"`
}

// Limiter is a token-bucket rate limiter: each API key gets its own
// bucket of Capacity tokens, refilling at RefillPerSecond tokens/sec, up
// to Capacity. One token is consumed per allowed request.
type Limiter struct {
	store           Store
	capacity        float64
	refillPerSecond float64
	bucketTTL       time.Duration // reclaims buckets for API keys that go idle
	now             func() time.Time
}

// New returns a Limiter with the given capacity and refill rate. A
// bucket idle for longer than bucketTTL is reclaimed by the cache's
// ordinary TTL expiry — an idle API key doesn't need to hold memory
// forever, and re-initializing on next use is indistinguishable from a
// fresh caller.
func New(store Store, capacity, refillPerSecond float64, bucketTTL time.Duration) *Limiter {
	return &Limiter{
		store:           store,
		capacity:        capacity,
		refillPerSecond: refillPerSecond,
		bucketTTL:       bucketTTL,
		now:             time.Now,
	}
}

func bucketKey(apiKey string) string {
	return "ratelimit:" + apiKey
}

// Allow reports whether apiKey may make one more request right now,
// consuming a token if so. It loops on CAS failure (another concurrent
// request updated the same bucket between this call's read and write)
// until it either wins the race or determines, from fresh state, that
// the request should be denied.
func (l *Limiter) Allow(apiKey string) (bool, error) {
	key := bucketKey(apiKey)

	raw, err := l.store.Get(key)
	if err != nil {
		// Treat any Get failure (not found, or otherwise) as "assume
		// this is the first request for this key" and try to create a
		// fresh, full bucket. If SetNX loses a race against a concurrent
		// first request, fall through to the normal loop against
		// whatever now genuinely exists.
		fresh := bucketState{Tokens: l.capacity, LastRefillNano: l.now().UnixNano()}
		freshRaw, marshalErr := json.Marshal(fresh)
		if marshalErr != nil {
			return false, fmt.Errorf("ratelimiter: encode initial bucket: %w", marshalErr)
		}
		created, setErr := l.store.SetNX(key, freshRaw, l.bucketTTL)
		if setErr != nil {
			return false, setErr
		}
		if created {
			raw = freshRaw
		} else {
			raw, err = l.store.Get(key)
			if err != nil {
				return false, err
			}
		}
	}

	for {
		var state bucketState
		if err := json.Unmarshal(raw, &state); err != nil {
			return false, fmt.Errorf("ratelimiter: corrupt bucket state for %q: %w", apiKey, err)
		}

		now := l.now()
		elapsed := time.Duration(now.UnixNano() - state.LastRefillNano)
		refilled := state.Tokens + elapsed.Seconds()*l.refillPerSecond
		if refilled > l.capacity {
			refilled = l.capacity
		}

		if refilled < 1 {
			return false, nil // no tokens available — deny, no write needed
		}

		next := bucketState{Tokens: refilled - 1, LastRefillNano: now.UnixNano()}
		nextRaw, err := json.Marshal(next)
		if err != nil {
			return false, fmt.Errorf("ratelimiter: encode updated bucket: %w", err)
		}

		applied, err := l.store.CompareAndSwap(key, raw, nextRaw, l.bucketTTL)
		if err != nil {
			return false, err
		}
		if applied {
			return true, nil
		}

		// Lost the race: someone else updated the bucket between our Get
		// and our CAS. Re-fetch the now-current state and retry.
		raw, err = l.store.Get(key)
		if err != nil {
			return false, err
		}
	}
}
