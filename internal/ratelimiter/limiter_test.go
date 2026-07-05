package ratelimiter

import (
	"bytes"
	"errors"
	"sync"
	"testing"
	"time"
)

// fakeStore is an in-memory Store with real CAS semantics (single mutex,
// exact-match compare), used to unit-test the bucket math and the
// concurrency guarantee without a running cache server.
type fakeStore struct {
	mu    sync.Mutex
	items map[string][]byte
}

func newFakeStore() *fakeStore {
	return &fakeStore{items: make(map[string][]byte)}
}

var errNotFound = errors.New("fakeStore: not found")

func (f *fakeStore) Get(key string) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.items[key]
	if !ok {
		return nil, errNotFound
	}
	return v, nil
}

func (f *fakeStore) SetNX(key string, val []byte, ttl time.Duration) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.items[key]; ok {
		return false, nil
	}
	f.items[key] = val
	return true, nil
}

func (f *fakeStore) CompareAndSwap(key string, expected, newVal []byte, ttl time.Duration) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cur, ok := f.items[key]
	if !ok || !bytes.Equal(cur, expected) {
		return false, nil
	}
	f.items[key] = newVal
	return true, nil
}

func newTestLimiter(store Store, capacity, refillPerSecond float64) *Limiter {
	l := New(store, capacity, refillPerSecond, time.Hour)
	return l
}

func TestAllowConsumesTokensUpToCapacity(t *testing.T) {
	l := newTestLimiter(newFakeStore(), 3, 0) // no refill within this test's timeframe

	for i := 0; i < 3; i++ {
		ok, err := l.Allow("key1")
		if err != nil {
			t.Fatalf("Allow #%d: %v", i, err)
		}
		if !ok {
			t.Fatalf("Allow #%d: want allowed (capacity=3, this is request %d)", i, i+1)
		}
	}

	ok, err := l.Allow("key1")
	if err != nil {
		t.Fatalf("Allow (4th request): %v", err)
	}
	if ok {
		t.Fatal("Allow (4th request over capacity 3, no refill): want denied")
	}
}

func TestAllowRefillsOverTime(t *testing.T) {
	store := newFakeStore()
	l := New(store, 1, 1000, time.Hour) // 1000 tokens/sec — refill is effectively instant
	fakeNow := time.Now()
	l.now = func() time.Time { return fakeNow }

	ok, err := l.Allow("key1")
	if err != nil || !ok {
		t.Fatalf("first Allow: ok=%v err=%v, want allowed", ok, err)
	}

	// Immediately again, same instant: bucket is empty, no time has
	// passed for refill.
	ok, err = l.Allow("key1")
	if err != nil {
		t.Fatalf("second Allow (same instant): %v", err)
	}
	if ok {
		t.Fatal("second Allow at the same instant: want denied (no refill yet)")
	}

	// Advance time by 10ms — at 1000 tokens/sec that's 10 tokens,
	// comfortably enough to refill past capacity 1.
	fakeNow = fakeNow.Add(10 * time.Millisecond)
	ok, err = l.Allow("key1")
	if err != nil {
		t.Fatalf("third Allow (after refill): %v", err)
	}
	if !ok {
		t.Fatal("third Allow after enough time for refill: want allowed")
	}
}

func TestAllowDoesNotExceedCapacityEvenAfterLongIdle(t *testing.T) {
	store := newFakeStore()
	l := New(store, 5, 1000, time.Hour)
	fakeNow := time.Now()
	l.now = func() time.Time { return fakeNow }

	l.Allow("key1") // consume 1, leaves 4

	// Advance time enormously — refill must cap at capacity, not
	// accumulate unbounded tokens from a long idle period.
	fakeNow = fakeNow.Add(24 * time.Hour)

	allowed := 0
	for i := 0; i < 10; i++ {
		ok, err := l.Allow("key1")
		if err != nil {
			t.Fatalf("Allow #%d: %v", i, err)
		}
		if ok {
			allowed++
		}
	}
	if allowed != 5 {
		t.Fatalf("allowed %d requests after a long idle period, want exactly 5 (capacity), not unbounded", allowed)
	}
}

func TestDifferentAPIKeysHaveIndependentBuckets(t *testing.T) {
	l := newTestLimiter(newFakeStore(), 1, 0)

	ok1, _ := l.Allow("key-a")
	ok2, _ := l.Allow("key-b")
	if !ok1 || !ok2 {
		t.Fatalf("first request for each of two distinct keys: want both allowed, got key-a=%v key-b=%v", ok1, ok2)
	}

	ok1again, _ := l.Allow("key-a")
	if ok1again {
		t.Fatal("second request for key-a (capacity 1, no refill): want denied")
	}
	ok2again, _ := l.Allow("key-b")
	if ok2again {
		t.Fatal("second request for key-b (capacity 1, no refill): want denied — key-a's exhaustion must not affect key-b")
	}
}

// TestAllowUnderConcurrencyNeverExceedsCapacity is the whole reason this
// package exists: many goroutines hammering Allow for the SAME API key
// concurrently must never collectively allow more than capacity
// requests, even though every one of them is doing a
// read-modify-write against shared state. A plain GET-then-SET
// implementation (no CAS) would let concurrent readers both observe
// "1 token left" and both allow — this test would catch that bug.
func TestAllowUnderConcurrencyNeverExceedsCapacity(t *testing.T) {
	const capacity = 20
	const goroutines = 100

	l := newTestLimiter(newFakeStore(), capacity, 0) // no refill: total allowed must equal capacity exactly

	var wg sync.WaitGroup
	var mu sync.Mutex
	allowedCount := 0

	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			ok, err := l.Allow("shared-key")
			if err != nil {
				t.Errorf("Allow: %v", err)
				return
			}
			if ok {
				mu.Lock()
				allowedCount++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	if allowedCount != capacity {
		t.Fatalf("allowedCount = %d, want exactly %d (capacity) — a lost-update race would inflate this", allowedCount, capacity)
	}
}
