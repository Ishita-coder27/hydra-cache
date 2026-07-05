// Command ratelimiter is HydraCache's demo application (PLAN.md §4.10):
// an HTTP API-key rate limiter whose state lives entirely in a
// HydraCache cluster, proving the cache is usable for something beyond
// simple GET/SET traffic — and forcing the CAS primitive to exist in the
// first place (see internal/ratelimiter's doc comment).
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/Ishita-coder27/hydracache/internal/ratelimiter"
	"github.com/Ishita-coder27/hydracache/internal/transport"
	"github.com/Ishita-coder27/hydracache/pkg/client"
)

func main() {
	addr := flag.String("addr", ":8090", "HTTP address to listen on")
	cacheAddr := flag.String("cache-addr", "127.0.0.1:7000", "HydraCache node address (any node — it forwards to the right one)")
	capacity := flag.Float64("capacity", 10, "tokens per API key")
	refillPerSecond := flag.Float64("refill-per-second", 2, "tokens refilled per second, up to capacity")
	bucketTTL := flag.Duration("bucket-ttl", 10*time.Minute, "how long an idle API key's bucket persists before reclamation")
	flag.Parse()

	tr := transport.NewTCP()
	store := &clientStore{tr: tr, addr: *cacheAddr}
	limiter := ratelimiter.New(store, *capacity, *refillPerSecond, *bucketTTL)

	http.HandleFunc("/api/hello", func(w http.ResponseWriter, r *http.Request) {
		apiKey := r.Header.Get("X-API-Key")
		if apiKey == "" {
			http.Error(w, "missing X-API-Key header", http.StatusBadRequest)
			return
		}

		allowed, err := limiter.Allow(apiKey)
		if err != nil {
			log.Printf("ratelimiter: Allow(%q): %v", apiKey, err)
			http.Error(w, "rate limiter backend error", http.StatusBadGateway)
			return
		}
		if !allowed {
			w.Header().Set("Retry-After", "1")
			http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
			return
		}

		w.Header().Set("Content-Type", "text/plain")
		fmt.Fprintf(w, "hello, %s\n", apiKey)
	})

	http.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	log.Printf("ratelimiter listening on %s (cache=%s, capacity=%.0f, refill=%.1f/s)",
		*addr, *cacheAddr, *capacity, *refillPerSecond)
	log.Fatal(http.ListenAndServe(*addr, nil))
}

// clientStore adapts pkg/client.Client to ratelimiter.Store. It dials a
// fresh connection per call rather than holding one open — the same
// simplification the rest of the project's replication/forwarding code
// makes (see internal/server's forward/replicate doc comments); a real
// production version would keep a small connection pool per backend.
type clientStore struct {
	tr   transport.Transport
	addr string
}

func (c *clientStore) dial() (*client.Client, error) {
	return client.Dial(context.Background(), c.tr, c.addr)
}

func (c *clientStore) Get(key string) ([]byte, error) {
	cl, err := c.dial()
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	return cl.Get(key)
}

func (c *clientStore) SetNX(key string, val []byte, ttl time.Duration) (bool, error) {
	cl, err := c.dial()
	if err != nil {
		return false, err
	}
	defer cl.Close()
	return cl.SetNX(key, val, ttl)
}

func (c *clientStore) CompareAndSwap(key string, expected, newVal []byte, ttl time.Duration) (bool, error) {
	cl, err := c.dial()
	if err != nil {
		return false, err
	}
	defer cl.Close()
	return cl.CompareAndSwap(key, expected, newVal, ttl)
}
