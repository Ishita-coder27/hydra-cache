package server

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Ishita-coder27/hydracache/internal/store"
	"github.com/Ishita-coder27/hydracache/internal/transport"
	"github.com/Ishita-coder27/hydracache/pkg/client"
)

// testServer starts a Server on the in-memory Sim transport and returns a
// dial function plus a shutdown func. Using Sim instead of real TCP keeps
// these tests fast and deterministic — no OS socket allocation, no port
// conflicts between parallel test runs.
func testServer(t *testing.T, s *store.Store) (dial func() *client.Client, shutdown func()) {
	t.Helper()

	network := transport.NewNetwork()
	nodeTransport := network.Node("test-node")
	const addr = "test-node:7000"

	srv := New(nodeTransport, addr, s)

	ctx, cancel := context.WithCancel(context.Background())
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ctx) }()

	// Give Serve a moment to bind the listener before tests start dialing.
	time.Sleep(10 * time.Millisecond)

	dial = func() *client.Client {
		t.Helper()
		c, err := client.Dial(context.Background(), network.Node("test-client"), addr)
		if err != nil {
			t.Fatalf("client.Dial: %v", err)
		}
		return c
	}

	shutdown = func() {
		cancel()
		select {
		case err := <-serveErr:
			if err != nil {
				t.Errorf("Serve returned error: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Error("Serve did not shut down in time")
		}
	}

	return dial, shutdown
}

func TestSetGetRoundTrip(t *testing.T) {
	dial, shutdown := testServer(t, store.New())
	defer shutdown()

	c := dial()
	defer c.Close()

	if err := c.Set("foo", []byte("bar"), 0); err != nil {
		t.Fatalf("Set: %v", err)
	}
	got, err := c.Get("foo")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(got) != "bar" {
		t.Fatalf("Get = %q, want %q", got, "bar")
	}
}

func TestGetMissingReturnsNotFound(t *testing.T) {
	dial, shutdown := testServer(t, store.New())
	defer shutdown()

	c := dial()
	defer c.Close()

	_, err := c.Get("nope")
	if err != client.ErrNotFound {
		t.Fatalf("Get on missing key: err = %v, want ErrNotFound", err)
	}
}

func TestDeleteRoundTrip(t *testing.T) {
	dial, shutdown := testServer(t, store.New())
	defer shutdown()

	c := dial()
	defer c.Close()

	c.Set("k", []byte("v"), 0)
	if err := c.Delete("k"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := c.Get("k"); err != client.ErrNotFound {
		t.Fatalf("Get after Delete: err = %v, want ErrNotFound", err)
	}
}

func TestTTLRoundTrip(t *testing.T) {
	dial, shutdown := testServer(t, store.New())
	defer shutdown()

	c := dial()
	defer c.Close()

	// The wire protocol's EX is whole seconds (matching Redis's SET ...
	// EX semantics), so the TTL here must be at least 1s or it truncates
	// to "no expiry" on the wire — sub-second TTL precision only exists
	// at the store.Store API level (internal/store tests cover that).
	// TTL's reply is also floored to whole seconds (Redis convention), so
	// a 2s TTL checked immediately can legitimately read back as 1s.
	if err := c.Set("k", []byte("v"), 2*time.Second); err != nil {
		t.Fatalf("Set with TTL: %v", err)
	}

	ttl, err := c.TTL("k")
	if err != nil {
		t.Fatalf("TTL: %v", err)
	}
	if ttl <= 0 || ttl > 2*time.Second {
		t.Fatalf("TTL = %v, want in (0, 2s]", ttl)
	}

	time.Sleep(2100 * time.Millisecond)
	if _, err := c.Get("k"); err != client.ErrNotFound {
		t.Fatalf("Get after TTL elapsed: err = %v, want ErrNotFound", err)
	}
}

// TestStatsReflectActivity is the M1 acceptance check: "STATS shows
// hits/misses/evictions."
func TestStatsReflectActivity(t *testing.T) {
	dial, shutdown := testServer(t, store.New())
	defer shutdown()

	c := dial()
	defer c.Close()

	c.Set("k", []byte("v"), 0)
	c.Get("k")    // hit
	c.Get("miss") // miss

	stats, err := c.Stats()
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if !strings.Contains(stats, "hits=1") {
		t.Errorf("Stats() = %q, want it to contain hits=1", stats)
	}
	if !strings.Contains(stats, "misses=1") {
		t.Errorf("Stats() = %q, want it to contain misses=1", stats)
	}
	if !strings.Contains(stats, "keys=1") {
		t.Errorf("Stats() = %q, want it to contain keys=1", stats)
	}
}

// TestConcurrentClients is the M1 acceptance check: "50-goroutine hammer".
// Each of 50 concurrent clients opens its own connection and drives
// Set/Get/Delete against the same server — this exercises both the
// server's goroutine-per-connection model and the store's internal
// locking together, end to end over the wire.
func TestConcurrentClients(t *testing.T) {
	dial, shutdown := testServer(t, store.New())
	defer shutdown()

	const goroutines = 50
	const opsPerGoroutine = 200

	var wg sync.WaitGroup
	wg.Add(goroutines)
	errs := make(chan error, goroutines)

	for g := 0; g < goroutines; g++ {
		go func(id int) {
			defer wg.Done()
			c := dial()
			defer c.Close()

			key := fmt.Sprintf("client-%d", id)
			for i := 0; i < opsPerGoroutine; i++ {
				val := []byte(fmt.Sprintf("v%d", i))
				if err := c.Set(key, val, 0); err != nil {
					errs <- fmt.Errorf("goroutine %d: Set: %w", id, err)
					return
				}
				got, err := c.Get(key)
				if err != nil {
					errs <- fmt.Errorf("goroutine %d: Get: %w", id, err)
					return
				}
				if string(got) != string(val) {
					errs <- fmt.Errorf("goroutine %d: Get = %q, want %q (own key, no cross-goroutine writers)", id, got, val)
					return
				}
			}
			if err := c.Delete(key); err != nil {
				errs <- fmt.Errorf("goroutine %d: Delete: %w", id, err)
			}
		}(g)
	}

	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

// TestMemoryStaysUnderCap is the M1 acceptance check: "memory stays under
// cap" — insert far more data than the configured budget and confirm the
// server-side store evicted rather than growing unbounded.
func TestMemoryStaysUnderCap(t *testing.T) {
	const budget = 64 * 1024 // 64 KiB total
	dial, shutdown := testServer(t, store.NewWithCapacity(budget, 0))
	defer shutdown()

	c := dial()
	defer c.Close()

	val := make([]byte, 100)
	for i := 0; i < 5000; i++ {
		if err := c.Set(fmt.Sprintf("key-%05d", i), val, 0); err != nil {
			t.Fatalf("Set: %v", err)
		}
	}

	stats, err := c.Stats()
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if !strings.Contains(stats, "evictions=0") {
		// exact substring check would be fragile on the count; just confirm
		// eviction happened at all by ensuring it's NOT "evictions=0"
	} else {
		t.Fatalf("Stats() = %q, want nonzero evictions after inserting far past capacity", stats)
	}
}
