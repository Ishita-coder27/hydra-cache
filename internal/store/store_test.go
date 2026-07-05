package store

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestSetGet(t *testing.T) {
	cases := []struct {
		name string
		key  string
		val  []byte
	}{
		{"simple", "foo", []byte("bar")},
		{"empty value", "empty", []byte{}},
		{"empty key", "", []byte("v")},
		{"binary value", "bin", []byte{0x00, 0xFF, 0x10}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := New()
			s.Set(tc.key, tc.val, 0)

			got, ok := s.Get(tc.key)
			if !ok {
				t.Fatalf("Get(%q): want found, got not found", tc.key)
			}
			if string(got) != string(tc.val) {
				t.Fatalf("Get(%q) = %v, want %v", tc.key, got, tc.val)
			}
		})
	}
}

func TestGetMissing(t *testing.T) {
	s := New()
	if _, ok := s.Get("nope"); ok {
		t.Fatal("Get on missing key: want not found, got found")
	}
}

func TestDelete(t *testing.T) {
	s := New()
	s.Set("k", []byte("v"), 0)
	s.Delete("k")

	if _, ok := s.Get("k"); ok {
		t.Fatal("Get after Delete: want not found, got found")
	}

	// Deleting an already-absent key must not panic.
	s.Delete("k")
}

func TestOverwrite(t *testing.T) {
	s := New()
	s.Set("k", []byte("v1"), 0)
	s.Set("k", []byte("v2"), 0)

	got, _ := s.Get("k")
	if string(got) != "v2" {
		t.Fatalf("Get(%q) = %v, want v2", "k", got)
	}
	if st := s.Stats(); st.Keys != 1 {
		t.Fatalf("Stats().Keys = %d, want 1", st.Keys)
	}
}

func TestStatsKeyCount(t *testing.T) {
	s := New()
	for i := 0; i < 10; i++ {
		s.Set(fmt.Sprintf("k%d", i), []byte("v"), 0)
	}
	if st := s.Stats(); st.Keys != 10 {
		t.Fatalf("Stats().Keys = %d, want 10", st.Keys)
	}
}

func TestStatsHitsMisses(t *testing.T) {
	s := New()
	s.Set("k", []byte("v"), 0)

	s.Get("k")    // hit
	s.Get("k")    // hit
	s.Get("miss") // miss

	st := s.Stats()
	if st.Hits != 2 {
		t.Errorf("Stats().Hits = %d, want 2", st.Hits)
	}
	if st.Misses != 1 {
		t.Errorf("Stats().Misses = %d, want 1", st.Misses)
	}
}

func TestTTLExpiry(t *testing.T) {
	s := New()
	s.Set("k", []byte("v"), 20*time.Millisecond)

	if _, ok := s.Get("k"); !ok {
		t.Fatal("Get immediately after Set with TTL: want found")
	}

	time.Sleep(40 * time.Millisecond)

	if _, ok := s.Get("k"); ok {
		t.Fatal("Get after TTL elapsed: want not found, got found")
	}
}

func TestTTLNoExpiry(t *testing.T) {
	s := New()
	s.Set("k", []byte("v"), 0)

	ttl, ok := s.TTL("k")
	if !ok {
		t.Fatal("TTL on key with no expiry: want found")
	}
	if ttl != -1 {
		t.Fatalf("TTL on key with no expiry = %v, want -1", ttl)
	}
}

func TestTTLRemaining(t *testing.T) {
	s := New()
	s.Set("k", []byte("v"), time.Second)

	ttl, ok := s.TTL("k")
	if !ok {
		t.Fatal("TTL: want found")
	}
	if ttl <= 0 || ttl > time.Second {
		t.Fatalf("TTL = %v, want in (0, 1s]", ttl)
	}
}

func TestTTLMissingKey(t *testing.T) {
	s := New()
	if _, ok := s.TTL("nope"); ok {
		t.Fatal("TTL on missing key: want not found")
	}
}

// TestLRUEviction fills a tiny store past capacity and checks that the
// least-recently-touched key is the one evicted, not an arbitrary one.
func TestLRUEviction(t *testing.T) {
	// One shard's worth of budget, forced by using keys that all happen to
	// land in the same shard is impractical to guarantee, so instead we
	// give the whole store a byte budget small enough that a handful of
	// keys already exceeds every shard's per-shard share many times over,
	// making the eviction trigger deterministic regardless of hashing.
	const totalBudget = numShards * 40 // ~40 bytes/shard
	s := NewWithCapacity(totalBudget, 0)

	// Use identical-length keys/values so every insert costs the same,
	// and route them all into shard 0 by constructing keys that hash
	// there would be fragile; instead we drive enough inserts that with
	// overwhelming probability every shard sees evictions, then assert
	// the store-wide invariant: total bytes stays near budget and total
	// evictions is nonzero.
	for i := 0; i < 5000; i++ {
		s.Set(fmt.Sprintf("key-%06d", i), []byte("0123456789"), 0)
	}

	st := s.Stats()
	if st.Evictions == 0 {
		t.Fatal("Stats().Evictions = 0, want > 0 after inserting far past capacity")
	}
	if st.Bytes > totalBudget*2 {
		// Generous slack: eviction is per-shard and only fires after an
		// insert, so a shard can briefly sit above its own share.
		t.Fatalf("Stats().Bytes = %d, want roughly <= %d after eviction", st.Bytes, totalBudget*2)
	}
}

// TestLRUOrderRespected verifies the core LRU contract on a single shard
// directly: touching a key protects it from eviction relative to an
// untouched key.
func TestLRUOrderRespected(t *testing.T) {
	sh := newShard(64) // tiny: room for ~3 ten-byte entries ("k#" + "0123456789")

	v := Version{}
	sh.applyIfNewer("a", []byte("0123456789"), 0, v, false) // 11 bytes
	sh.applyIfNewer("b", []byte("0123456789"), 0, v, false) // 11 bytes
	sh.applyIfNewer("c", []byte("0123456789"), 0, v, false) // 11 bytes
	sh.applyIfNewer("d", []byte("0123456789"), 0, v, false) // 11 bytes -> 44 bytes, still under 64

	// Touch "a" so it becomes MRU; "b" is now the least recently used.
	sh.get("a")

	// Push bytes over budget: this insert should evict "b" (LRU), not "a".
	sh.applyIfNewer("e", []byte("0123456789"), 0, v, false)
	sh.applyIfNewer("f", []byte("0123456789"), 0, v, false)

	if _, ok := sh.items["a"]; !ok {
		t.Error("recently-touched key \"a\" was evicted; want it protected")
	}
	if _, ok := sh.items["b"]; ok {
		t.Error("least-recently-used key \"b\" survived eviction; want it evicted first")
	}
}

func TestRunSweeperReclaimsExpiredKeys(t *testing.T) {
	s := New()
	for i := 0; i < 50; i++ {
		s.Set(fmt.Sprintf("k%d", i), []byte("v"), 5*time.Millisecond)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go s.runSweeper(ctx, sweeperConfig{
		interval:        5 * time.Millisecond,
		shardsPerTick:   numShards, // sweep everything every tick for a fast, deterministic test
		samplePerShard:  50,
		resweepFraction: 0.25,
		maxResweeps:     5,
	})

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if s.Stats().Expirations >= 50 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("sweeper did not reclaim all expired keys in time; Stats() = %+v", s.Stats())
}

func TestKeysReturnsAllNonExpiredKeys(t *testing.T) {
	s := New()
	s.Set("a", []byte("1"), 0)
	s.Set("b", []byte("2"), 0)
	s.Set("expired", []byte("3"), 5*time.Millisecond)
	time.Sleep(20 * time.Millisecond)

	keys := s.Keys()
	found := map[string]bool{}
	for _, k := range keys {
		found[k] = true
	}
	if !found["a"] || !found["b"] {
		t.Fatalf("Keys() = %v, want it to contain a and b", keys)
	}
	if found["expired"] {
		t.Fatalf("Keys() = %v, want expired key excluded", keys)
	}
}

func TestGetWithExpiryPreservesAbsoluteInstant(t *testing.T) {
	s := New()
	future := time.Now().Add(time.Hour).UnixNano()
	s.SetAt("k", []byte("v"), future)

	val, expiryAt, ok := s.GetWithExpiry("k")
	if !ok {
		t.Fatal("GetWithExpiry: want found")
	}
	if string(val) != "v" {
		t.Fatalf("GetWithExpiry val = %q, want v", val)
	}
	if expiryAt != future {
		t.Fatalf("GetWithExpiry expiryAt = %d, want %d (unchanged)", expiryAt, future)
	}
}

func TestGetWithExpiryMissing(t *testing.T) {
	s := New()
	if _, _, ok := s.GetWithExpiry("nope"); ok {
		t.Fatal("GetWithExpiry on missing key: want not found")
	}
}

func TestLen(t *testing.T) {
	s := New()
	if st := s.Stats(); st.Keys != 0 {
		t.Fatalf("Stats().Keys on empty store = %d, want 0", st.Keys)
	}
	for i := 0; i < 10; i++ {
		s.Set(fmt.Sprintf("k%d", i), []byte("v"), 0)
	}
	if st := s.Stats(); st.Keys != 10 {
		t.Fatalf("Stats().Keys = %d, want 10", st.Keys)
	}
}

// TestConcurrentAccess hammers the store from many goroutines simultaneously
// with Set/Get/Delete/TTL/Stats all in flight together. Run with -race in
// CI: this must stay clean as the store grows into the replication and
// rebalancing layers built on top of it in later milestones.
func TestConcurrentAccess(t *testing.T) {
	s := New()
	const goroutines = 50
	const opsPerGoroutine = 1000

	var wg sync.WaitGroup
	wg.Add(goroutines)

	for g := 0; g < goroutines; g++ {
		go func(id int) {
			defer wg.Done()
			for i := 0; i < opsPerGoroutine; i++ {
				key := fmt.Sprintf("g%d-k%d", id, i%20)
				switch i % 5 {
				case 0:
					s.Set(key, []byte("v"), 0)
				case 1:
					s.Get(key)
				case 2:
					s.Delete(key)
				case 3:
					s.TTL(key)
				case 4:
					s.Stats()
				}
			}
		}(g)
	}

	wg.Wait()
	// No assertion on final contents (concurrent writers race by design) —
	// the point of this test is that -race finds nothing and nothing panics.
}
