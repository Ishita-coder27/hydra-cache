package store

import (
	"testing"
	"time"
)

func TestApplyIfNewerRejectsStaleWrite(t *testing.T) {
	sh := newShard(1 << 20)

	newer := Version{Ms: 100, Node: 1}
	older := Version{Ms: 50, Node: 1}

	if !sh.applyIfNewer("k", []byte("new"), 0, newer, false) {
		t.Fatal("first apply: want applied=true")
	}
	if sh.applyIfNewer("k", []byte("stale"), 0, older, false) {
		t.Fatal("applying an OLDER version: want applied=false (rejected)")
	}

	val, _, ok := sh.getWithExpiry("k")
	if !ok || string(val) != "new" {
		t.Fatalf("value after rejected stale write = %q (ok=%v), want %q unchanged", val, ok, "new")
	}
}

func TestApplyIfNewerAcceptsNewerWrite(t *testing.T) {
	sh := newShard(1 << 20)

	sh.applyIfNewer("k", []byte("v1"), 0, Version{Ms: 1, Node: 1}, false)
	if !sh.applyIfNewer("k", []byte("v2"), 0, Version{Ms: 2, Node: 1}, false) {
		t.Fatal("applying a NEWER version: want applied=true")
	}

	val, _, _ := sh.getWithExpiry("k")
	if string(val) != "v2" {
		t.Fatalf("value = %q, want v2", val)
	}
}

func TestApplyIfNewerIsIdempotent(t *testing.T) {
	sh := newShard(1 << 20)
	v := Version{Ms: 5, Node: 1}

	sh.applyIfNewer("k", []byte("v"), 0, v, false)
	// Re-applying the EXACT SAME version (e.g. a redelivered hint or a
	// duplicated rebalance push) must be a no-op, not an error and not a
	// second logical write.
	if sh.applyIfNewer("k", []byte("v"), 0, v, false) {
		t.Fatal("re-applying the same version: want applied=false (already have it)")
	}
}

func TestDeleteCreatesTombstoneNotHardDelete(t *testing.T) {
	s := New()
	s.Set("k", []byte("v"), 0)
	s.Delete("k")

	// Client-visible behavior: gone.
	if _, ok := s.Get("k"); ok {
		t.Fatal("Get after Delete: want not found")
	}

	// But internally it's a live tombstone, not physically removed yet —
	// GetEntry (the anti-entropy accessor) must still see it so a
	// tombstone can propagate to a node that missed the original DEL.
	_, _, _, tombstone, ok := s.GetEntry("k")
	if !ok {
		t.Fatal("GetEntry after Delete: want ok=true (tombstone still present)")
	}
	if !tombstone {
		t.Fatal("GetEntry after Delete: want tombstone=true")
	}
}

func TestDeleteThenSetWithOlderVersionDoesNotResurrect(t *testing.T) {
	sh := newShard(1 << 20)

	sh.applyIfNewer("k", []byte("v1"), 0, Version{Ms: 10, Node: 1}, false)
	sh.applyIfNewer("k", nil, time.Now().Add(time.Hour).UnixNano(), Version{Ms: 20, Node: 1}, true) // tombstone

	// A stale replicated write for the OLD version arriving late (e.g. a
	// slow network path, or a hint queued before the delete) must not
	// resurrect the key — this is the entire reason tombstones are
	// versioned instead of being a simple flag.
	resurrected := sh.applyIfNewer("k", []byte("v1-again"), 0, Version{Ms: 15, Node: 1}, false)
	if resurrected {
		t.Fatal("a stale write (version 15) applied over a tombstone (version 20): want rejected")
	}

	_, _, _, tombstone, ok := sh.getEntry("k")
	if !ok || !tombstone {
		t.Fatalf("after rejected resurrection attempt: ok=%v tombstone=%v, want ok=true tombstone=true (still deleted)", ok, tombstone)
	}
}

func TestDeleteThenSetWithNewerVersionDoesApply(t *testing.T) {
	sh := newShard(1 << 20)

	sh.applyIfNewer("k", []byte("v1"), 0, Version{Ms: 10, Node: 1}, false)
	sh.applyIfNewer("k", nil, time.Now().Add(time.Hour).UnixNano(), Version{Ms: 20, Node: 1}, true) // tombstone

	// A genuinely newer write (e.g. the client set the key again after
	// deleting it) must win over the tombstone.
	applied := sh.applyIfNewer("k", []byte("v2"), 0, Version{Ms: 30, Node: 1}, false)
	if !applied {
		t.Fatal("a newer write (version 30) over a tombstone (version 20): want applied")
	}

	val, ok := sh.get("k")
	if !ok || string(val) != "v2" {
		t.Fatalf("get(k) = %q (ok=%v), want v2", val, ok)
	}
}

func TestStatsExcludesTombstones(t *testing.T) {
	s := New()
	s.Set("a", []byte("1"), 0)
	s.Set("b", []byte("2"), 0)
	s.Delete("a")

	st := s.Stats()
	if st.Keys != 1 {
		t.Fatalf("Stats().Keys = %d, want 1 (tombstoned key excluded)", st.Keys)
	}
}

func TestAllKeysIncludesTombstonesKeysDoesNot(t *testing.T) {
	s := New()
	s.Set("a", []byte("1"), 0)
	s.Set("b", []byte("2"), 0)
	s.Delete("a")

	live := map[string]bool{}
	for _, k := range s.Keys() {
		live[k] = true
	}
	if live["a"] {
		t.Fatal("Keys() includes tombstoned key \"a\"; want it excluded")
	}
	if !live["b"] {
		t.Fatal("Keys() missing live key \"b\"")
	}

	all := map[string]bool{}
	for _, k := range s.AllKeys() {
		all[k] = true
	}
	if !all["a"] {
		t.Fatal("AllKeys() missing tombstoned key \"a\"; want it included for anti-entropy")
	}
	if !all["b"] {
		t.Fatal("AllKeys() missing live key \"b\"")
	}
}

func TestSetAtReturnsAVersionThatAdvancesOnDelete(t *testing.T) {
	s := New()
	v1 := s.SetAt("k", []byte("v"), 0)
	v2, _ := s.Delete("k")

	if !v1.Less(v2) {
		t.Fatalf("Delete's version %+v is not after Set's version %+v", v2, v1)
	}
}

// TestClockWitnessPreventsSkewedStaleWrite is the scenario Clock.Witness
// exists for: this node's own physical clock lags a peer's, so a
// genuinely later client write, stamped with this node's un-witnessed
// clock, would otherwise sort BEFORE an already-applied replicated write
// and get incorrectly rejected as stale.
func TestClockWitnessPreventsSkewedStaleWrite(t *testing.T) {
	s := NewWithCapacity(1<<20, 1)

	// Simulate receiving a replicated write from a peer whose clock is
	// far ahead of ours.
	aheadVersion := Version{Ms: time.Now().Add(time.Hour).UnixMilli(), Node: 2}
	if !s.ApplyIfNewer("k", []byte("from-peer"), 0, aheadVersion, false) {
		t.Fatal("ApplyIfNewer(ahead version): want applied=true (first write)")
	}

	// Now a genuinely later, local client write comes in. Without
	// Witness, s.clock.Now() would still be near real "now" (behind
	// aheadVersion) and this write would be silently dropped as stale.
	s.SetAt("k", []byte("from-client"), 0)

	val, ok := s.Get("k")
	if !ok {
		t.Fatal("Get(k) after a later local write: want found")
	}
	if string(val) != "from-client" {
		t.Fatalf("Get(k) = %q, want %q (the later local write should have won)", val, "from-client")
	}
}
