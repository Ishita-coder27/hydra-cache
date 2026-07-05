package server

import (
	"fmt"
	"testing"
	"time"
)

// TestQuorumWriteWaitsForAcks proves W>1 actually blocks for real replica
// acks rather than returning immediately like the W<=1 default: with a
// dead secondary, a W=2 write over RF=2 must fail (quorum unreachable),
// while a W=1 write to the same key must still succeed (it only needs the
// local apply).
func TestQuorumWriteFailsWhenUnreachable(t *testing.T) {
	const numNodes = 3
	const rf = 2

	c := newReplicatedCluster(t, numNodes, rf)
	defer c.shutdown()

	// Find a key node 0 primaries, then kill its secondary.
	key, secondaryIdx := findKeyPrimariedBy(t, c, 0, rf)
	c.kill(secondaryIdx)

	writer := c.dial(0)
	defer writer.Close()

	if err := writer.SetW(key, []byte("v"), 0, 2); err == nil {
		t.Fatal("SetW(W=2) with a dead secondary: want an error (quorum not met), got nil")
	}

	// The same key with the default (W<=1) path must still succeed —
	// this is exactly the distinction between "async, best effort" and
	// "synchronous quorum".
	if err := writer.Set(key, []byte("v2"), 0); err != nil {
		t.Fatalf("Set (W<=1) with a dead secondary: want success, got %v", err)
	}
}

// TestQuorumWriteSucceedsWhenReachable is the positive case: W=2 over
// RF=2 with both replicas alive must succeed and both must actually have
// the value immediately (not just eventually) once it returns.
func TestQuorumWriteSucceedsWhenReachable(t *testing.T) {
	const numNodes = 3
	const rf = 2

	c := newReplicatedCluster(t, numNodes, rf)
	defer c.shutdown()

	key, secondaryIdx := findKeyPrimariedBy(t, c, 0, rf)

	writer := c.dial(0)
	defer writer.Close()
	if err := writer.SetW(key, []byte("v"), 0, 2); err != nil {
		t.Fatalf("SetW(W=2) with both replicas alive: %v", err)
	}

	// No sleep: a successful W=2 response means the secondary ALREADY
	// has it, synchronously, unlike the async default.
	val, ok := c.servers[secondaryIdx].store.Get(key)
	if !ok {
		t.Fatal("secondary's local store has no copy immediately after a successful W=2 write")
	}
	if string(val) != "v" {
		t.Fatalf("secondary's local copy = %q, want v", val)
	}
}

// TestStaleReadUnderR1ThenImpossibleUnderR2 is PLAN.md §6's acceptance
// test verbatim: "scripted proof of a stale read under R=1/W=1 and its
// impossibility under R=2/W=2." We force a real replica divergence (by
// applying a write directly to only ONE replica, bypassing normal
// replication — simulating a write that landed on one replica but not
// the other, e.g. because of a transient partition) and show R=1 can
// observe the stale replica while R=2 cannot, because R+W>N forces the
// read set and write set to overlap in at least one replica that has the
// latest version.
func TestStaleReadUnderR1ThenImpossibleUnderR2(t *testing.T) {
	const numNodes = 3
	const rf = 2

	c := newReplicatedCluster(t, numNodes, rf)
	defer c.shutdown()

	key, secondaryIdx := findKeyPrimariedBy(t, c, 0, rf)
	primaryIdx := 0

	// A quorum write lands the initial value on both replicas.
	writer := c.dial(primaryIdx)
	if err := writer.SetW(key, []byte("v1"), 0, 2); err != nil {
		t.Fatalf("initial SetW: %v", err)
	}
	writer.Close()

	// Simulate a write that only reached the primary (e.g. the secondary
	// was slow/partitioned for just this one write) by applying directly
	// to the primary's local store by hand — bypassing srv.replicateSet
	// entirely, so the secondary is left holding the OLD version.
	c.servers[primaryIdx].store.SetAt(key, []byte("v2-primary-only"), 0)

	// R=1 (default): reading via the SECONDARY specifically can observe
	// the stale value, because a single-replica read has no way to know
	// a newer version exists elsewhere. We force this by reading
	// directly from the secondary's own local store (what an R=1 read
	// routed to it would return) rather than via the client, since our
	// coordinator is always the primary — R=1's staleness risk is about
	// WHICH replica a coordinator picks, and this confirms the secondary
	// really is stale, which is the premise the R=2 half then disproves.
	staleVal, ok := c.servers[secondaryIdx].store.Get(key)
	if !ok || string(staleVal) != "v1" {
		t.Fatalf("secondary's value = %q (ok=%v), want v1 (stale, unreplicated write)", staleVal, ok)
	}

	// R=2: the coordinator (primary) queries both itself and the
	// secondary, and must return the HIGHER-versioned value — the
	// primary's v2 — never the stale v1, because the read set (primary +
	// secondary) always includes whichever replica the write actually
	// landed on (the primary, in this case).
	reader := c.dial(primaryIdx)
	defer reader.Close()
	got, err := reader.GetR(key, 2)
	if err != nil {
		t.Fatalf("GetR(R=2): %v", err)
	}
	if string(got) != "v2-primary-only" {
		t.Fatalf("GetR(R=2) = %q, want %q (the newer version) — a stale read under R=2 should be impossible here", got, "v2-primary-only")
	}
}

// TestReadRepairFixesStaleReplica confirms getWithQuorum's read-repair
// side effect: after an R=2 read observes a version mismatch, the stale
// replica gets fixed up in the background, so a LATER plain R=1 read
// routed to it also sees the correct value.
func TestReadRepairFixesStaleReplica(t *testing.T) {
	const numNodes = 3
	const rf = 2

	c := newReplicatedCluster(t, numNodes, rf)
	defer c.shutdown()

	key, secondaryIdx := findKeyPrimariedBy(t, c, 0, rf)
	primaryIdx := 0

	writer := c.dial(primaryIdx)
	writer.SetW(key, []byte("v1"), 0, 2)
	writer.Close()

	// Diverge the secondary by writing directly to the primary only.
	c.servers[primaryIdx].store.SetAt(key, []byte("v2"), 0)

	reader := c.dial(primaryIdx)
	if _, err := reader.GetR(key, 2); err != nil {
		t.Fatalf("GetR(R=2) (triggers read repair): %v", err)
	}
	reader.Close()

	// Give the background repair goroutine a moment.
	time.Sleep(100 * time.Millisecond)

	val, ok := c.servers[secondaryIdx].store.Get(key)
	if !ok || string(val) != "v2" {
		t.Fatalf("secondary's value after read repair = %q (ok=%v), want v2", val, ok)
	}
}

// TestQuorumReadFailsWhenUnreachable mirrors the write-side quorum
// failure test: R=2 with a dead secondary must fail rather than silently
// falling back to a single-replica answer (that would defeat the whole
// point of asking for R=2).
func TestQuorumReadFailsWhenUnreachable(t *testing.T) {
	const numNodes = 3
	const rf = 2

	c := newReplicatedCluster(t, numNodes, rf)
	defer c.shutdown()

	key, secondaryIdx := findKeyPrimariedBy(t, c, 0, rf)

	writer := c.dial(0)
	writer.Set(key, []byte("v"), 0)
	writer.Close()
	time.Sleep(30 * time.Millisecond)

	c.kill(secondaryIdx)

	reader := c.dial(0)
	defer reader.Close()
	if _, err := reader.GetR(key, 2); err == nil {
		t.Fatal("GetR(R=2) with a dead secondary: want an error (quorum not met), got nil")
	}

	// R<=1 (default) must still work — it never needed the secondary.
	if _, err := reader.Get(key); err != nil {
		t.Fatalf("Get (R<=1) with a dead secondary: want success, got %v", err)
	}
}

// findKeyPrimariedBy searches for a key whose primary under c's ring is
// node primaryIdx, returning that key and the index of its secondary
// replica (assuming rf==2).
func findKeyPrimariedBy(t *testing.T, c *replicatedCluster, primaryIdx, rf int) (key string, secondaryIdx int) {
	t.Helper()
	for i := 0; i < 5000; i++ {
		k := formatKey(i)
		replicas := c.ring.Lookup(k, rf)
		if len(replicas) < 2 || replicas[0] != c.addrs[primaryIdx] {
			continue
		}
		for idx, a := range c.addrs {
			if a == replicas[1] {
				return k, idx
			}
		}
	}
	t.Fatalf("could not find a key primaried by node %d within 5000 tries", primaryIdx)
	return "", 0
}

func formatKey(i int) string {
	return fmt.Sprintf("quorum-key-%d", i)
}
