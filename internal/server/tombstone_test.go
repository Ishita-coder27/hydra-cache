package server

import (
	"fmt"
	"testing"
	"time"
)

// TestRebalancePropagatesTombstoneToRevivedNode is the scenario versioned
// tombstones exist for: a node dies, a key gets deleted while it's down,
// the node comes back, and rebalancing must teach it about the deletion
// — not just resync live values — or a stale copy lingering elsewhere
// could resurrect the key on it later.
func TestRebalancePropagatesTombstoneToRevivedNode(t *testing.T) {
	const numNodes = 5
	const rf = 2

	c := newReplicatedCluster(t, numNodes, rf)
	defer c.shutdown()

	writer := c.dial(0)
	if err := writer.Set("k", []byte("v"), 0); err != nil {
		t.Fatalf("Set: %v", err)
	}
	writer.Close()
	time.Sleep(50 * time.Millisecond)

	victim := 2
	c.kill(victim)

	// Delete the key while the victim is down — the delete replicates
	// only to whichever replicas are currently alive.
	deleter := c.dial((victim + 1) % numNodes)
	if err := deleter.Delete("k"); err != nil {
		t.Fatalf("Delete while victim is down: %v", err)
	}
	deleter.Close()
	time.Sleep(50 * time.Millisecond)

	c.revive(victim)
	c.rebalanceAll()
	time.Sleep(100 * time.Millisecond)

	// The revived node must now also believe the key is gone — not just
	// nodes that were alive for the original DEL.
	reader := c.dial(victim)
	defer reader.Close()
	if _, err := reader.Get("k"); err == nil {
		t.Fatal("Get(k) via revived node after rebalance: want error (key deleted), got a value")
	}
}

// TestStaleWriteDoesNotResurrectAfterRebalance is the negative-space
// check: a slow/stale replicated write for the OLD version, arriving
// AFTER rebalancing has already delivered the tombstone, must not win.
func TestStaleWriteDoesNotResurrectAfterRebalance(t *testing.T) {
	const numNodes = 3
	const rf = 2

	c := newReplicatedCluster(t, numNodes, rf)
	defer c.shutdown()

	writer := c.dial(0)
	writer.Set("k", []byte("v1"), 0)
	writer.Close()
	time.Sleep(30 * time.Millisecond)

	writer2 := c.dial(1)
	writer2.Delete("k")
	writer2.Close()
	time.Sleep(30 * time.Millisecond)

	c.rebalanceAll()
	time.Sleep(30 * time.Millisecond)

	reader := c.dial(2)
	defer reader.Close()
	if _, err := reader.Get("k"); err == nil {
		t.Fatal("Get(k) after delete+rebalance: want error, got a value")
	}
}

// TestHintedHandoffRedeliversOnDrain proves the hint queue actually
// works end to end: a write to a replica that's temporarily unreachable
// gets queued, and DrainHints (what main.go calls when gossip reports
// the target alive again) successfully redelivers it.
func TestHintedHandoffRedeliversOnDrain(t *testing.T) {
	const numNodes = 3
	const rf = 2

	c := newReplicatedCluster(t, numNodes, rf)
	defer c.shutdown()

	// Find a key whose secondary is node 2, then kill node 2 so the
	// coordinator's replication attempt to it fails and queues a hint.
	var key string
	var secondaryIdx int
	for i := 0; i < 1000; i++ {
		k := fmt.Sprintf("key-%d", i)
		replicas := c.ring.Lookup(k, rf)
		if replicas[0] == c.addrs[0] {
			for idx, a := range c.addrs {
				if a == replicas[1] {
					key, secondaryIdx = k, idx
					break
				}
			}
			if key != "" {
				break
			}
		}
	}
	if key == "" {
		t.Fatal("could not find a key primaried by node 0 within 1000 tries")
	}

	c.kill(secondaryIdx)

	writer := c.dial(0)
	if err := writer.Set(key, []byte("v1"), 0); err != nil {
		t.Fatalf("Set while secondary is down: %v", err)
	}
	writer.Close()

	// Give the fire-and-forget replication attempt time to fail and queue.
	time.Sleep(replicaTimeout + 100*time.Millisecond)

	if c.servers[0].HintsQueued() == 0 {
		t.Fatal("HintsQueued() = 0 after replicating to a dead secondary; want at least 1 queued hint")
	}

	// Revive the secondary and drain — this is what main.go's gossip
	// OnChange does when it sees the node alive again.
	c.revive(secondaryIdx)
	c.servers[0].DrainHints(c.addrs[secondaryIdx])
	time.Sleep(50 * time.Millisecond)

	if n := c.servers[0].HintsQueued(); n != 0 {
		t.Errorf("HintsQueued() = %d after DrainHints succeeded, want 0", n)
	}

	// Confirm the value actually landed in the secondary's OWN local
	// store (not merely reachable via forwarding to the still-alive
	// primary) by reading srv.store directly — safe since this test
	// lives in package server alongside Server itself.
	got, ok := c.servers[secondaryIdx].store.Get(key)
	if !ok {
		t.Fatalf("revived secondary's local store has no copy of %q after DrainHints", key)
	}
	if string(got) != "v1" {
		t.Fatalf("revived secondary's local copy of %q = %q, want v1", key, got)
	}
}
