package server

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Ishita-coder27/hydracache/internal/ring"
	"github.com/Ishita-coder27/hydracache/internal/store"
	"github.com/Ishita-coder27/hydracache/internal/transport"
	"github.com/Ishita-coder27/hydracache/pkg/client"
)

// replicatedCluster is like testCluster but exposes per-node kill, which
// M3's acceptance test needs ("write 1k keys -> kill a random node ->
// 100% of reads still succeed") and gives each node its own replication
// factor.
type replicatedCluster struct {
	t        *testing.T
	network  *transport.Network
	addrs    []string
	ring     *ring.Ring
	rf       int
	servers  []*Server
	cancels  []context.CancelFunc
	serveErr []chan error
	alive    []bool
}

func newReplicatedCluster(t *testing.T, n, rf int) *replicatedCluster {
	t.Helper()

	c := &replicatedCluster{
		t:        t,
		network:  transport.NewNetwork(),
		addrs:    make([]string, n),
		rf:       rf,
		servers:  make([]*Server, n),
		cancels:  make([]context.CancelFunc, n),
		serveErr: make([]chan error, n),
		alive:    make([]bool, n),
	}
	for i := range c.addrs {
		c.addrs[i] = fmt.Sprintf("node-%d:7000", i)
	}
	c.ring = ring.Build(c.addrs, ring.DefaultVirtualNodes)

	for i := 0; i < n; i++ {
		c.startNode(i, store.New())
	}
	time.Sleep(20 * time.Millisecond)
	return c
}

func (c *replicatedCluster) startNode(i int, s *store.Store) {
	ctx, cancel := context.WithCancel(context.Background())
	c.cancels[i] = cancel
	c.serveErr[i] = make(chan error, 1)
	c.alive[i] = true

	nodeTransport := c.network.Node(c.addrs[i])
	srv := New(nodeTransport, c.addrs[i], s)
	srv.SetRing(c.ring, c.addrs[i])
	srv.SetReplicationFactor(c.rf)
	c.servers[i] = srv

	go func() { c.serveErr[i] <- srv.Serve(ctx) }()
}

// revive restarts node i as a brand-new process would: a fresh, EMPTY
// store bound to the same address (no persistence, per PLAN.md's
// deliberate choice — see internal/store package doc). Callers still
// need to call rebalanceAll (or Rebalance on whichever nodes should
// notice) to actually push its lost data back to it; revive alone only
// brings the process back up.
func (c *replicatedCluster) revive(i int) {
	c.t.Helper()
	if c.alive[i] {
		c.t.Fatalf("revive(%d): node is already alive", i)
	}
	c.startNode(i, store.New())
	time.Sleep(20 * time.Millisecond)
}

// rebalanceAll calls Rebalance(ring) on every currently-alive node,
// simulating what main.go's gossip OnChange hook does on every node
// independently after a real membership change.
func (c *replicatedCluster) rebalanceAll() {
	for i, alive := range c.alive {
		if alive {
			c.servers[i].Rebalance(c.ring)
		}
	}
}

// kill stops node i's accept loop and closes its listener, simulating a
// crashed process: new connections to it fail immediately, exactly like
// dialing a dead peer. It does not attempt a clean drain — that's the
// point.
func (c *replicatedCluster) kill(i int) {
	c.t.Helper()
	if !c.alive[i] {
		return
	}
	c.cancels[i]()
	select {
	case err := <-c.serveErr[i]:
		if err != nil {
			c.t.Errorf("node %d Serve returned error after kill: %v", i, err)
		}
	case <-time.After(2 * time.Second):
		c.t.Errorf("node %d did not stop within 2s of kill", i)
	}
	c.alive[i] = false
}

func (c *replicatedCluster) dial(i int) *client.Client {
	c.t.Helper()
	cl, err := client.Dial(context.Background(), c.network.Node("test-client"), c.addrs[i])
	if err != nil {
		c.t.Fatalf("client.Dial(node %d): %v", i, err)
	}
	return cl
}

func (c *replicatedCluster) shutdown() {
	for i := range c.addrs {
		if c.alive[i] {
			c.cancels[i]()
		}
	}
	for i := range c.addrs {
		if !c.alive[i] {
			continue // already collected by kill()
		}
		select {
		case err := <-c.serveErr[i]:
			if err != nil {
				c.t.Errorf("node %d Serve returned error: %v", i, err)
			}
		case <-time.After(2 * time.Second):
			c.t.Errorf("node %d did not shut down in time", i)
		}
	}
}

// TestReplicationSurvivesDeadPrimary is PLAN.md's M3 acceptance test
// verbatim: "write 1k keys -> kill a random node -> full read-back 100%
// success". With RF=2, every key survives the loss of whichever single
// node happens to be its primary, because the secondary still has a copy
// and read-fallback (routeToOwner) retries it.
func TestReplicationSurvivesDeadPrimary(t *testing.T) {
	const numNodes = 5
	const numKeys = 1000
	const rf = 2

	c := newReplicatedCluster(t, numNodes, rf)
	defer c.shutdown()

	writer := c.dial(0)
	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("key-%05d", i)
		val := fmt.Sprintf("val-%05d", i)
		if err := writer.Set(key, []byte(val), 0); err != nil {
			t.Fatalf("Set(%q): %v", key, err)
		}
	}
	writer.Close()

	// Async replication needs a beat to land on secondaries before we
	// pull the rug out from under a primary; the in-memory transport is
	// near-instant, so this is generous, not load-bearing precision.
	time.Sleep(100 * time.Millisecond)

	killedNode := 2
	t.Logf("killing node %d", killedNode)
	c.kill(killedNode)

	reader := c.dial((killedNode + 1) % numNodes)
	defer reader.Close()

	failures := 0
	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("key-%05d", i)
		want := fmt.Sprintf("val-%05d", i)
		got, err := reader.Get(key)
		if err != nil || string(got) != want {
			failures++
			t.Logf("Get(%q) failed after killing node %d: got=%q err=%v", key, killedNode, got, err)
		}
	}

	if failures > 0 {
		t.Fatalf("%d/%d reads failed after killing 1 of %d nodes (RF=%d); want 0", failures, numKeys, numNodes, rf)
	}
}

// TestReplicationWritesLandOnSecondary directly proves a SET's async
// replication actually reaches the secondary's local store: after
// killing the primary, IGET-equivalent read-fallback can only succeed if
// the secondary genuinely holds a copy, not because it happened to
// forward somewhere else.
func TestReplicationWritesLandOnSecondary(t *testing.T) {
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

	replicas := c.ring.Lookup("k", rf)
	if len(replicas) != rf {
		t.Fatalf("ring.Lookup(k, %d) returned %d replicas, want %d", rf, len(replicas), rf)
	}
	primaryIdx := indexOf(c.addrs, replicas[0])
	c.kill(primaryIdx)

	// Read via a node that is neither the (now dead) primary nor the
	// secondary, forcing it through forwarding + fallback.
	var readerIdx int
	for i := range c.addrs {
		if c.addrs[i] != replicas[0] && c.addrs[i] != replicas[1] {
			readerIdx = i
			break
		}
	}
	reader := c.dial(readerIdx)
	defer reader.Close()

	got, err := reader.Get("k")
	if err != nil {
		t.Fatalf("Get(k) after killing primary: %v", err)
	}
	if string(got) != "v" {
		t.Fatalf("Get(k) = %q, want %q", got, "v")
	}
}

// TestNoReplicationWhenRFIsOne confirms RF=1 (the M2 default) behaves
// exactly as before: killing a key's sole owner makes it genuinely
// unreadable, which is the whole reason RF=2 exists.
func TestNoReplicationWhenRFIsOne(t *testing.T) {
	const numNodes = 5
	const rf = 1

	c := newReplicatedCluster(t, numNodes, rf)
	defer c.shutdown()

	writer := c.dial(0)
	if err := writer.Set("k", []byte("v"), 0); err != nil {
		t.Fatalf("Set: %v", err)
	}
	writer.Close()

	owner, _ := c.ring.Owner("k")
	ownerIdx := indexOf(c.addrs, owner)
	c.kill(ownerIdx)

	var readerIdx int
	for i := range c.addrs {
		if i != ownerIdx {
			readerIdx = i
			break
		}
	}
	reader := c.dial(readerIdx)
	defer reader.Close()

	if _, err := reader.Get("k"); err == nil {
		t.Fatal("Get(k) succeeded after killing its sole owner with RF=1; want an error (no replica to fall back to)")
	}
}

func indexOf(addrs []string, target string) int {
	for i, a := range addrs {
		if a == target {
			return i
		}
	}
	return -1
}
