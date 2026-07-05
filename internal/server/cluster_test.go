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

// testCluster starts n servers, all sharing one consistent hash ring, over
// the in-memory Sim transport, and returns a dial-into-any-node function
// plus a shutdown func. This is the M2 acceptance scenario from PLAN.md:
// "10k keys written via node 1 spread across all 5 nodes; GET any key from
// any node succeeds."
func testCluster(t *testing.T, n int) (addrs []string, dialNode func(i int) *client.Client, shutdown func()) {
	t.Helper()

	network := transport.NewNetwork()
	addrs = make([]string, n)
	for i := range addrs {
		addrs[i] = fmt.Sprintf("node-%d:7000", i)
	}
	r := ring.Build(addrs, ring.DefaultVirtualNodes)

	ctx, cancel := context.WithCancel(context.Background())
	serveErrs := make([]chan error, n)

	for i := 0; i < n; i++ {
		nodeTransport := network.Node(addrs[i])
		srv := New(nodeTransport, addrs[i], store.New())
		srv.SetRing(r, addrs[i])

		serveErrs[i] = make(chan error, 1)
		go func(idx int) { serveErrs[idx] <- srv.Serve(ctx) }(i)
	}

	// Give every listener a moment to bind before tests start dialing.
	time.Sleep(20 * time.Millisecond)

	dialNode = func(i int) *client.Client {
		t.Helper()
		c, err := client.Dial(context.Background(), network.Node("test-client"), addrs[i])
		if err != nil {
			t.Fatalf("client.Dial(node %d): %v", i, err)
		}
		return c
	}

	shutdown = func() {
		cancel()
		for i, ch := range serveErrs {
			select {
			case err := <-ch:
				if err != nil {
					t.Errorf("node %d Serve returned error: %v", i, err)
				}
			case <-time.After(2 * time.Second):
				t.Errorf("node %d did not shut down in time", i)
			}
		}
	}

	return addrs, dialNode, shutdown
}

func TestClusterWriteViaOneNodeReadableFromAny(t *testing.T) {
	const numNodes = 5
	const numKeys = 10_000

	_, dialNode, shutdown := testCluster(t, numNodes)
	defer shutdown()

	writer := dialNode(0)
	defer writer.Close()

	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("key-%05d", i)
		if err := writer.Set(key, []byte(fmt.Sprintf("val-%05d", i)), 0); err != nil {
			t.Fatalf("Set(%q) via node 0: %v", key, err)
		}
	}

	// Read every key back through a DIFFERENT node than the one used to
	// write it, round-robining across all nodes — proving any-node
	// forwarding actually routes to wherever the key really lives.
	readers := make([]*client.Client, numNodes)
	for i := range readers {
		readers[i] = dialNode(i)
		defer readers[i].Close()
	}

	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("key-%05d", i)
		want := fmt.Sprintf("val-%05d", i)
		reader := readers[(i+1)%numNodes] // deliberately offset from the writer

		got, err := reader.Get(key)
		if err != nil {
			t.Fatalf("Get(%q) via node %d: %v", key, (i+1)%numNodes, err)
		}
		if string(got) != want {
			t.Fatalf("Get(%q) via node %d = %q, want %q", key, (i+1)%numNodes, got, want)
		}
	}
}

func TestClusterKeysSpreadAcrossNodes(t *testing.T) {
	const numNodes = 5
	const numKeys = 10_000

	addrs, dialNode, shutdown := testCluster(t, numNodes)
	defer shutdown()

	// Confirm the underlying ring actually spreads these keys across all
	// nodes (not, say, all landing on one due to a hashing bug) by
	// checking each node's own key count via STATS after a full write
	// pass through node 0.
	writer := dialNode(0)
	defer writer.Close()
	for i := 0; i < numKeys; i++ {
		writer.Set(fmt.Sprintf("key-%05d", i), []byte("v"), 0)
	}

	total := 0
	for i, addr := range addrs {
		c := dialNode(i)
		stats, err := c.Stats()
		c.Close()
		if err != nil {
			t.Fatalf("Stats() on node %d (%s): %v", i, addr, err)
		}

		var keys int
		if _, err := fmt.Sscanf(stats, "keys=%d", &keys); err != nil {
			t.Fatalf("parsing Stats() output %q: %v", stats, err)
		}
		if keys == 0 {
			t.Errorf("node %d (%s) holds 0 keys after a %d-key write; want it to hold a share", i, addr, numKeys)
		}
		total += keys
	}
	if total != numKeys {
		t.Fatalf("sum of per-node key counts = %d, want %d", total, numKeys)
	}
}

func TestClusterDeleteAndTTLForwarding(t *testing.T) {
	_, dialNode, shutdown := testCluster(t, 5)
	defer shutdown()

	writer := dialNode(0)
	defer writer.Close()

	if err := writer.Set("k", []byte("v"), 2*time.Second); err != nil {
		t.Fatalf("Set: %v", err)
	}

	// Hit every node with TTL and DEL for the same key — each must
	// forward to the true owner and get a consistent answer.
	for i := 0; i < 5; i++ {
		c := dialNode(i)
		ttl, err := c.TTL("k")
		c.Close()
		if err != nil {
			t.Fatalf("TTL via node %d: %v", i, err)
		}
		if ttl <= 0 || ttl > 2*time.Second {
			t.Fatalf("TTL via node %d = %v, want in (0, 2s]", i, ttl)
		}
	}

	deleter := dialNode(3)
	if err := deleter.Delete("k"); err != nil {
		t.Fatalf("Delete via node 3: %v", err)
	}
	deleter.Close()

	reader := dialNode(4)
	defer reader.Close()
	if _, err := reader.Get("k"); err != client.ErrNotFound {
		t.Fatalf("Get via node 4 after Delete via node 3: err = %v, want ErrNotFound", err)
	}
}
