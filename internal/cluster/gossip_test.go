package cluster

import (
	"context"
	"net"
	"testing"
	"time"
)

// testConfig uses much faster timing than DefaultConfig so these tests
// run in well under a second, without changing the algorithm at all —
// only the clocks are compressed.
func testConfig() Config {
	return Config{
		TickInterval:     15 * time.Millisecond,
		DirectTimeout:    15 * time.Millisecond,
		IndirectTimeout:  30 * time.Millisecond,
		SuspicionTimeout: 100 * time.Millisecond,
		IndirectHelpers:  2,
		EventsPerPacket:  5,
	}
}

type testNode struct {
	addr       string
	membership *Membership
	gossiper   *Gossiper
	conn       net.PacketConn
	cancel     context.CancelFunc
}

// spawnTestCluster starts n real UDP gossipers on localhost ephemeral
// ports, all seeded with each other, and returns them plus a shutdown
// func. Real sockets (not an in-memory simulation) because gossip's
// probe/timeout/retry behavior over actual localhost UDP is exactly what
// we want under test — the failure modes we care about (dropped packets,
// timeouts) are properties of a real, if loopback, network stack.
func spawnTestCluster(t *testing.T, n int) ([]*testNode, func()) {
	t.Helper()

	nodes := make([]*testNode, n)
	addrs := make([]string, n)

	for i := 0; i < n; i++ {
		conn, err := ListenUDP("127.0.0.1:0")
		if err != nil {
			t.Fatalf("ListenUDP: %v", err)
		}
		addrs[i] = conn.LocalAddr().String()
		nodes[i] = &testNode{conn: conn}
	}

	cfg := testConfig()
	for i := 0; i < n; i++ {
		m := New(addrs[i], addrs)
		g := NewGossiper(addrs[i], m, nodes[i].conn, cfg)

		ctx, cancel := context.WithCancel(context.Background())
		nodes[i].addr = addrs[i]
		nodes[i].membership = m
		nodes[i].gossiper = g
		nodes[i].cancel = cancel

		go g.Run(ctx)
	}

	shutdown := func() {
		for _, n := range nodes {
			n.cancel()
			n.conn.Close()
		}
	}
	return nodes, shutdown
}

// stop kills one node's gossiper AND closes its socket — a real crash, not
// a graceful leave: no goodbye message, no chance for peers to learn
// anything except by probes timing out against a dead socket.
func (n *testNode) stop() {
	n.cancel()
	n.conn.Close()
}

// pollUntil retries fn every 5ms until it returns true or timeout elapses,
// failing the test if it never does.
func pollUntil(t *testing.T, timeout time.Duration, msg string, fn func() bool) time.Duration {
	t.Helper()
	start := time.Now()
	deadline := start.Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return time.Since(start)
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for: %s", timeout, msg)
	return 0
}

func TestGossipConvergesToAllAlive(t *testing.T) {
	const n = 5
	nodes, shutdown := spawnTestCluster(t, n)
	defer shutdown()

	elapsed := pollUntil(t, 3*time.Second, "all nodes see all 5 as ALIVE", func() bool {
		for _, node := range nodes {
			if len(node.membership.AliveAddrs()) != n {
				return false
			}
		}
		return true
	})
	t.Logf("cluster of %d converged to all-ALIVE in %v", n, elapsed)
}

// TestGossipDetectsDeadNode is PLAN.md's M4 headline property, at test
// scale: kill one node's process (socket + goroutines, no goodbye), and
// confirm every survivor converges on DEAD for it within a bounded time
// — without a central health checker coordinating that belief.
func TestGossipDetectsDeadNode(t *testing.T) {
	const n = 5
	nodes, shutdown := spawnTestCluster(t, n)
	defer shutdown()

	pollUntil(t, 3*time.Second, "initial convergence", func() bool {
		for _, node := range nodes {
			if len(node.membership.AliveAddrs()) != n {
				return false
			}
		}
		return true
	})

	victim := nodes[2]
	victimAddr := victim.addr
	t.Logf("killing node %s", victimAddr)
	victim.stop()

	survivors := append(append([]*testNode{}, nodes[:2]...), nodes[3:]...)

	elapsed := pollUntil(t, 3*time.Second, "all survivors declare the victim DEAD", func() bool {
		for _, s := range survivors {
			found := false
			for _, mem := range s.membership.Snapshot() {
				if mem.Addr == victimAddr {
					found = true
					if mem.State != Dead {
						return false
					}
				}
			}
			if !found {
				return false
			}
		}
		return true
	})
	t.Logf("all %d survivors converged on DEAD for the killed node in %v", len(survivors), elapsed)

	for _, s := range survivors {
		alive := s.membership.AliveAddrs()
		if len(alive) != n-1 {
			t.Errorf("node %s: AliveAddrs() = %v, want %d entries (victim excluded)", s.addr, alive, n-1)
		}
		for _, a := range alive {
			if a == victimAddr {
				t.Errorf("node %s still lists the killed node %s as ALIVE", s.addr, victimAddr)
			}
		}
	}
}

// TestGossipOnChangeFires confirms the ring-rebuild hook actually gets
// called with the shrunk alive set after a detected failure — this is
// the wiring main.go relies on to keep the hash ring in sync with
// membership without any server-package changes.
func TestGossipOnChangeFires(t *testing.T) {
	const n = 4
	nodes, shutdown := spawnTestCluster(t, n)
	defer shutdown()

	pollUntil(t, 3*time.Second, "initial convergence", func() bool {
		for _, node := range nodes {
			if len(node.membership.AliveAddrs()) != n {
				return false
			}
		}
		return true
	})

	survivor := nodes[0]
	lastSeen := make(chan []string, 16)
	survivor.gossiper.OnChange = func(alive []string) {
		select {
		case lastSeen <- alive:
		default:
		}
	}

	victimAddr := nodes[1].addr
	nodes[1].stop()

	deadline := time.After(3 * time.Second)
	for {
		select {
		case alive := <-lastSeen:
			shrunk := true
			for _, a := range alive {
				if a == victimAddr {
					shrunk = false
				}
			}
			if shrunk && len(alive) == n-1 {
				return // OnChange fired with the correctly shrunk alive set
			}
		case <-deadline:
			t.Fatal("OnChange never fired with the victim excluded from the alive set")
		}
	}
}
