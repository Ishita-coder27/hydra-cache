// Command chaos is HydraCache's chaos harness (PLAN.md §8): it launches
// a real N-node cluster as real OS processes, drives continuous load
// against it, and randomly kills and revives node processes at random
// intervals for the run's duration — the same "kill -9 a real process"
// scenario verified by hand throughout M3-M6, now automated and able to
// run unattended for as long as you like.
//
// Unlike internal/server's chaos-flavored tests (which use the in-memory
// Sim transport for fast, deterministic CI runs), this tool manages real
// binaries, real ports, and real process kills — the failure modes that
// matter (a process actually disappearing mid-connection, a real OS
// scheduling a slow syscall) are only observable this way.
//
// Usage:
//
//	chaos -binary=./bin/hydracache.exe -nodes=5 -duration=5m
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Ishita-coder27/hydracache/internal/transport"
	"github.com/Ishita-coder27/hydracache/pkg/client"
)

type nodeProc struct {
	mu      sync.Mutex
	id      int
	addr    string
	logPath string
	cmd     *exec.Cmd
	alive   bool
	kills   int
}

func main() {
	binary := flag.String("binary", "./bin/hydracache.exe", "path to a pre-built hydracache binary")
	numNodes := flag.Int("nodes", 5, "cluster size")
	basePort := flag.Int("base-port", 23000, "first node's TCP port; node i binds base-port+i")
	rf := flag.Int("replication-factor", 3, "replication factor")
	duration := flag.Duration("duration", 2*time.Minute, "total run duration")
	minInterval := flag.Duration("min-kill-interval", 10*time.Second, "minimum time between chaos events")
	maxInterval := flag.Duration("max-kill-interval", 30*time.Second, "maximum time between chaos events")
	reqPerSec := flag.Int("req-per-sec", 200, "load generator target rate")
	logDir := flag.String("log-dir", os.TempDir(), "directory for per-node stdout/stderr logs")
	flag.Parse()

	if _, err := os.Stat(*binary); err != nil {
		log.Fatalf("chaos: binary not found at %q — build it first (go build -o %s ./cmd/hydracache): %v", *binary, *binary, err)
	}

	addrs := make([]string, *numNodes)
	for i := 0; i < *numNodes; i++ {
		addrs[i] = fmt.Sprintf("127.0.0.1:%d", *basePort+i)
	}
	peers := strings.Join(addrs, ",")

	nodes := make([]*nodeProc, *numNodes)
	for i := range nodes {
		nodes[i] = &nodeProc{id: i, addr: addrs[i], logPath: fmt.Sprintf("%s/chaos-node-%d.log", *logDir, i)}
		startNode(nodes[i], *binary, peers, *rf)
	}
	defer func() {
		for _, n := range nodes {
			stopNode(n)
		}
	}()

	log.Printf("chaos: %d nodes started, RF=%d, letting gossip converge for 3s...", *numNodes, *rf)
	time.Sleep(3 * time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), *duration)
	defer cancel()

	var ok, failed, retried uint64
	var killEvents, reviveEvents uint64

	var wg sync.WaitGroup
	wg.Add(2)

	// Load generator: continuous GET/SET against a rotating key set,
	// always targeting whichever nodes are CURRENTLY marked alive by the
	// chaos goroutine below, with one retry against a different alive
	// node on failure — mirrors PLAN.md's "500 req/s + kill mid-traffic
	// -> zero failed requests beyond one retry" acceptance shape, run
	// continuously rather than as a single scripted burst.
	go func() {
		defer wg.Done()
		tr := transport.NewTCP()
		interval := time.Second / time.Duration(*reqPerSec)
		next := time.Now()
		i := 0
		lastReport := time.Now()

		for ctx.Err() == nil {
			alive := aliveAddrs(nodes)
			if len(alive) > 0 {
				key := fmt.Sprintf("chaos-key-%d", i%1000)
				val := fmt.Sprintf("v%d", i)

				primary := alive[i%len(alive)]
				success := attempt(ctx, tr, primary, key, val)
				if !success && len(alive) > 1 {
					atomic.AddUint64(&retried, 1)
					fallback := alive[(i+1)%len(alive)]
					success = attempt(ctx, tr, fallback, key, val)
				}
				if success {
					atomic.AddUint64(&ok, 1)
				} else {
					atomic.AddUint64(&failed, 1)
				}
			}
			i++

			if time.Since(lastReport) >= 10*time.Second {
				log.Printf("chaos: progress ok=%d failed=%d retried=%d", atomic.LoadUint64(&ok), atomic.LoadUint64(&failed), atomic.LoadUint64(&retried))
				lastReport = time.Now()
			}

			next = next.Add(interval)
			if sleep := time.Until(next); sleep > 0 {
				select {
				case <-time.After(sleep):
				case <-ctx.Done():
				}
			}
		}
	}()

	// Chaos generator: at random intervals, kill a random alive node or
	// revive a random dead one.
	go func() {
		defer wg.Done()
		for {
			wait := *minInterval + time.Duration(rand.Int63n(int64(*maxInterval-*minInterval+1)))
			select {
			case <-time.After(wait):
			case <-ctx.Done():
				return
			}
			if ctx.Err() != nil {
				return
			}

			aliveNodes, deadNodes := 0, make([]*nodeProc, 0, len(nodes))
			var aliveCandidates []*nodeProc
			for _, n := range nodes {
				n.mu.Lock()
				if n.alive {
					aliveNodes++
					aliveCandidates = append(aliveCandidates, n)
				} else {
					deadNodes = append(deadNodes, n)
				}
				n.mu.Unlock()
			}

			// Cap simultaneous failures at RF-1: HydraCache's actual
			// guarantee is surviving up to RF-1 concurrent node losses
			// (every key still has at least one live replica), not a
			// total wipeout. An earlier version of this harness picked
			// kill-vs-revive with a plain coin flip regardless of how
			// many nodes were already down, and it randomly walked the
			// ENTIRE cluster down to 0/5 alive nodes — a real bug in the
			// harness, not in the system: of course requests fail with
			// zero replicas standing. Capping here is what makes the
			// resulting failure-rate number actually mean something.
			maxSimultaneousDead := *rf - 1
			if maxSimultaneousDead < 1 {
				maxSimultaneousDead = 1
			}
			currentlyDead := len(nodes) - aliveNodes

			wantKill := rand.Intn(2) == 0
			if currentlyDead >= maxSimultaneousDead {
				wantKill = false // already at the cap: must revive, not kill
			}
			if currentlyDead == 0 {
				wantKill = true // nothing to revive: must kill
			}

			if wantKill {
				target := aliveCandidates[rand.Intn(len(aliveCandidates))]
				log.Printf("chaos: killing node %d (%s) [%d/%d nodes will be down]", target.id, target.addr, currentlyDead+1, len(nodes))
				stopNode(target)
				atomic.AddUint64(&killEvents, 1)
			} else {
				target := deadNodes[rand.Intn(len(deadNodes))]
				log.Printf("chaos: reviving node %d (%s)", target.id, target.addr)
				startNode(target, *binary, peers, *rf)
				atomic.AddUint64(&reviveEvents, 1)
			}
		}
	}()

	wg.Wait()

	total := ok + failed
	var failRate float64
	if total > 0 {
		failRate = 100 * float64(failed) / float64(total)
	}
	log.Printf("=== chaos run complete ===")
	log.Printf("duration:       %s", *duration)
	log.Printf("total ops:      %d", total)
	log.Printf("ok:             %d", ok)
	log.Printf("failed:         %d", failed)
	log.Printf("retried:        %d", retried)
	log.Printf("failure rate:   %.3f%%", failRate)
	log.Printf("kill events:    %d", killEvents)
	log.Printf("revive events:  %d", reviveEvents)
}

func aliveAddrs(nodes []*nodeProc) []string {
	out := make([]string, 0, len(nodes))
	for _, n := range nodes {
		n.mu.Lock()
		if n.alive {
			out = append(out, n.addr)
		}
		n.mu.Unlock()
	}
	return out
}

func attempt(ctx context.Context, tr transport.Transport, addr, key, val string) bool {
	c, err := client.Dial(ctx, tr, addr)
	if err != nil {
		return false
	}
	defer c.Close()
	if err := c.Set(key, []byte(val), 0); err != nil {
		return false
	}
	got, err := c.Get(key)
	return err == nil && string(got) == val
}

func startNode(n *nodeProc, binary, peers string, rf int) {
	n.mu.Lock()
	defer n.mu.Unlock()

	logFile, err := os.Create(n.logPath)
	if err != nil {
		log.Fatalf("chaos: create log file for node %d: %v", n.id, err)
	}

	cmd := exec.Command(binary,
		"-addr="+n.addr,
		"-advertise-addr="+n.addr,
		"-peers="+peers,
		"-node-id="+strconv.Itoa(n.id+1),
		"-replication-factor="+strconv.Itoa(rf),
	)
	cmd.Stdout = logFile
	cmd.Stderr = logFile

	if err := cmd.Start(); err != nil {
		log.Fatalf("chaos: start node %d: %v", n.id, err)
	}
	n.cmd = cmd
	n.alive = true
	n.kills++

	// Reap the process in the background so it doesn't become a zombie;
	// Wait() also blocks until it actually exits, which stopNode relies
	// on implicitly via cmd.Process.Kill() below.
	go cmd.Wait()
}

func stopNode(n *nodeProc) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.alive || n.cmd == nil || n.cmd.Process == nil {
		return
	}
	n.cmd.Process.Kill()
	n.alive = false
}
