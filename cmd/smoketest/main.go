// Command smoketest is a throwaway manual-verification tool: dial a real
// running hydracache cluster over actual TCP and exercise write-via-one-
// node, read-via-another. Not part of the automated test suite (that's
// internal/server/cluster_test.go and replication_test.go, which run the
// same scenarios over the in-memory Sim transport) — this one is for
// eyeballing the real binary.
//
// Usage:
//
//	smoketest write                     writes 20 keys via 127.0.0.1:17001
//	smoketest read 17002,17003          reads all 20 keys back via the
//	                                     given (alive) node ports, round-robin
//	smoketest load 17001 5              hammers GETs against port 17001 for
//	                                     5 seconds, one retry against a
//	                                     different node on failure — the
//	                                     "kill a node mid-traffic" scenario
package main

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/Ishita-coder27/hydracache/internal/transport"
	"github.com/Ishita-coder27/hydracache/pkg/client"
)

const numKeys = 20

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: smoketest write | smoketest read <port,...> | smoketest load <port,...> <seconds>")
		os.Exit(2)
	}

	switch os.Args[1] {
	case "write":
		port := "17001"
		if len(os.Args) >= 3 {
			port = os.Args[2]
		}
		doWrite(port)
	case "read":
		if len(os.Args) < 3 {
			fmt.Fprintln(os.Stderr, "usage: smoketest read <port,port,...>")
			os.Exit(2)
		}
		doRead(strings.Split(os.Args[2], ","))
	case "load":
		if len(os.Args) < 4 {
			fmt.Fprintln(os.Stderr, "usage: smoketest load <port,port,...> <seconds> [reqPerSec]")
			os.Exit(2)
		}
		secs, err := strconv.Atoi(os.Args[3])
		must(err)
		reqPerSec := 500 // PLAN.md's M4 acceptance load: "500 req/s mixed load"
		if len(os.Args) >= 5 {
			reqPerSec, err = strconv.Atoi(os.Args[4])
			must(err)
		}
		doLoad(strings.Split(os.Args[2], ","), time.Duration(secs)*time.Second, reqPerSec)
	case "stats":
		if len(os.Args) < 3 {
			fmt.Fprintln(os.Stderr, "usage: smoketest stats <port,port,...>")
			os.Exit(2)
		}
		doStats(strings.Split(os.Args[2], ","))
	case "quorum":
		if len(os.Args) < 3 {
			fmt.Fprintln(os.Stderr, "usage: smoketest quorum <port>")
			os.Exit(2)
		}
		doQuorum(os.Args[2])
	default:
		fmt.Fprintf(os.Stderr, "unknown mode %q\n", os.Args[1])
		os.Exit(2)
	}
}

// doLoad continuously issues GETs against a rotating pool of node
// addresses (any subset of the cluster — pass the addresses you expect to
// stay alive) for duration, retrying exactly once against a different
// node in the pool on failure — the client-visible shape of PLAN.md's
// "zero failed requests beyond one retry" acceptance property. Meant to
// be run while a node is killed mid-stream in a separate terminal.
func doLoad(ports []string, duration time.Duration, reqPerSec int) {
	tr := transport.NewTCP()
	ctx := context.Background()

	addrs := make([]string, len(ports))
	for i, p := range ports {
		addrs[i] = "127.0.0.1:" + strings.TrimSpace(p)
	}

	// Paced, not a tight loop: this tool opens one fresh TCP connection
	// per attempt (no connection pooling — a documented, deliberate M8
	// optimization not yet built, see server.go's forward/replicate doc
	// comments), so an unrate-limited loop can exhaust Windows' ephemeral
	// port range / TIME_WAIT backlog in seconds. Pacing to the plan's
	// actual 500 req/s target avoids that entirely and matches what the
	// acceptance criteria actually asks for.
	interval := time.Second / time.Duration(reqPerSec)

	var ok, failed, retried int
	deadline := time.Now().Add(duration)
	i := 0
	lastReport := time.Now()
	nextTick := time.Now()

	for time.Now().Before(deadline) {
		key := fmt.Sprintf("key%02d", i%numKeys)
		want := fmt.Sprintf("val%02d", i%numKeys)
		primary := addrs[i%len(addrs)]

		success := attemptGet(ctx, tr, primary, key, want)
		if !success && len(addrs) > 1 {
			retried++
			fallback := addrs[(i+1)%len(addrs)]
			success = attemptGet(ctx, tr, fallback, key, want)
		}

		if success {
			ok++
		} else {
			failed++
		}
		i++

		if time.Since(lastReport) >= time.Second {
			fmt.Printf("  ok=%d failed=%d retried=%d\n", ok, failed, retried)
			lastReport = time.Now()
		}

		nextTick = nextTick.Add(interval)
		if sleep := time.Until(nextTick); sleep > 0 {
			time.Sleep(sleep)
		}
	}

	fmt.Printf("FINAL: ok=%d failed=%d retried=%d (%.1f%% failure rate)\n",
		ok, failed, retried, 100*float64(failed)/float64(ok+failed))
	if failed > 0 {
		os.Exit(1)
	}
}

// doQuorum exercises M6's quorum SET/GET against a real running cluster
// through one node (any node works — it forwards to the real coordinator
// itself). Not a substitute for internal/server/quorum_test.go's
// controlled scenarios (this can't force a real replica divergence
// without literally killing a process mid-run), but it proves the wire
// protocol and the W/R plumbing work end to end against the compiled
// binary, not just in-process.
func doQuorum(port string) {
	tr := transport.NewTCP()
	ctx := context.Background()
	addr := "127.0.0.1:" + port

	c, err := client.Dial(ctx, tr, addr)
	must(err)
	defer c.Close()

	fmt.Println("SetW(key, val, W=3)...")
	must(c.SetW("qkey", []byte("qval"), 0, 3))
	fmt.Println("  OK — quorum write acknowledged by W=3 replicas")

	fmt.Println("GetR(key, R=3)...")
	got, err := c.GetR("qkey", 3)
	must(err)
	fmt.Printf("  got %q\n", got)
	if string(got) != "qval" {
		fmt.Fprintf(os.Stderr, "MISMATCH: want qval\n")
		os.Exit(1)
	}
	fmt.Println("quorum round-trip OK")
}

func doStats(ports []string) {
	tr := transport.NewTCP()
	ctx := context.Background()
	for _, p := range ports {
		addr := "127.0.0.1:" + strings.TrimSpace(p)
		c, err := client.Dial(ctx, tr, addr)
		if err != nil {
			fmt.Printf("%s: DIAL ERROR: %v\n", addr, err)
			continue
		}
		stats, err := c.Stats()
		c.Close()
		if err != nil {
			fmt.Printf("%s: ERROR: %v\n", addr, err)
			continue
		}
		fmt.Printf("%s: %s\n", addr, stats)
	}
}

func attemptGet(ctx context.Context, tr *transport.TCP, addr, key, want string) bool {
	c, err := client.Dial(ctx, tr, addr)
	if err != nil {
		return false
	}
	defer c.Close()
	got, err := c.Get(key)
	return err == nil && string(got) == want
}

func doWrite(port string) {
	tr := transport.NewTCP()
	ctx := context.Background()
	addr := "127.0.0.1:" + port

	writer, err := client.Dial(ctx, tr, addr)
	must(err)
	defer writer.Close()

	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("key%02d", i)
		val := fmt.Sprintf("val%02d", i)
		must(writer.Set(key, []byte(val), 0))
	}
	fmt.Println("wrote", numKeys, "keys via", addr)
}

func doRead(ports []string) {
	tr := transport.NewTCP()
	ctx := context.Background()

	readerAddrs := make([]string, len(ports))
	for i, p := range ports {
		readerAddrs[i] = "127.0.0.1:" + strings.TrimSpace(p)
	}

	failures := 0
	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("key%02d", i)
		want := fmt.Sprintf("val%02d", i)
		addr := readerAddrs[i%len(readerAddrs)]

		c, err := client.Dial(ctx, tr, addr)
		if err != nil {
			fmt.Printf("  GET %s via %s -> DIAL ERROR: %v [FAIL]\n", key, addr, err)
			failures++
			continue
		}
		got, err := c.Get(key)
		c.Close()
		if err != nil {
			fmt.Printf("  GET %s via %s -> ERROR: %v [FAIL]\n", key, addr, err)
			failures++
			continue
		}

		status := "OK"
		if string(got) != want {
			status = "MISMATCH"
			failures++
		}
		fmt.Printf("  GET %s via %s -> %q (want %q) [%s]\n", key, addr, got, want, status)
	}

	fmt.Printf("%d/%d reads OK\n", numKeys-failures, numKeys)
	if failures > 0 {
		os.Exit(1)
	}
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
