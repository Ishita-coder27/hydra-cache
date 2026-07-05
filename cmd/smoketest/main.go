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
package main

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/Ishita-coder27/hydracache/internal/transport"
	"github.com/Ishita-coder27/hydracache/pkg/client"
)

const numKeys = 20

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: smoketest write | smoketest read <port,port,...>")
		os.Exit(2)
	}

	switch os.Args[1] {
	case "write":
		doWrite()
	case "read":
		if len(os.Args) < 3 {
			fmt.Fprintln(os.Stderr, "usage: smoketest read <port,port,...>")
			os.Exit(2)
		}
		doRead(strings.Split(os.Args[2], ","))
	default:
		fmt.Fprintf(os.Stderr, "unknown mode %q\n", os.Args[1])
		os.Exit(2)
	}
}

func doWrite() {
	tr := transport.NewTCP()
	ctx := context.Background()

	writer, err := client.Dial(ctx, tr, "127.0.0.1:17001")
	must(err)
	defer writer.Close()

	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("key%02d", i)
		val := fmt.Sprintf("val%02d", i)
		must(writer.Set(key, []byte(val), 0))
	}
	fmt.Println("wrote", numKeys, "keys via node 1 (127.0.0.1:17001)")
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
