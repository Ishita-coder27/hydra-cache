// Command smoketest is a throwaway manual-verification tool: dial a real
// running hydracache cluster over actual TCP and exercise write-via-one-
// node, read-via-another. Not part of the automated test suite (that's
// internal/server/cluster_test.go, which runs the same scenario over the
// in-memory Sim transport) — this one is for eyeballing the real binary.
package main

import (
	"context"
	"fmt"
	"os"

	"github.com/Ishita-coder27/hydracache/internal/transport"
	"github.com/Ishita-coder27/hydracache/pkg/client"
)

func main() {
	tr := transport.NewTCP()
	ctx := context.Background()

	writer, err := client.Dial(ctx, tr, "127.0.0.1:17001")
	must(err)
	defer writer.Close()

	const n = 20
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("key%02d", i)
		val := fmt.Sprintf("val%02d", i)
		must(writer.Set(key, []byte(val), 0))
	}
	fmt.Println("wrote", n, "keys via node 1 (127.0.0.1:17001)")

	readerAddrs := []string{"127.0.0.1:17002", "127.0.0.1:17003"}
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("key%02d", i)
		want := fmt.Sprintf("val%02d", i)
		addr := readerAddrs[i%len(readerAddrs)]

		c, err := client.Dial(ctx, tr, addr)
		must(err)
		got, err := c.Get(key)
		must(err)
		c.Close()

		status := "OK"
		if string(got) != want {
			status = "MISMATCH"
		}
		fmt.Printf("  GET %s via %s -> %q (want %q) [%s]\n", key, addr, got, want, status)
	}
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
