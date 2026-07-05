// Command hydracache runs a single HydraCache cluster node.
//
// M0 status: skeleton only. Flags and the real TCP/UDP servers land in M1
// (single-node cache server) and M2 (cluster membership); for now this
// binary just proves the module builds and links against internal/store
// and internal/transport.
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/Ishita-coder27/hydracache/internal/store"
)

var version = "0.0.1-dev"

func main() {
	showVersion := flag.Bool("version", false, "print version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Println("hydracache", version)
		os.Exit(0)
	}

	// Smoke-test the store package so `go build`/`go run` exercise real code,
	// not just an empty main. Replaced by the TCP server in M1.
	s := store.New()
	s.Set("hello", []byte("hydracache"))
	val, _ := s.Get("hello")
	fmt.Printf("hydracache %s starting (store smoke test: hello=%q)\n", version, val)
	fmt.Println("TODO(M1): start TCP cache server; TODO(M4): start gossip listener")
}
