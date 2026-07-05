// Command hydracache runs a single HydraCache cluster node.
//
// M1 status: single-node TCP cache server with TTL + LRU. Clustering
// (consistent hash ring, gossip membership, replication) lands in M2+ —
// see PLAN.md for the full milestone schedule.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/Ishita-coder27/hydracache/internal/server"
	"github.com/Ishita-coder27/hydracache/internal/store"
	"github.com/Ishita-coder27/hydracache/internal/transport"
)

var version = "0.1.0-dev"

func main() {
	addr := flag.String("addr", ":7000", "TCP address to listen on")
	maxBytes := flag.Int64("max-bytes", 64<<20, "approximate total cache capacity in bytes")
	nodeID := flag.Uint("node-id", 0, "this node's id, used to stamp write versions")
	showVersion := flag.Bool("version", false, "print version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Println("hydracache", version)
		os.Exit(0)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	s := store.NewWithCapacity(*maxBytes, uint16(*nodeID))
	go s.RunSweeper(ctx)

	srv := server.New(transport.NewTCP(), *addr, s)

	log.Printf("hydracache %s listening on %s (capacity=%d bytes, node-id=%d)", version, *addr, *maxBytes, *nodeID)
	if err := srv.Serve(ctx); err != nil {
		log.Fatalf("server exited with error: %v", err)
	}
	log.Println("hydracache shut down cleanly")
}
