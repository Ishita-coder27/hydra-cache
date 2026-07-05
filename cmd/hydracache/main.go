// Command hydracache runs a single HydraCache cluster node.
//
// M3 status: static-membership consistent hashing (M2) plus replication —
// each key lives on -replication-factor distinct nodes, writes propagate
// asynchronously, and reads fall back to a secondary if the primary is
// unreachable. Dynamic membership via gossip (join/leave/failure
// detection) lands in M4+ — see PLAN.md for the full milestone schedule.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/Ishita-coder27/hydracache/internal/ring"
	"github.com/Ishita-coder27/hydracache/internal/server"
	"github.com/Ishita-coder27/hydracache/internal/store"
	"github.com/Ishita-coder27/hydracache/internal/transport"
)

var version = "0.2.0-dev"

func main() {
	addr := flag.String("addr", ":7000", "TCP address to bind and listen on")
	advertiseAddr := flag.String("advertise-addr", "", "address other nodes use to reach this one (defaults to -addr)")
	peers := flag.String("peers", "", "comma-separated advertise addresses of all cluster nodes, including this one (empty = standalone, no ring)")
	vnodes := flag.Int("vnodes", ring.DefaultVirtualNodes, "virtual nodes per physical node on the hash ring")
	replicationFactor := flag.Int("replication-factor", 2, "number of distinct nodes each key is stored on (1 = no replication)")
	maxBytes := flag.Int64("max-bytes", 64<<20, "approximate total cache capacity in bytes")
	nodeID := flag.Uint("node-id", 0, "this node's id, used to stamp write versions")
	showVersion := flag.Bool("version", false, "print version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Println("hydracache", version)
		os.Exit(0)
	}

	self := *advertiseAddr
	if self == "" {
		self = *addr
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	s := store.NewWithCapacity(*maxBytes, uint16(*nodeID))
	go s.RunSweeper(ctx)

	srv := server.New(transport.NewTCP(), *addr, s)

	if *peers != "" {
		peerList := splitAndTrim(*peers)
		r := ring.Build(peerList, *vnodes)
		srv.SetRing(r, self)
		srv.SetReplicationFactor(*replicationFactor)
		log.Printf("hydracache %s listening on %s (advertise=%s, cluster of %d nodes, %d vnodes/node, RF=%d, capacity=%d bytes)",
			version, *addr, self, len(r.Nodes()), *vnodes, *replicationFactor, *maxBytes)
	} else {
		log.Printf("hydracache %s listening on %s (standalone, no ring, capacity=%d bytes)", version, *addr, *maxBytes)
	}

	if err := srv.Serve(ctx); err != nil {
		log.Fatalf("server exited with error: %v", err)
	}
	log.Println("hydracache shut down cleanly")
}

func splitAndTrim(csv string) []string {
	parts := strings.Split(csv, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}
