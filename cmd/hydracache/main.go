// Command hydracache runs a single HydraCache cluster node.
//
// M7 status: adds SETNX/CAS (backing the ratelimiter demo app, see
// cmd/ratelimiter) and an optional admin HTTP endpoint (-admin-addr) for
// the dashboard to poll, on top of M6's tunable quorum consistency,
// read repair, tombstoned deletes, and hinted handoff, M5's rebalancing,
// and M4's gossip failure detection. See PLAN.md for the full milestone
// schedule.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/Ishita-coder27/hydracache/internal/cluster"
	"github.com/Ishita-coder27/hydracache/internal/ring"
	"github.com/Ishita-coder27/hydracache/internal/server"
	"github.com/Ishita-coder27/hydracache/internal/store"
	"github.com/Ishita-coder27/hydracache/internal/transport"
)

var version = "0.4.0-dev"

func main() {
	addr := flag.String("addr", ":7000", "TCP address to bind and listen on (the data plane)")
	advertiseAddr := flag.String("advertise-addr", "", "address other nodes use to reach this one (defaults to -addr)")
	peers := flag.String("peers", "", "comma-separated advertise addresses of all cluster nodes, including this one (empty = standalone, no ring)")
	gossipPortOffset := flag.Int("gossip-port-offset", 1, "gossip (control plane, UDP) port = data plane port + this offset")
	vnodes := flag.Int("vnodes", ring.DefaultVirtualNodes, "virtual nodes per physical node on the hash ring")
	replicationFactor := flag.Int("replication-factor", 3, "number of distinct nodes each key is stored on (1 = no replication)")
	maxBytes := flag.Int64("max-bytes", 64<<20, "approximate total cache capacity in bytes")
	nodeID := flag.Uint("node-id", 0, "this node's id, used to stamp write versions")
	adminAddr := flag.String("admin-addr", "", "HTTP admin/status address for the dashboard to poll (empty = disabled)")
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

	if *adminAddr != "" {
		go func() {
			if err := srv.ServeAdminHTTP(ctx, *adminAddr); err != nil {
				log.Printf("admin HTTP server exited: %v", err)
			}
		}()
		log.Printf("admin HTTP status endpoint on http://%s/status", *adminAddr)
	}

	if *peers == "" {
		log.Printf("hydracache %s listening on %s (standalone, no ring, capacity=%d bytes)", version, *addr, *maxBytes)
		if err := srv.Serve(ctx); err != nil {
			log.Fatalf("server exited with error: %v", err)
		}
		log.Println("hydracache shut down cleanly")
		return
	}

	peerList := splitAndTrim(*peers)
	srv.SetReplicationFactor(*replicationFactor)

	// Gossip (the control plane) runs on the data-plane port + offset, on
	// every node uniformly (PLAN.md's architecture: TCP :7000 data, UDP
	// :7001 control). That fixed relationship is what lets us derive one
	// side's address from the other without a second peer list to keep in
	// sync.
	gossipBindAddr, err := derivePort(*addr, *gossipPortOffset)
	if err != nil {
		log.Fatalf("bad -addr for gossip binding: %v", err)
	}
	gossipSelf, err := derivePort(self, *gossipPortOffset)
	if err != nil {
		log.Fatalf("bad -advertise-addr/-addr for gossip: %v", err)
	}

	gossipToTCP := make(map[string]string, len(peerList))
	gossipPeers := make([]string, len(peerList))
	for i, p := range peerList {
		gp, err := derivePort(p, *gossipPortOffset)
		if err != nil {
			log.Fatalf("bad peer address %q: %v", p, err)
		}
		gossipPeers[i] = gp
		gossipToTCP[gp] = p
	}

	conn, err := cluster.ListenUDP(gossipBindAddr)
	if err != nil {
		log.Fatalf("gossip: %v", err)
	}
	defer conn.Close()

	membership := cluster.New(gossipSelf, gossipPeers)
	gossiper := cluster.NewGossiper(gossipSelf, membership, conn, cluster.DefaultConfig())

	rebuildRing := func(aliveGossipAddrs []string) {
		aliveTCP := make([]string, 0, len(aliveGossipAddrs))
		for _, g := range aliveGossipAddrs {
			if tcp, ok := gossipToTCP[g]; ok {
				aliveTCP = append(aliveTCP, tcp)
			}
		}
		r := ring.Build(aliveTCP, *vnodes)
		srv.SetRing(r, self)
		log.Printf("cluster: ring rebuilt — %d/%d nodes alive: %v", len(aliveTCP), len(peerList), aliveTCP)

		// Rebalance on every change, not just joins: a node coming back
		// from DEAD is indistinguishable, from this callback's point of
		// view, from a brand-new node joining — both cases need the keys
		// they're now responsible for pushed to them by whoever already
		// has copies. Runs in its own goroutine because OnChange must not
		// block the gossiper, and a full local-key scan can take a moment.
		go srv.Rebalance(r)

		// Drain any hints queued for nodes that are alive again — this is
		// what actually delivers writes that failed while their target
		// was down, faster than waiting for the next broad Rebalance
		// pass to happen to re-push the same key. A no-op per address
		// with nothing queued for it.
		for _, addr := range aliveTCP {
			go srv.DrainHints(addr)
		}
	}
	gossiper.OnChange = rebuildRing
	rebuildRing(membership.AliveAddrs()) // seed the initial (optimistic) ring before probing has run

	go gossiper.Run(ctx)

	log.Printf("hydracache %s listening on %s (advertise=%s, gossip=%s, cluster of %d nodes, %d vnodes/node, RF=%d, capacity=%d bytes)",
		version, *addr, self, gossipSelf, len(peerList), *vnodes, *replicationFactor, *maxBytes)

	if err := srv.Serve(ctx); err != nil {
		log.Fatalf("server exited with error: %v", err)
	}
	log.Println("hydracache shut down cleanly")
}

// derivePort rewrites addr's port to (port + delta), preserving the host
// part exactly (including an empty host, e.g. ":7000" -> ":7001").
func derivePort(addr string, delta int) (string, error) {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return "", fmt.Errorf("split %q: %w", addr, err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return "", fmt.Errorf("parse port in %q: %w", addr, err)
	}
	return net.JoinHostPort(host, strconv.Itoa(port+delta)), nil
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
