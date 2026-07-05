// This file is the networked half of SWIM-lite: periodic random probing,
// indirect probes through helper nodes, and epidemic dissemination of
// membership events — all driving the pure state machine in
// membership.go. See PLAN.md §4.7 for the full protocol write-up.
//
// The control plane deliberately runs over UDP with a hand-rolled JSON
// packet format, distinct from the TCP transport.Transport abstraction
// the data plane uses (internal/transport): gossip is inherently
// connectionless (a PING is a fire-and-forget probe, not a session), and
// keeping it off the stream-oriented Transport interface means a slow or
// congested data-plane connection can never delay failure detection
// (PLAN.md §2, rule 2 — control and data planes never share a queue).
package cluster

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// packetType tags what kind of SWIM message a UDP packet carries.
type packetType string

const (
	pkPing       packetType = "PING"
	pkAck        packetType = "ACK"
	pkPingReq    packetType = "PING-REQ"
	pkPingReqAck packetType = "PING-REQ-ACK"
)

// packet is the wire format for every gossip message: small, JSON, and
// self-describing. Round correlates a PING/PING-REQ with its eventual
// ACK/PING-REQ-ACK regardless of which path the acknowledgment arrives
// by — a direct ACK from Target and an indirect PING-REQ-ACK from a
// helper both resolve the same waiting probe.
type packet struct {
	Type   packetType
	From   string
	Target string // meaningful for PING-REQ / PING-REQ-ACK: who to probe / who answered
	Round  uint64
	Events []Member // piggybacked membership deltas (PLAN.md §4.7: "≤5 recent events")
}

// Config tunes the gossip protocol's timing. Defaults match PLAN.md
// §4.7's production numbers (1s tick, 3s suspicion); tests use much
// faster intervals to stay fast without changing the algorithm.
type Config struct {
	TickInterval     time.Duration // how often to probe a random peer
	DirectTimeout    time.Duration // how long to wait for a direct ACK
	IndirectTimeout  time.Duration // how long to wait for an indirect ACK via helpers
	SuspicionTimeout time.Duration // how long SUSPECT can go unrefuted before DEAD
	IndirectHelpers  int           // how many peers to ask for an indirect probe
	EventsPerPacket  int           // how many recent membership events to piggyback
}

// DefaultConfig returns PLAN.md §4.7's production tuning.
func DefaultConfig() Config {
	return Config{
		TickInterval:     1 * time.Second,
		DirectTimeout:    200 * time.Millisecond,
		IndirectTimeout:  400 * time.Millisecond,
		SuspicionTimeout: 3 * time.Second,
		IndirectHelpers:  2,
		EventsPerPacket:  5,
	}
}

// Gossiper runs SWIM-lite failure detection over a UDP socket, mutating a
// Membership and invoking OnChange whenever the alive set changes — the
// hook main.go uses to rebuild the hash ring (SetRing) with zero
// server-package changes needed for M4.
type Gossiper struct {
	self       string
	membership *Membership
	conn       net.PacketConn
	cfg        Config

	// OnChange, if set, is called (from an internal goroutine — it must
	// not block) after any Merge that changes this node's alive set.
	OnChange func(alive []string)

	roundSeq atomic.Uint64
	waiters  sync.Map // round uint64 -> chan struct{}, closed on success
}

// New creates a Gossiper bound to conn (already listening — callers own
// the socket's lifecycle so tests can use ephemeral ports easily).
func NewGossiper(self string, m *Membership, conn net.PacketConn, cfg Config) *Gossiper {
	return &Gossiper{self: self, membership: m, conn: conn, cfg: cfg}
}

// Run drives the read loop, probe ticker, and suspicion sweep until ctx
// is canceled. It blocks, so callers run it in its own goroutine —
// mirroring server.Server.Serve's shape.
func (g *Gossiper) Run(ctx context.Context) {
	go g.readLoop(ctx)

	probeTicker := time.NewTicker(g.cfg.TickInterval)
	defer probeTicker.Stop()
	sweepTicker := time.NewTicker(g.cfg.SuspicionTimeout / 2)
	defer sweepTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-probeTicker.C:
			g.probeRandomPeer(ctx)
		case <-sweepTicker.C:
			if dead := g.membership.CheckSuspectTimeouts(g.cfg.SuspicionTimeout); len(dead) > 0 {
				log.Printf("cluster: %v declared DEAD (unrefuted suspicion timeout)", dead)
				g.notifyChange()
			}
		}
	}
}

func (g *Gossiper) notifyChange() {
	if g.OnChange != nil {
		g.OnChange(g.membership.AliveAddrs())
	}
}

// probeRandomPeer runs one SWIM probe round against a randomly chosen
// peer: direct PING, then indirect PING-REQ via helpers on timeout, then
// SUSPECT if both fail.
func (g *Gossiper) probeRandomPeer(ctx context.Context) {
	peers := g.membership.Peers()
	if len(peers) == 0 {
		return
	}
	target := peers[rand.Intn(len(peers))]

	round := g.roundSeq.Add(1)
	waiter := make(chan struct{})
	g.waiters.Store(round, waiter)
	defer g.waiters.Delete(round)

	g.send(target, pkPing, "", round)

	select {
	case <-waiter:
		return // direct ACK: target is alive, nothing more to do
	case <-time.After(g.cfg.DirectTimeout):
	case <-ctx.Done():
		return
	}

	helpers := g.pickHelpers(peers, target, g.cfg.IndirectHelpers)
	for _, h := range helpers {
		g.send(h, pkPingReq, target, round)
	}
	if len(helpers) == 0 {
		g.markSuspect(target)
		return
	}

	select {
	case <-waiter:
		return // an indirect ACK arrived: target is alive via at least one path
	case <-time.After(g.cfg.IndirectTimeout):
		g.markSuspect(target)
	case <-ctx.Done():
	}
}

func (g *Gossiper) markSuspect(target string) {
	if g.membership.Suspect(target) {
		log.Printf("cluster: %s -> SUSPECT (no direct or indirect ACK)", target)
		g.notifyChange()
	}
}

func (g *Gossiper) pickHelpers(peers []string, exclude string, n int) []string {
	candidates := make([]string, 0, len(peers))
	for _, p := range peers {
		if p != exclude {
			candidates = append(candidates, p)
		}
	}
	rand.Shuffle(len(candidates), func(i, j int) { candidates[i], candidates[j] = candidates[j], candidates[i] })
	if n > len(candidates) {
		n = len(candidates)
	}
	return candidates[:n]
}

func (g *Gossiper) readLoop(ctx context.Context) {
	buf := make([]byte, 4096)
	for {
		if ctx.Err() != nil {
			return
		}
		g.conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		n, _, err := g.conn.ReadFrom(buf)
		if err != nil {
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				continue
			}
			if ctx.Err() != nil {
				return
			}
			continue // malformed/transient read error; SWIM tolerates lost packets by design
		}

		var p packet
		if err := json.Unmarshal(buf[:n], &p); err != nil {
			continue
		}
		g.handlePacket(ctx, p)
	}
}

func (g *Gossiper) handlePacket(ctx context.Context, p packet) {
	changed := false
	for _, ev := range p.Events {
		if g.membership.Merge(ev) {
			changed = true
		}
	}
	if changed {
		g.notifyChange()
	}

	switch p.Type {
	case pkPing:
		g.send(p.From, pkAck, "", p.Round)

	case pkAck:
		g.resolve(p.Round)

	case pkPingReq:
		// Act as a helper: probe Target ourselves with a short timeout,
		// and forward success back to the original requester.
		go g.helperProbe(ctx, p.From, p.Target, p.Round)

	case pkPingReqAck:
		g.resolve(p.Round)
	}
}

func (g *Gossiper) helperProbe(ctx context.Context, requester, target string, round uint64) {
	waiter := make(chan struct{})
	g.waiters.Store(round, waiter)
	defer g.waiters.Delete(round)

	g.send(target, pkPing, "", round)

	select {
	case <-waiter:
		g.send(requester, pkPingReqAck, target, round)
	case <-time.After(g.cfg.DirectTimeout):
	case <-ctx.Done():
	}
}

func (g *Gossiper) resolve(round uint64) {
	if w, ok := g.waiters.Load(round); ok {
		select {
		case <-w.(chan struct{}): // already closed by a concurrent resolver
		default:
			close(w.(chan struct{}))
		}
	}
}

func (g *Gossiper) send(addr string, typ packetType, target string, round uint64) {
	p := packet{
		Type:   typ,
		From:   g.self,
		Target: target,
		Round:  round,
		Events: g.membership.RecentEvents(g.cfg.EventsPerPacket),
	}
	data, err := json.Marshal(p)
	if err != nil {
		return
	}
	udpAddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		log.Printf("cluster: resolve %s: %v", addr, err)
		return
	}
	if _, err := g.conn.WriteTo(data, udpAddr); err != nil {
		// Expected and harmless when addr is actually down — that failure
		// is exactly what the probe timeout above will notice and act on.
		return
	}
}

// ListenUDP is a small convenience wrapper so callers (main.go, tests)
// don't need to import net directly just to open a gossip socket.
func ListenUDP(addr string) (net.PacketConn, error) {
	conn, err := net.ListenPacket("udp", addr)
	if err != nil {
		return nil, fmt.Errorf("cluster: listen udp %s: %w", addr, err)
	}
	return conn, nil
}
