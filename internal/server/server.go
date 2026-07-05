// Package server hosts the TCP cache server: one goroutine per connection,
// parsing protocol.Command requests and dispatching them against a
// store.Store. This is the single-node data plane (PLAN.md §4.5); the
// cluster/replication logic that turns several of these into one logical
// cache is layered on top starting at M2.
package server

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Ishita-coder27/hydracache/internal/protocol"
	"github.com/Ishita-coder27/hydracache/internal/ring"
	"github.com/Ishita-coder27/hydracache/internal/store"
	"github.com/Ishita-coder27/hydracache/internal/transport"
)

// replicaTimeout bounds how long a fire-and-forget replication write or a
// read-fallback attempt waits on one peer before giving up on it.
const replicaTimeout = 250 * time.Millisecond

// Server accepts connections via a transport.Transport and serves the
// cache protocol over them.
//
// M2 added any-node forwarding (PLAN.md §2, rule 1): every node accepts
// every request, and forwards to the key's owner if that isn't itself.
// M3 adds replication: each key's replica set is ring.Lookup(key, RF)
// rather than a single owner. The first entry is the primary, which
// coordinates writes (apply locally, then asynchronously push to the
// remaining replicas) and answers reads directly; other nodes forward
// reads to the primary but, unlike writes, retry against a secondary
// replica if the primary is unreachable — the M3 acceptance property is
// that reads survive a dead primary, not that writes do (that needs
// gossip-based failure detection and rerouting, M4+).
type Server struct {
	store     *store.Store
	transport transport.Transport
	addr      string

	// selfAddr is how OTHER nodes address this one on the ring (the
	// "advertise" address), which may differ from addr (a bind address
	// like ":7000"). It never changes after SetRing, so plain reads
	// without a lock are safe.
	selfAddr string
	ring     atomic.Pointer[ring.Ring]
	rf       atomic.Int32 // replication factor; 0 (unset) behaves as 1

	hintsMu   sync.Mutex
	hints     map[string][]hint // addr -> queued writes that failed to deliver, awaiting redelivery
	hintDrops atomic.Uint64

	mu       sync.Mutex
	listener transport.Listener
	conns    map[net.Conn]struct{} // tracked only for graceful Shutdown
}

// hint is one write this node tried and failed to deliver to a replica,
// queued for redelivery once that replica is seen alive again (PLAN.md
// §4.6's hinted handoff). Delivery is just a replay of the ordinary
// ISET/IDEL path — safe to redeliver any number of times, including
// after it already succeeded some other way (a later Rebalance pass, for
// instance), because the receiving side's apply-if-newer check makes a
// redundant delivery a no-op rather than a regression.
type hint struct {
	key       string
	val       []byte
	expiryAt  int64
	version   store.Version
	tombstone bool
}

// maxHintsPerTarget bounds memory if a replica stays down a long time;
// PLAN.md §4.6 calls this out explicitly ("bounded per-target buffer...
// drop-oldest with a metric"). Dropping a hint isn't silent data loss on
// its own — Rebalance's broader resync pass is the correctness backstop
// that still recovers a dropped write once the target is reachable
// again; the hint queue only exists to make that recovery faster.
const maxHintsPerTarget = 1000

// New returns a Server that will listen on addr using tr once Serve is
// called, dispatching commands against s. Until SetRing is called, the
// server behaves as a standalone single-node cache (M1 behavior) — every
// key is handled locally.
func New(tr transport.Transport, addr string, s *store.Store) *Server {
	return &Server{
		store:     s,
		transport: tr,
		addr:      addr,
		conns:     make(map[net.Conn]struct{}),
	}
}

// SetRing installs the cluster's hash ring and this node's advertise
// address (how peers reach it — e.g. "node-1:7000" in Docker Compose).
// Membership changes (M4+) call SetRing again with a freshly Built ring;
// the atomic.Pointer swap means in-flight requests never observe a
// half-updated ring.
func (srv *Server) SetRing(r *ring.Ring, selfAddr string) {
	srv.selfAddr = selfAddr
	srv.ring.Store(r)
}

// SetReplicationFactor sets how many distinct nodes each key is stored on.
// The default (or any value < 1) is 1 — no replication, M2 behavior.
func (srv *Server) SetReplicationFactor(n int) {
	srv.rf.Store(int32(n))
}

func (srv *Server) replicationFactor() int {
	if n := srv.rf.Load(); n > 0 {
		return int(n)
	}
	return 1
}

// Rebalance re-derives every locally-held key's replica set under
// newRing and pushes each key to every OTHER address in that set — not
// just when this node happens to be the primary. That distinction
// matters more than it looks: after a node crashes and restarts empty,
// it IS still every affected key's primary under an unchanged ring, so
// "only the primary pushes" would have the revived node try to push its
// own (empty) copies to itself and nowhere else, restoring nothing. Any
// replica-set member that actually holds a copy pushing it to the rest
// of the set is what recovers a crashed-and-restarted primary's data —
// this is the anti-entropy half of rebalancing, and it uses the same
// fire-and-forget ISET/IDEL path replicated writes already use.
//
// Call this after SetRing whenever membership changes (main.go's gossip
// OnChange hook does exactly that). It's what makes a killed-then-
// restarted node's data reappear even though the process itself has no
// persistence (PLAN.md's deliberate choice): the OTHER nodes that still
// hold copies notice, on their own next ring rebuild, that the revived
// node is in some keys' replica sets again, and push their copies to it
// — no special "this node rejoined" signal is needed, because a plain
// "am I primary for this key under the CURRENT ring" scan produces the
// right behavior uniformly for joins, rejoins, and failures alike.
//
// Simplifications relative to PLAN.md §4.8's full design, honestly
// documented rather than hidden: this pushes ALL locally-primaried keys
// on EVERY ring change rather than diffing old vs. new replica sets and
// sending only what changed, there's no throttling/batching of the
// transfer, and there's a brief window right after a ring change where a
// node can be listed as a key's primary before rebalancing has actually
// delivered that key to it (a real GET in that window sees a miss, not
// an error — PLAN.md's real JOINING-state gate is the fix for that,
// deferred here). At this project's scale (a demo cluster, not millions
// of keys) the cost of the blunter approach is negligible; the
// dual-ownership window and Merkle-tree anti-entropy in PLAN.md remain
// documented future work.
func (srv *Server) Rebalance(newRing *ring.Ring) {
	if newRing == nil || srv.selfAddr == "" {
		return
	}
	rf := srv.replicationFactor()

	// AllKeys (not Keys) includes tombstones: a revived node must learn
	// about deletions it missed while dead, or a stale live copy
	// lingering on some other replica could resurrect the key on it —
	// exactly what versioned tombstones exist to prevent, but only if
	// the tombstone itself gets propagated the same way a live value
	// would.
	for _, key := range srv.store.AllKeys() {
		replicas := newRing.Lookup(key, rf)
		val, expiryAt, version, tombstone, ok := srv.store.GetEntry(key)
		if !ok {
			continue // expired or evicted between AllKeys() and now
		}
		srv.pushEntryToReplicas(key, val, expiryAt, version, tombstone, replicas)
	}
}

// pushEntryToReplicas sends one entry (live value or tombstone, with its
// exact version and expiry) to every address in replicas except this
// node itself. Unlike replicateSet/replicateDel (used on the write-
// coordination path, where replicas[0] is always self by construction),
// the caller here may or may not be replicas[0] — or may no longer be in
// replicas at all — so every entry is checked rather than assuming a
// position.
func (srv *Server) pushEntryToReplicas(key string, val []byte, expiryAt int64, version store.Version, tombstone bool, replicas []string) {
	for _, addr := range replicas {
		if addr == srv.selfAddr {
			continue
		}
		if tombstone {
			go srv.sendIDel(addr, key, expiryAt, version)
		} else {
			go srv.sendISet(addr, key, val, expiryAt, version)
		}
	}
}

// Serve binds the listener and accepts connections until ctx is canceled
// or an unrecoverable accept error occurs. It blocks until shutdown
// completes, so callers typically run it in its own goroutine.
func (srv *Server) Serve(ctx context.Context) error {
	ln, err := srv.transport.Listen(srv.addr)
	if err != nil {
		return fmt.Errorf("server: listen on %s: %w", srv.addr, err)
	}

	srv.mu.Lock()
	srv.listener = ln
	srv.mu.Unlock()

	go func() {
		<-ctx.Done()
		ln.Close() // unblocks Accept below with an error
	}()

	var wg sync.WaitGroup
	defer wg.Wait()

	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil // shutting down; not a real error
			}
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				continue
			}
			return fmt.Errorf("server: accept: %w", err)
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			srv.handleConn(ctx, conn)
		}()
	}
}

// Addr returns the listener's bound address. Only valid after Serve has
// started (e.g. call it from a goroutine after Serve, or use a fixed port).
func (srv *Server) Addr() net.Addr {
	srv.mu.Lock()
	defer srv.mu.Unlock()
	if srv.listener == nil {
		return nil
	}
	return srv.listener.Addr()
}

func (srv *Server) handleConn(ctx context.Context, conn transport.Conn) {
	defer conn.Close()

	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)

	for {
		if ctx.Err() != nil {
			return
		}

		cmd, err := protocol.ReadCommand(r)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				log.Printf("server: read from %s: %v", conn.RemoteAddr(), err)
			}
			return
		}

		if err := srv.dispatch(ctx, w, cmd); err != nil {
			log.Printf("server: dispatch %s from %s: %v", cmd.Name(), conn.RemoteAddr(), err)
			return
		}
		if err := w.Flush(); err != nil {
			return
		}
	}
}

// dispatch executes one command against the store and writes its reply.
//
// Internal replica-facing commands (ISET/IDEL/IGET/ITTL — the "I" prefix
// marks them, per PLAN.md §4.5's ISET/IGET naming) always apply against
// THIS node's local store, bypassing ring routing entirely: they are how
// a coordinator talks to a specific, already-chosen replica, and how the
// read-fallback path asks a specific secondary to answer from its own
// copy without that secondary re-forwarding to a (possibly dead) primary.
//
// Client-facing key commands (SET/GET/DEL/TTL) are routed by the ring:
// if this node is the key's primary, it coordinates (see
// setAndReplicate/delAndReplicate); otherwise it forwards to the primary,
// with reads additionally retrying a secondary replica on failure (see
// routeToOwner).
func (srv *Server) dispatch(ctx context.Context, w *bufio.Writer, cmd *protocol.Command) error {
	name := cmd.Name()

	switch name {
	case "ISET":
		return srv.handleISet(w, cmd.Args)
	case "IDEL":
		return srv.handleIDel(w, cmd.Args)
	case "IGET":
		return srv.handleGet(w, cmd.Args)
	case "ITTL":
		return srv.handleTTL(w, cmd.Args)
	case "IGETV":
		return srv.handleIGetV(w, cmd.Args)
	}

	if key, ok := keyArg(name, cmd.Args); ok {
		if r := srv.ring.Load(); r != nil && srv.selfAddr != "" {
			replicas := r.Lookup(key, srv.replicationFactor())
			if len(replicas) > 0 && replicas[0] != srv.selfAddr {
				return srv.routeToOwner(ctx, w, name, cmd.Args, replicas)
			}
			// This node is the primary for key (or the ring has no
			// entry — treat as local). SET/DEL additionally replicate;
			// TTL/STATS fall through to local handling below. GET only
			// takes the quorum path when the client asked for R>1 —
			// R<=1 (the default) is the cheap, always-available M3/M4
			// single-local-read path, unchanged.
			switch name {
			case "SET":
				return srv.setAndReplicate(w, cmd.Args, replicas)
			case "DEL":
				return srv.delAndReplicate(w, cmd.Args, replicas)
			case "SETNX":
				return srv.setNXAndReplicate(w, cmd.Args, replicas)
			case "CAS":
				return srv.casAndReplicate(w, cmd.Args, replicas)
			case "GET":
				gk, r, gerr := parseGet(cmd.Args)
				if gerr != nil {
					return protocol.WriteError(w, gerr.Error())
				}
				if r > 1 {
					return srv.getWithQuorum(ctx, w, gk, r, replicas)
				}
			}
		}
	}

	switch name {
	case "SET":
		return srv.handleSet(w, cmd.Args)
	case "GET":
		return srv.handleGet(w, cmd.Args)
	case "DEL":
		return srv.handleDel(w, cmd.Args)
	case "TTL":
		return srv.handleTTL(w, cmd.Args)
	case "SETNX":
		return srv.handleSetNX(w, cmd.Args)
	case "CAS":
		return srv.handleCAS(w, cmd.Args)
	case "STATS":
		return srv.handleStats(w)
	case "":
		return protocol.WriteError(w, "empty command")
	default:
		return protocol.WriteError(w, fmt.Sprintf("unknown command %q", cmd.Name()))
	}
}

// keyArg extracts the key argument for commands that carry one — every
// command routable by the ring. Args[0] is the command name, Args[1] is
// always the key for these four.
func keyArg(name string, args [][]byte) (string, bool) {
	switch name {
	case "SET", "GET", "DEL", "TTL", "SETNX", "CAS":
		if len(args) >= 2 {
			return string(args[1]), true
		}
	}
	return "", false
}

func isReadCommand(name string) bool {
	return name == "GET" || name == "TTL"
}

// routeToOwner forwards a client command to replicas[0] (the primary).
// For SET/DEL, that's the whole story in M3: if the primary can't be
// reached, the write fails — automatic write rerouting needs gossip-based
// failure detection and isn't built until M4/M5.
//
// For GET/TTL, a primary that can't be reached is NOT the end of the
// story: this is the M3 headline property. The remaining replicas are
// tried in order, using the "I"-prefixed internal command (IGET/ITTL) so
// the secondary answers from its own local copy instead of itself trying
// to forward to the (dead) primary — which would either loop or simply
// fail the same way.
func (srv *Server) routeToOwner(ctx context.Context, w *bufio.Writer, name string, args [][]byte, replicas []string) error {
	reply, err := srv.tryForward(ctx, replicas[0], name, args)
	if err == nil {
		return writeReply(w, reply)
	}
	if !isReadCommand(name) || len(replicas) < 2 {
		return protocol.WriteError(w, fmt.Sprintf("forward to %s: %v", replicas[0], err))
	}

	internalName := "I" + name
	lastErr := err
	for _, addr := range replicas[1:] {
		if addr == srv.selfAddr {
			// We ARE a secondary replica for this key; answer directly
			// instead of dialing ourselves over the network.
			switch name {
			case "GET":
				return srv.handleGet(w, args)
			case "TTL":
				return srv.handleTTL(w, args)
			}
		}
		reply, ferr := srv.tryForward(ctx, addr, internalName, args)
		if ferr == nil {
			return writeReply(w, reply)
		}
		lastErr = ferr
	}
	return protocol.WriteError(w, fmt.Sprintf("all %d replicas unreachable for read: %v", len(replicas), lastErr))
}

// tryForward opens a connection to addr, sends a command named cmdName
// with args[1:] as its arguments (args[0], the original command name, is
// replaced by cmdName — this is what lets a GET forward as itself to the
// primary but as IGET to a secondary), and returns the parsed reply.
//
// The returned error is only ever a transport-level failure (dial/write/
// read); an application-level error reply from the peer (e.g. "unknown
// command") is returned as a normal, non-nil *protocol.Reply with a nil
// error, exactly like a successful call — callers that need to
// distinguish "peer unreachable" (retry-worthy) from "peer answered with
// an error" (not retry-worthy) rely on that split.
func (srv *Server) tryForward(ctx context.Context, addr string, cmdName string, args [][]byte) (*protocol.Reply, error) {
	conn, err := srv.transport.Dial(ctx, addr)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	fw := bufio.NewWriter(conn)
	fr := bufio.NewReader(conn)

	fullArgs := append([][]byte{[]byte(cmdName)}, args[1:]...)
	if err := protocol.WriteCommand(fw, fullArgs...); err != nil {
		return nil, err
	}
	if err := fw.Flush(); err != nil {
		return nil, err
	}
	return protocol.ReadReply(fr)
}

// writeReply re-encodes an already-parsed Reply (typically received while
// forwarding) onto w, preserving its exact type.
func writeReply(w *bufio.Writer, reply *protocol.Reply) error {
	switch reply.Type {
	case protocol.ReplySimpleString:
		return protocol.WriteSimpleString(w, reply.Str)
	case protocol.ReplyError:
		// reply.Str already carries whatever prefix the origin node's
		// WriteError added; re-wrapping it in another WriteError call
		// would double that prefix, so write it back verbatim.
		return protocol.WriteRawError(w, reply.Str)
	case protocol.ReplyInt:
		return protocol.WriteInt(w, reply.Int)
	case protocol.ReplyBulkString:
		if reply.IsNil {
			return protocol.WriteBulkString(w, nil)
		}
		return protocol.WriteBulkString(w, reply.Bulk)
	default:
		return fmt.Errorf("server: unknown reply type %q while forwarding", reply.Type)
	}
}

// parseSet extracts (key, val, absolute expiry, write-quorum W) from a
// SET command's args, converting a client's relative "EX seconds" into a
// fixed instant right here — see Store.SetAt's doc comment for why
// fixing it once, at the coordinator, matters once that same instant is
// propagated to replicas. W defaults to 0, meaning "use the fire-and-
// forget async path" (PLAN.md's M3 default); W>1 requests a synchronous
// wait for that many total acks (including the local apply) before
// replying, per PLAN.md §4.6's tunable consistency.
func parseSet(args [][]byte) (key string, val []byte, expiryAt int64, w int, err error) {
	if len(args) < 3 {
		return "", nil, 0, 0, errors.New("SET requires key and value")
	}
	key, val = string(args[1]), args[2]

	for i := 3; i < len(args); i++ {
		switch string(args[i]) {
		case "EX":
			if i+1 >= len(args) {
				return "", nil, 0, 0, errors.New("EX requires a value")
			}
			secs, convErr := strconv.Atoi(string(args[i+1]))
			if convErr != nil {
				return "", nil, 0, 0, errors.New("invalid EX seconds")
			}
			expiryAt = time.Now().Add(time.Duration(secs) * time.Second).UnixNano()
			i++
		case "W":
			if i+1 >= len(args) {
				return "", nil, 0, 0, errors.New("W requires a value")
			}
			n, convErr := strconv.Atoi(string(args[i+1]))
			if convErr != nil {
				return "", nil, 0, 0, errors.New("invalid W value")
			}
			w = n
			i++
		}
	}
	return key, val, expiryAt, w, nil
}

// parseGet extracts (key, read-quorum R) from a GET command's args. R
// defaults to 0, meaning "just read locally" (the M3/M4 default, cheap
// and always available even with no other replicas reachable); R>1
// requests a quorum read across R replicas with read repair.
func parseGet(args [][]byte) (key string, r int, err error) {
	if len(args) < 2 {
		return "", 0, errors.New("GET requires exactly one key")
	}
	key = string(args[1])
	for i := 2; i < len(args); i++ {
		if string(args[i]) == "R" && i+1 < len(args) {
			n, convErr := strconv.Atoi(string(args[i+1]))
			if convErr != nil {
				return "", 0, errors.New("invalid R value")
			}
			r = n
			i++
		}
	}
	return key, r, nil
}

// setAndReplicate applies a client SET locally (this node is the key's
// primary). With W<=1 (the default), it propagates to the remaining
// replicas fire-and-forget and replies immediately — PLAN.md's M3
// "async replication on write". With W>1, it waits (bounded by
// replicaTimeout) for enough additional replica acks to reach W total
// acks including the local apply, replying with an error if quorum
// isn't met in time — PLAN.md §4.6's tunable write consistency.
func (srv *Server) setAndReplicate(w *bufio.Writer, args [][]byte, replicas []string) error {
	key, val, expiryAt, wantW, err := parseSet(args)
	if err != nil {
		return protocol.WriteError(w, err.Error())
	}
	version := srv.store.SetAt(key, val, expiryAt)

	targets := replicas[1:]
	if wantW <= 1 || len(targets) == 0 {
		srv.replicateSet(key, val, expiryAt, version, replicas)
		return protocol.WriteSimpleString(w, "OK")
	}
	if wantW > len(replicas) {
		wantW = len(replicas)
	}

	needed := wantW - 1 // additional acks beyond the local apply, which already counts as 1
	ackCh := make(chan bool, len(targets))
	for _, addr := range targets {
		addr := addr
		go func() { ackCh <- srv.sendISet(addr, key, val, expiryAt, version) }()
	}

	acked := 0
	deadline := time.After(replicaTimeout)
waitForAcks:
	for acked < needed {
		select {
		case ok := <-ackCh:
			if ok {
				acked++
			}
		case <-deadline:
			break waitForAcks
		}
	}

	if acked < needed {
		return protocol.WriteError(w, fmt.Sprintf("write quorum not met: got %d/%d replica acks (W=%d)", acked+1, wantW, wantW))
	}
	return protocol.WriteSimpleString(w, "OK")
}

// reading is one replica's answer for a key during a quorum read:
// exists=false means that replica cleanly reported "I don't have this
// key" (a real, transport-successful answer, not a failure) — the
// distinction matters because a non-existent key must still lose to a
// replica that DOES have a live or tombstoned entry when picking the
// winner.
type reading struct {
	addr      string
	val       []byte
	expiryAt  int64
	version   store.Version
	tombstone bool
	exists    bool
}

// getWithQuorum coordinates an R-replica read: this node's own local
// entry always counts as one response; it queries the other replicas via
// IGETV (an internal, version-carrying GET) in parallel, waits for
// enough of them to reach R total responses (bounded by replicaTimeout),
// picks the highest-versioned entry among everyone who actually has one,
// and — this is read repair — pushes that winning entry to any replica
// that responded with something older or with nothing at all. It only
// runs when a client explicitly asks for R>1; PLAN.md §11 Q4 walks
// through why R+W>N guarantees a read always overlaps the latest
// acknowledged write.
func (srv *Server) getWithQuorum(ctx context.Context, w *bufio.Writer, key string, wantR int, replicas []string) error {
	if wantR > len(replicas) {
		wantR = len(replicas)
	}

	val, expiryAt, version, tombstone, ok := srv.store.GetEntry(key)
	readings := []reading{{addr: srv.selfAddr, val: val, expiryAt: expiryAt, version: version, tombstone: tombstone, exists: ok}}

	targets := replicas[1:]
	if wantR > 1 && len(targets) > 0 {
		type result struct {
			r         reading
			responded bool
		}
		resCh := make(chan result, len(targets))
		rctx, cancel := context.WithTimeout(ctx, replicaTimeout)
		defer cancel()

		for _, addr := range targets {
			addr := addr
			go func() {
				rd, err := srv.fetchEntry(rctx, addr, key)
				if err != nil {
					resCh <- result{responded: false}
					return
				}
				resCh <- result{r: rd, responded: true}
			}()
		}

		needed := wantR - 1
		got := 0
		deadline := time.After(replicaTimeout)
	waitForResponses:
		for got < needed {
			select {
			case res := <-resCh:
				if res.responded {
					readings = append(readings, res.r)
					got++
				}
			case <-deadline:
				break waitForResponses
			}
		}
		if got < needed {
			return protocol.WriteError(w, fmt.Sprintf("read quorum not met: got %d/%d replica responses (R=%d)", got+1, wantR, wantR))
		}
	}

	var winner *reading
	for i := range readings {
		if !readings[i].exists {
			continue
		}
		if winner == nil || winner.version.Less(readings[i].version) {
			winner = &readings[i]
		}
	}

	if winner != nil {
		for _, r := range readings {
			if r.addr == winner.addr {
				continue
			}
			if !r.exists || r.version.Less(winner.version) {
				go srv.repair(r.addr, key, *winner)
			}
		}
	}

	if winner == nil || winner.tombstone {
		return protocol.WriteBulkString(w, nil)
	}
	return protocol.WriteBulkString(w, winner.val)
}

// repair pushes the winning entry from a quorum read to a replica whose
// answer was stale or missing — the read-repair half of PLAN.md §4.6:
// "any responder disagrees -> fire background read repair."
func (srv *Server) repair(addr, key string, winner reading) {
	if winner.tombstone {
		srv.sendIDel(addr, key, winner.expiryAt, winner.version)
	} else {
		srv.sendISet(addr, key, winner.val, winner.expiryAt, winner.version)
	}
}

// fetchEntry asks addr for key's full versioned entry via the internal
// IGETV command, used only for quorum reads and read repair.
func (srv *Server) fetchEntry(ctx context.Context, addr, key string) (reading, error) {
	reply, err := srv.tryForward(ctx, addr, "IGETV", [][]byte{[]byte("IGETV"), []byte(key)})
	if err != nil {
		return reading{}, err
	}
	if reply.Type == protocol.ReplyError {
		return reading{}, errors.New(reply.Str)
	}
	if reply.IsNil {
		return reading{addr: addr, exists: false}, nil
	}
	val, expiryAt, version, tombstone, err := decodeEntry(reply.Bulk)
	if err != nil {
		return reading{}, err
	}
	return reading{addr: addr, val: val, expiryAt: expiryAt, version: version, tombstone: tombstone, exists: true}, nil
}

// entryHeaderLen is the fixed-width binary header encodeEntry/decodeEntry
// use to pack a full versioned entry into one bulk-string reply: 1 byte
// tombstone flag + 20-digit expiry + 20-digit version-Ms + 5-digit
// version-Node, followed directly by the raw (possibly binary) value.
// Fixed-width, not a text delimiter, because the value itself is
// arbitrary bytes and could legitimately contain any delimiter character.
const entryHeaderLen = 1 + 20 + 20 + 5

func encodeEntry(val []byte, expiryAt int64, version store.Version, tombstone bool) []byte {
	tomb := byte('0')
	if tombstone {
		tomb = '1'
	}
	buf := make([]byte, 0, entryHeaderLen+len(val))
	buf = append(buf, tomb)
	buf = append(buf, []byte(fmt.Sprintf("%020d", expiryAt))...)
	buf = append(buf, []byte(fmt.Sprintf("%020d", version.Ms))...)
	buf = append(buf, []byte(fmt.Sprintf("%05d", version.Node))...)
	buf = append(buf, val...)
	return buf
}

func decodeEntry(buf []byte) (val []byte, expiryAt int64, version store.Version, tombstone bool, err error) {
	if len(buf) < entryHeaderLen {
		return nil, 0, store.Version{}, false, fmt.Errorf("malformed entry payload: too short")
	}
	tombstone = buf[0] == '1'
	expiryAt, err = strconv.ParseInt(string(buf[1:21]), 10, 64)
	if err != nil {
		return nil, 0, store.Version{}, false, fmt.Errorf("malformed entry expiry: %w", err)
	}
	ms, err := strconv.ParseInt(string(buf[21:41]), 10, 64)
	if err != nil {
		return nil, 0, store.Version{}, false, fmt.Errorf("malformed entry version: %w", err)
	}
	node, err := strconv.Atoi(string(buf[41:46]))
	if err != nil {
		return nil, 0, store.Version{}, false, fmt.Errorf("malformed entry node: %w", err)
	}
	if len(buf) > entryHeaderLen {
		val = buf[entryHeaderLen:]
	}
	return val, expiryAt, store.Version{Ms: ms, Node: uint16(node)}, tombstone, nil
}

// handleIGetV implements: IGETV key
// Internal-only: returns key's full versioned entry (or a nil bulk
// string if entirely absent), for quorum reads and read repair — unlike
// IGET/GET, this exposes tombstones and version metadata rather than
// treating a tombstone as a plain miss.
func (srv *Server) handleIGetV(w *bufio.Writer, args [][]byte) error {
	if len(args) != 2 {
		return protocol.WriteError(w, "IGETV requires exactly one key")
	}
	val, expiryAt, version, tombstone, ok := srv.store.GetEntry(string(args[1]))
	if !ok {
		return protocol.WriteBulkString(w, nil)
	}
	return protocol.WriteBulkString(w, encodeEntry(val, expiryAt, version, tombstone))
}

func (srv *Server) delAndReplicate(w *bufio.Writer, args [][]byte, replicas []string) error {
	if len(args) != 2 {
		return protocol.WriteError(w, "DEL requires exactly one key")
	}
	key := string(args[1])
	version, expiryAt := srv.store.Delete(key)
	srv.replicateDel(key, expiryAt, version, replicas)
	return protocol.WriteSimpleString(w, "OK")
}

// parseSetNX extracts (key, val, absolute expiry) from a SETNX command's
// args — the same "EX seconds -> fixed instant" conversion parseSet does.
func parseSetNX(args [][]byte) (key string, val []byte, expiryAt int64, err error) {
	if len(args) < 3 {
		return "", nil, 0, errors.New("SETNX requires key and value")
	}
	key, val = string(args[1]), args[2]
	for i := 3; i < len(args); i++ {
		if string(args[i]) == "EX" && i+1 < len(args) {
			secs, convErr := strconv.Atoi(string(args[i+1]))
			if convErr != nil {
				return "", nil, 0, errors.New("invalid EX seconds")
			}
			expiryAt = time.Now().Add(time.Duration(secs) * time.Second).UnixNano()
			i++
		}
	}
	return key, val, expiryAt, nil
}

// parseCAS extracts (key, expected, new value, absolute expiry) from a
// CAS command's args: CAS key expected new [EX seconds].
func parseCAS(args [][]byte) (key string, expected, newVal []byte, expiryAt int64, err error) {
	if len(args) < 4 {
		return "", nil, nil, 0, errors.New("CAS requires key, expected value, and new value")
	}
	key, expected, newVal = string(args[1]), args[2], args[3]
	for i := 4; i < len(args); i++ {
		if string(args[i]) == "EX" && i+1 < len(args) {
			secs, convErr := strconv.Atoi(string(args[i+1]))
			if convErr != nil {
				return "", nil, nil, 0, errors.New("invalid EX seconds")
			}
			expiryAt = time.Now().Add(time.Duration(secs) * time.Second).UnixNano()
			i++
		}
	}
	return key, expected, newVal, expiryAt, nil
}

// setNXAndReplicate applies a client SETNX locally (this node is the
// key's primary) and, if it applied, fire-and-forget replicates the
// resulting value to the remaining replicas exactly like a normal SET —
// once SETNX succeeds, replicas just need the resulting value; they
// don't need to know it arrived via the NX path.
func (srv *Server) setNXAndReplicate(w *bufio.Writer, args [][]byte, replicas []string) error {
	key, val, expiryAt, err := parseSetNX(args)
	if err != nil {
		return protocol.WriteError(w, err.Error())
	}
	applied, version := srv.store.SetNX(key, val, expiryAt)
	if !applied {
		return protocol.WriteInt(w, 0)
	}
	srv.replicateSet(key, val, expiryAt, version, replicas)
	return protocol.WriteInt(w, 1)
}

// casAndReplicate is setNXAndReplicate's counterpart for CAS: applies
// locally, and only replicates (and reports success) if the compare
// actually matched.
func (srv *Server) casAndReplicate(w *bufio.Writer, args [][]byte, replicas []string) error {
	key, expected, newVal, expiryAt, err := parseCAS(args)
	if err != nil {
		return protocol.WriteError(w, err.Error())
	}
	applied, _, _, version := srv.store.CompareAndSwap(key, expected, newVal, expiryAt)
	if !applied {
		return protocol.WriteInt(w, 0)
	}
	srv.replicateSet(key, newVal, expiryAt, version, replicas)
	return protocol.WriteInt(w, 1)
}

// replicateSet and replicateDel push a write to every OTHER node in
// replicas (replicas[0] is this node itself, the primary, which already
// applied the write locally), carrying the EXACT version the local
// apply used — so the receiving replica's ApplyIfNewer compares against
// a real version, not one it would have to invent. Each target gets its
// own goroutine and a bounded timeout; a failed replica is simply
// logged — the fallback in that case is hinted handoff queuing the
// write for later redelivery (below) plus this node's own next
// Rebalance pass, which will re-push the same version (a no-op if it
// already landed, thanks to idempotent apply).
func (srv *Server) replicateSet(key string, val []byte, expiryAt int64, version store.Version, replicas []string) {
	for _, addr := range replicas[1:] {
		go srv.sendISet(addr, key, val, expiryAt, version)
	}
}

func (srv *Server) replicateDel(key string, expiryAt int64, version store.Version, replicas []string) {
	for _, addr := range replicas[1:] {
		go srv.sendIDel(addr, key, expiryAt, version)
	}
}

// sendISet and sendIDel deliver one versioned write/tombstone to addr and
// report whether it succeeded, queueing a hint on failure either way.
// The returned bool is what lets a quorum write (setAndReplicate with
// W>1) count real acks: fire-and-forget call sites simply discard it.
func (srv *Server) sendISet(addr, key string, val []byte, expiryAt int64, version store.Version) bool {
	ok := srv.sendInternal(addr, "ISET",
		[]byte(key), val,
		[]byte(strconv.FormatInt(expiryAt, 10)),
		[]byte(strconv.FormatInt(version.Ms, 10)),
		[]byte(strconv.Itoa(int(version.Node))),
	)
	if !ok {
		srv.queueHint(addr, hint{key: key, val: val, expiryAt: expiryAt, version: version, tombstone: false})
	}
	return ok
}

func (srv *Server) sendIDel(addr, key string, expiryAt int64, version store.Version) bool {
	ok := srv.sendInternal(addr, "IDEL",
		[]byte(key),
		[]byte(strconv.FormatInt(expiryAt, 10)),
		[]byte(strconv.FormatInt(version.Ms, 10)),
		[]byte(strconv.Itoa(int(version.Node))),
	)
	if !ok {
		srv.queueHint(addr, hint{key: key, expiryAt: expiryAt, version: version, tombstone: true})
	}
	return ok
}

// queueHint buffers a failed delivery for addr, dropping the oldest
// queued hint for that target if it's already at capacity.
func (srv *Server) queueHint(addr string, h hint) {
	srv.hintsMu.Lock()
	defer srv.hintsMu.Unlock()

	if srv.hints == nil {
		srv.hints = make(map[string][]hint)
	}
	q := srv.hints[addr]
	if len(q) >= maxHintsPerTarget {
		q = q[1:]
		srv.hintDrops.Add(1)
	}
	srv.hints[addr] = append(q, h)
}

// DrainHints attempts redelivery of every hint queued for addr — call
// this when addr is observed alive again (main.go's gossip OnChange
// hook calls it alongside Rebalance on every ring change). Hints and
// rebalancing are complementary: a hint replays exactly what THIS node
// tried and failed to send; Rebalance is the broader "resync everything
// I currently hold" pass that also covers keys this node never directly
// wrote but should still push. A hint that fails to redeliver is
// requeued (up to the cap) rather than dropped, so persistent
// unreachability degrades gracefully instead of losing it outright.
func (srv *Server) DrainHints(addr string) {
	srv.hintsMu.Lock()
	pending := srv.hints[addr]
	delete(srv.hints, addr)
	srv.hintsMu.Unlock()

	if len(pending) == 0 {
		return
	}
	log.Printf("server: draining %d queued hint(s) for %s", len(pending), addr)
	for _, h := range pending {
		if h.tombstone {
			srv.sendIDel(addr, h.key, h.expiryAt, h.version)
		} else {
			srv.sendISet(addr, h.key, h.val, h.expiryAt, h.version)
		}
	}
}

// HintsQueued reports how many hints are currently buffered across all
// targets — for tests and future /status introspection (M7).
func (srv *Server) HintsQueued() int {
	srv.hintsMu.Lock()
	defer srv.hintsMu.Unlock()
	n := 0
	for _, q := range srv.hints {
		n += len(q)
	}
	return n
}

// sendInternal delivers one internal command and reports whether it
// succeeded. Failure is expected and routine (the target is down — the
// whole reason replication is fire-and-forget rather than blocking the
// client) so it's logged, not treated as an error the caller must
// propagate; callers that want to remember a failed delivery for later
// (hinted handoff) act on the returned bool themselves.
func (srv *Server) sendInternal(addr, cmdName string, keyAndArgs ...[]byte) bool {
	ctx, cancel := context.WithTimeout(context.Background(), replicaTimeout)
	defer cancel()

	args := append([][]byte{[]byte(cmdName)}, keyAndArgs...)
	if _, err := srv.tryForward(ctx, addr, cmdName, args); err != nil {
		log.Printf("server: replicate %s to %s: %v", cmdName, addr, err)
		return false
	}
	return true
}

// handleSet implements: SET key val [EX seconds] [W n]
// Used when this node has no ring installed (standalone) — there's only
// ever one copy, so W is accepted but meaningless here.
func (srv *Server) handleSet(w *bufio.Writer, args [][]byte) error {
	key, val, expiryAt, _, err := parseSet(args)
	if err != nil {
		return protocol.WriteError(w, err.Error())
	}
	srv.store.SetAt(key, val, expiryAt)
	return protocol.WriteSimpleString(w, "OK")
}

// handleGet implements: GET key [R n] (and, identically, IGET key — the
// internal variant used by read-fallback and by a secondary answering
// for itself; a GET is a GET regardless of why this node is answering
// it). This is the cheap single-local-read path; an R>1 quorum read is
// intercepted earlier in dispatch and handled by getWithQuorum instead —
// R is parsed here only so its presence doesn't fail argument-count
// validation on the R<=1 (default) path.
func (srv *Server) handleGet(w *bufio.Writer, args [][]byte) error {
	key, _, err := parseGet(args)
	if err != nil {
		return protocol.WriteError(w, err.Error())
	}
	val, ok := srv.store.Get(key)
	if !ok {
		return protocol.WriteBulkString(w, nil)
	}
	return protocol.WriteBulkString(w, val)
}

// handleDel implements: DEL key
func (srv *Server) handleDel(w *bufio.Writer, args [][]byte) error {
	if len(args) != 2 {
		return protocol.WriteError(w, "DEL requires exactly one key")
	}
	srv.store.Delete(string(args[1]))
	return protocol.WriteSimpleString(w, "OK")
}

// handleSetNX implements: SETNX key val [EX seconds] -> :1 if set, :0 if
// key already existed. Standalone-mode path (no ring) or no-replication
// fallback; the coordinated/replicated path is setNXAndReplicate.
func (srv *Server) handleSetNX(w *bufio.Writer, args [][]byte) error {
	key, val, expiryAt, err := parseSetNX(args)
	if err != nil {
		return protocol.WriteError(w, err.Error())
	}
	applied, _ := srv.store.SetNX(key, val, expiryAt)
	if applied {
		return protocol.WriteInt(w, 1)
	}
	return protocol.WriteInt(w, 0)
}

// handleCAS implements: CAS key expected new [EX seconds] -> :1 if
// swapped, :0 if the current value didn't match expected. This is the
// primitive PLAN.md's rate-limiter demo needs: two requests reading the
// same token-bucket value and racing to write back would silently lose
// an update under plain GET-then-SET; a CAS retry loop can't.
func (srv *Server) handleCAS(w *bufio.Writer, args [][]byte) error {
	key, expected, newVal, expiryAt, err := parseCAS(args)
	if err != nil {
		return protocol.WriteError(w, err.Error())
	}
	applied, _, _, _ := srv.store.CompareAndSwap(key, expected, newVal, expiryAt)
	if applied {
		return protocol.WriteInt(w, 1)
	}
	return protocol.WriteInt(w, 0)
}

// handleTTL implements: TTL key (and ITTL key, symmetrically with GET/IGET)
func (srv *Server) handleTTL(w *bufio.Writer, args [][]byte) error {
	if len(args) != 2 {
		return protocol.WriteError(w, "TTL requires exactly one key")
	}
	ttl, ok := srv.store.TTL(string(args[1]))
	if !ok {
		return protocol.WriteInt(w, -2) // Redis convention: -2 = key does not exist
	}
	if ttl < 0 {
		return protocol.WriteInt(w, -1) // Redis convention: -1 = no expiry
	}
	return protocol.WriteInt(w, int64(ttl/time.Second))
}

// handleISet implements: ISET key val absExpiryUnixNano versionMs versionNode
// Internal-only: a coordinator (or a rebalance/hint replay) delivering a
// versioned write to this node as one of a key's replicas. Applies via
// ApplyIfNewer — "apply if newer" — no ring check, no forwarding: see
// dispatch's doc comment for why internal commands always target the
// local store directly.
func (srv *Server) handleISet(w *bufio.Writer, args [][]byte) error {
	if len(args) != 6 {
		return protocol.WriteError(w, "ISET requires key, value, absolute expiry, and version")
	}
	key, val := string(args[1]), args[2]
	version, expiryAt, err := parseVersionedArgs(args[3], args[4], args[5])
	if err != nil {
		return protocol.WriteError(w, err.Error())
	}
	srv.store.ApplyIfNewer(key, val, expiryAt, version, false)
	return protocol.WriteSimpleString(w, "OK")
}

// handleIDel implements: IDEL key absExpiryUnixNano versionMs versionNode
// (internal-only counterpart to ISET — a versioned tombstone, not a hard
// delete, applied the same "if newer" way).
func (srv *Server) handleIDel(w *bufio.Writer, args [][]byte) error {
	if len(args) != 5 {
		return protocol.WriteError(w, "IDEL requires key, absolute expiry, and version")
	}
	key := string(args[1])
	version, expiryAt, err := parseVersionedArgs(args[2], args[3], args[4])
	if err != nil {
		return protocol.WriteError(w, err.Error())
	}
	srv.store.ApplyIfNewer(key, nil, expiryAt, version, true)
	return protocol.WriteSimpleString(w, "OK")
}

// parseVersionedArgs decodes the (expiryAt, versionMs, versionNode) triple
// shared by ISET and IDEL's wire formats.
func parseVersionedArgs(expiryAtArg, versionMsArg, versionNodeArg []byte) (version store.Version, expiryAt int64, err error) {
	expiryAt, err = strconv.ParseInt(string(expiryAtArg), 10, 64)
	if err != nil {
		return store.Version{}, 0, fmt.Errorf("invalid absolute expiry")
	}
	ms, err := strconv.ParseInt(string(versionMsArg), 10, 64)
	if err != nil {
		return store.Version{}, 0, fmt.Errorf("invalid version timestamp")
	}
	node, err := strconv.Atoi(string(versionNodeArg))
	if err != nil {
		return store.Version{}, 0, fmt.Errorf("invalid version node")
	}
	return store.Version{Ms: ms, Node: uint16(node)}, expiryAt, nil
}

// handleStats implements: STATS
// Reply is a bulk string of "key=value" pairs separated by spaces, kept
// simple on purpose — a real structured stats reply (or the HTTP
// /status endpoint the dashboard polls) is added in M7.
func (srv *Server) handleStats(w *bufio.Writer) error {
	st := srv.store.Stats()
	s := fmt.Sprintf("keys=%d hits=%d misses=%d evictions=%d expirations=%d bytes=%d",
		st.Keys, st.Hits, st.Misses, st.Evictions, st.Expirations, st.Bytes)
	return protocol.WriteBulkString(w, []byte(s))
}
