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

	mu       sync.Mutex
	listener transport.Listener
	conns    map[net.Conn]struct{} // tracked only for graceful Shutdown
}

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

	for _, key := range srv.store.Keys() {
		replicas := newRing.Lookup(key, rf)
		val, expiryAt, ok := srv.store.GetWithExpiry(key)
		if !ok {
			continue // expired or evicted between Keys() and now
		}
		srv.pushToReplicas(key, val, expiryAt, replicas)
	}
}

// pushToReplicas sends key/val (with its exact absolute expiry) to every
// address in replicas except this node itself. Unlike replicateSet (used
// on the write-coordination path, where replicas[0] is always self by
// construction), the caller here may or may not be replicas[0] — or may
// no longer be in replicas at all — so every entry is checked rather
// than assuming a position.
func (srv *Server) pushToReplicas(key string, val []byte, expiryAt int64, replicas []string) {
	for _, addr := range replicas {
		if addr == srv.selfAddr {
			continue
		}
		go srv.sendInternal(addr, "ISET", []byte(key), val, []byte(strconv.FormatInt(expiryAt, 10)))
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
	}

	if key, ok := keyArg(name, cmd.Args); ok {
		if r := srv.ring.Load(); r != nil && srv.selfAddr != "" {
			replicas := r.Lookup(key, srv.replicationFactor())
			if len(replicas) > 0 && replicas[0] != srv.selfAddr {
				return srv.routeToOwner(ctx, w, name, cmd.Args, replicas)
			}
			// This node is the primary for key (or the ring has no
			// entry — treat as local). SET/DEL additionally replicate;
			// GET/TTL/STATS fall through to local handling below.
			switch name {
			case "SET":
				return srv.setAndReplicate(w, cmd.Args, replicas)
			case "DEL":
				return srv.delAndReplicate(w, cmd.Args, replicas)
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
	case "SET", "GET", "DEL", "TTL":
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

// parseSet extracts (key, val, absolute expiry) from a SET command's args,
// converting a client's relative "EX seconds" into a fixed instant right
// here — see Store.SetAt's doc comment for why fixing it once, at the
// coordinator, matters once that same instant is propagated to replicas.
func parseSet(args [][]byte) (key string, val []byte, expiryAt int64, err error) {
	if len(args) < 3 {
		return "", nil, 0, errors.New("SET requires key and value")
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

// setAndReplicate applies a client SET locally (this node is the key's
// primary) and asynchronously propagates it to the remaining replicas.
// Replication is fire-and-forget: the client gets +OK as soon as the
// LOCAL write lands, matching PLAN.md §3's "async replication on write"
// for M3 (a synchronous quorum wait arrives in M6, once there's a reason
// to want one).
func (srv *Server) setAndReplicate(w *bufio.Writer, args [][]byte, replicas []string) error {
	key, val, expiryAt, err := parseSet(args)
	if err != nil {
		return protocol.WriteError(w, err.Error())
	}
	srv.store.SetAt(key, val, expiryAt)
	srv.replicateSet(key, val, expiryAt, replicas)
	return protocol.WriteSimpleString(w, "OK")
}

func (srv *Server) delAndReplicate(w *bufio.Writer, args [][]byte, replicas []string) error {
	if len(args) != 2 {
		return protocol.WriteError(w, "DEL requires exactly one key")
	}
	key := string(args[1])
	srv.store.Delete(key)
	srv.replicateDel(key, replicas)
	return protocol.WriteSimpleString(w, "OK")
}

// replicateSet and replicateDel push a write to every OTHER node in
// replicas (replicas[0] is this node itself, the primary, which already
// applied the write locally). Each target gets its own goroutine and a
// bounded timeout; a failed replica is simply logged; a real coordinator
// would additionally queue a hint for it to catch up on later — hinted
// handoff is PLAN.md's M6 scope, once read repair exists to make the
// eventually-consistent story fully honest.
func (srv *Server) replicateSet(key string, val []byte, expiryAt int64, replicas []string) {
	for _, addr := range replicas[1:] {
		go srv.sendInternal(addr, "ISET", []byte(key), val, []byte(strconv.FormatInt(expiryAt, 10)))
	}
}

func (srv *Server) replicateDel(key string, replicas []string) {
	for _, addr := range replicas[1:] {
		go srv.sendInternal(addr, "IDEL", []byte(key))
	}
}

func (srv *Server) sendInternal(addr, cmdName string, keyAndArgs ...[]byte) {
	ctx, cancel := context.WithTimeout(context.Background(), replicaTimeout)
	defer cancel()

	args := append([][]byte{[]byte(cmdName)}, keyAndArgs...)
	if _, err := srv.tryForward(ctx, addr, cmdName, args); err != nil {
		log.Printf("server: replicate %s to %s: %v", cmdName, addr, err)
	}
}

// handleSet implements: SET key val [EX seconds]
// Used when this node has no ring installed (standalone) or is otherwise
// handling the key with no replication in play.
func (srv *Server) handleSet(w *bufio.Writer, args [][]byte) error {
	key, val, expiryAt, err := parseSet(args)
	if err != nil {
		return protocol.WriteError(w, err.Error())
	}
	srv.store.SetAt(key, val, expiryAt)
	return protocol.WriteSimpleString(w, "OK")
}

// handleGet implements: GET key (and, identically, IGET key — the
// internal variant used by read-fallback and by a secondary answering
// for itself; a GET is a GET regardless of why this node is answering it).
func (srv *Server) handleGet(w *bufio.Writer, args [][]byte) error {
	if len(args) != 2 {
		return protocol.WriteError(w, "GET requires exactly one key")
	}
	val, ok := srv.store.Get(string(args[1]))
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

// handleISet implements: ISET key val absExpiryUnixNano
// Internal-only: a coordinator replicating a SET to this node as one of a
// key's replicas. Always applies to the LOCAL store, no ring check — see
// dispatch's doc comment for why.
func (srv *Server) handleISet(w *bufio.Writer, args [][]byte) error {
	if len(args) != 4 {
		return protocol.WriteError(w, "ISET requires key, value, and absolute expiry")
	}
	key, val := string(args[1]), args[2]
	expiryAt, err := strconv.ParseInt(string(args[3]), 10, 64)
	if err != nil {
		return protocol.WriteError(w, "invalid absolute expiry")
	}
	srv.store.SetAt(key, val, expiryAt)
	return protocol.WriteSimpleString(w, "OK")
}

// handleIDel implements: IDEL key (internal-only counterpart to ISET)
func (srv *Server) handleIDel(w *bufio.Writer, args [][]byte) error {
	if len(args) != 2 {
		return protocol.WriteError(w, "IDEL requires exactly one key")
	}
	srv.store.Delete(string(args[1]))
	return protocol.WriteSimpleString(w, "OK")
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
