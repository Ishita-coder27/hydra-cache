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
	"time"

	"github.com/Ishita-coder27/hydracache/internal/protocol"
	"github.com/Ishita-coder27/hydracache/internal/store"
	"github.com/Ishita-coder27/hydracache/internal/transport"
)

// Server accepts connections via a transport.Transport and serves the
// single-node cache protocol over them.
type Server struct {
	store     *store.Store
	transport transport.Transport
	addr      string

	mu       sync.Mutex
	listener transport.Listener
	conns    map[net.Conn]struct{} // tracked only for graceful Shutdown
}

// New returns a Server that will listen on addr using tr once Serve is
// called, dispatching commands against s.
func New(tr transport.Transport, addr string, s *store.Store) *Server {
	return &Server{
		store:     s,
		transport: tr,
		addr:      addr,
		conns:     make(map[net.Conn]struct{}),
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

		if err := srv.dispatch(w, cmd); err != nil {
			log.Printf("server: dispatch %s from %s: %v", cmd.Name(), conn.RemoteAddr(), err)
			return
		}
		if err := w.Flush(); err != nil {
			return
		}
	}
}

// dispatch executes one command against the store and writes its reply.
// Only client-facing commands are handled here; internal replication
// commands (ISET, IGET, MIGRATE_BATCH, RING, HINT — see PLAN.md §4.5) are
// added when internal/replication and internal/rebalance land in M3+.
func (srv *Server) dispatch(w *bufio.Writer, cmd *protocol.Command) error {
	switch cmd.Name() {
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

// handleSet implements: SET key val [EX seconds]
func (srv *Server) handleSet(w *bufio.Writer, args [][]byte) error {
	if len(args) < 3 {
		return protocol.WriteError(w, "SET requires key and value")
	}
	key, val := string(args[1]), args[2]

	var ttl time.Duration
	for i := 3; i < len(args); i++ {
		if string(args[i]) == "EX" && i+1 < len(args) {
			secs, err := strconv.Atoi(string(args[i+1]))
			if err != nil {
				return protocol.WriteError(w, "invalid EX seconds")
			}
			ttl = time.Duration(secs) * time.Second
			i++
			continue
		}
	}

	srv.store.Set(key, val, ttl)
	return protocol.WriteSimpleString(w, "OK")
}

// handleGet implements: GET key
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

// handleTTL implements: TTL key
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
