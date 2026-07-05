// Package transport abstracts the network so the rest of HydraCache can be
// tested against an in-memory, fault-injectable cluster instead of real
// sockets. This interface is defined in M0 (before any networking code
// exists) so every later package — server, cluster, replication — depends
// on Transport, never on net.Conn directly.
//
// Two implementations are planned:
//   - real.go   (M1+): thin wrapper over net.Dial / net.Listen for TCP.
//   - sim.go    (M1+): in-memory pipes with injectable latency, drops, and
//     partitions, used by the property-based tests in internal/replication
//     and the deterministic chaos scenarios in internal/*.
package transport

import (
	"context"
	"net"
)

// Conn is the minimal connection surface HydraCache needs. It matches a
// subset of net.Conn so *net.TCPConn satisfies it directly.
type Conn interface {
	Read(b []byte) (n int, err error)
	Write(b []byte) (n int, err error)
	Close() error
	RemoteAddr() net.Addr
}

// Dialer opens outbound connections to cluster peers.
type Dialer interface {
	Dial(ctx context.Context, addr string) (Conn, error)
}

// Listener accepts inbound connections from cluster peers or clients.
type Listener interface {
	Accept() (Conn, error)
	Close() error
	Addr() net.Addr
}

// Transport is the full network abstraction a node depends on. Swapping the
// implementation (real TCP vs. in-memory simulation) must not require any
// change to server/cluster/replication code.
type Transport interface {
	Dialer
	Listen(addr string) (Listener, error)
}
