package transport

import (
	"context"
	"fmt"
	"net"
	"sync"
)

// Sim is an in-memory Transport for tests: Dial/Listen never touch a real
// socket. All Sim instances that share the same *Network can address each
// other by name, which is what lets internal/replication and the chaos
// harness run a multi-node cluster inside a single test process.
//
// Fault injection (drop, delay, partition) is added on top of this in M2+
// once the cluster/replication packages exist to exercise it — the shape
// of Transport is intentionally frozen now so that work never has to touch
// callers.
type Sim struct {
	name    string
	network *Network
}

// Network is the shared fabric a set of Sim transports dial into.
type Network struct {
	mu        sync.Mutex
	listeners map[string]*simListener
}

// NewNetwork creates an empty in-memory network.
func NewNetwork() *Network {
	return &Network{listeners: make(map[string]*simListener)}
}

// Node returns a Sim transport addressed by name on this network.
func (n *Network) Node(name string) *Sim {
	return &Sim{name: name, network: n}
}

func (t *Sim) Dial(ctx context.Context, addr string) (Conn, error) {
	t.network.mu.Lock()
	ln, ok := t.network.listeners[addr]
	t.network.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("transport/sim: no listener at %q", addr)
	}

	clientConn, serverConn := net.Pipe()
	select {
	case ln.pending <- serverConn:
		return &simConn{Conn: clientConn, remote: simAddr(addr)}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-ln.closed:
		return nil, fmt.Errorf("transport/sim: listener at %q closed", addr)
	}
}

func (t *Sim) Listen(addr string) (Listener, error) {
	t.network.mu.Lock()
	defer t.network.mu.Unlock()

	if _, exists := t.network.listeners[addr]; exists {
		return nil, fmt.Errorf("transport/sim: address %q already in use", addr)
	}

	ln := &simListener{
		addr:    simAddr(addr),
		network: t.network,
		pending: make(chan net.Conn),
		closed:  make(chan struct{}),
	}
	t.network.listeners[addr] = ln
	return ln, nil
}

type simListener struct {
	addr    simAddr
	network *Network
	pending chan net.Conn
	closed  chan struct{}
	once    sync.Once
}

func (l *simListener) Accept() (Conn, error) {
	select {
	case c := <-l.pending:
		return &simConn{Conn: c, remote: l.addr}, nil
	case <-l.closed:
		return nil, fmt.Errorf("transport/sim: listener closed")
	}
}

// Close stops accepting and frees this address so a later Listen call —
// e.g. a killed node restarting in a chaos test (M5+) — can bind it
// again. Without removing the map entry, a "revived" node could never
// re-Listen at its own advertise address.
func (l *simListener) Close() error {
	l.once.Do(func() {
		close(l.closed)
		l.network.mu.Lock()
		if l.network.listeners[string(l.addr)] == l {
			delete(l.network.listeners, string(l.addr))
		}
		l.network.mu.Unlock()
	})
	return nil
}

func (l *simListener) Addr() net.Addr {
	return l.addr
}

// simConn wraps net.Pipe's net.Conn to satisfy transport.Conn, overriding
// RemoteAddr with the dialed/listened simulated address (net.Pipe's own
// addresses are meaningless placeholders).
type simConn struct {
	net.Conn
	remote simAddr
}

func (c *simConn) RemoteAddr() net.Addr { return c.remote }

type simAddr string

func (a simAddr) Network() string { return "sim" }
func (a simAddr) String() string  { return string(a) }
