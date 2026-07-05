package transport

import (
	"context"
	"net"
)

// TCP is the production Transport: a thin wrapper over the standard
// library's net package. It exists so callers depend on the Transport
// interface, not on net directly — the Sim implementation is a drop-in
// replacement in tests.
type TCP struct {
	dialer net.Dialer
}

// NewTCP returns a real, socket-backed Transport.
func NewTCP() *TCP {
	return &TCP{}
}

func (t *TCP) Dial(ctx context.Context, addr string) (Conn, error) {
	conn, err := t.dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	return conn, nil
}

func (t *TCP) Listen(addr string) (Listener, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	return &tcpListener{ln: ln}, nil
}

type tcpListener struct {
	ln net.Listener
}

func (l *tcpListener) Accept() (Conn, error) {
	return l.ln.Accept()
}

func (l *tcpListener) Close() error {
	return l.ln.Close()
}

func (l *tcpListener) Addr() net.Addr {
	return l.ln.Addr()
}
