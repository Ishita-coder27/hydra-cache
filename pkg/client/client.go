// Package client is a thin HydraCache client library: connect to a node,
// speak the protocol package's wire format, get typed results back. It is
// reused by the load generator, benchmark driver, chaos harness, and the
// rate-limiter demo app (PLAN.md §4.9), so it deliberately knows nothing
// about which node owns which key — that ring-awareness is a documented
// stretch goal (smart client), not the default here. A dumb client that
// always works is what makes the M4 failover demo trustworthy.
package client

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Ishita-coder27/hydracache/internal/protocol"
	"github.com/Ishita-coder27/hydracache/internal/transport"
)

// ErrNotFound is returned by Get when the key does not exist (or expired).
var ErrNotFound = errors.New("client: key not found")

// Client is a connection to a single HydraCache node.
type Client struct {
	conn transport.Conn
	r    *bufio.Reader
	w    *bufio.Writer
}

// Dial opens a connection to addr over tr.
func Dial(ctx context.Context, tr transport.Transport, addr string) (*Client, error) {
	conn, err := tr.Dial(ctx, addr)
	if err != nil {
		return nil, fmt.Errorf("client: dial %s: %w", addr, err)
	}
	return &Client{
		conn: conn,
		r:    bufio.NewReader(conn),
		w:    bufio.NewWriter(conn),
	}, nil
}

// Close closes the underlying connection.
func (c *Client) Close() error {
	return c.conn.Close()
}

// Set stores val under key. ttl <= 0 means no expiry. Equivalent to
// SetW(key, val, ttl, 0) — the default fire-and-forget replication path.
func (c *Client) Set(key string, val []byte, ttl time.Duration) error {
	return c.SetW(key, val, ttl, 0)
}

// SetW is Set with an explicit write-quorum W: the coordinator waits for
// W total acks (including its own local apply) before replying, instead
// of the W<=1 default's fire-and-forget async replication. See PLAN.md
// §4.6/§11 Q4 for what W actually buys you and what it costs in latency.
func (c *Client) SetW(key string, val []byte, ttl time.Duration, w int) error {
	args := [][]byte{[]byte("SET"), []byte(key), val}
	if ttl > 0 {
		args = append(args, []byte("EX"), []byte(fmt.Sprintf("%d", int64(ttl/time.Second))))
	}
	if w > 0 {
		args = append(args, []byte("W"), []byte(fmt.Sprintf("%d", w)))
	}
	reply, err := c.roundTrip(args...)
	if err != nil {
		return err
	}
	return replyToError(reply)
}

// Get retrieves the value stored under key. It returns ErrNotFound if the
// key does not exist or has expired. Equivalent to GetR(key, 0) — the
// default cheap single-local-read path.
func (c *Client) Get(key string) ([]byte, error) {
	return c.GetR(key, 0)
}

// GetR is Get with an explicit read-quorum R: the coordinator queries R
// replicas and returns the highest-versioned answer among them,
// triggering read repair on any replica that responded with something
// stale. R<=1 is the M3/M4 default: answer from local storage only.
func (c *Client) GetR(key string, r int) ([]byte, error) {
	args := [][]byte{[]byte("GET"), []byte(key)}
	if r > 0 {
		args = append(args, []byte("R"), []byte(fmt.Sprintf("%d", r)))
	}
	reply, err := c.roundTrip(args...)
	if err != nil {
		return nil, err
	}
	if reply.Type == protocol.ReplyError {
		return nil, errors.New("client: " + reply.Str)
	}
	if reply.Type != protocol.ReplyBulkString {
		return nil, fmt.Errorf("client: unexpected reply type %q for GET", reply.Type)
	}
	if reply.IsNil {
		return nil, ErrNotFound
	}
	return reply.Bulk, nil
}

// Delete removes key.
func (c *Client) Delete(key string) error {
	reply, err := c.roundTrip([]byte("DEL"), []byte(key))
	if err != nil {
		return err
	}
	return replyToError(reply)
}

// SetNX sets val under key only if key does not currently exist,
// returning whether it applied. ttl <= 0 means no expiry.
func (c *Client) SetNX(key string, val []byte, ttl time.Duration) (bool, error) {
	args := [][]byte{[]byte("SETNX"), []byte(key), val}
	if ttl > 0 {
		args = append(args, []byte("EX"), []byte(fmt.Sprintf("%d", int64(ttl/time.Second))))
	}
	reply, err := c.roundTrip(args...)
	if err != nil {
		return false, err
	}
	if reply.Type == protocol.ReplyError {
		return false, errors.New("client: " + reply.Str)
	}
	return reply.Int == 1, nil
}

// CompareAndSwap atomically replaces key's value with newVal only if its
// current value equals expected exactly, returning whether it applied.
// ttl <= 0 means no expiry. See internal/server's CAS docs for the scope
// of this guarantee: atomic on whichever node coordinates it, not a
// cross-replica consensus primitive.
func (c *Client) CompareAndSwap(key string, expected, newVal []byte, ttl time.Duration) (bool, error) {
	args := [][]byte{[]byte("CAS"), []byte(key), expected, newVal}
	if ttl > 0 {
		args = append(args, []byte("EX"), []byte(fmt.Sprintf("%d", int64(ttl/time.Second))))
	}
	reply, err := c.roundTrip(args...)
	if err != nil {
		return false, err
	}
	if reply.Type == protocol.ReplyError {
		return false, errors.New("client: " + reply.Str)
	}
	return reply.Int == 1, nil
}

// TTL returns the remaining time-to-live for key. It returns ErrNotFound if
// the key does not exist; a returned duration of -1 (with nil error) means
// the key exists but has no expiry set — matching store.Store.TTL.
func (c *Client) TTL(key string) (time.Duration, error) {
	reply, err := c.roundTrip([]byte("TTL"), []byte(key))
	if err != nil {
		return 0, err
	}
	if reply.Type == protocol.ReplyError {
		return 0, errors.New("client: " + reply.Str)
	}
	if reply.Type != protocol.ReplyInt {
		return 0, fmt.Errorf("client: unexpected reply type %q for TTL", reply.Type)
	}
	if reply.Int == -2 {
		return 0, ErrNotFound
	}
	if reply.Int == -1 {
		return -1, nil
	}
	return time.Duration(reply.Int) * time.Second, nil
}

// Stats returns the server's raw STATS reply string (see server.handleStats
// for the "key=value ..." format). A typed Stats struct arrives with the
// HTTP /status endpoint in M7; this is the wire-protocol-level accessor.
func (c *Client) Stats() (string, error) {
	reply, err := c.roundTrip([]byte("STATS"))
	if err != nil {
		return "", err
	}
	if reply.Type == protocol.ReplyError {
		return "", errors.New("client: " + reply.Str)
	}
	return string(reply.Bulk), nil
}

func (c *Client) roundTrip(args ...[]byte) (*protocol.Reply, error) {
	if err := protocol.WriteCommand(c.w, args...); err != nil {
		return nil, fmt.Errorf("client: write: %w", err)
	}
	if err := c.w.Flush(); err != nil {
		return nil, fmt.Errorf("client: flush: %w", err)
	}
	reply, err := protocol.ReadReply(c.r)
	if err != nil {
		return nil, fmt.Errorf("client: read reply: %w", err)
	}
	return reply, nil
}

func replyToError(reply *protocol.Reply) error {
	if reply.Type == protocol.ReplyError {
		return errors.New("client: " + reply.Str)
	}
	return nil
}
