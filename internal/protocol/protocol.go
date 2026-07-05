// Package protocol implements HydraCache's wire format: a RESP-like framed
// protocol over TCP (see PLAN.md §4.5 and docs/protocol.md). It is
// deliberately not gRPC or JSON — a hand-rolled framed protocol is
// debuggable with netcat/telnet, benchmarks apples-to-apples against
// Redis, and is the actual systems-cred signal this project exists to
// send.
//
// Requests are arrays of bulk strings, e.g. a client sending
// SET foo bar writes:
//
//	*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n
//
// Replies are one of: simple string (+OK), error (-ERR msg), integer
// (:123), bulk string ($3\r\nbar\r\n), or nil ($-1\r\n).
package protocol

import (
	"bufio"
	"errors"
	"fmt"
	"strconv"
)

var (
	// ErrProtocol indicates the peer sent bytes that don't parse as this
	// wire format at all (wrong leading byte, bad length, etc.).
	ErrProtocol = errors.New("protocol: malformed message")
)

// ---------------------------------------------------------------------
// Requests: arrays of bulk strings
// ---------------------------------------------------------------------

// Command is a parsed client request: a command name plus its arguments,
// e.g. Command{Args: [][]byte{[]byte("SET"), []byte("foo"), []byte("bar")}}.
type Command struct {
	Args [][]byte
}

// Name returns the command name (Args[0]) as a string, or "" if Args is
// empty.
func (c Command) Name() string {
	if len(c.Args) == 0 {
		return ""
	}
	return string(c.Args[0])
}

// WriteCommand encodes args as a RESP array of bulk strings and writes it
// to w. Callers should Flush w afterward.
func WriteCommand(w *bufio.Writer, args ...[]byte) error {
	if _, err := fmt.Fprintf(w, "*%d\r\n", len(args)); err != nil {
		return err
	}
	for _, a := range args {
		if err := writeBulkBytes(w, a); err != nil {
			return err
		}
	}
	return nil
}

func writeBulkBytes(w *bufio.Writer, b []byte) error {
	if _, err := fmt.Fprintf(w, "$%d\r\n", len(b)); err != nil {
		return err
	}
	if _, err := w.Write(b); err != nil {
		return err
	}
	_, err := w.WriteString("\r\n")
	return err
}

// ReadCommand reads and parses one RESP array-of-bulk-strings request from
// r. It reads byte-by-byte through bufio so it tolerates the request
// arriving split across multiple TCP segments (a "torn read").
func ReadCommand(r *bufio.Reader) (*Command, error) {
	line, err := readLine(r)
	if err != nil {
		return nil, err
	}
	if len(line) == 0 || line[0] != '*' {
		return nil, fmt.Errorf("%w: expected array header, got %q", ErrProtocol, line)
	}

	n, err := strconv.Atoi(string(line[1:]))
	if err != nil || n < 0 {
		return nil, fmt.Errorf("%w: bad array length %q", ErrProtocol, line[1:])
	}

	args := make([][]byte, 0, n)
	for i := 0; i < n; i++ {
		arg, err := readBulkString(r)
		if err != nil {
			return nil, err
		}
		args = append(args, arg)
	}
	return &Command{Args: args}, nil
}

func readBulkString(r *bufio.Reader) ([]byte, error) {
	line, err := readLine(r)
	if err != nil {
		return nil, err
	}
	if len(line) == 0 || line[0] != '$' {
		return nil, fmt.Errorf("%w: expected bulk string header, got %q", ErrProtocol, line)
	}

	n, err := strconv.Atoi(string(line[1:]))
	if err != nil || n < 0 {
		return nil, fmt.Errorf("%w: bad bulk length %q", ErrProtocol, line[1:])
	}

	buf := make([]byte, n+2) // +2 for the trailing \r\n
	if _, err := readFull(r, buf); err != nil {
		return nil, err
	}
	return buf[:n], nil
}

// ---------------------------------------------------------------------
// Replies
// ---------------------------------------------------------------------

// ReplyType tags which variant a Reply holds.
type ReplyType byte

const (
	ReplySimpleString ReplyType = '+'
	ReplyError        ReplyType = '-'
	ReplyInt          ReplyType = ':'
	ReplyBulkString   ReplyType = '$'
)

// Reply is a parsed server response. Exactly one of Str/Int/Bulk/IsNil is
// meaningful, selected by Type.
type Reply struct {
	Type  ReplyType
	Str   string // ReplySimpleString, ReplyError
	Int   int64  // ReplyInt
	Bulk  []byte // ReplyBulkString (nil if IsNil)
	IsNil bool   // ReplyBulkString representing $-1 (a "not found" GET)
}

func WriteSimpleString(w *bufio.Writer, s string) error {
	_, err := fmt.Fprintf(w, "+%s\r\n", s)
	return err
}

func WriteError(w *bufio.Writer, msg string) error {
	_, err := fmt.Fprintf(w, "-ERR %s\r\n", msg)
	return err
}

// WriteRawError writes msg verbatim as an error reply, without the "ERR "
// prefix WriteError adds. Used when relaying an already-encoded Reply.Str
// received from another node (server.forward) — re-wrapping it in
// WriteError would double the prefix.
func WriteRawError(w *bufio.Writer, msg string) error {
	_, err := fmt.Fprintf(w, "-%s\r\n", msg)
	return err
}

func WriteInt(w *bufio.Writer, n int64) error {
	_, err := fmt.Fprintf(w, ":%d\r\n", n)
	return err
}

// WriteBulkString writes val as a bulk-string reply, or a nil bulk string
// ($-1\r\n) if val is nil (distinct from an empty, zero-length value).
func WriteBulkString(w *bufio.Writer, val []byte) error {
	if val == nil {
		_, err := w.WriteString("$-1\r\n")
		return err
	}
	return writeBulkBytes(w, val)
}

// ReadReply reads and parses one reply from r.
func ReadReply(r *bufio.Reader) (*Reply, error) {
	line, err := readLine(r)
	if err != nil {
		return nil, err
	}
	if len(line) == 0 {
		return nil, fmt.Errorf("%w: empty reply line", ErrProtocol)
	}

	switch ReplyType(line[0]) {
	case ReplySimpleString:
		return &Reply{Type: ReplySimpleString, Str: string(line[1:])}, nil
	case ReplyError:
		return &Reply{Type: ReplyError, Str: string(line[1:])}, nil
	case ReplyInt:
		n, err := strconv.ParseInt(string(line[1:]), 10, 64)
		if err != nil {
			return nil, fmt.Errorf("%w: bad integer reply %q", ErrProtocol, line)
		}
		return &Reply{Type: ReplyInt, Int: n}, nil
	case ReplyBulkString:
		n, err := strconv.Atoi(string(line[1:]))
		if err != nil {
			return nil, fmt.Errorf("%w: bad bulk length %q", ErrProtocol, line[1:])
		}
		if n < 0 {
			return &Reply{Type: ReplyBulkString, IsNil: true}, nil
		}
		buf := make([]byte, n+2)
		if _, err := readFull(r, buf); err != nil {
			return nil, err
		}
		return &Reply{Type: ReplyBulkString, Bulk: buf[:n]}, nil
	default:
		return nil, fmt.Errorf("%w: unknown reply type %q", ErrProtocol, line[0])
	}
}

// ---------------------------------------------------------------------
// Low-level line/byte reading
// ---------------------------------------------------------------------

// readLine reads one CRLF-terminated line, returning it without the
// trailing \r\n. Reading via bufio.Reader.ReadSlice/ReadBytes already
// tolerates the line arriving in several TCP reads, so no extra buffering
// is needed here.
func readLine(r *bufio.Reader) ([]byte, error) {
	line, err := r.ReadBytes('\n')
	if err != nil {
		return nil, err
	}
	// Trim \r\n (or just \n defensively).
	line = line[:len(line)-1]
	if len(line) > 0 && line[len(line)-1] == '\r' {
		line = line[:len(line)-1]
	}
	return line, nil
}

// readFull reads exactly len(buf) bytes into buf, blocking across as many
// underlying reads as needed — the building block that makes ReadCommand
// correct even when a bulk string's payload is split across TCP segments.
func readFull(r *bufio.Reader, buf []byte) (int, error) {
	total := 0
	for total < len(buf) {
		n, err := r.Read(buf[total:])
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}
