package protocol

import (
	"bufio"
	"bytes"
	"io"
	"testing"
)

// oneByteReader wraps an io.Reader and returns at most one byte per Read
// call, regardless of how large the caller's buffer is. This simulates the
// worst case of a request arriving split across many small TCP segments —
// exactly the "torn read" scenario the codec must survive, since
// bufio.Reader's ReadBytes/Read loop over the underlying reader however
// many times it takes.
type oneByteReader struct {
	r io.Reader
}

func (o *oneByteReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	return o.r.Read(p[:1])
}

func TestCommandRoundTrip(t *testing.T) {
	cases := [][][]byte{
		{[]byte("SET"), []byte("foo"), []byte("bar")},
		{[]byte("GET"), []byte("foo")},
		{[]byte("DEL"), []byte("foo")},
		{[]byte("STATS")},
		{[]byte("SET"), []byte(""), []byte("")},                  // empty key/value
		{[]byte("SET"), []byte("bin"), {0x00, 0xFF, 0x0D, 0x0A}}, // binary payload containing \r\n
	}

	for _, args := range cases {
		var buf bytes.Buffer
		w := bufio.NewWriter(&buf)
		if err := WriteCommand(w, args...); err != nil {
			t.Fatalf("WriteCommand: %v", err)
		}
		if err := w.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}

		cmd, err := ReadCommand(bufio.NewReader(&buf))
		if err != nil {
			t.Fatalf("ReadCommand: %v", err)
		}
		if len(cmd.Args) != len(args) {
			t.Fatalf("got %d args, want %d", len(cmd.Args), len(args))
		}
		for i := range args {
			if !bytes.Equal(cmd.Args[i], args[i]) {
				t.Errorf("arg[%d] = %q, want %q", i, cmd.Args[i], args[i])
			}
		}
	}
}

func TestCommandRoundTripTornRead(t *testing.T) {
	args := [][]byte{[]byte("SET"), []byte("some-longer-key"), []byte("a reasonably long value to span several reads")}

	var buf bytes.Buffer
	w := bufio.NewWriter(&buf)
	if err := WriteCommand(w, args...); err != nil {
		t.Fatalf("WriteCommand: %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	r := bufio.NewReader(&oneByteReader{r: &buf})
	cmd, err := ReadCommand(r)
	if err != nil {
		t.Fatalf("ReadCommand over torn reads: %v", err)
	}
	if len(cmd.Args) != len(args) {
		t.Fatalf("got %d args, want %d", len(cmd.Args), len(args))
	}
	for i := range args {
		if !bytes.Equal(cmd.Args[i], args[i]) {
			t.Errorf("arg[%d] = %q, want %q", i, cmd.Args[i], args[i])
		}
	}
}

func TestReadCommandMalformed(t *testing.T) {
	cases := []string{
		"not-an-array\r\n",
		"*abc\r\n",
		"*-1\r\n",
		"*1\r\nnot-a-bulk\r\n",
		"*1\r\n$abc\r\n",
	}
	for _, in := range cases {
		_, err := ReadCommand(bufio.NewReader(bytes.NewBufferString(in)))
		if err == nil {
			t.Errorf("ReadCommand(%q): want error, got nil", in)
		}
	}
}

func TestReplyRoundTrip_SimpleString(t *testing.T) {
	var buf bytes.Buffer
	w := bufio.NewWriter(&buf)
	if err := WriteSimpleString(w, "OK"); err != nil {
		t.Fatal(err)
	}
	w.Flush()

	reply, err := ReadReply(bufio.NewReader(&buf))
	if err != nil {
		t.Fatal(err)
	}
	if reply.Type != ReplySimpleString || reply.Str != "OK" {
		t.Fatalf("got %+v, want SimpleString(OK)", reply)
	}
}

func TestReplyRoundTrip_Error(t *testing.T) {
	var buf bytes.Buffer
	w := bufio.NewWriter(&buf)
	if err := WriteError(w, "something broke"); err != nil {
		t.Fatal(err)
	}
	w.Flush()

	reply, err := ReadReply(bufio.NewReader(&buf))
	if err != nil {
		t.Fatal(err)
	}
	// WriteError prepends "ERR " per the -ERR convention documented on the
	// type; the caller-supplied message is everything after that prefix.
	if reply.Type != ReplyError || reply.Str != "ERR something broke" {
		t.Fatalf("got %+v, want Error(ERR something broke)", reply)
	}
}

func TestReplyRoundTrip_Int(t *testing.T) {
	var buf bytes.Buffer
	w := bufio.NewWriter(&buf)
	if err := WriteInt(w, 42); err != nil {
		t.Fatal(err)
	}
	w.Flush()

	reply, err := ReadReply(bufio.NewReader(&buf))
	if err != nil {
		t.Fatal(err)
	}
	if reply.Type != ReplyInt || reply.Int != 42 {
		t.Fatalf("got %+v, want Int(42)", reply)
	}
}

func TestReplyRoundTrip_BulkString(t *testing.T) {
	var buf bytes.Buffer
	w := bufio.NewWriter(&buf)
	if err := WriteBulkString(w, []byte("value")); err != nil {
		t.Fatal(err)
	}
	w.Flush()

	reply, err := ReadReply(bufio.NewReader(&buf))
	if err != nil {
		t.Fatal(err)
	}
	if reply.Type != ReplyBulkString || string(reply.Bulk) != "value" || reply.IsNil {
		t.Fatalf("got %+v, want BulkString(value)", reply)
	}
}

func TestReplyRoundTrip_NilBulkString(t *testing.T) {
	var buf bytes.Buffer
	w := bufio.NewWriter(&buf)
	if err := WriteBulkString(w, nil); err != nil {
		t.Fatal(err)
	}
	w.Flush()

	reply, err := ReadReply(bufio.NewReader(&buf))
	if err != nil {
		t.Fatal(err)
	}
	if reply.Type != ReplyBulkString || !reply.IsNil {
		t.Fatalf("got %+v, want nil BulkString", reply)
	}
}

func TestCommandName(t *testing.T) {
	c := Command{Args: [][]byte{[]byte("GET"), []byte("foo")}}
	if c.Name() != "GET" {
		t.Fatalf("Name() = %q, want GET", c.Name())
	}
	if (Command{}).Name() != "" {
		t.Fatal("Name() on empty Command: want empty string")
	}
}
