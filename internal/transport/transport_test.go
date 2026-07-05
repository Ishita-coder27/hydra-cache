package transport

import (
	"context"
	"testing"
	"time"
)

// TestSimRoundTrip verifies that dialing a listening Sim node delivers bytes
// end to end. This is the same behavior real.go must exhibit over a real
// socket — the two implementations are exercised through the identical
// Transport interface so tests never need to know which one is running.
func TestSimRoundTrip(t *testing.T) {
	net := NewNetwork()
	server := net.Node("node-1")
	client := net.Node("node-2")

	ln, err := server.Listen("node-1:7000")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer ln.Close()

	serverDone := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			serverDone <- err
			return
		}
		defer conn.Close()

		buf := make([]byte, 5)
		if _, err := conn.Read(buf); err != nil {
			serverDone <- err
			return
		}
		if string(buf) != "hello" {
			serverDone <- errUnexpected(string(buf))
			return
		}
		serverDone <- nil
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	conn, err := client.Dial(ctx, "node-1:7000")
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer conn.Close()

	if _, err := conn.Write([]byte("hello")); err != nil {
		t.Fatalf("Write: %v", err)
	}

	select {
	case err := <-serverDone:
		if err != nil {
			t.Fatalf("server side: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for server to receive data")
	}
}

func TestSimDialUnknownAddr(t *testing.T) {
	net := NewNetwork()
	client := net.Node("node-1")

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	if _, err := client.Dial(ctx, "nowhere:9999"); err == nil {
		t.Fatal("Dial to unlistened address: want error, got nil")
	}
}

func errUnexpected(got string) error {
	return &unexpectedDataError{got: got}
}

type unexpectedDataError struct{ got string }

func (e *unexpectedDataError) Error() string {
	return "unexpected data received: " + e.got
}
