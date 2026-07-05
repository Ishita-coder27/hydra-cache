package server

import (
	"testing"
	"time"
)

func TestSetNXAndCASForwardToPrimary(t *testing.T) {
	const numNodes = 5
	const rf = 2

	c := newReplicatedCluster(t, numNodes, rf)
	defer c.shutdown()

	// Dial an arbitrary node (not necessarily the key's primary) and
	// confirm SETNX/CAS still work correctly via forwarding, same as
	// SET/GET already do.
	client := c.dial(0)
	defer client.Close()

	applied, err := client.SetNX("bucket", []byte("10"), 0)
	if err != nil {
		t.Fatalf("SetNX: %v", err)
	}
	if !applied {
		t.Fatal("SetNX on absent key: want applied=true")
	}

	applied, err = client.SetNX("bucket", []byte("99"), 0)
	if err != nil {
		t.Fatalf("SetNX (already exists): %v", err)
	}
	if applied {
		t.Fatal("SetNX on existing key: want applied=false")
	}

	got, err := client.Get("bucket")
	if err != nil || string(got) != "10" {
		t.Fatalf("Get(bucket) = %q (err=%v), want 10 (unchanged by failed SetNX)", got, err)
	}

	ok, err := client.CompareAndSwap("bucket", []byte("10"), []byte("9"), 0)
	if err != nil {
		t.Fatalf("CompareAndSwap: %v", err)
	}
	if !ok {
		t.Fatal("CompareAndSwap with matching expected: want applied=true")
	}

	got, _ = client.Get("bucket")
	if string(got) != "9" {
		t.Fatalf("Get(bucket) after CAS = %q, want 9", got)
	}

	ok, err = client.CompareAndSwap("bucket", []byte("WRONG"), []byte("0"), 0)
	if err != nil {
		t.Fatalf("CompareAndSwap (mismatch): %v", err)
	}
	if ok {
		t.Fatal("CompareAndSwap with mismatched expected: want applied=false")
	}
}

// TestCASReplicatesOnSuccess confirms a successful CAS propagates to
// secondaries — the resulting value looks, to replication, exactly like
// a normal SET (the plan's own framing: CAS is a local primitive; making
// its RESULT replicate correctly reuses machinery that already exists).
func TestCASReplicatesOnSuccess(t *testing.T) {
	const numNodes = 3
	const rf = 2

	c := newReplicatedCluster(t, numNodes, rf)
	defer c.shutdown()

	key, secondaryIdx := findKeyPrimariedBy(t, c, 0, rf)

	writer := c.dial(0)
	if _, err := writer.SetNX(key, []byte("1"), 0); err != nil {
		t.Fatalf("SetNX: %v", err)
	}
	if ok, err := writer.CompareAndSwap(key, []byte("1"), []byte("2"), 0); err != nil || !ok {
		t.Fatalf("CompareAndSwap: ok=%v err=%v", ok, err)
	}
	writer.Close()

	time.Sleep(100 * time.Millisecond)

	val, ok := c.servers[secondaryIdx].store.Get(key)
	if !ok || string(val) != "2" {
		t.Fatalf("secondary's local copy after successful CAS = %q (ok=%v), want 2", val, ok)
	}
}
