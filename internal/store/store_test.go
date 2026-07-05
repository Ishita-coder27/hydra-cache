package store

import (
	"fmt"
	"sync"
	"testing"
)

func TestSetGet(t *testing.T) {
	cases := []struct {
		name string
		key  string
		val  []byte
	}{
		{"simple", "foo", []byte("bar")},
		{"empty value", "empty", []byte{}},
		{"empty key", "", []byte("v")},
		{"binary value", "bin", []byte{0x00, 0xFF, 0x10}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := New()
			s.Set(tc.key, tc.val)

			got, ok := s.Get(tc.key)
			if !ok {
				t.Fatalf("Get(%q): want found, got not found", tc.key)
			}
			if string(got) != string(tc.val) {
				t.Fatalf("Get(%q) = %v, want %v", tc.key, got, tc.val)
			}
		})
	}
}

func TestGetMissing(t *testing.T) {
	s := New()
	if _, ok := s.Get("nope"); ok {
		t.Fatal("Get on missing key: want not found, got found")
	}
}

func TestDelete(t *testing.T) {
	s := New()
	s.Set("k", []byte("v"))
	s.Delete("k")

	if _, ok := s.Get("k"); ok {
		t.Fatal("Get after Delete: want not found, got found")
	}

	// Deleting an already-absent key must not panic.
	s.Delete("k")
}

func TestOverwrite(t *testing.T) {
	s := New()
	s.Set("k", []byte("v1"))
	s.Set("k", []byte("v2"))

	got, _ := s.Get("k")
	if string(got) != "v2" {
		t.Fatalf("Get(%q) = %v, want v2", "k", got)
	}
	if s.Len() != 1 {
		t.Fatalf("Len() = %d, want 1", s.Len())
	}
}

func TestLen(t *testing.T) {
	s := New()
	if s.Len() != 0 {
		t.Fatalf("Len() on empty store = %d, want 0", s.Len())
	}
	for i := 0; i < 10; i++ {
		s.Set(fmt.Sprintf("k%d", i), []byte("v"))
	}
	if s.Len() != 10 {
		t.Fatalf("Len() = %d, want 10", s.Len())
	}
}

// TestConcurrentAccess hammers the store from many goroutines simultaneously.
// Run with -race in CI: this is the test that must stay clean as the store
// grows into a sharded, LRU-evicting, TTL-aware structure in M1.
func TestConcurrentAccess(t *testing.T) {
	s := New()
	const goroutines = 50
	const opsPerGoroutine = 1000

	var wg sync.WaitGroup
	wg.Add(goroutines)

	for g := 0; g < goroutines; g++ {
		go func(id int) {
			defer wg.Done()
			for i := 0; i < opsPerGoroutine; i++ {
				key := fmt.Sprintf("g%d-k%d", id, i%20)
				switch i % 3 {
				case 0:
					s.Set(key, []byte("v"))
				case 1:
					s.Get(key)
				case 2:
					s.Delete(key)
				}
			}
		}(g)
	}

	wg.Wait()
	// No assertion on final contents (concurrent writers race by design) —
	// the point of this test is that -race finds nothing and nothing panics.
}
