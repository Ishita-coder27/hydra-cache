package store

import (
	"sync"
	"testing"
)

func TestSetNXSetsWhenAbsent(t *testing.T) {
	s := New()
	applied, _ := s.SetNX("k", []byte("v1"), 0)
	if !applied {
		t.Fatal("SetNX on absent key: want applied=true")
	}
	got, ok := s.Get("k")
	if !ok || string(got) != "v1" {
		t.Fatalf("Get after SetNX = %q (ok=%v), want v1", got, ok)
	}
}

func TestSetNXFailsWhenPresent(t *testing.T) {
	s := New()
	s.Set("k", []byte("v1"), 0)

	applied, _ := s.SetNX("k", []byte("v2"), 0)
	if applied {
		t.Fatal("SetNX on existing key: want applied=false")
	}
	got, _ := s.Get("k")
	if string(got) != "v1" {
		t.Fatalf("Get after failed SetNX = %q, want v1 (unchanged)", got)
	}
}

func TestSetNXSucceedsAfterDelete(t *testing.T) {
	s := New()
	s.Set("k", []byte("v1"), 0)
	s.Delete("k")

	// A tombstoned key counts as absent for SetNX's purposes.
	applied, _ := s.SetNX("k", []byte("v2"), 0)
	if !applied {
		t.Fatal("SetNX after Delete: want applied=true (tombstone counts as absent)")
	}
	got, ok := s.Get("k")
	if !ok || string(got) != "v2" {
		t.Fatalf("Get after SetNX post-delete = %q (ok=%v), want v2", got, ok)
	}
}

func TestCompareAndSwapSucceedsOnMatch(t *testing.T) {
	s := New()
	s.Set("k", []byte("v1"), 0)

	applied, actual, exists, _ := s.CompareAndSwap("k", []byte("v1"), []byte("v2"), 0)
	if !applied {
		t.Fatal("CompareAndSwap with matching expected: want applied=true")
	}
	if !exists || string(actual) != "v2" {
		t.Fatalf("CompareAndSwap actual = %q (exists=%v), want v2", actual, exists)
	}

	got, _ := s.Get("k")
	if string(got) != "v2" {
		t.Fatalf("Get after successful CAS = %q, want v2", got)
	}
}

func TestCompareAndSwapFailsOnMismatch(t *testing.T) {
	s := New()
	s.Set("k", []byte("v1"), 0)

	applied, actual, exists, _ := s.CompareAndSwap("k", []byte("WRONG"), []byte("v2"), 0)
	if applied {
		t.Fatal("CompareAndSwap with mismatched expected: want applied=false")
	}
	if !exists || string(actual) != "v1" {
		t.Fatalf("CompareAndSwap actual on failure = %q (exists=%v), want v1 (current value returned)", actual, exists)
	}

	got, _ := s.Get("k")
	if string(got) != "v1" {
		t.Fatalf("Get after failed CAS = %q, want v1 (unchanged)", got)
	}
}

func TestCompareAndSwapFailsWhenKeyAbsent(t *testing.T) {
	s := New()
	applied, _, exists, _ := s.CompareAndSwap("nope", []byte("anything"), []byte("v"), 0)
	if applied {
		t.Fatal("CompareAndSwap on absent key (expecting a value): want applied=false")
	}
	if exists {
		t.Fatal("CompareAndSwap on absent key: want exists=false")
	}
}

// TestCASUnderConcurrencyExactlyOneWinnerPerRound is the exact race the
// rate limiter demo needs fixed: many goroutines read-modify-write the
// same counter concurrently via a CAS retry loop, and the final value
// must equal the number of successful increments exactly — no lost
// updates, which a plain GET-then-SET race would allow.
func TestCASUnderConcurrencyExactlyOneWinnerPerRound(t *testing.T) {
	s := New()
	s.Set("counter", []byte("0"), 0)

	const goroutines = 50
	const incrementsEach = 20

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()
			for i := 0; i < incrementsEach; i++ {
				for {
					cur, _ := s.Get("counter")
					next := incrementDecimalString(cur)
					applied, _, _, _ := s.CompareAndSwap("counter", cur, next, 0)
					if applied {
						break
					}
					// lost the race this round; retry with fresh state
				}
			}
		}()
	}
	wg.Wait()

	final, _ := s.Get("counter")
	want := goroutines * incrementsEach
	if string(final) != itoaForTest(want) {
		t.Fatalf("final counter = %q, want %d (no lost updates)", final, want)
	}
}

func incrementDecimalString(b []byte) []byte {
	n := 0
	for _, c := range b {
		n = n*10 + int(c-'0')
	}
	return []byte(itoaForTest(n + 1))
}

func itoaForTest(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	pos := len(buf)
	for n > 0 {
		pos--
		buf[pos] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[pos:])
}
