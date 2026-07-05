package store

import "testing"

func TestClockMonotonic(t *testing.T) {
	c := NewClock(1)
	prev := c.Now()
	for i := 0; i < 10000; i++ {
		v := c.Now()
		if !prev.Less(v) {
			t.Fatalf("Clock.Now() went backwards or stalled: prev=%+v, got=%+v", prev, v)
		}
		prev = v
	}
}

func TestClockConcurrent(t *testing.T) {
	c := NewClock(1)
	const goroutines = 50
	const perGoroutine = 200

	results := make(chan Version, goroutines*perGoroutine)
	done := make(chan struct{})

	for g := 0; g < goroutines; g++ {
		go func() {
			for i := 0; i < perGoroutine; i++ {
				results <- c.Now()
			}
			done <- struct{}{}
		}()
	}
	for g := 0; g < goroutines; g++ {
		<-done
	}
	close(results)

	seen := make(map[Version]bool)
	for v := range results {
		if seen[v] {
			t.Fatalf("Clock.Now() produced duplicate Version under concurrency: %+v", v)
		}
		seen[v] = true
	}
}

func TestVersionLess(t *testing.T) {
	cases := []struct {
		a, b Version
		want bool
	}{
		{Version{Ms: 1, Node: 1}, Version{Ms: 2, Node: 1}, true},
		{Version{Ms: 2, Node: 1}, Version{Ms: 1, Node: 1}, false},
		{Version{Ms: 5, Node: 1}, Version{Ms: 5, Node: 2}, true},
		{Version{Ms: 5, Node: 2}, Version{Ms: 5, Node: 1}, false},
		{Version{Ms: 5, Node: 1}, Version{Ms: 5, Node: 1}, false},
	}
	for _, tc := range cases {
		if got := tc.a.Less(tc.b); got != tc.want {
			t.Errorf("%+v.Less(%+v) = %v, want %v", tc.a, tc.b, got, tc.want)
		}
	}
}
