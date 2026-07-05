// Command bench is HydraCache's benchmark driver (PLAN.md §8): measures
// throughput and p50/p99/p99.9 latency for GET/SET against a running
// cluster, in both the default (eventual, fire-and-forget) and quorum
// (W/R > 1) consistency modes, so the README's benchmark table has real,
// reproducible numbers instead of placeholders.
//
// Usage:
//
//	bench -addr=127.0.0.1:7001 -mode=set -n=50000 -concurrency=50
//	bench -addr=127.0.0.1:7001 -mode=get -n=50000 -concurrency=50 -r=2
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Ishita-coder27/hydracache/internal/transport"
	"github.com/Ishita-coder27/hydracache/pkg/client"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:7001", "any node in the cluster")
	mode := flag.String("mode", "set", "set | get | mixed")
	n := flag.Int("n", 20000, "total operations")
	concurrency := flag.Int("concurrency", 50, "concurrent client connections")
	valueSize := flag.Int("value-size", 16, "value size in bytes")
	w := flag.Int("w", 0, "write quorum (0 = default async fire-and-forget)")
	r := flag.Int("r", 0, "read quorum (0 = default local-only read)")
	keyspace := flag.Int("keyspace", 10000, "number of distinct keys cycled through")
	label := flag.String("label", "", "label printed with results, for distinguishing multiple runs")
	flag.Parse()

	tr := transport.NewTCP()
	value := make([]byte, *valueSize)
	rand.Read(value)

	// Pre-populate for GET/mixed benchmarks so reads aren't all misses.
	if *mode == "get" || *mode == "mixed" {
		seed, err := client.Dial(context.Background(), tr, *addr)
		if err != nil {
			log.Fatalf("bench: seed dial: %v", err)
		}
		for i := 0; i < *keyspace; i++ {
			seed.Set(fmt.Sprintf("bench-key-%d", i), value, 0)
		}
		seed.Close()
	}

	var completed int64
	latencies := make([]time.Duration, *n)
	var idx int64

	var wg sync.WaitGroup
	workerN := *n / *concurrency
	start := time.Now()

	for wkr := 0; wkr < *concurrency; wkr++ {
		wg.Add(1)
		// Stagger connection setup slightly: dialing dozens of
		// connections to the same local address in the same instant can
		// intermittently trip Windows' WSAEADDRINUSE on the outbound
		// ephemeral-port allocation (observed in practice at
		// concurrency=50) even though the total connection count is
		// nowhere near exhausting the port range. A few milliseconds of
		// stagger avoids the burst without meaningfully affecting
		// steady-state throughput measurement.
		time.Sleep(2 * time.Millisecond)
		go func(seed int64) {
			defer wg.Done()
			var c *client.Client
			var err error
			for attempt := 0; attempt < 3; attempt++ {
				c, err = client.Dial(context.Background(), tr, *addr)
				if err == nil {
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			if err != nil {
				log.Printf("bench: worker dial: %v", err)
				return
			}
			defer c.Close()

			rng := rand.New(rand.NewSource(seed))
			for i := 0; i < workerN; i++ {
				key := fmt.Sprintf("bench-key-%d", rng.Intn(*keyspace))
				opStart := time.Now()

				switch *mode {
				case "set":
					c.SetW(key, value, 0, *w)
				case "get":
					c.GetR(key, *r)
				case "mixed":
					if rng.Intn(10) < 9 { // 90/10 read/write, PLAN.md's benchmark setup line
						c.GetR(key, *r)
					} else {
						c.SetW(key, value, 0, *w)
					}
				}

				elapsed := time.Since(opStart)
				pos := atomic.AddInt64(&idx, 1) - 1
				if int(pos) < len(latencies) {
					latencies[pos] = elapsed
				}
				atomic.AddInt64(&completed, 1)
			}
		}(int64(wkr))
	}

	wg.Wait()
	wallClock := time.Since(start)

	results := latencies[:completed]
	sort.Slice(results, func(i, j int) bool { return results[i] < results[j] })

	throughput := float64(completed) / wallClock.Seconds()

	fmt.Println()
	if *label != "" {
		fmt.Printf("=== %s ===\n", *label)
	}
	fmt.Printf("mode=%s ops=%d concurrency=%d value_size=%dB W=%d R=%d\n", *mode, completed, *concurrency, *valueSize, *w, *r)
	fmt.Printf("wall clock:  %s\n", wallClock)
	fmt.Printf("throughput:  %.0f ops/sec\n", throughput)
	fmt.Printf("p50 latency: %s\n", percentile(results, 50))
	fmt.Printf("p99 latency: %s\n", percentile(results, 99))
	fmt.Printf("p99.9 latency: %s\n", percentile(results, 99.9))
	fmt.Printf("max latency: %s\n", results[len(results)-1])

	// Machine-readable line, for scripts collecting several runs into a
	// single table (see docs/benchmarks.md).
	fmt.Fprintf(os.Stderr, "CSV,%s,%s,%d,%d,%d,%d,%d,%.0f,%d,%d,%d\n",
		*label, *mode, completed, *concurrency, *valueSize, *w, *r,
		throughput, percentile(results, 50).Microseconds(), percentile(results, 99).Microseconds(), percentile(results, 99.9).Microseconds())
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(p / 100 * float64(len(sorted)))
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}
