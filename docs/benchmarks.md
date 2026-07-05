# Benchmarks

**Environment:** 5 HydraCache node processes on one Windows dev machine
(localhost TCP, no Docker overhead), RF=3, 150-byte values unless noted,
50 concurrent client connections. These are relative, reproducible
numbers from a shared single host, not isolated dedicated hardware —
treat the *comparisons* (eventual vs. quorum, sync vs. async) as the
meaningful signal, not the absolute ops/sec as a hardware benchmark.

Reproduce: `go build -o bin/bench.exe ./cmd/bench`, start a cluster,
then `./bin/bench.exe -addr=<any node> -mode=<get|set|mixed> -n=<ops>
-concurrency=<N> [-w=N] [-r=N]`.

| Scenario | Ops | Throughput | p50 | p99 | p99.9 |
|---|---|---|---|---|---|
| GET, eventual (R≤1, local read) | 19,200 | 501 ops/s | 33.3 ms | 554 ms | 765 ms |
| GET, quorum R=2 | 20,000 | 192 ops/s | 239 ms | 867 ms | 1,137 ms |
| SET, async (W≤1, fire-and-forget) | 9,800 | 238 ops/s | 33.3 ms | 1,141 ms | 1,409 ms |
| SET, quorum W=2 | 9,600 | 207 ops/s | 102 ms | 1,128 ms | 1,370 ms |
| Mixed 90/10 read/write, eventual | 19,600 | 382 ops/s | 46.5 ms | 673 ms | 847 ms |

## What this shows

**Quorum costs what it should, and only when you ask for it.** GET p50
jumps from 33ms (eventual, answer from local storage) to 239ms (R=2,
wait for a second replica over the network) — a ~7x latency cost for a
real correctness guarantee (see `internal/server/quorum_test.go`'s
`TestStaleReadUnderR1ThenImpossibleUnderR2`, which proves what that
guarantee actually buys you). SET shows the same shape: W=2 roughly
triples p50 versus the default fire-and-forget path. This is the tunable
consistency the whole M6 milestone is about — the API lets a caller pay
for the guarantee only on the requests that need it.

**Never claim to beat Redis.** A single-node, single-threaded, 15-years-
optimized C cache is not the comparison this project is trying to win;
Redis benchmarks were not run in this environment (no local Redis
install), and even where the two could be compared, HydraCache trades
raw per-op speed for surviving node death, gossip failure detection, and
self-healing rebalancing — capabilities standalone Redis doesn't have
without Redis Cluster/Sentinel on top of it.

**Everything above shows p99/p99.9 tails well beyond p50** — expected on
a single shared machine running 5 node processes plus the benchmark
client simultaneously (CPU contention, no isolation between "server" and
"client" processes), and inflated further by any-node forwarding hops
(the benchmark always dials one fixed node; if that node isn't a given
key's owner, the request takes one extra internal hop). A benchmark on
separate machines/containers would show tighter tails; the architecture
already accounts for this by keeping the wire protocol and internal
forwarding minimal (see `internal/protocol`, `internal/server`'s
`tryForward`).

See [`docs/chaos-run.txt`](chaos-run.txt) for availability-under-failure
results (a different axis from throughput/latency) and
[`DECISIONS.md`](../DECISIONS.md) for the debugging history behind both.
