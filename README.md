# HydraCache

*A self-healing distributed cache, built from scratch in Go.*

**Status: M0 — repo skeleton + Go concurrency warm-up.** Not yet a cluster.
See [`PLAN.md`](../HYDRACACHE_PLAN.md) for the full architecture, milestone
schedule (M0–M8), and design-decision rationale.

## Pitch

Kill any node in the cluster mid-traffic — zero failed client requests.

Modulo-hashed caches reshuffle ~100% of keys when a node dies or joins.
HydraCache uses consistent hashing with virtual nodes to bound that to
~1/N, detects failures in under ~500ms via gossip, and serves reads from
replicas automatically. Consistency is tunable per request: quorum when
you need it, eventual when you need speed.

## Current layout

```
cmd/hydracache/     node binary (skeleton — M1 adds the TCP server)
internal/store/     concurrent-safe key-value store (M0 warm-up;
                    sharding/TTL/LRU land in M1)
internal/transport/ network abstraction — real TCP (real.go) and an
                    in-memory simulated transport (sim.go) used by
                    deterministic tests and the future chaos harness
```

## Running it

```sh
go build ./...
go test -race ./...
go run ./cmd/hydracache
```

Or via [Task](https://taskfile.dev/):

```sh
task test   # go test -race ./...
task build  # -> bin/hydracache
task run    # go run ./cmd/hydracache
```

## Roadmap

| Milestone | What it proves |
|---|---|
| M0 | Go ramp-up, CI, concurrent-safe store |
| M1 | Single-node TCP cache server with TTL + LRU |
| M2 | Consistent hash ring, 5-node cluster |
| M3 | Replication — reads survive a dead primary |
| M4 | Gossip failure detection + automatic rerouting |
| M5 | Zero-downtime rejoin + rebalancing |
| M6 | Tunable quorum consistency + read repair |
| M7 | Rate-limiter demo app + live dashboard |
| M8 | Chaos harness, benchmarks, v1.0.0 |
