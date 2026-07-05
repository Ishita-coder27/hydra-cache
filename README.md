# HydraCache

*A self-healing distributed cache, built from scratch in Go.*

**Status: M3 — replication.** Each key lives on `-replication-factor`
(default 2) distinct nodes; writes propagate asynchronously to secondaries,
and reads fall back to a secondary if the primary is unreachable. Killing
any single node still loses zero reads. Automatic failure *detection* and
write rerouting (no more manual `-replication-factor`/dead-primary-fails-
writes) land in M4-M5. See [`PLAN.md`](../HYDRACACHE_PLAN.md) for the full
architecture, milestone schedule (M0–M8), and design-decision rationale.

## Pitch

Kill any node in the cluster mid-traffic — zero failed client requests.

Modulo-hashed caches reshuffle ~100% of keys when a node dies or joins.
HydraCache uses consistent hashing with virtual nodes to bound that to
~1/N, detects failures in under ~500ms via gossip, and serves reads from
replicas automatically. Consistency is tunable per request: quorum when
you need it, eventual when you need speed.

## Current layout

```
cmd/hydracache/      node binary: flags for standalone or clustered mode
internal/store/      sharded (256-way), TTL-aware, LRU-evicting KV store
internal/protocol/   hand-rolled RESP-like wire codec (SET/GET/DEL/TTL/STATS)
internal/server/     goroutine-per-connection TCP server; any-node
                     forwarding to a key's replica set (SetRing +
                     SetReplicationFactor); primary coordinates writes
                     and async-replicates to secondaries; reads fall
                     back to a secondary if the primary is unreachable
internal/ring/       consistent hashing with ~150 virtual nodes/physical
                     node; immutable snapshots swapped via atomic.Pointer
internal/transport/  network abstraction — real TCP (real.go) and an
                     in-memory simulated transport (sim.go) used by every
                     test above, plus the future chaos harness
pkg/client/          thin client library shared by tests, the future load
                     generator, chaos harness, and rate-limiter demo
deploy/              Dockerfile + 5-node docker-compose.yml
```

## Running it

Standalone (single node, no ring):

```sh
go build ./...
go test ./...
go run ./cmd/hydracache
```

As a 5-node cluster with Docker Compose:

```sh
docker compose -f deploy/docker-compose.yml up --build
# from another shell — write via node 1, read via a different node:
printf '*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n' | nc localhost 7001
printf '*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n'             | nc localhost 7003
```

Or run several nodes locally without Docker:

```sh
go run ./cmd/hydracache -addr=:7001 -advertise-addr=127.0.0.1:7001 -peers=127.0.0.1:7001,127.0.0.1:7002 -node-id=1
go run ./cmd/hydracache -addr=:7002 -advertise-addr=127.0.0.1:7002 -peers=127.0.0.1:7001,127.0.0.1:7002 -node-id=2
```

Via [Task](https://taskfile.dev/):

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
