# HydraCache

*A self-healing distributed cache, built from scratch in Go.*

**Status: M6 — tunable quorum consistency, read repair, hinted handoff.**
Default replication factor is now 3. Every write/tombstone carries a
hybrid-logical-clock version, applied everywhere via one "apply if newer"
rule — replication, rebalancing, and hint replay all reduce to it, which
is what makes redelivering the same write twice always safe. `SET ... W n`
waits for a real write quorum instead of firing-and-forgetting; `GET ... R n`
queries R replicas, returns the highest-versioned answer, and repairs
any replica that responded stale — proven with a scripted test showing a
stale read is possible under R=1 but impossible under R=2. Deletes are
versioned tombstones, not hard removes, so they can't be resurrected by
a stale write or a rebalance push arriving late. Failed replica
deliveries queue as hints and redeliver automatically once gossip
reports the target alive again. See [`PLAN.md`](../HYDRACACHE_PLAN.md)
for the full architecture, milestone schedule (M0–M8), and design-
decision rationale.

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
internal/store/      sharded (256-way), TTL-aware, LRU-evicting KV store;
                     HLC-versioned "apply if newer" write path; deletes
                     are versioned tombstones (auto-reclaimed via the
                     existing TTL sweeper), not hard removes
internal/protocol/   hand-rolled RESP-like wire codec (SET/GET/DEL/TTL/STATS)
internal/server/     goroutine-per-connection TCP server; any-node
                     forwarding to a key's replica set; tunable
                     SET...W/GET...R quorum with read repair; versioned
                     tombstoned DEL; hinted handoff on failed replica
                     delivery, drained on gossip revival; Rebalance()
                     anti-entropy syncs live values AND tombstones to
                     every current replica on a ring change
internal/ring/       consistent hashing with ~150 virtual nodes/physical
                     node; immutable snapshots swapped via atomic.Pointer
internal/cluster/    SWIM-lite membership over UDP: pure precedence state
                     machine (membership.go, fully unit-testable with no
                     sockets) + the gossip protocol driving it
                     (gossip.go) — probe, indirect probe, suspicion
                     timeout, self-refutation, epidemic dissemination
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

Or run several nodes locally without Docker (gossip runs automatically on
the data-plane port + 1, e.g. TCP :7001 pairs with gossip UDP :7002):

```sh
go run ./cmd/hydracache -addr=:7001 -advertise-addr=127.0.0.1:7001 -peers=127.0.0.1:7001,127.0.0.1:7002 -node-id=1
go run ./cmd/hydracache -addr=:7002 -advertise-addr=127.0.0.1:7002 -peers=127.0.0.1:7001,127.0.0.1:7002 -node-id=2
```

Kill one node's process and watch the other's log — within a few seconds
you'll see `SUSPECT`, then `DEAD`, then an automatic ring rebuild, with no
config change and no restart of the survivors. Restart the killed node
(same command, same address) and its data reappears automatically as
survivors rebalance-push it back — no rejoin flag, no manual step.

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
