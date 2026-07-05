# HydraCache

*A self-healing distributed cache, built from scratch in Go.*

**Status: M7 — rate-limiter demo app + live dashboard.** Added `SETNX`/
`CAS` to the cache API — real compare-and-swap, atomic on whichever node
coordinates it — specifically to fix the lost-update race a naive
GET-then-SET token bucket has under concurrent requests
(`cmd/ratelimiter`, backed by `internal/ratelimiter`). Verified with 40
truly concurrent real HTTP requests against a live server: exactly
`capacity` succeeded, the rest got 429, zero races. A static dashboard
(`web/dashboard`, plain HTML/JS, no build step) polls every node's new
`/status` HTTP endpoint once a second and shows live ALIVE/DEAD badges
and key-share bars — verified in a real browser against a live 5-node
cluster, including watching a killed node flip to DEAD in the UI within
seconds. On top of M6's tunable quorum consistency, read repair,
tombstoned deletes, and hinted handoff, M5's rebalancing, and M4's
gossip failure detection. See [`PLAN.md`](../HYDRACACHE_PLAN.md) for the
full architecture, milestone schedule (M0–M8), and design-decision
rationale.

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
internal/ratelimiter/ token-bucket rate limiter core logic, storage-
                     backend-agnostic (Store interface) so the CAS retry
                     loop is unit-testable against a fake without a
                     running cache
pkg/client/          thin client library (now incl. SetNX/CompareAndSwap)
                     shared by tests, the ratelimiter app, and the future
                     load generator/chaos harness
cmd/ratelimiter/     HTTP demo app: token-bucket rate limiting per
                     X-API-Key, state stored entirely in HydraCache
web/dashboard/       static HTML/JS live cluster dashboard — polls every
                     node's admin /status endpoint, no build step
deploy/              Dockerfile(s) + 5-node docker-compose.yml (incl.
                     ratelimiter + dashboard services)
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

Rate limiter demo (point it at any node in a running cluster — it
forwards to the right one):

```sh
go run ./cmd/ratelimiter -cache-addr=127.0.0.1:7001 -capacity=10 -refill-per-second=2
curl -H "X-API-Key: alice" http://localhost:8090/api/hello   # 200, then 429 after 10 requests
```

Dashboard: start each node with `-admin-addr=127.0.0.1:808N`, then serve
`web/dashboard/index.html` any static way (`python -m http.server 8000
--directory web/dashboard`) and open it — the input box defaults to
`localhost:8081..8085`, matching the Compose setup.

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
