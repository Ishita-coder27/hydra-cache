# DECISIONS.md

A running log of non-obvious design decisions and the real bugs/scars
that shaped them. This is the honesty mechanism PLAN.md calls for
(§11's "fumble inoculation" item #6): a tutorial-shaped project has no
scars. This one does, and they're recorded here as they happened, not
cleaned up after the fact.

---

## Consistent hashing: FNV-1a alone clustered virtual nodes badly (M2)

**What happened:** the first version of `internal/ring` hashed vnode
positions with plain FNV-1a over strings like `"node-2#0"`, `"node-2#1"`,
... `"node-2#149"`. `TestLoadBalanceAcrossNodes` failed immediately: one
node owned ~30% more keys than its fair share instead of the expected
~20% ± a few percent.

**Root cause:** FNV-1a has weak avalanche on inputs that only differ in a
short numeric suffix — exactly the shape of every vnode key. Small
changes to the tail of the input didn't scramble the hash output enough,
so vnode positions weren't actually uniformly distributed around the
ring.

**Fix:** run the FNV digest through Murmur3's `fmix64` finalizer before
using it as a ring position — a cheap, well-known avalanche mix, still
zero external dependencies. `TestLoadBalanceAcrossNodes` and
`TestReshuffleOnNodeRemoval` both pass cleanly after, with the reshuffle
fraction landing right at the theoretical ~20% target.

**Lesson:** a hash function being "good enough" for general-purpose use
(FNV-1a is fine for, say, a hash table key) doesn't mean it's good enough
for a use case with a specific adversarial-looking input shape. Always
sanity-check distribution with an actual measurement, not intuition.

---

## Rebalance: "only the primary pushes" can't recover the primary itself (M5)

**What happened:** the first version of `Server.Rebalance` scanned local
keys and, for each one where `replicas[0] == selfAddr` (i.e. this node is
the primary under the current ring), pushed it to the other replicas.
`TestRebalanceRestoresRevivedNodeData` failed: after killing and
reviving a node, its key count came back at ~45% of what it should have
been, and ~20% of post-revival reads failed.

**Root cause:** a node that crashes and restarts (no persistence,
deliberately) is *still every affected key's primary* once the ring is
unchanged — the ring doesn't know the process restarted empty. Under
"only the primary pushes," the revived (empty) primary would look at a
key, see "I'm primary for this," and try to push it to the *other*
replicas — but it has nothing to push, because its own store is empty.
Nobody else considered themselves responsible, because they correctly
saw themselves as *not* primary.

**Fix:** rewrote `Rebalance` so any replica-set member that actually
*holds* a copy pushes it to every other current member of that key's
replica set — not conditioned on being primary. This is the anti-entropy
half of the design: whoever has data pushes it to whoever's *supposed*
to have it, regardless of rank.

**Lesson:** "primary coordinates" is the right model for the write path
(exactly one writer needs to decide ordering), but it's the wrong model
for repair/anti-entropy, where the question isn't "who's in charge" but
"who has data that someone else is missing."

---

## Stale hydracache.exe processes masquerading as a protocol bug (M3)

**What happened:** running the first real 3-process replication demo
(kill the primary, read via a secondary), two of the "alive" node's
responses came back `unknown command "IGET"` — a command that had
definitely been implemented and unit-tested minutes earlier.

**Root cause:** an *earlier* manual smoke-test session had left
`hydracache.exe` processes running in the background, still bound to the
same ports (17001-17003), from *before* the IGET/replication code
existed. `kill %1 %2 %3` — job-control based cleanup — silently failed to
kill them, because each new Bash tool invocation starts a fresh shell
with no memory of previous background jobs. The *new* process for that
port failed to bind ("address already in use") and exited immediately;
traffic on that port was actually being served by the stale old binary.

**Fix:** diagnosed by reading the "new" process's own log, which showed
the bind failure right after startup — proof the responding process
wasn't the one just launched. Killed the actual stray processes via
`Get-Process | Stop-Process -Force` (which enumerates by the OS, not
shell job tables) instead of relying on shell job control across tool
calls.

**Lesson:** when a just-written feature produces an error that implies
it was never written, suspect the deployment/process layer before the
code. Check what's *actually* listening on the port, not what you
*expect* to be listening.

---

## Uncapped load generator exhausted ephemeral ports, not a replication bug (M4)

**What happened:** the first attempt at the "kill a node under load" demo
showed an 85% failure rate immediately after killing a node — vastly
worse than the "zero failed requests" the automated tests already proved
for the same scenario.

**Root cause:** the load generator dialed a brand-new TCP connection per
request with no rate limiting, driving >3000 req/s. Neither the
client-side tool nor the server's replication code pools connections
(a documented, deliberate M3 simplification — see `server.go`'s
forward/replicate doc comments). At that throughput, on Windows'
comparatively small default ephemeral-port range and long TIME_WAIT,
the OS ran out of usable local ports within seconds — visible directly
in `netstat -ano` as thousands of connections stuck in TIME_WAIT to the
target port. Recovering from THAT looked identical, at the client, to
"cluster is broken."

**Fix:** paced the load generator to the plan's own stated acceptance
target (500 req/s), which the real hardware handles without exhausting
ports. Re-ran: `retried` climbed as the killed node's traffic failed
over, `failed` stayed at exactly 0 for the full run.

**Lesson:** a synthetic load generator has to intentionally target a
*specific, meaningful* rate — "as fast as possible" isn't a benchmark
condition, it's a different (and often irrelevant) failure mode. Before
concluding the system under test is broken, check whether the test
harness itself has a resource ceiling that's actually the bottleneck.

---

## Chaos harness killing 5-of-5 nodes and calling it a system failure (M8)

**What happened:** the first automated chaos-harness run (5 nodes, RF=3,
naive coin-flip kill/revive decision) reported a 55% failure rate over
3 minutes — a number that, taken at face value, would suggest the whole
distributed-systems story of this project doesn't hold up.

**Root cause:** the harness's kill/revive decision was an unconditional
50/50 coin flip with no cap on how many nodes could be down
simultaneously. Reading its own event log back: it killed five different
nodes in a row with only one revive in between, walking the cluster down
to **0 of 5 nodes alive** for a sustained stretch. HydraCache's actual
guarantee is surviving up to RF-1 simultaneous failures (every key keeps
at least one live replica) — it was never designed to, and cannot,
answer requests with zero replicas standing. The failure rate was
correctly reporting a scenario outside the system's stated guarantees,
not a bug inside them.

**Fix:** capped the harness so it never lets more than RF-1 nodes be down
at once — if the cap is reached, the next chaos event is forced to be a
revive, not another kill. Re-ran; see `docs/chaos-run.txt` for the
resulting (much healthier, and *meaningful*) numbers.

**Lesson:** a chaos harness's failure-injection *policy* is itself part
of the test design and needs the same scrutiny as the system under test.
"Did it fail?" is meaningless without first asking "was the scenario
even survivable by design?" This is also a good one to have in your back
pocket for an interview: it demonstrates reading your own tooling's
output critically instead of taking a scary number at face value.

**Follow-up, after fixing the cap:** the corrected run (RF-1 = 2 max
simultaneous failures, chaos events every 8-15s for 5 minutes) still
showed a real 25.1% failure rate — see `docs/chaos-run.txt` for the full
analysis. This is a *different, legitimate* finding: it isn't that
requests fail with replicas standing, it's that firing chaos events
faster than a full detect-then-rebalance cycle (~1-4s) reliably
completes means some writes land on a primary the coordinating node's
ring hasn't marked dead yet — the plan's own scope never promised
instant write-path rerouting, only that detection eventually converges
and that reads survive a dead primary. The single-kill M4 demo (mature,
converged ring, zero failures over 4,000 requests) and this sustained-
churn run are both correct measurements of two different scenarios, not
a contradiction.
