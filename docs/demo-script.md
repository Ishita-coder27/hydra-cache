# Demo script (for a recording)

Every command below is copy-paste-ready and has been run for real while
building this project (see `DECISIONS.md` and `docs/chaos-run.txt` for
the actual sessions this is based on). Recording tool is up to you —
[ScreenToGif](https://www.screentogif.com/) (Windows, free) or
[asciinema](https://asciinema.org/) both work well for a 3-pane terminal
capture. Target length: 60-90 seconds.

## Setup (do this before recording, not on camera)

```sh
cd hydracache
go build -o bin/hydracache.exe ./cmd/hydracache
go build -o bin/smoketest.exe ./cmd/smoketest
```

Arrange 3 terminal panes:
- **Pane A (top-left):** will show the live load generator counter.
- **Pane B (top-right):** will `tail -f` a survivor node's log.
- **Pane C (bottom):** where you'll type the kill command.

## The recording

**1. Start a 5-node cluster** (run once, before hitting record, so startup noise isn't in the clip):

```sh
PEERS="127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003,127.0.0.1:7004,127.0.0.1:7005"
for i in 1 2 3 4 5; do
  port=$((7000 + i))
  ./bin/hydracache.exe -addr=127.0.0.1:$port -advertise-addr=127.0.0.1:$port \
    -peers=$PEERS -node-id=$i -replication-factor=3 > /tmp/node$i.log 2>&1 &
done
sleep 2
./bin/smoketest.exe write 7001
```

**2. Start recording.** In Pane B: `tail -f /tmp/node1.log`

**3. In Pane A, start the load generator** (500 req/s, matching the M4 acceptance target):

```sh
./bin/smoketest.exe load 7001,7002,7003,7004,7005 30 500
```

You'll see it print `ok=501 failed=0 retried=0` once a second — this is
the money shot counter. Let it run for ~3 seconds so the viewer sees a
healthy baseline.

**4. In Pane C, find and kill a node's real process** (node 3, say):

```sh
netstat -ano | grep 7003 | grep LISTENING   # note the PID
# Windows:
powershell -Command "Stop-Process -Id <PID> -Force"
# macOS/Linux:
kill -9 <PID>
```

**5. Narrate (on screen or voiceover) while Pane A keeps counting:** watch
`retried` start climbing immediately (requests that hit the now-dead
node failing over to a live one) while `failed` stays at exactly 0. In
Pane B, within a few seconds you'll see:

```
cluster: <addr> -> SUSPECT (no direct or indirect ACK)
cluster: [<addr>] declared DEAD (unrefuted suspicion timeout)
cluster: ring rebuilt — 4/5 nodes alive: [...]
```

**6. Let the load generator finish** (30s) and show the final line:

```
FINAL: ok=15000 failed=0 retried=1800 (0.0% failure rate)
```

**7. End card / final narration:** "Node killed mid-traffic. Zero failed
requests. Detected and rerouted automatically via gossip — no operator,
no restart."

## Optional second half: revival + rebalancing

```sh
# restart node 3 fresh (same address, empty store)
./bin/hydracache.exe -addr=127.0.0.1:7003 -advertise-addr=127.0.0.1:7003 \
  -peers=$PEERS -node-id=3 -replication-factor=3 > /tmp/node3-revived.log 2>&1 &
```

Within a couple of seconds, Pane B shows `ring rebuilt — 5/5 nodes
alive`, and a `GET` against port 7003 directly (`./bin/smoketest.exe
read 7003`) returns the correct values — pushed there automatically by
the surviving nodes' rebalancing, not because the node remembered
anything.

## Dashboard variant

If you'd rather show the dashboard than raw terminal output: start every
node with `-admin-addr=127.0.0.1:808N` added to its command, serve
`web/dashboard/index.html` (`python -m http.server 8000 --directory
web/dashboard`), open `http://localhost:8000`, and do the kill in step 4
while the dashboard is visible — the killed node's row flips to a red
`DEAD` badge and the event log below the table writes a timestamped line,
usually within 1-2 seconds of the kill. This was verified working in a
real browser session; see `DECISIONS.md`/commit history for that run.
