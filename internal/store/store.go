// Package store implements HydraCache's in-memory key-value store: a
// sharded, thread-safe map with TTL expiry and per-shard LRU eviction.
//
// Design (see PLAN.md §4.2-§4.4 for full rationale):
//   - 256 shards, each an independent map+RWMutex+LRU list. Sharding turns
//     one hot lock into 256 nearly-uncontended ones.
//   - LRU state lives inside the same lock as the map, so every mutation
//     is atomic under exactly one lock — no lock-ordering bugs between a
//     "data mutex" and a separate "LRU mutex".
//   - TTL is lazy (checked on read) plus an active sampler goroutine, the
//     same two-pronged approach Redis uses, to avoid a per-key timer heap.
package store

import (
	"context"
	"hash/fnv"
	"time"
)

const numShards = 256

// tombstoneTTL bounds how long a deleted key's tombstone marker sticks
// around before the existing TTL machinery (lazy check + active sweeper)
// physically reclaims it. Without SOME expiry, a DEL missing one replica
// (a common enough occurrence — that's what hinted handoff and rebalance
// exist to eventually fix) risks looking permanent; with one, an
// unusually late-arriving stale write has a bounded window in which it
// could resurrect the key by racing the tombstone's own propagation — a
// documented, accepted tradeoff, and the same one Cassandra/Dynamo-style
// systems make (their "gc_grace_period" is the same idea at a different
// timescale).
const tombstoneTTL = time.Hour

// Store is a sharded, concurrent-safe, TTL-aware, LRU-evicting key-value
// store. It is the single-node data plane; clustering, replication, and
// consistent hashing across nodes are separate layers built on top of it.
type Store struct {
	shards [numShards]*shard
	clock  *Clock
}

// Stats summarizes store-wide counters, aggregated across all shards.
type Stats struct {
	Keys        int
	Hits        uint64
	Misses      uint64
	Evictions   uint64
	Expirations uint64
	Bytes       int64
}

const defaultMaxBytes = 64 << 20 // 64 MiB total, split evenly across shards

// New returns a Store with a default 64 MiB capacity, evenly divided across
// shards, versioning writes as node id 0.
func New() *Store {
	return NewWithCapacity(defaultMaxBytes, 0)
}

// NewWithCapacity returns a Store capped at maxBytes total (approximate —
// eviction is per-shard, so real-world skew across keys means the true cap
// can run slightly over or under maxBytes; documented, not hidden).
// nodeID stamps every write's Version and only matters once replication
// (M3+) is in play; a single standalone node can pass 0.
func NewWithCapacity(maxBytes int64, nodeID uint16) *Store {
	perShard := maxBytes / numShards
	s := &Store{clock: NewClock(nodeID)}
	for i := range s.shards {
		s.shards[i] = newShard(perShard)
	}
	return s
}

func shardIndex(key string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key)) // fnv.Write never returns an error
	return h.Sum32() % numShards
}

func (s *Store) shardFor(key string) *shard {
	return s.shards[shardIndex(key)]
}

// Set stores val under key. ttl <= 0 means the key never expires.
func (s *Store) Set(key string, val []byte, ttl time.Duration) {
	var expiryAt int64
	if ttl > 0 {
		expiryAt = time.Now().Add(ttl).UnixNano()
	}
	s.SetAt(key, val, expiryAt)
}

// SetAt stores val under key with an already-computed absolute expiry
// instant (0 = no expiry), rather than a relative TTL.
//
// This is the entry point replication (M3+) uses: a write's coordinator
// calls Set (or computes expiryAt itself) exactly once, then propagates
// that SAME expiryAt to every replica via SetAt. If replicas instead each
// independently turned a relative "expires in 60s" into an absolute time
// when THEY received it, network delay would give every replica a
// slightly different expiry instant — a small but real correctness bug.
// Fixing the instant at the coordinator confines clock skew to a one-time
// offset instead of compounding it.
// SetAt returns the Version it stamped the write with, so a coordinator
// can propagate the EXACT SAME version to replicas (replication) or to
// every current replica-set member (rebalancing) — the receiving side's
// "apply if newer" check needs a real version to compare against, not a
// freshly re-minted one that would make every replica's copy look like
// an independent, later write.
func (s *Store) SetAt(key string, val []byte, expiryAt int64) Version {
	v := s.clock.Now()
	s.shardFor(key).applyIfNewer(key, val, expiryAt, v, false)
	return v
}

// SetNX sets val under key (with an already-computed absolute expiry,
// 0 = none — see SetAt's doc comment for why absolute rather than
// relative) only if key does not currently exist (a live, non-
// tombstoned, non-expired entry). Returns whether it applied — the
// building block for one-time initialization, like a rate limiter
// creating a token bucket the first time it sees a given API key.
func (s *Store) SetNX(key string, val []byte, expiryAt int64) (applied bool, version Version) {
	version = s.clock.Now()
	applied, _, _ = s.shardFor(key).cas(key, nil, false, val, expiryAt, version)
	return applied, version
}

// CompareAndSwap atomically replaces key's value with newVal (at an
// already-computed absolute expiry) only if its CURRENT value equals
// expected exactly, reporting the actual value/existence either way so a
// failed caller can retry against up-to-date state without a separate
// round-trip. This is LOCAL compare-and-swap — atomic against concurrent
// requests on this one node, not a distributed-consensus primitive
// across replicas (PLAN.md §4.10/§11 Q13: this scope limit is
// deliberate, and is exactly what motivates hinted handoff and quorum
// writes existing as SEPARATE mechanisms rather than trying to fold
// cross-replica atomicity into CAS itself).
func (s *Store) CompareAndSwap(key string, expected, newVal []byte, expiryAt int64) (applied bool, actualVal []byte, actualExists bool, version Version) {
	version = s.clock.Now()
	applied, actualVal, actualExists = s.shardFor(key).cas(key, expected, true, newVal, expiryAt, version)
	return applied, actualVal, actualExists, version
}

// Get returns the value stored under key and whether it was found (and not
// expired).
func (s *Store) Get(key string) ([]byte, bool) {
	return s.shardFor(key).get(key)
}

// Delete replaces key with a tombstone — a versioned marker, not an
// immediate physical removal — so that a DEL propagates as safely as a
// SET: a stale write from another replica arriving after the fact will
// lose to the tombstone's version (via the same "apply if newer" rule
// SetAt uses) instead of silently resurrecting the deleted key. The
// tombstone itself expires after tombstoneTTL via the store's ordinary
// TTL machinery — no separate garbage-collection path needed.
//
// Returns the version and absolute expiry it stamped the tombstone with,
// for the same reason SetAt does: a coordinator propagates this EXACT
// pair to replicas, not a freshly computed one.
func (s *Store) Delete(key string) (version Version, expiryAt int64) {
	expiryAt = time.Now().Add(tombstoneTTL).UnixNano()
	version = s.clock.Now()
	s.shardFor(key).applyIfNewer(key, nil, expiryAt, version, true)
	return version, expiryAt
}

// ApplyIfNewer applies an already-versioned write or tombstone — the
// entry point for anything that isn't this node acting as the write's
// original coordinator: replica writes (ISET/IDEL), hinted-handoff
// replay, and rebalance pushes all go through here instead of Set/Delete,
// because they carry a version some OTHER node already minted and must
// be compared against, not overwritten with a fresh local timestamp.
//
// It witnesses the incoming version's timestamp on this node's own clock
// (Clock.Witness) whenever it applies, so a coordinator's later fresh
// writes always sort after anything it has received — the HLC half that
// keeps LWW correct across clock skew.
func (s *Store) ApplyIfNewer(key string, val []byte, expiryAt int64, version Version, tombstone bool) bool {
	applied := s.shardFor(key).applyIfNewer(key, val, expiryAt, version, tombstone)
	if applied {
		s.clock.Witness(version.Ms)
	}
	return applied
}

// GetWithExpiry returns key's value along with its absolute expiry
// instant (0 = no expiry), without affecting LRU order. Rebalancing (M5)
// uses this to migrate a key to a new replica carrying its EXACT existing
// expiry instant, rather than computing a fresh one that would drift from
// the original — the same principle as SetAt.
func (s *Store) GetWithExpiry(key string) (val []byte, expiryAt int64, ok bool) {
	return s.shardFor(key).getWithExpiry(key)
}

// Keys returns a snapshot of every key currently in the store (across all
// shards), for rebalancing's local-scan pass. This is O(n) in the number
// of keys and takes a read lock per shard in turn — fine at this
// project's scale; a store holding many millions of keys would want an
// incremental/cursor-based scan instead (documented future work, same
// spirit as PLAN.md's Merkle-tree anti-entropy stretch goal).
func (s *Store) Keys() []string {
	var out []string
	for _, sh := range s.shards {
		out = append(out, sh.keys()...)
	}
	return out
}

// AllKeys is like Keys but includes tombstoned (deleted-but-not-yet-
// reclaimed) keys — what anti-entropy/rebalancing (M6) scans, so that a
// node catching up learns about deletions it missed, not just live
// values. See GetEntry to read what's actually stored under each key.
func (s *Store) AllKeys() []string {
	var out []string
	for _, sh := range s.shards {
		out = append(out, sh.allKeys()...)
	}
	return out
}

// GetEntry reads everything needed to replicate or repair key elsewhere:
// its value, absolute expiry, version, and tombstone status. ok is false
// only if key is entirely absent or has physically expired; a live
// tombstone (not yet past tombstoneTTL) reports ok=true with
// tombstone=true and val=nil, unlike Get/GetWithExpiry which treat a
// tombstone as a plain miss.
func (s *Store) GetEntry(key string) (val []byte, expiryAt int64, version Version, tombstone bool, ok bool) {
	return s.shardFor(key).getEntry(key)
}

// TTL returns the remaining time-to-live for key. The second return value
// is false if key does not exist (or has expired); a returned duration of
// -1 with ok=true means the key exists but has no expiry set.
func (s *Store) TTL(key string) (time.Duration, bool) {
	return s.shardFor(key).ttl(key)
}

// Stats aggregates counters across all shards. Keys counts only live
// (non-tombstone, non-expired) entries — a client's successful DEL
// should make STATS' key count drop immediately, not linger until the
// tombstone's TTL physically reclaims it an hour later.
func (s *Store) Stats() Stats {
	var st Stats
	for _, sh := range s.shards {
		st.Keys += sh.liveCount()

		sh.mu.RLock()
		st.Hits += sh.hits
		st.Misses += sh.misses
		st.Evictions += sh.evictions
		st.Expirations += sh.expirations
		st.Bytes += sh.bytes
		sh.mu.RUnlock()
	}
	return st
}

// sweeperConfig bundles the tunables for RunSweeper so tests can run a much
// faster sweep loop than production without changing the algorithm.
type sweeperConfig struct {
	interval        time.Duration
	shardsPerTick   int
	samplePerShard  int
	resweepFraction float64
	maxResweeps     int
}

var defaultSweeperConfig = sweeperConfig{
	interval:        250 * time.Millisecond,
	shardsPerTick:   4,
	samplePerShard:  20,
	resweepFraction: 0.25,
	maxResweeps:     10, // hard cap so a pathological shard can't spin forever
}

// RunSweeper actively expires stale keys in the background so that TTLs on
// keys nobody happens to Get are still eventually reclaimed. It blocks
// until ctx is canceled, so callers should run it in its own goroutine.
//
// Each tick it samples a handful of shards; if more than 25% of a shard's
// sample was expired, it resamples that shard immediately (up to a cap) on
// the theory that a shard which is mostly-expired right now probably still
// has more expired keys worth reclaiming before the next tick — the same
// heuristic Redis's activeExpireCycle uses.
func (s *Store) RunSweeper(ctx context.Context) {
	s.runSweeper(ctx, defaultSweeperConfig)
}

func (s *Store) runSweeper(ctx context.Context, cfg sweeperConfig) {
	ticker := time.NewTicker(cfg.interval)
	defer ticker.Stop()

	next := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for i := 0; i < cfg.shardsPerTick; i++ {
				sh := s.shards[(next+i)%numShards]
				for r := 0; r < cfg.maxResweeps; r++ {
					sampled, expired := sh.sweepSample(cfg.samplePerShard)
					if sampled == 0 || float64(expired) < float64(sampled)*cfg.resweepFraction {
						break
					}
				}
			}
			next = (next + cfg.shardsPerTick) % numShards
		}
	}
}
