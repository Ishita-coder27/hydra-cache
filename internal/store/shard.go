package store

import (
	"bytes"
	"sync"
	"time"
)

// entry is one stored key. It embeds its own doubly-linked-list pointers so
// the LRU list needs zero extra allocation per touch — container/list would
// box val in an any and cost an extra pointer hop on every access.
type entry struct {
	key       string
	val       []byte
	version   Version
	expiryAt  int64 // absolute UnixNano; 0 = no TTL
	tombstone bool

	prev, next *entry // intrusive LRU links; owned by shard.lru*
}

func (e *entry) expired(nowNano int64) bool {
	return e.expiryAt != 0 && e.expiryAt <= nowNano
}

func (e *entry) size() int64 {
	return int64(len(e.key) + len(e.val))
}

// shard is one lock domain: a map plus an intrusive LRU list plus TTL and
// eviction bookkeeping, all mutated under a single RWMutex. Keeping LRU and
// TTL state inside the same lock as the map means every mutation is atomic
// under exactly one lock — no separate LRU mutex to order against the map
// mutex, no class of lock-ordering bugs to reason about.
type shard struct {
	mu       sync.RWMutex
	items    map[string]*entry
	head     *entry // most recently used
	tail     *entry // least recently used; first evicted
	bytes    int64
	maxBytes int64

	hits, misses, evictions, expirations uint64
}

func newShard(maxBytes int64) *shard {
	return &shard{
		items:    make(map[string]*entry),
		maxBytes: maxBytes,
	}
}

// touch moves e to the front (MRU position) of the LRU list. Caller must
// hold the write lock.
func (s *shard) touch(e *entry) {
	if s.head == e {
		return
	}
	s.unlink(e)
	s.pushFront(e)
}

func (s *shard) pushFront(e *entry) {
	e.prev = nil
	e.next = s.head
	if s.head != nil {
		s.head.prev = e
	}
	s.head = e
	if s.tail == nil {
		s.tail = e
	}
}

func (s *shard) unlink(e *entry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else if s.head == e {
		s.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else if s.tail == e {
		s.tail = e.prev
	}
	e.prev, e.next = nil, nil
}

// evictLocked pops entries from the LRU tail until the shard is back under
// its byte budget. Caller must hold the write lock.
func (s *shard) evictLocked() {
	for s.bytes > s.maxBytes && s.tail != nil {
		victim := s.tail
		s.unlink(victim)
		delete(s.items, victim.key)
		s.bytes -= victim.size()
		s.evictions++
	}
}

// applyIfNewer is the ONE mutation path for both live values and
// tombstones: it applies (key, val, expiryAt, version, tombstone) only if
// version is strictly newer than whatever this shard currently holds for
// key, and reports whether it applied. This is PLAN.md §4.6's "universal
// invariant" — replication, hinted-handoff replay, and rebalance pushes
// all reduce to "apply if newer", which is exactly what makes redelivery
// (a hint replayed twice, a rebalance push racing a fresher client write)
// safe: applying the same or an older version a second time is a no-op,
// never a regression.
//
// expiryAt is an already-computed absolute instant (0 = no expiry) rather
// than a relative TTL, so every replica that applies the same version
// agrees on the same expiry instant regardless of when each one receives
// it — see Store.SetAt's doc comment.
func (s *shard) applyIfNewer(key string, val []byte, expiryAt int64, v Version, tombstone bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if old, ok := s.items[key]; ok {
		if !old.version.Less(v) {
			return false // incoming is stale (same-or-older version); ignore
		}
	}
	s.putLocked(key, val, expiryAt, v, tombstone)
	return true
}

// putLocked writes key unconditionally (update-in-place or insert),
// updating LRU position and triggering eviction. Caller must hold the
// write lock and has already decided the write should happen —
// applyIfNewer's version check and cas's compare both do that decision
// before calling this.
func (s *shard) putLocked(key string, val []byte, expiryAt int64, v Version, tombstone bool) {
	if old, ok := s.items[key]; ok {
		s.bytes -= old.size()
		old.val = val
		old.version = v
		old.expiryAt = expiryAt
		old.tombstone = tombstone
		s.bytes += old.size()
		s.touch(old)
		s.evictLocked()
		return
	}

	e := &entry{key: key, val: val, version: v, expiryAt: expiryAt, tombstone: tombstone}
	s.items[key] = e
	s.bytes += e.size()
	s.pushFront(e)
	s.evictLocked()
}

// cas atomically compares this shard's current value for key against
// expected (nil expected + expectedExists=false means "key must not
// currently exist — a live, non-tombstoned entry") and, if it matches,
// replaces it with newVal. It's a purely LOCAL compare-and-swap: safe
// against concurrent client requests hitting THIS node (the actual race
// the rate limiter demo needs fixed — two requests reading the same
// token-bucket value and both computing a "still have tokens" decision
// before either writes back), but not a substitute for real distributed
// consensus across replicas. That's a deliberate, documented scope
// limit — see PLAN.md §4.10/§11 Q13 ("which taught me why Redis has Lua
// scripting").
//
// Returns whether the swap applied, plus the actual current value/
// existence so a caller whose CAS failed can immediately see what it
// should retry against instead of issuing a separate GET.
func (s *shard) cas(key string, expected []byte, expectedExists bool, newVal []byte, expiryAt int64, v Version) (applied bool, actualVal []byte, actualExists bool) {
	now := time.Now().UnixNano()

	s.mu.Lock()
	defer s.mu.Unlock()

	old, exists := s.items[key]
	curExists := exists && !old.tombstone && !old.expired(now)
	var curVal []byte
	if curExists {
		curVal = old.val
	}

	match := false
	switch {
	case !expectedExists && !curExists:
		match = true
	case expectedExists && curExists:
		match = bytes.Equal(curVal, expected)
	}

	if !match {
		return false, curVal, curExists
	}

	s.putLocked(key, newVal, expiryAt, v, false)
	return true, newVal, true
}

func (s *shard) get(key string) ([]byte, bool) {
	now := time.Now().UnixNano()

	s.mu.Lock() // write lock: Get mutates LRU order on hit
	defer s.mu.Unlock()

	e, ok := s.items[key]
	if !ok || e.tombstone {
		s.misses++
		return nil, false
	}
	if e.expired(now) {
		s.removeExpiredLocked(e)
		s.misses++
		return nil, false
	}

	s.touch(e)
	s.hits++
	return e.val, true
}

func (s *shard) ttl(key string) (time.Duration, bool) {
	now := time.Now().UnixNano()

	s.mu.RLock()
	defer s.mu.RUnlock()

	e, ok := s.items[key]
	if !ok || e.tombstone || e.expired(now) {
		return 0, false
	}
	if e.expiryAt == 0 {
		return -1, true // exists, no expiry
	}
	return time.Duration(e.expiryAt - now), true
}

// getWithExpiry reads key's value AND its absolute expiry instant,
// without touching LRU order — used by rebalancing (M5) to push a key to
// a new replica with the SAME expiry instant it already has, rather than
// fabricating a new relative TTL that would drift from the original.
// Deliberately not a cache "touch": a rebalance scan walking every local
// key must not perturb what real client traffic considers recently used.
func (s *shard) getWithExpiry(key string) (val []byte, expiryAt int64, ok bool) {
	now := time.Now().UnixNano()

	s.mu.RLock()
	defer s.mu.RUnlock()

	e, found := s.items[key]
	if !found || e.tombstone || e.expired(now) {
		return nil, 0, false
	}
	return e.val, e.expiryAt, true
}

// keys returns a snapshot of every non-expired, non-tombstone key in this
// shard, for rebalancing's "scan everything I hold" pass (M5).
func (s *shard) keys() []string {
	now := time.Now().UnixNano()

	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]string, 0, len(s.items))
	for k, e := range s.items {
		if !e.tombstone && !e.expired(now) {
			out = append(out, k)
		}
	}
	return out
}

// allKeys returns every non-expired key, INCLUDING tombstones — unlike
// keys(), which is the public "what live data do I have" API. Anti-
// entropy (rebalancing, M6) needs tombstones included: a revived node
// that only received live values would never learn about a deletion it
// missed while dead, and could have the deleted key silently
// resurrected by a stale copy elsewhere. Syncing tombstones the same way
// as live values is what closes that gap.
func (s *shard) allKeys() []string {
	now := time.Now().UnixNano()

	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]string, 0, len(s.items))
	for k, e := range s.items {
		if !e.expired(now) {
			out = append(out, k)
		}
	}
	return out
}

// getEntry reads everything about key needed to replicate or repair it
// elsewhere: value, expiry, version, and tombstone status. Unlike get()
// and getWithExpiry(), a live tombstone (not yet past tombstoneTTL) is
// returned rather than treated as absent — anti-entropy needs to see and
// propagate tombstones, not just live values.
func (s *shard) getEntry(key string) (val []byte, expiryAt int64, version Version, tombstone bool, ok bool) {
	now := time.Now().UnixNano()

	s.mu.RLock()
	defer s.mu.RUnlock()

	e, found := s.items[key]
	if !found || e.expired(now) {
		return nil, 0, Version{}, false, false
	}
	return e.val, e.expiryAt, e.version, e.tombstone, true
}

// liveCount returns the number of entries that are neither tombstones nor
// expired — the number Stats().Keys should report. A plain len(s.items)
// would also count tombstones still waiting out their TTL, which would
// make deleted keys appear to linger in STATS long after a client's DEL
// succeeded.
func (s *shard) liveCount() int {
	now := time.Now().UnixNano()

	s.mu.RLock()
	defer s.mu.RUnlock()

	n := 0
	for _, e := range s.items {
		if !e.tombstone && !e.expired(now) {
			n++
		}
	}
	return n
}

// removeExpiredLocked deletes an entry found to be past its TTL. Caller
// must hold the write lock.
func (s *shard) removeExpiredLocked(e *entry) {
	s.unlink(e)
	delete(s.items, e.key)
	s.bytes -= e.size()
	s.expirations++
}

// sweepSample checks up to n keys, chosen by Go's randomized map iteration
// order, and removes any that have expired. It returns how many of the
// sampled keys were expired, which the sweeper goroutine uses to decide
// whether to immediately resample this shard (Redis's own active-expiry
// heuristic).
func (s *shard) sweepSample(n int) (sampled, expiredCount int) {
	now := time.Now().UnixNano()

	s.mu.Lock()
	defer s.mu.Unlock()

	for key, e := range s.items {
		if sampled >= n {
			break
		}
		sampled++
		if e.expired(now) {
			s.removeExpiredLocked(e)
			expiredCount++
		}
		_ = key
	}
	return sampled, expiredCount
}

func (s *shard) len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.items)
}
