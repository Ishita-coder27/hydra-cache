package store

import (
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

// set stores val under key with an already-computed absolute expiry
// (0 = no expiry). Taking an absolute instant rather than a relative TTL
// means the caller (Store.Set) fixes the expiry ONCE regardless of which
// shard or replica later applies it — see Store.SetAt's doc comment for
// why that matters once replication is in play.
func (s *shard) set(key string, val []byte, expiryAt int64, v Version) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if old, ok := s.items[key]; ok {
		s.bytes -= old.size()
		old.val = val
		old.version = v
		old.expiryAt = expiryAt
		old.tombstone = false
		s.bytes += old.size()
		s.touch(old)
		s.evictLocked()
		return
	}

	e := &entry{key: key, val: val, version: v, expiryAt: expiryAt}
	s.items[key] = e
	s.bytes += e.size()
	s.pushFront(e)
	s.evictLocked()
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

// delete removes key outright. M1 has no replication, so a plain delete is
// correct here; M6 replaces this with a versioned tombstone (see
// PLAN.md §4.6) so that DEL propagates safely instead of getting
// resurrected by a concurrent write racing the replicated delete.
func (s *shard) delete(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	e, ok := s.items[key]
	if !ok {
		return
	}
	s.unlink(e)
	delete(s.items, key)
	s.bytes -= e.size()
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
