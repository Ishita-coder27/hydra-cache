// Package store implements HydraCache's in-memory key-value store.
//
// M0 scope: a single concurrent-safe map guarded by one RWMutex. This is the
// Go concurrency warm-up — sharding, TTL, and LRU eviction land in M1
// (internal/store/shard.go) once the concurrency primitives are second
// nature. Keeping this file tiny and single-lock makes it easy to reason
// about correctness before optimizing for contention.
package store

import "sync"

// Store is a thread-safe string-keyed byte-value map.
type Store struct {
	mu    sync.RWMutex
	items map[string][]byte
}

// New returns an empty Store ready for concurrent use.
func New() *Store {
	return &Store{
		items: make(map[string][]byte),
	}
}

// Set stores val under key, overwriting any existing value.
func (s *Store) Set(key string, val []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.items[key] = val
}

// Get returns the value stored under key and whether it was found.
func (s *Store) Get(key string) ([]byte, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	val, ok := s.items[key]
	return val, ok
}

// Delete removes key from the store. It is a no-op if key is absent.
func (s *Store) Delete(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.items, key)
}

// Len returns the number of keys currently stored.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.items)
}
