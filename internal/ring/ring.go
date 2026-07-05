// Package ring implements consistent hashing with virtual nodes: the key
// placement layer that lets HydraCache add or remove a node while
// reshuffling only ~1/N of keys, instead of the ~100% a naive
// hash(key) % N scheme would remap (PLAN.md §3, §4.1).
//
// A Ring is immutable once built. Membership changes build a brand new
// Ring rather than mutating one in place — callers (cluster/replication,
// M4+) swap it via atomic.Pointer[Ring] so routing reads never take a
// lock. This file only knows about placement; who is alive, and when to
// rebuild, is the cluster package's job (M4).
package ring

import (
	"fmt"
	"hash/fnv"
	"sort"
)

// DefaultVirtualNodes is the number of ring positions each physical node
// owns. ~150 is where PLAN.md's balance-vs-rebuild-cost sweep (§11 Q2)
// flattens out: enough positions to smooth load variance (stddev ∝
// 1/√V) without paying an outsized rebuild cost per membership change.
const DefaultVirtualNodes = 150

// Ring maps keys to the physical nodes responsible for them via consistent
// hashing. The zero value is not usable; construct with Build.
type Ring struct {
	hashes []uint64 // sorted vnode positions
	owners []string // owners[i] = physical node owning hashes[i]
	nodes  []string // distinct physical nodes, sorted, for iteration/tests
}

// Build constructs a Ring from a set of physical node addresses, each
// given vnodesPerNode positions on the ring. Passing 0 or a negative
// vnodesPerNode uses DefaultVirtualNodes. Duplicate node addresses are
// deduplicated.
func Build(nodes []string, vnodesPerNode int) *Ring {
	if vnodesPerNode <= 0 {
		vnodesPerNode = DefaultVirtualNodes
	}

	distinct := dedupeSorted(nodes)

	type posOwner struct {
		pos   uint64
		owner string
	}
	all := make([]posOwner, 0, len(distinct)*vnodesPerNode)
	for _, node := range distinct {
		for v := 0; v < vnodesPerNode; v++ {
			pos := hashKey(fmt.Sprintf("%s#%d", node, v))
			all = append(all, posOwner{pos: pos, owner: node})
		}
	}
	sort.Slice(all, func(i, j int) bool { return all[i].pos < all[j].pos })

	r := &Ring{
		hashes: make([]uint64, len(all)),
		owners: make([]string, len(all)),
		nodes:  distinct,
	}
	for i, po := range all {
		r.hashes[i] = po.pos
		r.owners[i] = po.owner
	}
	return r
}

// Nodes returns the distinct physical nodes on the ring, sorted.
func (r *Ring) Nodes() []string {
	out := make([]string, len(r.nodes))
	copy(out, r.nodes)
	return out
}

// Lookup returns up to n distinct physical nodes responsible for key,
// walking clockwise from key's ring position. The first entry is the
// primary owner; subsequent entries are the replica preference order used
// once replication (M3) is in play. If n exceeds the number of distinct
// physical nodes, the returned slice is shorter than n.
func (r *Ring) Lookup(key string, n int) []string {
	if len(r.hashes) == 0 || n <= 0 {
		return nil
	}
	if n > len(r.nodes) {
		n = len(r.nodes)
	}

	pos := hashKey(key)
	start := sort.Search(len(r.hashes), func(i int) bool { return r.hashes[i] >= pos })

	out := make([]string, 0, n)
	seen := make(map[string]bool, n)
	for i := 0; i < len(r.hashes) && len(out) < n; i++ {
		idx := (start + i) % len(r.hashes)
		owner := r.owners[idx]
		if seen[owner] {
			continue
		}
		seen[owner] = true
		out = append(out, owner)
	}
	return out
}

// Owner is a convenience wrapper around Lookup(key, 1) for the common
// single-owner (no replication) case.
func (r *Ring) Owner(key string) (string, bool) {
	owners := r.Lookup(key, 1)
	if len(owners) == 0 {
		return "", false
	}
	return owners[0], true
}

// hashKey hashes s to a uniformly-distributed 64-bit ring position.
//
// FNV-1a alone has weak avalanche on inputs that only differ in a
// sequential numeric suffix — exactly the shape of vnode keys like
// "node-2#0".."node-2#149" — which visibly clustered virtual node
// placement in testing (one node ended up ~30% over its fair share).
// Running the raw FNV digest through Murmur3's fmix64 finalizer (a cheap,
// well-known avalanche mix, no extra dependency) fixes that without
// pulling in a whole hash library.
func hashKey(s string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(s)) // fnv.Write never returns an error
	return fmix64(h.Sum64())
}

func fmix64(x uint64) uint64 {
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	x *= 0xc4ceb9fe1a85ec53
	x ^= x >> 33
	return x
}

func dedupeSorted(nodes []string) []string {
	seen := make(map[string]bool, len(nodes))
	out := make([]string, 0, len(nodes))
	for _, n := range nodes {
		if !seen[n] {
			seen[n] = true
			out = append(out, n)
		}
	}
	sort.Strings(out)
	return out
}
