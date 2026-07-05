package ring

import (
	"fmt"
	"math"
	"testing"
)

func fiveNodes() []string {
	return []string{"node-1", "node-2", "node-3", "node-4", "node-5"}
}

func randomKeys(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%08d", i)
	}
	return keys
}

func TestLookupReturnsDistinctPhysicalNodes(t *testing.T) {
	r := Build(fiveNodes(), DefaultVirtualNodes)

	for _, key := range randomKeys(1000) {
		owners := r.Lookup(key, 3)
		if len(owners) != 3 {
			t.Fatalf("Lookup(%q, 3) returned %d owners, want 3", key, len(owners))
		}
		seen := make(map[string]bool)
		for _, o := range owners {
			if seen[o] {
				t.Fatalf("Lookup(%q, 3) returned duplicate owner %q: %v", key, o, owners)
			}
			seen[o] = true
		}
	}
}

func TestLookupCappedAtNodeCount(t *testing.T) {
	r := Build(fiveNodes(), DefaultVirtualNodes)
	owners := r.Lookup("some-key", 100)
	if len(owners) != 5 {
		t.Fatalf("Lookup with n=100 over 5 nodes returned %d owners, want 5", len(owners))
	}
}

func TestOwnerDeterministic(t *testing.T) {
	r := Build(fiveNodes(), DefaultVirtualNodes)
	owner1, ok1 := r.Owner("stable-key")
	owner2, ok2 := r.Owner("stable-key")
	if !ok1 || !ok2 || owner1 != owner2 {
		t.Fatalf("Owner(%q) not deterministic: %q(%v) vs %q(%v)", "stable-key", owner1, ok1, owner2, ok2)
	}
}

func TestEmptyRing(t *testing.T) {
	r := Build(nil, DefaultVirtualNodes)
	if _, ok := r.Owner("k"); ok {
		t.Fatal("Owner on empty ring: want not found")
	}
	if got := r.Lookup("k", 3); got != nil {
		t.Fatalf("Lookup on empty ring = %v, want nil", got)
	}
}

func TestDuplicateNodesDeduped(t *testing.T) {
	r := Build([]string{"a", "a", "b"}, DefaultVirtualNodes)
	if len(r.Nodes()) != 2 {
		t.Fatalf("Nodes() = %v, want 2 distinct nodes", r.Nodes())
	}
}

// TestLoadBalanceAcrossNodes checks that with ~150 virtual nodes per
// physical node, primary ownership of a large random keyspace is roughly
// even — the direct payoff of virtual nodes over a naive single-hash-per-
// node ring (PLAN.md §11 Q2).
func TestLoadBalanceAcrossNodes(t *testing.T) {
	nodes := fiveNodes()
	r := Build(nodes, DefaultVirtualNodes)

	const numKeys = 100_000
	counts := make(map[string]int)
	for _, key := range randomKeys(numKeys) {
		owner, _ := r.Owner(key)
		counts[owner]++
	}

	expected := float64(numKeys) / float64(len(nodes))
	for _, node := range nodes {
		got := float64(counts[node])
		deviation := math.Abs(got-expected) / expected
		// 150 vnodes keeps stddev well under 15% of the mean at this
		// sample size; a generous but meaningful bound.
		if deviation > 0.15 {
			t.Errorf("node %s owns %d/%d keys (%.1f%% deviation from even split), want <=15%%",
				node, counts[node], numKeys, deviation*100)
		}
	}
}

// TestReshuffleOnNodeRemoval is the M2 acceptance test from PLAN.md:
// "removing 1 of 5 nodes remaps ~20% of keys, not ~80%." This is the
// entire pitch of consistent hashing over hash(key) % N.
func TestReshuffleOnNodeRemoval(t *testing.T) {
	before := Build(fiveNodes(), DefaultVirtualNodes)
	after := Build([]string{"node-1", "node-2", "node-3", "node-4"}, DefaultVirtualNodes) // node-5 removed

	keys := randomKeys(100_000)
	remapped := 0
	for _, key := range keys {
		ownerBefore, _ := before.Owner(key)
		ownerAfter, _ := after.Owner(key)
		if ownerBefore != ownerAfter {
			remapped++
		}
	}

	fraction := float64(remapped) / float64(len(keys))
	t.Logf("removing 1 of 5 nodes remapped %.1f%% of keys (theoretical minimum ~20%%)", fraction*100)

	// Every key owned by the removed node MUST move (that's unavoidable —
	// its data has to go somewhere); consistent hashing's guarantee is
	// that keys owned by the OTHER four nodes do not move. So the total
	// remapped fraction should sit close to 1/5, with headroom for vnode
	// placement variance, and stay far below the ~80% a modulo scheme
	// would produce.
	if fraction < 0.10 || fraction > 0.35 {
		t.Errorf("reshuffle fraction = %.3f, want roughly in [0.10, 0.35] (theoretical ~0.20)", fraction)
	}
}

// TestReshuffleOnNodeAddition mirrors the removal test for the join path:
// adding a 6th node should pull roughly 1/6 of keys onto it, leaving the
// other five's existing assignments untouched.
func TestReshuffleOnNodeAddition(t *testing.T) {
	before := Build(fiveNodes(), DefaultVirtualNodes)
	after := Build(append(fiveNodes(), "node-6"), DefaultVirtualNodes)

	keys := randomKeys(100_000)
	remapped := 0
	for _, key := range keys {
		ownerBefore, _ := before.Owner(key)
		ownerAfter, _ := after.Owner(key)
		if ownerBefore != ownerAfter {
			remapped++
		}
	}

	fraction := float64(remapped) / float64(len(keys))
	t.Logf("adding a 6th node remapped %.1f%% of keys (theoretical minimum ~1/6 = 16.7%%)", fraction*100)

	if fraction < 0.08 || fraction > 0.30 {
		t.Errorf("reshuffle fraction = %.3f, want roughly in [0.08, 0.30] (theoretical ~0.167)", fraction)
	}
}

// TestRemoveThenReAddRestoresMapping documents an important non-guarantee:
// removing then re-adding the same node restores an IDENTICAL mapping,
// because Build is a pure function of its node-address input — there is
// no hidden state (like insertion order) influencing placement.
func TestRemoveThenReAddRestoresMapping(t *testing.T) {
	original := Build(fiveNodes(), DefaultVirtualNodes)
	withoutOne := Build([]string{"node-1", "node-2", "node-3", "node-4"}, DefaultVirtualNodes)
	restored := Build(fiveNodes(), DefaultVirtualNodes)
	_ = withoutOne

	for _, key := range randomKeys(1000) {
		o1, _ := original.Owner(key)
		o2, _ := restored.Owner(key)
		if o1 != o2 {
			t.Fatalf("Owner(%q) changed after remove+re-add: %q vs %q", key, o1, o2)
		}
	}
}
