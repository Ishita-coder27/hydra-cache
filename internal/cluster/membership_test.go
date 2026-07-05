package cluster

import (
	"testing"
	"time"
)

func TestNewSeedsAllAlive(t *testing.T) {
	m := New("a", []string{"a", "b", "c"})
	addrs := m.AliveAddrs()
	if len(addrs) != 3 {
		t.Fatalf("AliveAddrs() = %v, want 3 entries", addrs)
	}
}

func TestMergeHigherIncarnationWinsRegardlessOfState(t *testing.T) {
	m := New("self", []string{"self", "peer"})

	// peer is ALIVE at incarnation 0; a DEAD claim at incarnation 0 should
	// win (equal incarnation, higher state rank)...
	if changed := m.Merge(Member{Addr: "peer", Incarnation: 0, State: Dead}); !changed {
		t.Fatal("Merge(DEAD @ same incarnation): want changed=true")
	}
	// ...but a later ALIVE claim at a HIGHER incarnation must override the
	// DEAD verdict — this is what lets a node recover from a false
	// suspicion after a restart bumps its incarnation.
	if changed := m.Merge(Member{Addr: "peer", Incarnation: 1, State: Alive}); !changed {
		t.Fatal("Merge(ALIVE @ higher incarnation): want changed=true (higher incarnation always wins)")
	}
	got := m.Snapshot()
	found := false
	for _, mem := range got {
		if mem.Addr == "peer" {
			found = true
			if mem.State != Alive || mem.Incarnation != 1 {
				t.Fatalf("peer = %+v, want State=Alive Incarnation=1", mem)
			}
		}
	}
	if !found {
		t.Fatal("peer not found in snapshot")
	}
}

func TestMergeStaleIncarnationIgnored(t *testing.T) {
	m := New("self", []string{"self", "peer"})
	m.Merge(Member{Addr: "peer", Incarnation: 5, State: Alive})

	if changed := m.Merge(Member{Addr: "peer", Incarnation: 3, State: Dead}); changed {
		t.Fatal("Merge with a lower incarnation: want changed=false (stale update ignored)")
	}
}

func TestMergeStateRankAtEqualIncarnation(t *testing.T) {
	m := New("self", []string{"self", "peer"})

	// ALIVE -> SUSPECT at the same incarnation: SUSPECT wins (higher rank).
	if changed := m.Merge(Member{Addr: "peer", Incarnation: 0, State: Suspect}); !changed {
		t.Fatal("ALIVE->SUSPECT same incarnation: want changed=true")
	}
	// SUSPECT -> ALIVE at the same incarnation must NOT win — a stale
	// ALIVE claim (e.g. an old gossip packet arriving late) must not
	// silently undo a suspicion that's already been raised.
	if changed := m.Merge(Member{Addr: "peer", Incarnation: 0, State: Alive}); changed {
		t.Fatal("SUSPECT->ALIVE same incarnation: want changed=false (must not downgrade)")
	}
	// SUSPECT -> DEAD at the same incarnation wins (higher rank still).
	if changed := m.Merge(Member{Addr: "peer", Incarnation: 0, State: Dead}); !changed {
		t.Fatal("SUSPECT->DEAD same incarnation: want changed=true")
	}
}

func TestSelfRefutationBumpsIncarnationAndStaysAlive(t *testing.T) {
	m := New("self", []string{"self", "peer"})

	// Someone (wrongly) suspects us at our current incarnation (0).
	changed := m.Merge(Member{Addr: "self", Incarnation: 0, State: Suspect})
	if !changed {
		t.Fatal("self-suspicion: want changed=true (refutation)")
	}

	self := m.Self()
	if self.State != Alive {
		t.Fatalf("after self-refutation, State = %v, want Alive", self.State)
	}
	if self.Incarnation != 1 {
		t.Fatalf("after self-refutation, Incarnation = %d, want 1 (bumped past the suspicion)", self.Incarnation)
	}

	// A second, even worse claim (DEAD) at the incarnation we just
	// refuted must ALSO be refuted, bumping us again.
	m.Merge(Member{Addr: "self", Incarnation: 1, State: Dead})
	self = m.Self()
	if self.State != Alive || self.Incarnation != 2 {
		t.Fatalf("after second self-refutation, self = %+v, want {Alive, incarnation 2}", self)
	}
}

func TestSelfRefutationIgnoresStaleSuspicion(t *testing.T) {
	m := New("self", []string{"self", "peer"})
	m.Merge(Member{Addr: "self", Incarnation: 0, State: Suspect}) // bumps self to incarnation 1

	// A stale suspicion at incarnation 0 (already superseded) must not
	// cause another bump.
	changed := m.Merge(Member{Addr: "self", Incarnation: 0, State: Suspect})
	if changed {
		t.Fatal("stale self-suspicion at an already-superseded incarnation: want changed=false")
	}
	if self := m.Self(); self.Incarnation != 1 {
		t.Fatalf("Incarnation = %d, want unchanged at 1", self.Incarnation)
	}
}

func TestSuspectUsesLastKnownIncarnation(t *testing.T) {
	m := New("self", []string{"self", "peer"})
	m.Merge(Member{Addr: "peer", Incarnation: 3, State: Alive})

	if changed := m.Suspect("peer"); !changed {
		t.Fatal("Suspect(peer): want changed=true")
	}
	got := m.Snapshot()
	for _, mem := range got {
		if mem.Addr == "peer" {
			if mem.Incarnation != 3 {
				t.Fatalf("Suspect() incarnation = %d, want 3 (preserved from last known)", mem.Incarnation)
			}
			if mem.State != Suspect {
				t.Fatalf("state = %v, want Suspect", mem.State)
			}
		}
	}
}

func TestSuspectUnknownAddrIsNoOp(t *testing.T) {
	m := New("self", []string{"self"})
	if changed := m.Suspect("ghost"); changed {
		t.Fatal("Suspect on an unknown address: want changed=false")
	}
}

func TestCheckSuspectTimeoutsPromotesToDeadAfterDeadline(t *testing.T) {
	m := New("self", []string{"self", "peer"})
	m.Suspect("peer")

	if changed := m.CheckSuspectTimeouts(time.Hour); len(changed) != 0 {
		t.Fatalf("CheckSuspectTimeouts before deadline: want no changes, got %v", changed)
	}

	time.Sleep(5 * time.Millisecond)
	changed := m.CheckSuspectTimeouts(1 * time.Millisecond)
	if len(changed) != 1 || changed[0] != "peer" {
		t.Fatalf("CheckSuspectTimeouts after deadline = %v, want [peer]", changed)
	}

	got := m.AliveAddrs()
	for _, a := range got {
		if a == "peer" {
			t.Fatal("peer still ALIVE after suspicion timeout promoted it to DEAD")
		}
	}
}

func TestCheckSuspectTimeoutsIgnoresRefutedMembers(t *testing.T) {
	m := New("self", []string{"self", "peer"})
	m.Suspect("peer")
	time.Sleep(5 * time.Millisecond)

	// peer refutes the suspicion before the sweep runs.
	m.Merge(Member{Addr: "peer", Incarnation: 1, State: Alive})

	changed := m.CheckSuspectTimeouts(1 * time.Millisecond)
	if len(changed) != 0 {
		t.Fatalf("CheckSuspectTimeouts after refutation: want no changes, got %v", changed)
	}
}

func TestRecentEventsMostRecentFirst(t *testing.T) {
	m := New("self", []string{"self"})
	m.Merge(Member{Addr: "a", Incarnation: 0, State: Alive})
	m.Merge(Member{Addr: "b", Incarnation: 0, State: Alive})
	m.Merge(Member{Addr: "a", Incarnation: 0, State: Suspect}) // touch "a" again -> should move to front

	events := m.RecentEvents(2)
	if len(events) != 2 || events[0].Addr != "a" {
		t.Fatalf("RecentEvents(2) = %v, want [a, ...] with a first (most recently changed)", events)
	}
}

func TestPeersExcludesSelf(t *testing.T) {
	m := New("self", []string{"self", "a", "b"})
	peers := m.Peers()
	if len(peers) != 2 {
		t.Fatalf("Peers() = %v, want 2 entries (excluding self)", peers)
	}
	for _, p := range peers {
		if p == "self" {
			t.Fatal("Peers() included self")
		}
	}
}
