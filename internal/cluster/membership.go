// Package cluster implements SWIM-lite membership: nodes probe each other,
// disseminate suspicion epidemically via gossip, and converge on a shared
// view of who's alive — without a central health checker (PLAN.md §4.7).
//
// This file is the pure state machine: given a Member update, decide
// whether it supersedes what we already believe, with no networking
// involved. That split is deliberate — the precedence rules (incarnation
// beats state, DEAD beats SUSPECT beats ALIVE at equal incarnation, a
// node can only raise its OWN incarnation) are the actual substance of
// SWIM and are fully unit-testable without a single socket.
package cluster

import (
	"sort"
	"sync"
	"time"
)

// State is a member's believed liveness, in the SWIM sense: SUSPECT is not
// "probably dead", it's "unconfirmed — dissemination and a timeout will
// resolve it one way or the other."
type State int

const (
	Alive State = iota
	Suspect
	Dead
)

func (s State) String() string {
	switch s {
	case Alive:
		return "ALIVE"
	case Suspect:
		return "SUSPECT"
	case Dead:
		return "DEAD"
	default:
		return "UNKNOWN"
	}
}

// rank orders states for same-incarnation comparisons: DEAD > SUSPECT >
// ALIVE. A dropped UDP packet reporting DEAD must not be undone by a
// stale ALIVE arriving later at the same incarnation.
func (s State) rank() int {
	switch s {
	case Dead:
		return 2
	case Suspect:
		return 1
	default:
		return 0
	}
}

// Member is the gossiped unit: who, what incarnation, what state. It is
// deliberately tiny and JSON-friendly — this is exactly what rides on
// every PING/ACK packet (PLAN.md §4.7's "≤5 recent membership events").
type Member struct {
	Addr        string
	Incarnation uint64
	State       State
}

// supersedes reports whether incoming should replace current, per SWIM's
// precedence: a higher incarnation always wins regardless of state
// (that's what makes self-refutation work — see Merge); at equal
// incarnation, the higher-ranked state wins.
func supersedes(current, incoming Member) bool {
	if incoming.Incarnation != current.Incarnation {
		return incoming.Incarnation > current.Incarnation
	}
	return incoming.State.rank() > current.State.rank()
}

type record struct {
	Member
	changedAt time.Time
}

// Membership tracks this node's current belief about every member it
// knows of, including itself. All mutation goes through Merge, which
// applies SWIM's precedence rules and reports whether anything actually
// changed — callers (the Gossiper) use that to decide what to
// re-disseminate and when to rebuild the hash ring.
type Membership struct {
	mu      sync.Mutex
	self    string
	members map[string]*record
	// recentOrder holds addrs most-recently-changed first; RecentEvents
	// reads off the front. A bounded ring rather than a decaying send
	// counter per PLAN.md §4.7 — simpler, and sufficient dissemination
	// at the cluster sizes this project targets.
	recentOrder []string
}

// New creates a Membership for node self, seeded with self and every
// address in seeds as an initial (optimistic) ALIVE at incarnation 0.
// Probing will correct any seed that's actually unreachable — this
// mirrors PLAN.md's staged bootstrap: static membership now, a real JOIN
// protocol in M5.
func New(self string, seeds []string) *Membership {
	m := &Membership{
		self:    self,
		members: make(map[string]*record),
	}
	m.upsertLocked(Member{Addr: self, Incarnation: 0, State: Alive})
	for _, addr := range seeds {
		if addr == self {
			continue
		}
		m.upsertLocked(Member{Addr: addr, Incarnation: 0, State: Alive})
	}
	return m
}

func (m *Membership) upsertLocked(mem Member) {
	m.members[mem.Addr] = &record{Member: mem, changedAt: time.Now()}
	m.touchRecentLocked(mem.Addr)
}

func (m *Membership) touchRecentLocked(addr string) {
	for i, a := range m.recentOrder {
		if a == addr {
			m.recentOrder = append(m.recentOrder[:i], m.recentOrder[i+1:]...)
			break
		}
	}
	m.recentOrder = append([]string{addr}, m.recentOrder...)
}

// Merge applies an incoming Member observation (from a gossip packet, a
// probe failure, or a suspicion timeout) and reports whether it changed
// this node's belief.
//
// Self-refutation lives here: if the incoming update is about THIS node
// and claims a non-ALIVE state at an incarnation >= what we've broadcast
// so far, that's someone else (mistakenly) suspecting or declaring us
// dead. We bump our own incarnation past theirs and re-assert ALIVE —
// the higher incarnation guarantees that assertion wins everywhere it
// propagates, which is the entire mechanism that lets a node recover from
// a false suspicion (e.g. one dropped probe) without operator
// intervention.
func (m *Membership) Merge(incoming Member) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	if incoming.Addr == m.self && incoming.State != Alive {
		self := m.members[m.self]
		if incoming.Incarnation >= self.Incarnation {
			refuted := Member{Addr: m.self, Incarnation: incoming.Incarnation + 1, State: Alive}
			m.upsertLocked(refuted)
			return true
		}
		return false // stale suspicion about us at an incarnation we've already superseded
	}

	cur, ok := m.members[incoming.Addr]
	if !ok {
		m.upsertLocked(incoming)
		return true
	}
	if supersedes(cur.Member, incoming) {
		m.upsertLocked(incoming)
		return true
	}
	return false
}

// Suspect records that this node's own probing failed to reach addr,
// using addr's last-known incarnation (a suspector never invents an
// incarnation for someone else — only the subject can raise its own). A
// no-op if addr is unknown or already at least as bad as Suspect.
func (m *Membership) Suspect(addr string) bool {
	m.mu.Lock()
	cur, ok := m.members[addr]
	m.mu.Unlock()
	if !ok {
		return false
	}
	return m.Merge(Member{Addr: addr, Incarnation: cur.Incarnation, State: Suspect})
}

// CheckSuspectTimeouts scans for members that have been SUSPECT for
// longer than timeout and promotes them to DEAD, returning the addrs that
// changed. The Gossiper calls this on a periodic sweep — this is the
// "SUSPECT unrefuted for N seconds -> DEAD" half of SWIM; the other half
// (refutation) is Merge's self-refutation path above.
func (m *Membership) CheckSuspectTimeouts(timeout time.Duration) []string {
	m.mu.Lock()
	var toPromote []Member
	now := time.Now()
	for addr, rec := range m.members {
		if rec.State == Suspect && now.Sub(rec.changedAt) >= timeout {
			toPromote = append(toPromote, Member{Addr: addr, Incarnation: rec.Incarnation, State: Dead})
		}
	}
	m.mu.Unlock()

	var changed []string
	for _, mem := range toPromote {
		if m.Merge(mem) {
			changed = append(changed, mem.Addr)
		}
	}
	return changed
}

// AliveAddrs returns the sorted addresses this node currently believes
// are ALIVE (including itself, if it hasn't refuted itself into a
// different bug entirely).
func (m *Membership) AliveAddrs() []string {
	m.mu.Lock()
	defer m.mu.Unlock()

	out := make([]string, 0, len(m.members))
	for addr, rec := range m.members {
		if rec.State == Alive {
			out = append(out, addr)
		}
	}
	sort.Strings(out)
	return out
}

// Snapshot returns every member this node knows about, regardless of
// state — used by tests and by /status-style introspection (M7).
func (m *Membership) Snapshot() []Member {
	m.mu.Lock()
	defer m.mu.Unlock()

	out := make([]Member, 0, len(m.members))
	for _, rec := range m.members {
		out = append(out, rec.Member)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Addr < out[j].Addr })
	return out
}

// Peers returns every known address except self, regardless of state —
// the candidate pool the Gossiper probes and recruits helpers from.
func (m *Membership) Peers() []string {
	m.mu.Lock()
	defer m.mu.Unlock()

	out := make([]string, 0, len(m.members))
	for addr := range m.members {
		if addr != m.self {
			out = append(out, addr)
		}
	}
	sort.Strings(out)
	return out
}

// RecentEvents returns up to max of the most recently changed Members,
// most-recent first — what a Gossiper piggybacks onto each outgoing
// packet so information disseminates epidemically instead of requiring
// every node to directly probe every other node.
func (m *Membership) RecentEvents(max int) []Member {
	m.mu.Lock()
	defer m.mu.Unlock()

	if max > len(m.recentOrder) {
		max = len(m.recentOrder)
	}
	out := make([]Member, 0, max)
	for _, addr := range m.recentOrder[:max] {
		if rec, ok := m.members[addr]; ok {
			out = append(out, rec.Member)
		}
	}
	return out
}

// Self returns this node's own current Member record.
func (m *Membership) Self() Member {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.members[m.self].Member
}
