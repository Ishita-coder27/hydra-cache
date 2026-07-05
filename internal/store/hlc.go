package store

import (
	"sync"
	"time"
)

// Version is a hybrid logical clock timestamp: (wall-clock millis, node id).
// It gives every write a total order that never goes backwards even if the
// system clock jumps or two nodes tie on wall-clock time — the ordering
// HydraCache's last-write-wins conflict resolution (M6) is built on.
//
// A single node only ever produces monotonically increasing Versions from
// its own Clock; comparing Versions across nodes is what M6's replication
// layer adds.
type Version struct {
	Ms   int64
	Node uint16
}

// Less reports whether v sorts before other: higher Ms wins; ties break on
// Node id so two coordinators writing in the same millisecond still get a
// deterministic total order.
func (v Version) Less(other Version) bool {
	if v.Ms != other.Ms {
		return v.Ms < other.Ms
	}
	return v.Node < other.Node
}

// Clock produces monotonically increasing Versions for one node, even
// across repeated calls within the same millisecond or a backwards jump in
// wall-clock time (NTP correction, VM pause, etc.) — it ratchets forward
// from the last value it handed out rather than trusting time.Now() alone.
type Clock struct {
	mu     sync.Mutex
	nodeID uint16
	lastMs int64
}

// NewClock returns a Clock stamping Versions with the given node id.
func NewClock(nodeID uint16) *Clock {
	return &Clock{nodeID: nodeID}
}

// Now returns the next Version from this clock. It never returns a Version
// less than or equal to the last one it returned.
func (c *Clock) Now() Version {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now().UnixMilli()
	if now <= c.lastMs {
		now = c.lastMs + 1
	}
	c.lastMs = now
	return Version{Ms: now, Node: c.nodeID}
}
