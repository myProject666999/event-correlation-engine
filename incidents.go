package correlator

import "sort"

// ObjectRef identifies an object by kind and name.
type ObjectRef struct {
	Kind string
	Name string
}

// Topology answers object-ownership questions on demand. The caller
// supplies the implementation (the tests provide a fake); the engine calls
// it only while deriving incidents, and memoizes answers within one
// Incidents call.
type Topology interface {
	// NodeOfPod returns the name of the node the named Pod runs on.
	NodeOfPod(pod string) (string, error)
	// OwnersOfPod returns the Pod's owner chain, starting with the direct
	// owner (for example ReplicaSet, then Deployment).
	OwnersOfPod(pod string) ([]ObjectRef, error)
}

// Incident is one group of records sharing a root cause. Symptoms excludes
// the root itself, ordered by first time then object key. Total is the sum
// of the counts of the root and all of its symptoms, i.e. the number of
// raw events represented by the group.
type Incident struct {
	Root     Record
	Symptoms []Record
	Total    int64
}

// Incidents derives event groups from the current records. Nothing is
// cached between calls, so a symptom whose better cause arrives later is
// re-attributed, and removing a supporting event removes the attribution.
//
// Attribution is single-cause: each symptom record picks one cause record
// among all candidates for which some loaded rule holds (relationship
// check succeeds, cause FirstTime not after the symptom's, difference
// within the rule window). The candidate with the latest FirstTime wins;
// ties go to the smallest object key ("Kind/Name"), then to the smallest
// compression key. A root is a record reached by following cause links
// upward until a record has no cause.
//
// A failed topology lookup makes only the dependent rule unsatisfied for
// that record; it never fails Incidents. Distinct failed lookups are
// counted in Metrics.TopologyErrors, and the next Incidents call retries.
func (e *Engine) Incidents() []Incident {
	e.mu.Lock()
	defer e.mu.Unlock()

	recs := e.recordsLocked()
	if len(recs) == 0 {
		return nil
	}

	rc := &relationCache{engine: e}
	byNode := make(map[ruleNode][]int, len(recs))
	for i := range recs {
		n := ruleNode{recs[i].Key.Kind, recs[i].Key.Reason}
		byNode[n] = append(byNode[n], i)
	}
	parent := make([]int, len(recs))
	for i := range recs {
		parent[i] = e.bestCauseLocked(recs, i, byNode, rc)
	}

	// Follow cause links upward to the root. The rule graph is acyclic
	// (LoadRules rejects cycles), so the chain is bounded by the number of
	// rules; the step cap is only a defensive guard against a corrupted
	// state and leaves the walk at the last record visited.
	rootOf := make([]int, len(recs))
	for i := range recs {
		j := i
		for steps := 0; parent[j] >= 0 && steps <= len(e.rules); steps++ {
			j = parent[j]
		}
		rootOf[i] = j
	}

	members := make(map[int][]int, len(recs))
	var roots []int
	for i := range recs {
		r := rootOf[i]
		if _, ok := members[r]; !ok {
			roots = append(roots, r)
		}
		members[r] = append(members[r], i)
	}

	incidents := make([]Incident, 0, len(roots))
	for _, r := range roots {
		inc := Incident{Root: recs[r]}
		for _, m := range members[r] {
			inc.Total += recs[m].Count
			if m != r {
				inc.Symptoms = append(inc.Symptoms, recs[m])
			}
		}
		sort.Slice(inc.Symptoms, func(a, b int) bool {
			return lessRecord(inc.Symptoms[a], inc.Symptoms[b])
		})
		incidents = append(incidents, inc)
	}
	sort.Slice(incidents, func(a, b int) bool {
		return lessRecord(incidents[a].Root, incidents[b].Root)
	})
	return incidents
}

// bestCauseLocked returns the index of the chosen cause of recs[i], or -1.
// byNode indexes every record by its (kind, reason) so each rule only scans
// records that can actually be its cause.
func (e *Engine) bestCauseLocked(recs []Record, i int, byNode map[ruleNode][]int, rc *relationCache) int {
	s := recs[i]
	best := -1
	for _, rule := range e.rules {
		if s.Key.Kind != rule.SymptomKind || s.Key.Reason != rule.SymptomReason {
			continue
		}
		for _, j := range byNode[ruleNode{rule.CauseKind, rule.CauseReason}] {
			if j == i {
				continue
			}
			c := recs[j]
			// The window compares FirstTime of the two records: the cause
			// must not start after the symptom and the difference must fit
			// the window. LastTime cannot be used: a reason that keeps
			// repeating (NodeNotReady) lasts long after the symptoms, so
			// every comparison would fail.
			d := s.FirstTime - c.FirstTime
			if d < 0 || d > rule.WindowSeconds {
				continue
			}
			if !rc.holds(rule, c, s) {
				continue
			}
			if best == -1 || betterCause(c, recs[best]) {
				best = j
			}
		}
	}
	return best
}

// betterCause reports whether candidate c is preferred over cur: later
// FirstTime wins; at equal FirstTime the smallest object key wins, then
// the smallest compression key, so the choice never depends on iteration
// order.
func betterCause(c, cur Record) bool {
	if c.FirstTime != cur.FirstTime {
		return c.FirstTime > cur.FirstTime
	}
	if c.Object() != cur.Object() {
		return c.Object() < cur.Object()
	}
	return lessKey(c.Key, cur.Key)
}

// relationCache memoizes topology answers for one Incidents derivation and
// counts each distinct failed lookup once.
type relationCache struct {
	engine *Engine
	nodes  map[string]nodeLookup
	owners map[string]ownersLookup
}

type nodeLookup struct {
	node string
	ok   bool
}

type ownersLookup struct {
	owners []ObjectRef
	ok     bool
}

func (rc *relationCache) podNode(pod string) (string, bool) {
	if rc.nodes == nil {
		rc.nodes = make(map[string]nodeLookup)
	}
	if l, seen := rc.nodes[pod]; seen {
		return l.node, l.ok
	}
	node, err := rc.engine.topo.NodeOfPod(pod)
	if err != nil {
		rc.engine.topologyErrorLocked("node-of-pod", ObjectRef{Kind: "Pod", Name: pod}, err)
		rc.nodes[pod] = nodeLookup{}
		return "", false
	}
	rc.nodes[pod] = nodeLookup{node: node, ok: true}
	return node, true
}

func (rc *relationCache) podOwners(pod string) ([]ObjectRef, bool) {
	if rc.owners == nil {
		rc.owners = make(map[string]ownersLookup)
	}
	if l, seen := rc.owners[pod]; seen {
		return l.owners, l.ok
	}
	owners, err := rc.engine.topo.OwnersOfPod(pod)
	if err != nil {
		rc.engine.topologyErrorLocked("owners-of-pod", ObjectRef{Kind: "Pod", Name: pod}, err)
		rc.owners[pod] = ownersLookup{}
		return nil, false
	}
	rc.owners[pod] = ownersLookup{owners: owners, ok: true}
	return owners, true
}

func (rc *relationCache) holds(rule Rule, cause, symptom Record) bool {
	if rc.engine.topo == nil {
		return false
	}
	switch rule.Relation {
	case RelationPodRunsOnNode:
		node, ok := rc.podNode(symptom.Key.Name)
		return ok && node == cause.Key.Name
	case RelationPodOwner:
		owners, ok := rc.podOwners(cause.Key.Name)
		if !ok {
			return false
		}
		for _, o := range owners {
			if o.Kind == symptom.Key.Kind && o.Name == symptom.Key.Name {
				return true
			}
		}
	}
	return false
}

// topologyErrorLocked records a failed lookup. It logs the rule and object
// key plus reason and count only — never the event message.
func (e *Engine) topologyErrorLocked(rule string, obj ObjectRef, err error) {
	e.m.TopologyErrors++
	e.logf("topology lookup failed: rule=%s object=%s/%s err=%v", rule, obj.Kind, obj.Name, err)
}
