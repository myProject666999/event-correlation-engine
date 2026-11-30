package correlator

import (
	"sort"
)

// Relation is how a symptom object relates to the cause object.
type Relation int

const (
	// RelationNone is the zero value; such a rule never matches.
	RelationNone Relation = iota
	// RelationPodRunsOnNode: the symptom object is a Pod that runs on the
	// node named by the cause event.
	RelationPodRunsOnNode
	// RelationPodOwner: the symptom object is an owner of the Pod named by
	// the cause event, at any level of the owner chain
	// (Pod -> ReplicaSet -> Deployment).
	RelationPodOwner
)

// Rule is one configured causal rule: a record of the cause kind/reason,
// followed within WindowSeconds by a record of the symptom kind/reason
// whose object is related to the cause object by Relation, makes the
// symptom record a child of the cause record.
//
// The window is measured between the two records' FirstTime values (the
// cause must not start later than the symptom). Using LastTime would fail
// for reasons that keep repeating — a node that stays NotReady long after
// all its Pods were evicted would appear to "cause" earlier events.
type Rule struct {
	Name          string
	CauseKind     string
	CauseReason   string
	SymptomKind   string
	SymptomReason string
	Relation      Relation
	WindowSeconds int64
}

// LoadRules replaces the whole rule set. If the rules contain a cycle
// (following cause -> symptom edges over (kind, reason) nodes), the batch
// is rejected with a *CycleError naming the rules on a cycle, and the
// previously loaded rules stay in effect.
func (e *Engine) LoadRules(rules []Rule) error {
	if cyc := findCycle(rules); cyc != nil {
		return &CycleError{Rules: cyc}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.rules = append([]Rule(nil), rules...)
	return nil
}

// Rules returns a copy of the currently loaded rules.
func (e *Engine) Rules() []Rule {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]Rule(nil), e.rules...)
}

type ruleNode struct {
	kind   string
	reason string
}

type ruleEdge struct {
	from, to ruleNode
	name     string
}

// findCycle returns the names of the rules on one cycle, in edge order on
// that cycle, or nil when the rule graph is acyclic. The search is
// deterministic: nodes and edges are visited in sorted order.
func findCycle(rules []Rule) []string {
	nodes := make(map[ruleNode]bool)
	var edges []ruleEdge
	adj := make(map[ruleNode][]ruleEdge)
	for _, r := range rules {
		from := ruleNode{r.CauseKind, r.CauseReason}
		to := ruleNode{r.SymptomKind, r.SymptomReason}
		edges = append(edges, ruleEdge{from: from, to: to, name: r.Name})
		adj[from] = append(adj[from], ruleEdge{from: from, to: to, name: r.Name})
		nodes[from] = true
		nodes[to] = true
	}

	order := make([]ruleNode, 0, len(nodes))
	for n := range nodes {
		order = append(order, n)
	}
	sort.Slice(order, func(i, j int) bool {
		if order[i].kind != order[j].kind {
			return order[i].kind < order[j].kind
		}
		return order[i].reason < order[j].reason
	})
	for _, es := range adj {
		sort.Slice(es, func(i, j int) bool {
			if es[i].to.kind != es[j].to.kind {
				return es[i].to.kind < es[j].to.kind
			}
			if es[i].to.reason != es[j].to.reason {
				return es[i].to.reason < es[j].to.reason
			}
			return es[i].name < es[j].name
		})
	}

	const (
		white = 0
		gray  = 1
		black = 2
	)
	color := make(map[ruleNode]int, len(nodes))
	var path []ruleEdge
	onPath := make(map[ruleNode]int, len(nodes)) // node -> index in path

	var visit func(n ruleNode) []string
	visit = func(n ruleNode) []string {
		color[n] = gray
		onPath[n] = len(path)
		for _, ed := range adj[n] {
			switch color[ed.to] {
			case gray:
				// Back edge: the cycle is path[start:] plus ed.
				start := onPath[ed.to]
				names := make([]string, 0, len(path)-start+1)
				for _, pe := range path[start:] {
					names = append(names, pe.name)
				}
				names = append(names, ed.name)
				return names
			case white:
				path = append(path, ed)
				if cyc := visit(ed.to); cyc != nil {
					return cyc
				}
				path = path[:len(path)-1]
			}
		}
		delete(onPath, n)
		color[n] = black
		return nil
	}

	for _, n := range order {
		if color[n] == white {
			if cyc := visit(n); cyc != nil {
				return cyc
			}
		}
	}
	return nil
}
