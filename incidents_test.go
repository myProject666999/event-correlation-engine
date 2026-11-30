package correlator_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	correlator "event-correlation-engine"
)

// fakeTopology implements correlator.Topology with in-memory data.
type fakeTopology struct {
	podNode   map[string]string
	podOwners map[string][]correlator.ObjectRef
	nodeErr   map[string]error
	ownerErr  map[string]error
	nodeCalls int
	ownCalls  int
}

func newFakeTopology() *fakeTopology {
	return &fakeTopology{
		podNode:   make(map[string]string),
		podOwners: make(map[string][]correlator.ObjectRef),
		nodeErr:   make(map[string]error),
		ownerErr:  make(map[string]error),
	}
}

func (f *fakeTopology) node(pod, node string) *fakeTopology {
	f.podNode[pod] = node
	return f
}

func (f *fakeTopology) owners(pod string, refs ...correlator.ObjectRef) *fakeTopology {
	f.podOwners[pod] = refs
	return f
}

func (f *fakeTopology) failNode(pod string, err error) *fakeTopology {
	f.nodeErr[pod] = err
	return f
}

func (f *fakeTopology) failOwners(pod string, err error) *fakeTopology {
	f.ownerErr[pod] = err
	return f
}

func (f *fakeTopology) NodeOfPod(pod string) (string, error) {
	f.nodeCalls++
	if err, ok := f.nodeErr[pod]; ok {
		return "", err
	}
	node, ok := f.podNode[pod]
	if !ok {
		return "", fmt.Errorf("pod %q unknown", pod)
	}
	return node, nil
}

func (f *fakeTopology) OwnersOfPod(pod string) ([]correlator.ObjectRef, error) {
	f.ownCalls++
	if err, ok := f.ownerErr[pod]; ok {
		return nil, err
	}
	return f.podOwners[pod], nil
}

func nodeRule() correlator.Rule {
	return correlator.Rule{
		Name:          "node-not-ready",
		CauseKind:     "Node",
		CauseReason:   "NodeNotReady",
		SymptomKind:   "Pod",
		SymptomReason: "Evicted",
		Relation:      correlator.RelationPodRunsOnNode,
		WindowSeconds: 120,
	}
}

func deployRule() correlator.Rule {
	return correlator.Rule{
		Name:          "evicted-unavailable",
		CauseKind:     "Pod",
		CauseReason:   "Evicted",
		SymptomKind:   "Deployment",
		SymptomReason: "MinimumReplicasUnavailable",
		Relation:      correlator.RelationPodOwner,
		WindowSeconds: 300,
	}
}

func newEngine(t *testing.T, topo correlator.Topology) *correlator.Engine {
	t.Helper()
	e := correlator.New(correlator.Config{Topology: topo})
	if err := e.LoadRules([]correlator.Rule{nodeRule(), deployRule()}); err != nil {
		t.Fatalf("LoadRules: %v", err)
	}
	return e
}

// scenario builds the reference scenario from the task description.
func scenario(t *testing.T) (*correlator.Engine, *fakeTopology) {
	t.Helper()
	topo := newFakeTopology().
		node("web-1", "n1").
		node("web-2", "n1").
		node("web-3", "n2").
		owners("web-1", correlator.ObjectRef{Kind: "ReplicaSet", Name: "web-rs"}, correlator.ObjectRef{Kind: "Deployment", Name: "web"}).
		owners("web-2", correlator.ObjectRef{Kind: "ReplicaSet", Name: "web-rs"}, correlator.ObjectRef{Kind: "Deployment", Name: "web"}).
		owners("web-3", correlator.ObjectRef{Kind: "ReplicaSet", Name: "web-rs"}, correlator.ObjectRef{Kind: "Deployment", Name: "web"})
	return newEngine(t, topo), topo
}

func scenarioEvents() []correlator.Event {
	return []correlator.Event{
		ev(100, "Node", "n1", "NodeNotReady", "node n1 not ready"),
		ev(140, "Node", "n1", "NodeNotReady", "node n1 not ready"),
		ev(500, "Node", "n1", "NodeNotReady", "node n1 not ready"),
		ev(130, "Pod", "web-1", "Evicted", "pod web-1 evicted"),
		ev(190, "Pod", "web-2", "Evicted", "pod web-2 evicted"),
		ev(195, "Pod", "web-3", "Evicted", "pod web-3 evicted"),
		ev(200, "Deployment", "web", "MinimumReplicasUnavailable", "deployment web unavailable"),
	}
}

// incidentView is a comparable rendering of one incident.
type incidentView struct {
	Root     string
	RootTime int64
	Count    int64
	Symptoms []string
	Total    int64
}

func view(incs []correlator.Incident) []incidentView {
	out := make([]incidentView, 0, len(incs))
	for _, inc := range incs {
		v := incidentView{
			Root:     inc.Root.Object() + "/" + inc.Root.Key.Reason,
			RootTime: inc.Root.FirstTime,
			Count:    inc.Root.Count,
			Total:    inc.Total,
		}
		for _, s := range inc.Symptoms {
			v.Symptoms = append(v.Symptoms, s.Object()+"/"+s.Key.Reason)
		}
		out = append(out, v)
	}
	return out
}

func TestScenario(t *testing.T) {
	e, _ := scenario(t)
	mustAdd(t, e, scenarioEvents()...)

	recs := e.Records()
	if len(recs) != 5 {
		t.Fatalf("want 5 records, got %d: %+v", len(recs), recs)
	}
	var nodeRec correlator.Record
	for _, r := range recs {
		if r.Key.Kind == "Node" {
			nodeRec = r
		}
	}
	if nodeRec.Count != 3 || nodeRec.FirstTime != 100 || nodeRec.LastTime != 500 {
		t.Fatalf("node record = %+v", nodeRec)
	}

	got := view(e.Incidents())
	want := []incidentView{
		{
			Root: "Node/n1/NodeNotReady", RootTime: 100, Count: 3,
			Symptoms: []string{"Pod/web-1/Evicted", "Pod/web-2/Evicted"},
			Total:    5,
		},
		{
			Root: "Pod/web-3/Evicted", RootTime: 195, Count: 1,
			Symptoms: []string{"Deployment/web/MinimumReplicasUnavailable"},
			Total:    2,
		},
	}
	if fmt.Sprintf("%+v", got) != fmt.Sprintf("%+v", want) {
		t.Fatalf("incidents =\n%+v\nwant\n%+v", got, want)
	}
	if len(got) != 2 {
		t.Fatalf("want 2 incidents, got %d", len(got))
	}
}

func TestScenarioSymptomFirst(t *testing.T) {
	e, _ := scenario(t)
	// Symptoms first, causes later.
	evs := scenarioEvents()
	for i := len(evs) - 1; i >= 0; i-- {
		if err := e.Add(evs[i]); err != nil {
			t.Fatal(err)
		}
	}
	got := view(e.Incidents())
	if len(got) != 2 || got[0].Root != "Node/n1/NodeNotReady" || got[1].Root != "Pod/web-3/Evicted" {
		t.Fatalf("incidents = %+v", got)
	}
	if got[0].Total != 5 || got[1].Total != 2 {
		t.Fatalf("totals = %+v", got)
	}
}

func TestReattributionWhenBetterCauseArrives(t *testing.T) {
	topo := newFakeTopology().
		node("web-2", "n1").
		node("web-3", "n2").
		owners("web-2", correlator.ObjectRef{Kind: "Deployment", Name: "web"}).
		owners("web-3", correlator.ObjectRef{Kind: "Deployment", Name: "web"})
	e := newEngine(t, topo)

	// Symptom and an early cause first: the Deployment is attributed to
	// the n1 chain through web-2.
	mustAdd(t, e,
		ev(100, "Node", "n1", "NodeNotReady", "n1 down"),
		ev(190, "Pod", "web-2", "Evicted", "evicted"),
		ev(200, "Deployment", "web", "MinimumReplicasUnavailable", "unavailable"),
	)
	incs := view(e.Incidents())
	depRoot := ""
	for _, inc := range incs {
		for _, s := range inc.Symptoms {
			if s == "Deployment/web/MinimumReplicasUnavailable" {
				depRoot = inc.Root
			}
		}
	}
	if depRoot != "Node/n1/NodeNotReady" {
		t.Fatalf("deployment root = %q, want Node/n1/NodeNotReady; incidents=%+v", depRoot, incs)
	}

	// A later, closer Pod cause arrives; the deployment must re-attribute.
	mustAdd(t, e, ev(195, "Pod", "web-3", "Evicted", "evicted"))
	incs = view(e.Incidents())
	depRoot = ""
	for _, inc := range incs {
		if inc.Root == "Pod/web-3/Evicted" {
			if len(inc.Symptoms) != 1 || inc.Symptoms[0] != "Deployment/web/MinimumReplicasUnavailable" {
				t.Fatalf("web-3 incident = %+v", inc)
			}
			depRoot = inc.Root
		}
	}
	if depRoot != "Pod/web-3/Evicted" {
		t.Fatalf("deployment not re-attributed: %+v", view(e.Incidents()))
	}
}

func TestWindowBoundary(t *testing.T) {
	topo := newFakeTopology().node("p", "n1")
	cases := []struct {
		podTime int64
		want    bool
	}{
		{220, true},  // exactly 120 after the cause
		{221, false}, // 121
		{99, false},  // cause later than symptom
		{100, true},  // same time
	}
	for _, tc := range cases {
		e := newEngine(t, topo)
		mustAdd(t, e,
			ev(100, "Node", "n1", "NodeNotReady", "lost"),
			ev(tc.podTime, "Pod", "p", "Evicted", "evicted"),
		)
		joined := false
		for _, inc := range e.Incidents() {
			if inc.Root.Key.Kind == "Node" && len(inc.Symptoms) == 1 {
				joined = true
			}
		}
		if joined != tc.want {
			t.Errorf("pod at %d: joined=%v, want %v", tc.podTime, joined, tc.want)
		}
	}
}

func TestWindowUsesFirstTimeNotLastTime(t *testing.T) {
	topo := newFakeTopology().node("p", "n1")
	e := newEngine(t, topo)
	// The node reason keeps repeating until 900, long after the pod event,
	// but FirstTime is 100, so the window still matches.
	mustAdd(t, e,
		ev(100, "Node", "n1", "NodeNotReady", "lost"),
		ev(300, "Node", "n1", "NodeNotReady", "lost"),
		ev(900, "Node", "n1", "NodeNotReady", "lost"),
		ev(150, "Pod", "p", "Evicted", "evicted"),
	)
	incs := e.Incidents()
	if len(incs) != 1 || incs[0].Root.Key.Kind != "Node" || len(incs[0].Symptoms) != 1 {
		t.Fatalf("window should use FirstTime: %+v", view(incs))
	}
	// With LastTime it would not have matched: 900-150 > 120.
}

func TestTieBreaksOnObjectKey(t *testing.T) {
	// Two candidate Pod causes at the same FirstTime, both owners of the
	// Deployment symptom: the smallest object key (Pod/web-1) must win,
	// whatever the insertion order.
	topo := newFakeTopology().
		owners("web-1", correlator.ObjectRef{Kind: "Deployment", Name: "web"}).
		owners("web-2", correlator.ObjectRef{Kind: "Deployment", Name: "web"})
	e := newEngine(t, topo)
	mustAdd(t, e,
		ev(510, "Pod", "web-2", "Evicted", "evicted"),
		ev(510, "Pod", "web-1", "Evicted", "evicted"),
		ev(520, "Deployment", "web", "MinimumReplicasUnavailable", "unavailable"),
	)
	var root string
	for _, inc := range e.Incidents() {
		if inc.Root.Key.Kind == "Pod" && len(inc.Symptoms) == 1 {
			root = inc.Root.Key.Name
		}
	}
	if root != "web-1" {
		t.Fatalf("tie should go to Pod/web-1, got %q: %+v", root, view(e.Incidents()))
	}
}

func TestTopologyFailureIsIsolated(t *testing.T) {
	topo := newFakeTopology().
		node("web-1", "n1").
		failNode("web-2", errors.New("topology unavailable")).
		failOwners("web-1", errors.New("owner lookup failed")).
		failOwners("web-2", errors.New("owner lookup failed"))
	e := newEngine(t, topo)
	mustAdd(t, e,
		ev(100, "Node", "n1", "NodeNotReady", "lost"),
		ev(130, "Pod", "web-1", "Evicted", "evicted"),
		ev(140, "Pod", "web-2", "Evicted", "evicted"),
		ev(200, "Deployment", "web", "MinimumReplicasUnavailable", "unavailable"),
	)
	incs := e.Incidents()
	if len(incs) != 3 {
		t.Fatalf("incidents = %+v", view(incs))
	}
	// The failed pod is its own root, the healthy one joins n1.
	if incs[0].Root.Key.Name != "n1" || len(incs[0].Symptoms) != 1 || incs[0].Symptoms[0].Key.Name != "web-1" {
		t.Fatalf("n1 incident = %+v", view(incs))
	}
	if incs[1].Root.Key.Name != "web-2" {
		t.Fatalf("web-2 should be a root: %+v", view(incs))
	}
	// Deployment cannot attach to web-1 or web-2 (their owner lookup fails),
	// so it is its own root too.
	if incs[2].Root.Key.Kind != "Deployment" {
		t.Fatalf("deployment = %+v", view(incs))
	}
	if got := e.Metrics().TopologyErrors; got == 0 {
		t.Fatal("TopologyErrors not counted")
	}

	// Recovery: fix the topology; the next Incidents re-derives everything.
	topo.nodeErr = map[string]error{}
	topo.ownerErr = map[string]error{}
	topo.node("web-2", "n1")
	topo.owners("web-1", correlator.ObjectRef{Kind: "Deployment", Name: "web"})
	topo.owners("web-2", correlator.ObjectRef{Kind: "Deployment", Name: "web"})
	incs = e.Incidents()
	if len(incs) != 1 {
		t.Fatalf("after recovery: %+v", view(incs))
	}
	// n1 now owns both pods, and the Deployment follows the later Pod
	// cause (web-2) up to n1.
	if incs[0].Root.Key.Name != "n1" || len(incs[0].Symptoms) != 3 {
		t.Fatalf("after recovery n1 = %+v", view(incs))
	}
}

func TestTopologyErrorCountOncePerLookup(t *testing.T) {
	topo := newFakeTopology().
		failNode("p1", errors.New("down")).
		failNode("p2", errors.New("down"))
	e := newEngine(t, topo)
	mustAdd(t, e,
		ev(100, "Node", "n1", "NodeNotReady", "lost"),
		ev(110, "Pod", "p1", "Evicted", "evicted"),
		ev(120, "Pod", "p2", "Evicted", "evicted"),
	)
	_ = e.Incidents()
	before := e.Metrics().TopologyErrors
	_ = e.Incidents()
	after := e.Metrics().TopologyErrors
	if after-before != before {
		t.Fatalf("each Incidents call should retry: before=%d after=%d", before, after)
	}
	if before <= 0 {
		t.Fatal("expected topology errors")
	}
}

func TestNilTopologyNeverMatches(t *testing.T) {
	e := correlator.New(correlator.Config{})
	if err := e.LoadRules([]correlator.Rule{nodeRule(), deployRule()}); err != nil {
		t.Fatal(err)
	}
	mustAdd(t, e,
		ev(100, "Node", "n1", "NodeNotReady", "lost"),
		ev(130, "Pod", "web-1", "Evicted", "evicted"),
		ev(200, "Deployment", "web", "MinimumReplicasUnavailable", "unavailable"),
	)
	incs := e.Incidents()
	if len(incs) != 3 {
		t.Fatalf("nil topology should match nothing: %+v", view(incs))
	}
	for _, inc := range incs {
		if len(inc.Symptoms) != 0 {
			t.Fatalf("unexpected link: %+v", view(incs))
		}
	}
}

func TestUnrelatedObjectsDoNotLink(t *testing.T) {
	topo := newFakeTopology().
		node("web-1", "n2").
		owners("web-1", correlator.ObjectRef{Kind: "Deployment", Name: "other"})
	e := newEngine(t, topo)
	mustAdd(t, e,
		ev(100, "Node", "n1", "NodeNotReady", "lost"),
		ev(130, "Pod", "web-1", "Evicted", "evicted"),
		ev(200, "Deployment", "web", "MinimumReplicasUnavailable", "unavailable"),
	)
	for _, inc := range e.Incidents() {
		if len(inc.Symptoms) != 0 {
			t.Fatalf("objects that are not related must not link: %+v", view(e.Incidents()))
		}
	}
}

func TestMaxRecordsZeroIsUnlimited(t *testing.T) {
	e := correlator.New(correlator.Config{})
	for i := 0; i < 150; i++ {
		mustAdd(t, e, ev(int64(i*1000), "Pod", fmt.Sprintf("p-%03d", i), "R", "m"))
	}
	if n := len(e.Records()); n != 150 {
		t.Fatalf("want 150 records, got %d", n)
	}
	if got := e.Metrics().EvictedRecords; got != 0 {
		t.Fatalf("EvictedRecords = %d", got)
	}
}

// TestPermutationInvarianceIncidents checks the whole scenario's incident
// structure over all 5040 arrival orders.
func TestPermutationInvarianceIncidents(t *testing.T) {
	_, _ = scenario(t) // topology sanity
	base := view(incidentsOf(t, scenarioEvents()))
	perm := scenarioEvents()
	count, diffs := 0, 0
	var generate func(k int)
	generate = func(k int) {
		if k == 1 {
			count++
			if got := view(incidentsOf(t, perm)); fmt.Sprintf("%+v", got) != fmt.Sprintf("%+v", base) {
				diffs++
			}
			return
		}
		for i := 0; i < k; i++ {
			generate(k - 1)
			if k%2 == 0 {
				perm[i], perm[k-1] = perm[k-1], perm[i]
			} else {
				perm[0], perm[k-1] = perm[k-1], perm[0]
			}
		}
	}
	generate(len(perm))
	if count != 5040 {
		t.Fatalf("ran %d permutations", count)
	}
	if diffs != 0 {
		t.Fatalf("%d of %d arrival orders produced different incidents", diffs, count)
	}
	if len(base) != 2 || base[0].Root != "Node/n1/NodeNotReady" || base[1].Root != "Pod/web-3/Evicted" {
		t.Fatalf("baseline = %+v", base)
	}
}

func incidentsOf(t *testing.T, evs []correlator.Event) []correlator.Incident {
	t.Helper()
	e, _ := scenario(t)
	for _, ev := range evs {
		if err := e.Add(ev); err != nil {
			t.Fatalf("Add: %v", err)
		}
	}
	return e.Incidents()
}

// Every permutation of a case where two candidate causes sit at the same
// first time: the deterministic tie-break must hold in all orders.
func TestTieBreakPermutations(t *testing.T) {
	evs := []correlator.Event{
		ev(500, "Pod", "web-1", "Evicted", "e"),
		ev(500, "Pod", "web-2", "Evicted", "e"),
		ev(520, "Deployment", "web", "MinimumReplicasUnavailable", "u"),
	}
	var base []incidentView
	perm := append([]correlator.Event(nil), evs...)
	var generate func(k int)
	generate = func(k int) {
		if k == 1 {
			topo := newFakeTopology().
				owners("web-1", correlator.ObjectRef{Kind: "Deployment", Name: "web"}).
				owners("web-2", correlator.ObjectRef{Kind: "Deployment", Name: "web"})
			e := newEngine(t, topo)
			mustAdd(t, e, perm...)
			got := view(e.Incidents())
			if base == nil {
				base = got
			} else if fmt.Sprintf("%+v", got) != fmt.Sprintf("%+v", base) {
				t.Fatalf("order %v: %+v, want %+v", perm, got, base)
			}
			return
		}
		for i := 0; i < k; i++ {
			generate(k - 1)
			if k%2 == 0 {
				perm[i], perm[k-1] = perm[k-1], perm[i]
			} else {
				perm[0], perm[k-1] = perm[k-1], perm[0]
			}
		}
	}
	generate(len(perm))
	var parent string
	for _, v := range base {
		if strings.HasPrefix(v.Root, "Pod/") && len(v.Symptoms) == 1 {
			parent = v.Root
		}
	}
	if parent != "Pod/web-1/Evicted" {
		t.Fatalf("tie-break root = %q, incidents = %+v", parent, base)
	}
}
