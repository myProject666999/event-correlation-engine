package correlator_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	correlator "event-correlation-engine"
)

func rule(name, ck, cr, sk, sr string) correlator.Rule {
	// RelationPodOwner makes the rules independent of the topology, which
	// is what the cycle check cares about.
	return correlator.Rule{
		Name: name, CauseKind: ck, CauseReason: cr,
		SymptomKind: sk, SymptomReason: sr,
		Relation: correlator.RelationPodOwner, WindowSeconds: 300,
	}
}

func TestLoadRulesReplaces(t *testing.T) {
	e := correlator.New(correlator.Config{})
	if err := e.LoadRules([]correlator.Rule{rule("a", "A", "a", "B", "b")}); err != nil {
		t.Fatal(err)
	}
	if got := len(e.Rules()); got != 1 {
		t.Fatalf("rules = %d", got)
	}
	if err := e.LoadRules(nil); err != nil {
		t.Fatal(err)
	}
	if got := len(e.Rules()); got != 0 {
		t.Fatalf("rules = %d after clearing", got)
	}
}

func TestCycleRejected(t *testing.T) {
	e := correlator.New(correlator.Config{})
	good := []correlator.Rule{rule("keep", "A", "a", "B", "b")}
	if err := e.LoadRules(good); err != nil {
		t.Fatal(err)
	}
	cyclic := []correlator.Rule{
		rule("r1", "A", "a", "B", "b"),
		rule("r2", "B", "b", "C", "c"),
		rule("r3", "C", "c", "A", "a"),
	}
	err := e.LoadRules(cyclic)
	var ce *correlator.CycleError
	if !errors.As(err, &ce) {
		t.Fatalf("want *CycleError, got %v", err)
	}
	got := strings.Join(ce.Rules, ",")
	for _, want := range []string{"r1", "r2", "r3"} {
		if !strings.Contains(got, want) {
			t.Fatalf("cycle names = %q, missing %q", got, want)
		}
	}
	if len(ce.Rules) != 3 {
		t.Fatalf("cycle should have 3 rules, got %v", ce.Rules)
	}
	if got := e.Rules(); len(got) != 1 || got[0].Name != "keep" {
		t.Fatalf("rules changed after a rejected load: %+v", got)
	}
}

func TestSelfCycle(t *testing.T) {
	e := correlator.New(correlator.Config{})
	err := e.LoadRules([]correlator.Rule{rule("loop", "A", "a", "A", "a")})
	var ce *correlator.CycleError
	if !errors.As(err, &ce) {
		t.Fatalf("want *CycleError, got %v", err)
	}
	if len(ce.Rules) != 1 || ce.Rules[0] != "loop" {
		t.Fatalf("cycle = %v", ce.Rules)
	}
}

func TestAcyclicAccepted(t *testing.T) {
	e := correlator.New(correlator.Config{})
	// A diamond is not a cycle.
	rules := []correlator.Rule{
		rule("r1", "A", "a", "B", "b"),
		rule("r2", "A", "a", "C", "c"),
		rule("r3", "B", "b", "D", "d"),
		rule("r4", "C", "c", "D", "d"),
	}
	if err := e.LoadRules(rules); err != nil {
		t.Fatalf("diamond rejected: %v", err)
	}
}

func TestCycleErrorDeterministic(t *testing.T) {
	// The same cyclic configuration must always report the same rule list.
	rules := []correlator.Rule{
		rule("z", "Z", "z", "A", "a"),
		rule("a", "A", "a", "B", "b"),
		rule("m", "B", "b", "Z", "z"),
	}
	var first string
	for i := 0; i < 20; i++ {
		e := correlator.New(correlator.Config{})
		var ce *correlator.CycleError
		if err := e.LoadRules(rules); !errors.As(err, &ce) {
			t.Fatalf("want *CycleError, got %v", err)
		}
		got := fmt.Sprint(ce.Rules)
		if first == "" {
			first = got
		} else if got != first {
			t.Fatalf("nondeterministic cycle report: %q vs %q", got, first)
		}
	}
}

func TestRulesConcurrentWithLoad(t *testing.T) {
	topo := newFakeTopology().node("p", "n1")
	e := correlator.New(correlator.Config{Topology: topo})
	mustAdd(t, e, ev(100, "Node", "n1", "NodeNotReady", "lost"), ev(130, "Pod", "p", "Evicted", "evicted"))
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 100; i++ {
			if err := e.LoadRules([]correlator.Rule{nodeRule()}); err != nil {
				t.Error(err)
			}
			if err := e.LoadRules(nil); err != nil {
				t.Error(err)
			}
		}
	}()
	for i := 0; i < 100; i++ {
		_ = e.Incidents()
	}
	<-done
}
