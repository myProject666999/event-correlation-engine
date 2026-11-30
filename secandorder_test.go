package correlator_test

import (
	"errors"
	"strings"
	"testing"

	correlator "event-correlation-engine"
)

// The security property repeats across every metric/log path: nothing may
// contain an event message.
func TestNoMessageAnywhereInLogs(t *testing.T) {
	var buf strings.Builder
	lg := &captureLogger{sink: &buf}
	topo := newFakeTopology()
	topo.failNode("pod-secret", errors.New("lookup failed"))
	e := correlator.New(correlator.Config{MaxRecords: 1, Topology: topo, Logger: lg})
	if err := e.LoadRules([]correlator.Rule{nodeRule(), deployRule()}); err != nil {
		t.Fatal(err)
	}
	secrets := []string{
		"registry.example.com:5000/team/app:abc123",
		"Authorization: Bearer xyzzy",
		"pull-secret=topsecret",
	}
	mustAdd(t, e,
		ev(100, "Node", "n1", "NodeNotReady", secrets[0]),
		ev(110, "Pod", "pod-secret", "Evicted", secrets[1]),
		ev(120, "Pod", "pod-1", "Evicted", secrets[2]),
		ev(5000, "Node", "n2", "NodeNotReady", secrets[0]),
	)
	e.Incidents()
	out := buf.String()
	for _, s := range secrets {
		if strings.Contains(out, s) {
			t.Fatalf("log leaks %q:\n%s", s, out)
		}
	}
	// The incident values themselves may carry messages.
	found := false
	for _, inc := range e.Incidents() {
		if inc.Root.FirstMessage == secrets[0] || inc.Root.LastMessage == secrets[0] {
			found = true
		}
	}
	if !found {
		t.Fatal("incident records should expose messages")
	}
}

type captureLogger struct{ sink *strings.Builder }

func (c *captureLogger) Printf(format string, args ...any) {
	c.sink.WriteString(format)
	c.sink.WriteString("\n")
}

// Attached-to-evicted root semantics: a symptom chain deeper than one hop
// resolves to the topmost record.
func TestMultiHopChain(t *testing.T) {
	topo := newFakeTopology().
		node("web-1", "n1").
		node("web-2", "n1").
		owners("web-1", correlator.ObjectRef{Kind: "Deployment", Name: "web"}).
		owners("web-2", correlator.ObjectRef{Kind: "Deployment", Name: "web"})
	e := newEngine(t, topo)
	// Deployment's earliest-cause choice would be web-2; adding web-2 later
	// still lets the chain reach n1 through it.
	mustAdd(t, e,
		ev(100, "Node", "n1", "NodeNotReady", "lost"),
		ev(130, "Pod", "web-1", "Evicted", "evicted"),
		ev(140, "Pod", "web-2", "Evicted", "evicted"),
		ev(200, "Deployment", "web", "MinimumReplicasUnavailable", "unavailable"),
	)
	incs := e.Incidents()
	if len(incs) != 1 || incs[0].Root.Key.Kind != "Node" {
		t.Fatalf("chain should root at the node: %+v", view(incs))
	}
	if len(incs[0].Symptoms) != 3 || incs[0].Total != 4 {
		t.Fatalf("incident = %+v", view(incs))
	}
}
