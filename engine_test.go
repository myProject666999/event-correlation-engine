package correlator_test

import (
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"testing"

	correlator "event-correlation-engine"
)

func ev(t int64, kind, name, reason, msg string) correlator.Event {
	return correlator.Event{Time: t, Kind: kind, Name: name, Reason: reason, Type: "Warning", Message: msg}
}

func mustAdd(t *testing.T, e *correlator.Engine, evs ...correlator.Event) {
	t.Helper()
	for _, ev := range evs {
		if err := e.Add(ev); err != nil {
			t.Fatalf("Add(%+v) failed: %v", ev, err)
		}
	}
}

func TestNormalize(t *testing.T) {
	a := correlator.KeyOf("Pod", "api-0", "BackOff", "probe failed with statuscode: 503")
	b := correlator.KeyOf("Pod", "api-0", "BackOff", "probe failed with statuscode: 500")
	if a != b {
		t.Fatalf("503 and 500 should share a key: %+v vs %+v", a, b)
	}
	if a.Name != "api-0" {
		t.Fatalf("name must not be normalized: %q", a.Name)
	}
	cases := map[string]string{
		"abc123def456":        "abc#def#",
		"no digits":           "no digits",
		"":                    "",
		"500":                 "#",
		"v1.2.3 (build 9000)": "v#.#.# (build #)",
	}
	for in, want := range cases {
		if got := correlator.Normalize(in); got != want {
			t.Errorf("Normalize(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestDistinctNamesStayApart(t *testing.T) {
	e := correlator.New(correlator.Config{})
	mustAdd(t, e,
		ev(1, "Pod", "api-0", "BackOff", "boom"),
		ev(2, "Pod", "api-1", "BackOff", "boom"),
		ev(3, "Pod", "api-0", "Other", "boom"),
	)
	if n := len(e.Records()); n != 3 {
		t.Fatalf("want 3 records, got %d", n)
	}
}

func TestSlidingGap(t *testing.T) {
	e := correlator.New(correlator.Config{})
	mustAdd(t, e,
		ev(0, "Pod", "p", "BackOff", "boom 1"),
		ev(500, "Pod", "p", "BackOff", "boom 2"),
		ev(1000, "Pod", "p", "BackOff", "boom 3"),
	)
	recs := e.Records()
	if len(recs) != 1 {
		t.Fatalf("sliding gap: want 1 record, got %d: %+v", len(recs), recs)
	}
	r := recs[0]
	if r.Count != 3 || r.FirstTime != 0 || r.LastTime != 1000 {
		t.Fatalf("record = %+v", r)
	}
	if r.FirstMessage != "boom 1" || r.LastMessage != "boom 3" {
		t.Fatalf("messages = %q / %q", r.FirstMessage, r.LastMessage)
	}
	if r.Type != "Warning" || r.Key.Reason != "BackOff" {
		t.Fatalf("record = %+v", r)
	}
}

func TestGapBoundary(t *testing.T) {
	for _, tc := range []struct {
		gap  int64
		want int
	}{{600, 1}, {601, 2}} {
		e := correlator.New(correlator.Config{})
		mustAdd(t, e, ev(0, "Pod", "p", "R", "m"), ev(tc.gap, "Pod", "p", "R", "m"))
		if n := len(e.Records()); n != tc.want {
			t.Errorf("gap %d: want %d records, got %d", tc.gap, tc.want, n)
		}
	}
	// Exactly 600 merges; 601 splits.
	e := correlator.New(correlator.Config{})
	mustAdd(t, e, ev(0, "Pod", "p", "R", "m"), ev(600, "Pod", "p", "R", "m"))
	if n := len(e.Records()); n != 1 {
		t.Fatalf("gap 600 should merge, got %d records", n)
	}
	e = correlator.New(correlator.Config{})
	mustAdd(t, e, ev(0, "Pod", "p", "R", "m"), ev(601, "Pod", "p", "R", "m"))
	if n := len(e.Records()); n != 2 {
		t.Fatalf("gap 601 should split, got %d records", n)
	}
}

func TestCustomGap(t *testing.T) {
	e := correlator.New(correlator.Config{GapSeconds: 10})
	mustAdd(t, e, ev(0, "Pod", "p", "R", "m"), ev(11, "Pod", "p", "R", "m"))
	if n := len(e.Records()); n != 2 {
		t.Fatalf("custom gap: want 2 records, got %d", n)
	}
}

func TestLateEventBridgesRecords(t *testing.T) {
	e := correlator.New(correlator.Config{})
	mustAdd(t, e,
		ev(1000, "Pod", "api-0", "BackOff", "x 1"),
		ev(1100, "Pod", "api-0", "BackOff", "x 2"),
		ev(1800, "Pod", "api-0", "BackOff", "x 3"),
		ev(1900, "Pod", "api-0", "BackOff", "x 4"),
	)
	if n := len(e.Records()); n != 2 {
		t.Fatalf("want 2 records before the late event, got %d", n)
	}
	// 1450 is 350 away from the first segment; once joined, the first
	// segment ends at 1450, only 350 before 1800, so the two merge.
	mustAdd(t, e, ev(1450, "Pod", "api-0", "BackOff", "x 5"))
	recs := e.Records()
	if len(recs) != 1 {
		t.Fatalf("want 1 merged record, got %d: %+v", len(recs), recs)
	}
	r := recs[0]
	if r.Count != 5 || r.FirstTime != 1000 || r.LastTime != 1900 {
		t.Fatalf("record = %+v", r)
	}
	if r.FirstMessage != "x 1" || r.LastMessage != "x 4" {
		t.Fatalf("messages = %q / %q", r.FirstMessage, r.LastMessage)
	}
}

func TestRecordsSorted(t *testing.T) {
	e := correlator.New(correlator.Config{})
	mustAdd(t, e,
		ev(900, "Pod", "b", "R", "m"),
		ev(100, "Pod", "z", "R", "m"),
		ev(100, "Pod", "a", "R", "m"),
		ev(100, "Node", "n", "R", "m"),
	)
	got := e.Records()
	want := []string{"Node/n", "Pod/a", "Pod/z", "Pod/b"}
	if len(got) != len(want) {
		t.Fatalf("got %d records", len(got))
	}
	for i := range want {
		if got[i].Object() != want[i] {
			t.Fatalf("record %d = %s, want %s", i, got[i].Object(), want[i])
		}
	}
}

// TestPermutationInvariance checks that the record set does not depend on
// arrival order, over every permutation of the input.
func TestPermutationInvariance(t *testing.T) {
	base := []correlator.Event{
		ev(1000, "Pod", "api-0", "BackOff", "x 1"),
		ev(1100, "Pod", "api-0", "BackOff", "x 2"),
		ev(1450, "Pod", "api-0", "BackOff", "x 3"),
		ev(1800, "Pod", "api-0", "BackOff", "x 4"),
		ev(1900, "Pod", "api-0", "BackOff", "x 5"),
		ev(50, "Node", "n1", "NodeNotReady", "node lost"),
		ev(1700, "Pod", "api-0", "BackOff", "x 6"),
	}
	want := recordsOf(t, base)

	perm := append([]correlator.Event(nil), base...)
	count := 0
	var generate func(k int)
	generate = func(k int) {
		if k == 1 {
			count++
			got := recordsOf(t, perm)
			if fmt.Sprintf("%+v", got) != fmt.Sprintf("%+v", want) {
				t.Fatalf("permutation %v gave %+v, want %+v", perm, got, want)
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
		t.Fatalf("expected 5040 permutations, ran %d", count)
	}
	// 1700 is 250 from 1450 and 100 from 1800, so the six Pod events form
	// one record; the Node event is a record of its own.
	if len(want) != 2 {
		t.Fatalf("baseline records = %+v", want)
	}
	if want[1].Key.Kind != "Pod" || want[1].Count != 6 || want[1].FirstTime != 1000 || want[1].LastTime != 1900 {
		t.Fatalf("pod record = %+v", want[1])
	}
}

func recordsOf(t *testing.T, evs []correlator.Event) []correlator.Record {
	t.Helper()
	e := correlator.New(correlator.Config{})
	for _, ev := range evs {
		if err := e.Add(ev); err != nil {
			t.Fatalf("Add failed: %v", err)
		}
	}
	return e.Records()
}

func TestCount(t *testing.T) {
	e := correlator.New(correlator.Config{})
	mustAdd(t, e, correlator.Event{Time: 1, Kind: "Pod", Name: "p", Reason: "R"})
	mustAdd(t, e, correlator.Event{Time: 2, Kind: "Pod", Name: "p", Reason: "R", Count: 5})
	recs := e.Records()
	if len(recs) != 1 || recs[0].Count != 6 {
		t.Fatalf("records = %+v", recs)
	}
}

func TestAddRejects(t *testing.T) {
	e := correlator.New(correlator.Config{})
	mustAdd(t, e, ev(10, "Pod", "p", "R", "ok"))
	before := fmt.Sprintf("%+v", e.Records())

	cases := []struct {
		name string
		ev   correlator.Event
		want error
	}{
		{"negative time", ev(-1, "Pod", "p", "R", "m"), correlator.ErrNegativeTime},
		{"empty kind", ev(1, "", "p", "R", "m"), correlator.ErrEmptyKind},
		{"empty reason", ev(1, "Pod", "p", "", "m"), correlator.ErrEmptyReason},
		{"negative count", correlator.Event{Time: 1, Kind: "Pod", Name: "p", Reason: "R", Count: -2}, correlator.ErrNonPositiveCount},
	}
	for _, tc := range cases {
		if err := e.Add(tc.ev); !errors.Is(err, tc.want) {
			t.Errorf("%s: err = %v, want %v", tc.name, err, tc.want)
		}
	}
	if got := e.Metrics().RejectedEvents; got != int64(len(cases)) {
		t.Fatalf("RejectedEvents = %d, want %d", got, len(cases))
	}
	if got := fmt.Sprintf("%+v", e.Records()); got != before {
		t.Fatalf("rejected events changed the records: %s -> %s", before, got)
	}
}

func TestRemove(t *testing.T) {
	e := correlator.New(correlator.Config{})
	mustAdd(t, e,
		ev(0, "Pod", "p", "R", "m"),
		ev(500, "Pod", "p", "R", "m"),
		ev(1000, "Pod", "p", "R", "m"),
	)
	key := correlator.KeyOf("Pod", "p", "R", "m")
	// Removing the bridging event splits the record: 0 and 1000 are 1000 apart.
	if !e.Remove(key, 500) {
		t.Fatal("Remove returned false")
	}
	recs := e.Records()
	if len(recs) != 2 || recs[0].Count != 1 || recs[1].Count != 1 {
		t.Fatalf("after remove = %+v", recs)
	}
	if e.Remove(key, 999) {
		t.Fatal("Remove of a missing time returned true")
	}
	if !e.Remove(key, 0) || !e.Remove(key, 1000) {
		t.Fatal("Remove failed")
	}
	if n := len(e.Records()); n != 0 {
		t.Fatalf("want no records, got %d", n)
	}
	if got := e.Metrics().RemovedEvents; got != 3 {
		t.Fatalf("RemovedEvents = %d", got)
	}
	if e.Remove(key, 0) {
		t.Fatal("Remove on an empty key returned true")
	}
}

func TestRemoveLowersCount(t *testing.T) {
	e := correlator.New(correlator.Config{})
	mustAdd(t, e,
		correlator.Event{Time: 10, Kind: "Pod", Name: "p", Reason: "R", Count: 7},
		correlator.Event{Time: 20, Kind: "Pod", Name: "p", Reason: "R", Count: 3},
	)
	key := correlator.KeyOf("Pod", "p", "R", "")
	if !e.Remove(key, 10) {
		t.Fatal("Remove failed")
	}
	recs := e.Records()
	if len(recs) != 1 || recs[0].Count != 3 {
		t.Fatalf("records = %+v", recs)
	}
}

func TestEviction(t *testing.T) {
	e := correlator.New(correlator.Config{MaxRecords: 100})
	for i := 0; i < 101; i++ {
		mustAdd(t, e, ev(int64(i*10), "Pod", fmt.Sprintf("p-%03d", i), "R", "m"))
	}
	if n := len(e.Records()); n != 100 {
		t.Fatalf("want 100 records, got %d", n)
	}
	if got := e.Metrics().EvictedRecords; got != 1 {
		t.Fatalf("EvictedRecords = %d", got)
	}
	for _, r := range e.Records() {
		if r.Key.Name == "p-000" {
			t.Fatalf("oldest record survived: %+v", r)
		}
	}
}

func TestEvictionWithinOneKey(t *testing.T) {
	e := correlator.New(correlator.Config{MaxRecords: 1})
	// Two records of the same key, more than a gap apart.
	mustAdd(t, e, ev(0, "Pod", "p", "R", "m"))
	mustAdd(t, e, ev(1000, "Pod", "p", "R", "m"))
	recs := e.Records()
	if len(recs) != 1 || recs[0].FirstTime != 1000 {
		t.Fatalf("want only the later record, got %+v", recs)
	}
}

func TestEvinnedRecordsLeaveIncidents(t *testing.T) {
	topo := newFakeTopology()
	topo.node("web-1", "n1")
	rules := []correlator.Rule{nodeRule()}
	e := correlator.New(correlator.Config{MaxRecords: 2, Topology: topo})
	if err := e.LoadRules(rules); err != nil {
		t.Fatal(err)
	}
	mustAdd(t, e, ev(100, "Node", "n1", "NodeNotReady", "lost"))
	mustAdd(t, e, ev(130, "Pod", "web-1", "Evicted", "evicted"))
	mustAdd(t, e, ev(900, "Pod", "other", "Evicted", "evicted"))
	if got := e.Metrics().EvictedRecords; got == 0 {
		t.Fatal("expected an eviction")
	}
	for _, inc := range e.Incidents() {
		for _, s := range inc.Symptoms {
			if s.Key.Name == "web-1" || inc.Root.Key.Name == "web-1" {
				t.Fatalf("evicted record still joined an incident: %+v", inc)
			}
		}
	}
}

func TestNoMessageInLogs(t *testing.T) {
	var buf strings.Builder
	lg := log.New(&buf, "", 0)
	topo := newFakeTopology()
	topo.failNode("secret-pod", errors.New("registry secret leaked"))
	e := correlator.New(correlator.Config{MaxRecords: 1, Topology: topo, Logger: lg})
	if err := e.LoadRules([]correlator.Rule{nodeRule()}); err != nil {
		t.Fatal(err)
	}
	mustAdd(t, e, ev(100, "Node", "n1", "NodeNotReady", "creds: s3cr3t token"))
	mustAdd(t, e, ev(110, "Pod", "secret-pod", "Evicted", "password=hunter2"))
	mustAdd(t, e, ev(5000, "Node", "n2", "NodeNotReady", "creds: other"))
	_ = e.Incidents()
	out := buf.String()
	if out == "" {
		t.Fatal("expected log output")
	}
	for _, secret := range []string{"s3cr3t", "hunter2", "password", "creds:"} {
		if strings.Contains(out, secret) {
			t.Fatalf("log leaks %q:\n%s", secret, out)
		}
	}
	if !strings.Contains(out, "NodeNotReady") || !strings.Contains(out, "n1") {
		t.Fatalf("log lacks object key/reason:\n%s", out)
	}
}

func TestConcurrentUse(t *testing.T) {
	e := correlator.New(correlator.Config{})
	if err := e.LoadRules([]correlator.Rule{nodeRule()}); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				if err := e.Add(correlator.Event{Time: int64(i * 100), Kind: "Pod", Name: "p", Reason: "R", Message: "m"}); err != nil {
					t.Errorf("Add: %v", err)
				}
				_ = e.Records()
				_ = e.Incidents()
				_ = e.Metrics()
			}
		}(g)
	}
	wg.Wait()
	if recs := e.Records(); len(recs) != 1 || recs[0].Count != 400 {
		t.Fatalf("records = %+v", recs)
	}
}

func TestMetricsAdded(t *testing.T) {
	e := correlator.New(correlator.Config{})
	mustAdd(t, e, ev(1, "Pod", "a", "R", "m"), ev(2, "Pod", "b", "R", "m"))
	m := e.Metrics()
	if m.AddedEvents != 2 || m.RejectedEvents != 0 || m.RemovedEvents != 0 || m.EvictedRecords != 0 || m.TopologyErrors != 0 {
		t.Fatalf("metrics = %+v", m)
	}
}

func TestEmptyIncidents(t *testing.T) {
	e := correlator.New(correlator.Config{})
	if got := e.Incidents(); len(got) != 0 {
		t.Fatalf("empty engine returned %+v", got)
	}
	if got := e.Records(); len(got) != 0 {
		t.Fatalf("empty engine returned records %+v", got)
	}
}

func TestIncidentOfRootOnly(t *testing.T) {
	e := correlator.New(correlator.Config{})
	mustAdd(t, e, ev(5, "Pod", "p", "R", "m"), correlator.Event{Time: 6, Kind: "Pod", Name: "p", Reason: "R", Message: "m", Count: 4})
	incs := e.Incidents()
	if len(incs) != 1 || incs[0].Total != 5 || len(incs[0].Symptoms) != 0 {
		t.Fatalf("incidents = %+v", incs)
	}
}

func TestRemoveThenReadd(t *testing.T) {
	e := correlator.New(correlator.Config{})
	mustAdd(t, e, ev(0, "Pod", "p", "R", "a"), ev(1000, "Pod", "p", "R", "a"))
	key := correlator.KeyOf("Pod", "p", "R", "a")
	if !e.Remove(key, 0) {
		t.Fatal("remove")
	}
	if n := len(e.Records()); n != 1 || e.Records()[0].FirstTime != 1000 {
		t.Fatalf("records = %+v", e.Records())
	}
	// Re-adding a bridging event restores the single record.
	mustAdd(t, e, ev(500, "Pod", "p", "R", "a"))
	recs := e.Records()
	if len(recs) != 1 || recs[0].Count != 2 || recs[0].FirstTime != 500 || recs[0].LastTime != 1000 {
		t.Fatalf("records = %+v", recs)
	}
}
