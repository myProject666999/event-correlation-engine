package correlator

import (
	"sort"
	"sync"
)

// Config configures an Engine. The zero value is usable: the default gap,
// no record cap, no topology and no logging.
type Config struct {
	// GapSeconds is the largest gap between adjacent events of one key
	// that still merges them into a single record. Values <= 0 select
	// DefaultGapSeconds.
	GapSeconds int64
	// MaxRecords caps the number of records kept. When adding an event
	// pushes the record count above MaxRecords, the records with the
	// earliest LastTime are discarded (ties broken by compression key,
	// smallest first) and no longer take part in any incident. 0 means
	// unlimited.
	MaxRecords int
	// Topology answers ownership queries needed by causal rules. It may be
	// nil, in which case no record has an ownership relation and rules
	// that need a topology lookup never match.
	Topology Topology
	// Logger is optional. Log lines carry object keys, reasons and counts
	// but never event messages.
	Logger Logger
}

// Engine compresses events into records and links records into incidents.
// All methods are safe for concurrent use.
//
// The engine stores every raw event in canonical order and re-derives
// records and incidents from that state on every read. That is what makes
// the result independent of arrival order and makes Remove and
// re-attribution fall out naturally. See DESIGN.md.
type Engine struct {
	mu         sync.Mutex
	gap        int64
	maxRecords int
	topo       Topology
	logger     Logger

	events map[Key][]rawEvent // per key, ordered by (time, seq)
	seq    int64
	rules  []Rule
	m      Metrics
}

type rawEvent struct {
	time    int64
	seq     int64
	typ     string
	message string
	count   int64
}

// rawLess is the canonical order of raw events within one key: time first,
// then type and message, so that a record's first/last type and message do
// not depend on arrival order. seq (arrival order) is the final tie-break
// and only distinguishes otherwise identical events.
func rawLess(a, b rawEvent) bool {
	if a.time != b.time {
		return a.time < b.time
	}
	if a.typ != b.typ {
		return a.typ < b.typ
	}
	if a.message != b.message {
		return a.message < b.message
	}
	if a.count != b.count {
		return a.count < b.count
	}
	return a.seq < b.seq
}

// New creates an Engine.
func New(cfg Config) *Engine {
	gap := cfg.GapSeconds
	if gap <= 0 {
		gap = DefaultGapSeconds
	}
	return &Engine{
		gap:        gap,
		maxRecords: cfg.MaxRecords,
		topo:       cfg.Topology,
		logger:     cfg.Logger,
		events:     make(map[Key][]rawEvent),
	}
}

// Add accepts one raw event. Events may arrive in any order.
//
// The event is rejected whole (existing records and incidents unchanged)
// when its time is negative, its kind or reason is empty, or its count is
// negative. The returned error identifies the cause via errors.Is. A zero
// count means "unspecified" and is stored as 1.
func (e *Engine) Add(ev Event) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := validateEvent(ev); err != nil {
		e.m.RejectedEvents++
		return err
	}
	count := int64(ev.Count)
	if count == 0 {
		count = 1
	}
	e.seq++
	re := rawEvent{time: ev.Time, seq: e.seq, typ: ev.Type, message: ev.Message, count: count}
	k := KeyOf(ev.Kind, ev.Name, ev.Reason, ev.Message)

	evs := e.events[k]
	pos := sort.Search(len(evs), func(i int) bool { return rawLess(re, evs[i]) })
	evs = append(evs, rawEvent{})
	copy(evs[pos+1:], evs[pos:])
	evs[pos] = re
	e.events[k] = evs

	e.m.AddedEvents++
	e.enforceLimitLocked()
	return nil
}

func validateEvent(ev Event) error {
	switch {
	case ev.Time < 0:
		return ErrNegativeTime
	case ev.Kind == "":
		return ErrEmptyKind
	case ev.Reason == "":
		return ErrEmptyReason
	case ev.Count < 0:
		return ErrNonPositiveCount
	}
	return nil
}

// Remove deletes one raw event matching key and time (when several share
// the time, the first in canonical order: type, then message, then count),
// reducing the record count and possibly splitting or removing records. It
// reports whether an event was removed. Incidents are re-derived on the next read, so attributions
// supported by the removed event disappear.
func (e *Engine) Remove(key Key, t int64) bool {
	e.mu.Lock()
	defer e.mu.Unlock()

	evs := e.events[key]
	for i := range evs {
		if evs[i].time == t {
			evs = append(evs[:i], evs[i+1:]...)
			if len(evs) == 0 {
				delete(e.events, key)
			} else {
				e.events[key] = evs
			}
			e.m.RemovedEvents++
			return true
		}
	}
	return false
}

// Records returns the current compressed records, ordered by first time
// then compression key. The result is a fresh copy.
func (e *Engine) Records() []Record {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.recordsLocked()
}

// Metrics returns a snapshot of the engine counters.
func (e *Engine) Metrics() Metrics {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.m
}

// recordsLocked derives all records from the stored raw events. Within a
// key, a new record starts only when the gap to the previous event exceeds
// the configured gap (a sliding gap: comparisons are adjacent pairs, not
// all against the first event).
func (e *Engine) recordsLocked() []Record {
	recs := make([]Record, 0, len(e.events))
	for k, evs := range e.events {
		if len(evs) == 0 {
			continue
		}
		start := 0
		for i := 1; i <= len(evs); i++ {
			if i == len(evs) || evs[i].time-evs[i-1].time > e.gap {
				recs = append(recs, buildRecord(k, evs[start:i]))
				start = i
			}
		}
	}
	sort.Slice(recs, func(i, j int) bool { return lessRecord(recs[i], recs[j]) })
	return recs
}

func buildRecord(k Key, seg []rawEvent) Record {
	r := Record{
		Key:          k,
		Type:         seg[0].typ,
		FirstTime:    seg[0].time,
		LastTime:     seg[len(seg)-1].time,
		FirstMessage: seg[0].message,
		LastMessage:  seg[len(seg)-1].message,
	}
	for _, ev := range seg {
		r.Count += ev.count
	}
	return r
}

// enforceLimitLocked discards whole records while the record count exceeds
// the cap, oldest LastTime first. Dropping every event of a record cannot
// change the remaining records: each record is a maximal run, so removing
// one only widens the gap between its neighbours.
func (e *Engine) enforceLimitLocked() {
	if e.maxRecords <= 0 {
		return
	}
	recs := e.recordsLocked()
	excess := len(recs) - e.maxRecords
	if excess <= 0 {
		return
	}
	sort.Slice(recs, func(i, j int) bool {
		if recs[i].LastTime != recs[j].LastTime {
			return recs[i].LastTime < recs[j].LastTime
		}
		return lessKey(recs[i].Key, recs[j].Key)
	})
	for _, victim := range recs[:excess] {
		e.dropRangeLocked(victim.Key, victim.FirstTime, victim.LastTime)
		e.m.EvictedRecords++
		// Deliberately no message: it may contain registry credentials.
		e.logf("record evicted: object=%s reason=%s count=%d first=%d last=%d",
			victim.Object(), victim.Key.Reason, victim.Count, victim.FirstTime, victim.LastTime)
	}
}

// dropRangeLocked removes the raw events of one record of key k. Records
// of the same key never overlap in time, so [first, last] selects exactly
// that record.
func (e *Engine) dropRangeLocked(k Key, first, last int64) {
	evs := e.events[k]
	kept := evs[:0]
	for _, ev := range evs {
		if ev.time < first || ev.time > last {
			kept = append(kept, ev)
		}
	}
	if len(kept) == 0 {
		delete(e.events, k)
		return
	}
	e.events[k] = kept
}

func (e *Engine) logf(format string, args ...any) {
	if e.logger != nil {
		e.logger.Printf(format, args...)
	}
}
