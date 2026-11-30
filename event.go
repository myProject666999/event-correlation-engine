// Package correlator implements a two-stage event pipeline for
// Kubernetes-style warning events: repeated events are first compressed
// into records (with a sliding gap), then records are linked by configured
// causal rules into incidents grouped under a probable root cause.
//
// Events may arrive in any order. Records and incidents are always derived
// from the stored raw events, so the result does not depend on arrival
// order (except where the configured record cap has already discarded
// events; see DESIGN.md).
package correlator

// DefaultGapSeconds is the maximum gap between adjacent events of the same
// key for them to belong to the same record. Adjacent events are compared
// pairwise (a sliding gap), not against the first event of the record.
const DefaultGapSeconds int64 = 600

// Event is one raw event. Count 0 means "unspecified" and is stored as 1;
// negative counts are rejected. Time is in seconds.
type Event struct {
	Time    int64
	Kind    string
	Name    string
	Reason  string
	Type    string
	Message string
	Count   int
}

// Key is the compression key: object kind and name, reason, and the
// normalized message. Kind, Name and Reason are used verbatim; only
// Message is normalized (see Normalize).
type Key struct {
	Kind    string
	Name    string
	Reason  string
	Message string
}

// KeyOf builds the compression key of an event, normalizing its message.
func KeyOf(kind, name, reason, message string) Key {
	return Key{Kind: kind, Name: name, Reason: reason, Message: Normalize(message)}
}

// Object returns the object key "Kind/Name" used for deterministic
// tie-breaking between candidate records.
func (k Key) Object() string { return k.Kind + "/" + k.Name }

// Record is one compressed record: the events of a single key whose
// adjacent timestamps differ by at most the configured gap.
type Record struct {
	Key          Key
	Type         string // type of the earliest event
	FirstTime    int64  // earliest event time
	LastTime     int64  // latest event time
	Count        int64  // sum of the counts of all events in the record
	FirstMessage string // message of the earliest event
	LastMessage  string // message of the latest event
}

// Object returns "Kind/Name" of the record's object.
func (r Record) Object() string { return r.Key.Object() }

func lessKey(a, b Key) bool {
	if a.Kind != b.Kind {
		return a.Kind < b.Kind
	}
	if a.Name != b.Name {
		return a.Name < b.Name
	}
	if a.Reason != b.Reason {
		return a.Reason < b.Reason
	}
	return a.Message < b.Message
}

func lessRecord(a, b Record) bool {
	if a.FirstTime != b.FirstTime {
		return a.FirstTime < b.FirstTime
	}
	if a.Object() != b.Object() {
		return a.Object() < b.Object()
	}
	return lessKey(a.Key, b.Key)
}
