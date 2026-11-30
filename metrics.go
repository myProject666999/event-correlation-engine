package correlator

// Metrics is a snapshot of the engine counters. Log lines carry the same
// kinds of data: object keys, reasons and counts — never event messages,
// which can embed registry addresses and credentials
// ("failed to pull image registry.internal/team/app:token@...").
type Metrics struct {
	AddedEvents    int64 // raw events accepted by Add
	RejectedEvents int64 // events rejected by Add validation
	RemovedEvents  int64 // raw events removed by Remove
	EvictedRecords int64 // records discarded because the record cap was exceeded
	TopologyErrors int64 // failed topology lookups (affected rule treated as unsatisfied)
}

// Logger is the optional logging sink (a *log.Logger satisfies it).
type Logger interface {
	Printf(format string, args ...any)
}
