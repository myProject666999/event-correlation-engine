package correlator

import (
	"errors"
	"fmt"
	"strings"
)

// Validation errors returned by Add. They are distinguishable with
// errors.Is; a rejected event is dropped whole and changes nothing.
var (
	// ErrNegativeTime reports a negative event time.
	ErrNegativeTime = errors.New("correlator: event time is negative")
	// ErrEmptyKind reports an empty object kind.
	ErrEmptyKind = errors.New("correlator: event kind is empty")
	// ErrEmptyReason reports an empty reason.
	ErrEmptyReason = errors.New("correlator: event reason is empty")
	// ErrNonPositiveCount reports a count below zero. A zero count means
	// "unspecified" and is stored as 1, so it is not an error.
	ErrNonPositiveCount = errors.New("correlator: event count is not positive")
)

// CycleError reports a cycle in the causal rule graph. LoadRules rejects
// the whole batch; previously loaded rules stay in effect.
type CycleError struct {
	// Rules lists the names of the rules on one cycle, in graph order.
	Rules []string
}

func (e *CycleError) Error() string {
	return fmt.Sprintf("correlator: rule cycle detected: %s", strings.Join(e.Rules, " -> "))
}
