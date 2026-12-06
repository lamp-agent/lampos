package evolution

import "errors"

// ErrUnresolvedEvidence marks a signal without a corrected, replayable
// outcome. It remains useful for monitoring but cannot supply an answer key.
var ErrUnresolvedEvidence = errors.New("friction signal has no resolved outcome")

// CounterfactualSignal reports whether a signal needs distinct evidence of a
// human correction before the episode can contribute a regression case.
func CounterfactualSignal(kind string) bool {
	switch kind {
	case "USER_REWIND", "EXPLICIT_NEGATIVE_FEEDBACK", "USER_STEER_CORRECTION", "HITL_ARGS_MODIFIED":
		return true
	}
	return false
}
