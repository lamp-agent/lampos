package rollout

import (
	"math"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
)

// Only confirmed autonomous successes belong in the success numerator.
// Missing receipts and ongoing work must not dilute measured failures.
func businessRate(arm wire.BusinessOutcomeCohort) (binomial, error) {
	var total int64
	for _, n := range [...]int64{arm.Succeeded, arm.Failed, arm.Duplicate, arm.Unintended, arm.HumanHandoff} {
		if n < 0 || n > math.MaxInt64-total {
			return binomial{}, api.ErrInvalid
		}
		total += n
	}
	if arm.Pending < 0 || arm.Pending > math.MaxInt64-total {
		return binomial{}, api.ErrInvalid
	}
	return binomial{events: total - arm.Succeeded, runs: total}, nil
}

func businessGate(t wire.BusinessOutcomeTrial) (rateGate, error) {
	base, err := businessRate(t.Baseline)
	if err != nil {
		return rateGate{}, err
	}
	candidate, err := businessRate(t.Candidate)
	if err != nil {
		return rateGate{}, err
	}
	gate := rateGate{active: base, canary: candidate, required: true, business: "failure_rate"}
	if t.Candidate.Duplicate > 0 {
		gate.business, gate.veto = "duplicate", true
	} else if t.Candidate.Unintended > 0 {
		gate.business, gate.veto = "unintended", true
	}
	return gate, nil
}
