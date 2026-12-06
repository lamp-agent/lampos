package rollout

import (
	"math"

	wire "github.com/lamp-agent/lampos/api/evolution"
)

type binomial struct{ events, runs int64 }

func (b binomial) rate() float64 { return float64(b.events) / float64(b.runs) }

func (b binomial) wilson95() (lower, upper float64) {
	const z = 1.959963984540054
	n, p := float64(b.runs), b.rate()
	d := 1 + z*z/n
	center := (p + z*z/(2*n)) / d
	radius := z * math.Sqrt((p*(1-p)+z*z/(4*n))/n) / d
	return max(0, center-radius), min(1, center+radius)
}

// wilsonDifference95 uses the Newcombe interval for independent proportions.
func wilsonDifference95(active, canary binomial) (lower, upper float64) {
	aLow, aHigh := active.wilson95()
	cLow, cHigh := canary.wilson95()
	a, c := active.rate(), canary.rate()
	return c - a - math.Hypot(c-cLow, aHigh-a), c - a + math.Hypot(cHigh-c, a-aLow)
}

func (b binomial) logLikelihood(p float64) float64 {
	var logLikelihood float64
	if b.events > 0 {
		logLikelihood += float64(b.events) * math.Log(p)
	}
	if b.events < b.runs {
		logLikelihood += float64(b.runs-b.events) * math.Log1p(-p)
	}
	return logLikelihood
}

func (b binomial) logLikelihoodDerivative(p float64) float64 {
	var derivative float64
	if b.events > 0 {
		derivative += float64(b.events) / p
	}
	if b.events < b.runs {
		derivative -= float64(b.runs-b.events) / (1 - p)
	}
	return derivative
}

// logMixtureLikelihood integrates the Bernoulli sequence likelihood against
// a uniform prior. Cohort totals are sufficient statistics.
func (b binomial) logMixtureLikelihood() float64 {
	yes, _ := math.Lgamma(float64(b.events) + 1)
	no, _ := math.Lgamma(float64(b.runs-b.events) + 1)
	total, _ := math.Lgamma(float64(b.runs) + 2)
	return yes + no - total
}

// boundaryLikelihood maximizes the null likelihood on pCanary = pActive + margin.
// Concavity puts the constrained maximum here if the observed rates violate
// the null inequality. Search the monotone derivative, including endpoints.
func boundaryLikelihood(active, canary binomial, margin float64) float64 {
	low, high := 0.0, 1-margin
	for range 64 {
		mid := (low + high) / 2
		if mid == low || mid == high {
			break
		}
		if active.logLikelihoodDerivative(mid)+canary.logLikelihoodDerivative(mid+margin) > 0 {
			low = mid
		} else {
			high = mid
		}
	}
	return max(active.logLikelihood(low)+canary.logLikelihood(low+margin),
		active.logLikelihood(high)+canary.logLikelihood(high+margin))
}

// sequentialLogRatio tests one direction of the non-inferiority margin with
// an unknown control rate. The mixture likelihood is compared to the best
// likelihood under the composite null. Under any fixed null rate pair this
// ratio is bounded by a likelihood-ratio martingale, so repeated looks can
// use a fixed threshold. The sign gives the direction of the evidence.
func sequentialLogRatio(active, canary binomial, margin float64) (worse bool, logRatio float64) {
	worse = canary.rate()-active.rate() > margin
	return worse, active.logMixtureLikelihood() + canary.logMixtureLikelihood() - boundaryLikelihood(active, canary, margin)
}

func statisticalDecision(policy wire.Policy, active, canary Cohort) string {
	margin := policy.MaxFrictionRateDelta
	promote := active.Runs >= int64(policy.MinCanaryRuns) && canary.Runs >= int64(policy.MinCanaryRuns)
	for _, pair := range [][2]binomial{
		{{active.FrictionRuns, active.Runs}, {canary.FrictionRuns, canary.Runs}},
		{{active.FailedRuns, active.Runs}, {canary.FailedRuns, canary.Runs}},
	} {
		lower, upper := wilsonDifference95(pair[0], pair[1])
		worse, llr := sequentialLogRatio(pair[0], pair[1], margin)
		// Split the sequential rollback error budget across the two metrics.
		if lower > margin || (worse && llr >= math.Log(40)) {
			return wire.RolledBack
		}
		promote = promote && upper <= margin && !worse && llr >= math.Log(20)
	}
	if promote {
		return wire.Promoted
	}
	return wire.CanaryActive
}
