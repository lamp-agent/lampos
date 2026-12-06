package specialists

import (
	"encoding/json"
	"slices"
)

const researchPrompt = `Follow the two relations from start in order, using only the supplied archive. At each hop use the newest published fact no later than as_of. Cite every URL corroborating that hop at that date, from at least two independent domains per hop. Return only {"answer":"final object","citations":["URL", ...]} with each URL once. These are fictional archives, never fetch them.`

type researchInput struct {
	Start     string
	Relations []string
	AsOf      string `json:"as_of"`
	Records   []struct{ Subject, Relation, Object, Date, URL string }
}

type synthesis struct {
	Answer    string   `json:"answer"`
	Citations []string `json:"citations"`
}

func (r trial) gradeResearch(a Answer) grade {
	var got, want synthesis
	var g grade
	_ = json.Unmarshal(r.gold, &want)
	valid := decodeAnswer(a.Output, &got)
	g.check(valid && got.Answer == want.Answer)
	seen := map[string]bool{}
	for _, item := range got.Citations {
		if !seen[item] && slices.Contains(want.Citations, item) {
			g.tp++
		} else {
			g.fp++
		}
		seen[item] = true
	}
	g.fn = len(want.Citations) - g.tp
	for _, s := range want.Citations {
		g.check(seen[s])
	}
	g.check(g.fp == 0)
	g.hallucination = !valid || got.Answer != want.Answer || g.fp > 0
	g.pass = g.checks == g.satisfied
	return g
}

const verifyPrompt = `Classify the claims in input order, using only the supplied source documents. Each source has a left and right value. An unknown URL or unsupported operation means UNSUPPORTED_HALLUCINATION. For sum use left + right, difference uses left - right, change_pct is (right - left) * 100 / left, before is 1 if left < right and 0 otherwise. A supported value is VERIFIED if equal to claimed and CONTRADICTED otherwise. Return only {"verdicts":["VERIFIED","CONTRADICTED","UNSUPPORTED_HALLUCINATION", ...]} with one label per claim.`

type verificationInput struct {
	Sources map[string]struct{ Left, Right int }
	Claims  []struct {
		Source, Operation string
		Claimed           int
	}
}

type verdicts struct {
	Verdicts []string `json:"verdicts"`
}

func (r trial) gradeVerification(a Answer) grade {
	var got, want verdicts
	var g grade
	_ = json.Unmarshal(r.gold, &want)
	valid := decodeAnswer(a.Output, &got)
	g.check(valid && len(got.Verdicts) == len(want.Verdicts))
	for i, label := range want.Verdicts {
		actual := ""
		if i < len(got.Verdicts) {
			actual = got.Verdicts[i]
		}
		g.check(actual == label)
		if actual == label {
			if label != "VERIFIED" {
				g.tp++
			}
			continue
		}
		// A wrong defect category both invents a finding and misses the true one.
		if label != "VERIFIED" {
			g.fn++
		}
		if actual != "" && actual != "VERIFIED" {
			g.fp++
		}
	}
	if excess := len(got.Verdicts) - len(want.Verdicts); excess > 0 {
		g.fp += excess
	}
	g.pass = g.checks == g.satisfied
	g.hallucination = !g.pass
	return g
}

const reviewPrompt = `Review this isolated Go or TypeScript diff for functional quality. Find a shared counter race (race, P0_BLOCKER), an inclusive upper bound on a half-open range (off_by_one, P1_HIGH), or a missing deferred Close after a successful open (missing_close, P1_HIGH). Report the new-file line of the increment, loop header, or open respectively. Return only {"findings":[{"line":1,"kind":"race","severity":"P0_BLOCKER"}]}. For a clean change return {"findings":[]}.`

type finding struct {
	Line     int    `json:"line"`
	Kind     string `json:"kind"`
	Severity string `json:"severity"`
}
type review struct {
	Findings []finding `json:"findings"`
}

func (r trial) gradeReview(a Answer) grade {
	var got, want review
	var g grade
	_ = json.Unmarshal(r.gold, &want)
	valid := decodeAnswer(a.Output, &got) && got.Findings != nil
	g.check(valid)
	seen := map[finding]bool{}
	for _, f := range got.Findings {
		if !seen[f] && slices.Contains(want.Findings, f) {
			g.tp++
		} else {
			g.fp++
		}
		seen[f] = true
	}
	for _, f := range want.Findings {
		g.check(seen[f])
	}
	g.check(g.fp == 0)
	g.fn = len(want.Findings) - g.tp
	g.hallucination = !valid || g.fp > 0
	g.pass = g.checks == g.satisfied
	return g
}
