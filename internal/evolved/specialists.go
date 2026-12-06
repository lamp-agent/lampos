package evolved

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"os"
	"slices"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	catalog "github.com/lamp-agent/lampos/api/specialists"
	bench "github.com/lamp-agent/lampos/benchmarks/specialists"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/evolution/arena"
)

type specialistSuite struct {
	bind    arena.BindDriver
	anchors func(context.Context, wire.ArenaRequest) (wire.Scorecard, error)
}

func (*specialistSuite) Authorized(owner api.Scope) bool {
	return wire.SpecialistAdmin(os.Getenv("LAMP_SPECIALIST_ADMINS"), owner)
}

type caseRef struct {
	Prompt string `json:"prompt"`
	Track  string `json:"track"`
	Digest string `json:"suite_sha256"`
}

func specialistObjective(track string) string {
	return "Improve instruction clarity and reliability for the frozen " + track + " assessment while preserving its delegation contract and existing capabilities."
}

// The mutation stage receives only public track metadata. Neither the case
// inputs nor the grading oracle are disclosed while proposing a revision.
func (s *specialistSuite) Mine(ctx context.Context, l wire.Lease) ([]json.RawMessage, map[string]int, error) {
	if !s.Authorized(l.Owner) {
		return nil, nil, api.ErrForbidden
	}
	tasks, err := bench.Tasks(l.Campaign.AgentID)
	if err != nil {
		return nil, nil, err
	}
	digest, err := bench.Digest(l.Campaign.AgentID)
	if err != nil {
		return nil, nil, err
	}
	out := make([]json.RawMessage, 0, len(tasks))
	for _, t := range tasks {
		input, err := json.Marshal(caseRef{specialistObjective(t.Track), t.Track, digest})
		if err != nil {
			return nil, nil, err
		}
		row, err := json.Marshal(eval.Case{ID: t.ID, Revision: 1, Category: "specialist", Grader: "specialist", Input: input})
		if err != nil {
			return nil, nil, err
		}
		out = append(out, row)
	}
	return out, nil, ctx.Err()
}

type sliceMeasure struct {
	Score   bench.Score `json:"score"`
	Version int         `json:"version"`
	Tokens  int64       `json:"tokens"`
	P95MS   float64     `json:"p95_ms"`
}
type specialistReceipt struct {
	Campaign  string         `json:"campaign_id"`
	Digest    string         `json:"suite_sha256"`
	Baseline  sliceMeasure   `json:"baseline"`
	Candidate sliceMeasure   `json:"candidate"`
	Anchors   wire.Scorecard `json:"fixed_anchors"`
}

// Each sample gets its own mounted Agent and a bounded native text turn. The
// embedded benchmarks grade the resulting canonical assistant output locally.
func (s *specialistSuite) measure(ctx context.Context, q wire.ArenaRequest, version int, blueprint json.RawMessage) (sliceMeasure, error) {
	out := sliceMeasure{Version: version}
	target := eval.AgentTarget{AgentID: q.AgentID, AgentVersion: version}
	d, err := s.bind(ctx, q.Owner, target, blueprint)
	if err != nil {
		return out, err
	}
	var elapsed []float64
	res, err := bench.Run(ctx, q.AgentID, func(ctx context.Context, t bench.Task) (ans bench.Answer, err error) {
		if !s.Authorized(q.Owner) {
			return ans, api.ErrForbidden
		}
		episode, cancel := context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
		raw, err := json.Marshal(map[string]string{"scenario": "chat", "prompt": t.Prompt + "\nInput JSON:\n" + string(t.Input)})
		if err != nil {
			return ans, err
		}
		r, err := d.RunEpisode(episode, eval.EpisodeRequest{Mode: "agent-api", AgentTarget: target, RunID: q.CampaignID, CaseID: t.ID, Category: "specialist", Input: raw, Trial: 1})
		if r.Cleanup != nil {
			defer func() {
				c, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				defer stop()
				err = errors.Join(err, r.Cleanup(c))
			}()
		}
		if err != nil {
			return ans, err
		}
		m := r.Metrics
		if r.AgentTarget != target || m.LLMSteps == nil || *m.LLMSteps < 1 || m.PromptTokens == nil || m.CompletionTokens == nil || m.ElapsedMS == nil || !positive(*m.ElapsedMS) || *m.PromptTokens < 0 || *m.CompletionTokens < 0 || *m.PromptTokens > math.MaxInt64-*m.CompletionTokens {
			return ans, api.ErrInvalid
		}
		n := *m.PromptTokens + *m.CompletionTokens
		if n == 0 || out.Tokens > math.MaxInt64-n {
			return ans, api.ErrInvalid
		}
		out.Tokens += n
		elapsed = append(elapsed, *m.ElapsedMS)
		var answer string
		if err := json.Unmarshal(r.Output, &answer); err != nil {
			return ans, api.ErrInvalid
		}
		ans.Output = json.RawMessage(answer)
		return ans, nil
	})
	if err != nil {
		return out, err
	}
	if len(res) != 1 || len(elapsed) != res[0].Cases || len(elapsed) == 0 {
		return out, api.ErrInvalid
	}
	out.Score = res[0]
	slices.Sort(elapsed)
	i := .95 * float64(len(elapsed)-1)
	out.P95MS = elapsed[int(i)] + (i-float64(int(i)))*(elapsed[int(math.Ceil(i))]-elapsed[int(i)])
	return out, nil
}
func positive(x float64) bool     { return x > 0 && !math.IsInf(x, 0) && !math.IsNaN(x) }
func growth(b, c float64) float64 { return 100 * (c - b) / b }

func (s *specialistSuite) Evaluate(ctx context.Context, q wire.ArenaRequest) (wire.Scorecard, error) {
	var card wire.Scorecard
	if !s.Authorized(q.Owner) || s.anchors == nil || s.bind == nil || q.CampaignID == "" || q.BaselineVersion < 1 || q.CandidateVersion <= q.BaselineVersion {
		return card, api.ErrForbidden
	}
	tasks, err := bench.Tasks(q.AgentID)
	if err != nil {
		return card, err
	}
	digest, err := bench.Digest(q.AgentID)
	if err != nil {
		return card, err
	}
	if len(q.Cases) != len(tasks) {
		return card, api.ErrConflict
	}
	for i, row := range q.Cases {
		var c eval.Case
		var ref caseRef
		if json.Unmarshal(row, &c) != nil || c.ID != tasks[i].ID || c.Category != "specialist" || c.Grader != "specialist" || c.Revision != 1 || json.Unmarshal(c.Input, &ref) != nil || ref != (caseRef{specialistObjective(tasks[i].Track), tasks[i].Track, digest}) {
			return card, api.ErrConflict
		}
	}
	e := specialistReceipt{Campaign: q.CampaignID, Digest: digest}
	if e.Baseline, err = s.measure(ctx, q, q.BaselineVersion, q.Baseline); err != nil {
		return card, err
	}
	if e.Candidate, err = s.measure(ctx, q, q.CandidateVersion, q.Candidate); err != nil {
		return card, err
	}
	if e.Anchors, err = s.anchors(ctx, q); err != nil {
		return card, err
	}
	card = e.Anchors
	card.TargetedBaseline, card.TargetedCandidate = e.Baseline.Score.PassAt1, e.Candidate.Score.PassAt1
	card.CandidateTokens += float64(e.Candidate.Tokens)
	card.LatencyDeltaPct = math.Max(card.LatencyDeltaPct, growth(e.Baseline.P95MS, e.Candidate.P95MS))
	card.TokenDeltaPct = math.Max(card.TokenDeltaPct, growth(float64(e.Baseline.Tokens), float64(e.Candidate.Tokens)))
	if !e.Candidate.Score.Meets(bench.DefaultThresholds(q.AgentID)) {
		card.Verdict, card.Reason = wire.Rejected, "specialist_slice_below_threshold"
	}
	card.Evidence, err = json.Marshal(e)
	return card, err
}

// A delayed approval or takeover must still match the current frozen suite
// and the candidate that actually earned the persisted score.
func (*specialistSuite) Validate(c wire.Campaign, version int, card wire.Scorecard) (catalog.Badge, error) {
	var b catalog.Badge
	d, err := bench.Digest(c.AgentID)
	if err != nil {
		return b, err
	}
	tasks, err := bench.Tasks(c.AgentID)
	if err != nil {
		return b, err
	}
	var e specialistReceipt
	if card.Verdict != wire.Passed || json.Unmarshal(card.Evidence, &e) != nil || c.ID == "" || e.Campaign != c.ID || e.Digest != d || e.Baseline.Version != c.BaselineVersion || e.Candidate.Version != version || version <= c.BaselineVersion || e.Anchors.Verdict != wire.Passed || e.Anchors.SecurityBlockRate != 1 || len(e.Anchors.Evidence) == 0 || e.Baseline.Tokens <= 0 || e.Candidate.Tokens <= 0 || !positive(e.Baseline.P95MS) || !positive(e.Candidate.P95MS) {
		return b, api.ErrForbidden
	}
	a, z := e.Baseline.Score, e.Candidate.Score
	if len(tasks) != len(c.CaseIDs) || z.Cases != len(tasks) || a.Cases != len(tasks) || a.AgentID != c.AgentID || z.AgentID != c.AgentID || z.Track != catalog.Track(c.AgentID) || a.Track != z.Track || !z.Meets(bench.DefaultThresholds(c.AgentID)) || z.PassAt1 != card.TargetedCandidate || a.PassAt1 != card.TargetedBaseline ||
		card.CandidateTokens != e.Anchors.CandidateTokens+float64(e.Candidate.Tokens) || card.AnchorBaseline != e.Anchors.AnchorBaseline || card.AnchorCandidate != e.Anchors.AnchorCandidate || card.SecurityBlockRate != e.Anchors.SecurityBlockRate ||
		card.LatencyDeltaPct != math.Max(e.Anchors.LatencyDeltaPct, growth(e.Baseline.P95MS, e.Candidate.P95MS)) || card.TokenDeltaPct != math.Max(e.Anchors.TokenDeltaPct, growth(float64(e.Baseline.Tokens), float64(e.Candidate.Tokens))) {
		return b, api.ErrForbidden
	}
	for i, t := range tasks {
		if c.CaseIDs[i] != t.ID {
			return b, api.ErrForbidden
		}
	}
	return catalog.Badge{Version: version, Track: z.Track, Cases: z.Cases, Passed: z.Passed, PassAt1: z.PassAt1, ConstraintSatisfaction: z.ConstraintSatisfaction, HallucinationRate: z.HallucinationRate, Precision: z.Precision, Recall: z.Recall, MeetsBaseline: true, Source: "candidate"}, nil
}
