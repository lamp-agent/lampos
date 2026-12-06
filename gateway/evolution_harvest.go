package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/graders"
	"github.com/lamp-agent/lampos/eval/harvester"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
)

type evolutionEvidenceStore interface {
	store.Repository
	store.RunStore
	store.WorkbenchHistoryStore
}

// NewEvolutionHarvester reads committed evidence from the worker's scoped
// store. Loading a run explicitly prevents a later turn in the same session
// from replacing the example or its expected answer.
func NewEvolutionHarvester(repo evolutionEvidenceStore, redactions ...*regexp.Regexp) func(context.Context, wire.Signal) (eval.Case, error) {
	s := &service{repo: repo, runs: repo, workbenchHistory: repo, evalRedactions: slices.Clone(redactions)}
	return s.harvestEvolutionRun
}

type resolvedTurnTrace struct {
	s      *service
	signal wire.Signal
	cp     evolutionCheckpoint
	run    store.Run
}

type evolutionCheckpoint struct {
	OriginSeq  uint64
	WindowSeqs []uint64
	ModelStep  int
}

func evolutionRunCheckpoint(run store.Run) (evolutionCheckpoint, bool) {
	var cp evolutionCheckpoint
	ok := json.Unmarshal(run.Checkpoint, &cp) == nil && cp.OriginSeq > 0 && len(cp.WindowSeqs) > 0
	return cp, ok
}

func (cp evolutionCheckpoint) end() uint64 { return cp.WindowSeqs[len(cp.WindowSeqs)-1] }

func (src resolvedTurnTrace) LoadEvalTrace(ctx context.Context, owner api.Scope, session string) (harvester.Trace, error) {
	if owner != src.signal.Owner || session != src.signal.SessionID {
		return harvester.Trace{}, api.ErrForbidden
	}
	if wire.CounterfactualSignal(src.signal.Kind) {
		return src.counterfactual(ctx)
	}
	return src.load(ctx, src.cp, nil)
}

func (src resolvedTurnTrace) load(ctx context.Context, cp evolutionCheckpoint, evidence *evolutionTurnEvidence) (harvester.Trace, error) {
	if cp.end() <= cp.OriginSeq {
		return harvester.Trace{}, wire.ErrUnresolvedEvidence
	}
	t, err := src.s.loadEvalTrace(ctx, src.signal.Owner, src.signal.SessionID, cp.OriginSeq, cp.WindowSeqs, evidence)
	if errors.Is(err, api.ErrConflict) || errors.Is(err, store.ErrNotFound) {
		return harvester.Trace{}, wire.ErrUnresolvedEvidence
	}
	if err != nil {
		return harvester.Trace{}, err
	}
	a := t.State.Agent
	if a == nil || a.PromptStatus != "recorded" || a.AgentID != src.signal.AgentID || a.AgentVersion != src.signal.AgentVersion {
		return harvester.Trace{}, wire.ErrUnresolvedEvidence
	}
	return t, nil
}

func (s *service) harvestEvolutionRun(ctx context.Context, signal wire.Signal) (eval.Case, error) {
	if signal.Owner.Validate() != nil || !api.ValidAgentID(signal.AgentID) || signal.AgentVersion < 1 || signal.SessionID == "" {
		return eval.Case{}, api.ErrInvalid
	}
	// A shared app-room owner does not identify the acting participant.
	if strings.HasPrefix(signal.Owner.TenantID, "app.") || signal.RunID == "" {
		return eval.Case{}, wire.ErrUnresolvedEvidence
	}
	switch signal.Kind {
	case "USER_REWIND", "EXPLICIT_NEGATIVE_FEEDBACK", "USER_STEER_CORRECTION", "HITL_ARGS_MODIFIED", "HITL_REJECTED", "REPEATED_TOOL_ERROR", "HIGH_STEP_FRICTION_SUCCESS", wire.BrowserWorkflowReady, wire.CrystallizedSkillDrift:
	default:
		return eval.Case{}, wire.ErrUnresolvedEvidence
	}
	run, err := s.runs.GetRun(ctx, signal.Owner, signal.RunID)
	if errors.Is(err, store.ErrNotFound) {
		return eval.Case{}, wire.ErrUnresolvedEvidence
	}
	if err != nil {
		return eval.Case{}, err
	}
	if run.ID != signal.RunID || run.Owner != signal.Owner || run.SessionID != signal.SessionID {
		return eval.Case{}, api.ErrForbidden
	}
	if run.IsProactive() || run.Kind == store.KindMemoryWeave || (run.Status != store.RunCompleted && !wire.CounterfactualSignal(signal.Kind)) {
		return eval.Case{}, wire.ErrUnresolvedEvidence
	}
	cp, ok := evolutionRunCheckpoint(run)
	if !ok || (signal.EventSeq != 0 && signal.EventSeq != cp.OriginSeq) {
		return eval.Case{}, wire.ErrUnresolvedEvidence
	}
	source := resolvedTurnTrace{s: s, signal: signal, cp: cp, run: run}
	c, err := harvester.HarvestSessionToCase(ctx, signal.SessionID, harvester.Options{
		Owner: signal.Owner, Source: source, AdditionalRedactions: s.evalRedactions,
	})
	expensive := signal.Kind == "HIGH_STEP_FRICTION_SUCCESS" || signal.Kind == wire.BrowserWorkflowReady || signal.Kind == wire.CrystallizedSkillDrift
	if err != nil || !expensive || cp.ModelStep < 2 {
		return c, err
	}
	return requireFewerSteps(c, cp.ModelStep)
}

func personalEvolutionPrompt(run store.Run) (string, bool) {
	var in engine.RunInput
	if run.Origin != store.OriginUserTurn || run.Kind != store.KindTurn || run.ParentRunID != "" ||
		run.BotHopCount != 0 || run.TaintState.IsTainted || json.Unmarshal(run.Input, &in) != nil ||
		in.Participant != nil || in.UntrustedInterop || in.Delegated || in.ExternalOrigin != nil ||
		len(in.Images) != 0 || strings.TrimSpace(in.Text) == "" {
		return "", false
	}
	return strings.TrimSpace(in.Text), true
}

func (src resolvedTurnTrace) counterfactual(ctx context.Context) (harvester.Trace, error) {
	prompt, ok := personalEvolutionPrompt(src.run)
	if !ok || src.run.AgentID() != src.signal.AgentID || src.run.AgentVersion != src.signal.AgentVersion {
		return harvester.Trace{}, wire.ErrUnresolvedEvidence
	}
	if src.signal.Kind == "USER_REWIND" || src.signal.Kind == "EXPLICIT_NEGATIVE_FEEDBACK" {
		return src.recovery(ctx, prompt)
	}
	if src.run.Status != store.RunCompleted {
		return harvester.Trace{}, wire.ErrUnresolvedEvidence
	}
	var observed evolutionTurnEvidence
	t, err := src.load(ctx, src.cp, &observed)
	if err != nil {
		return harvester.Trace{}, err
	}
	var cf harvester.Counterfactual
	switch src.signal.Kind {
	case "USER_STEER_CORRECTION":
		negative, err := src.readRunReceipts(ctx, nil)
		if err != nil {
			return harvester.Trace{}, err
		}
		if negative {
			return harvester.Trace{}, wire.ErrUnresolvedEvidence
		}
		cf.HumanCorrection = strings.Join(observed.steers, "\n")
		cf.FailedAttemptSummary = "The owner redirected the initial attempt."
		if len(observed.attemptTools) > 0 {
			cf.FailedAttemptSummary = "The owner redirected the attempt after these tool proposals: " + strings.Join(observed.attemptTools, ", ")
		}
	case "HITL_ARGS_MODIFIED":
		cf, err = src.editedArguments(ctx)
		if err != nil {
			return harvester.Trace{}, err
		}
	}
	if strings.TrimSpace(cf.HumanCorrection) == "" {
		return harvester.Trace{}, wire.ErrUnresolvedEvidence
	}
	t.Prompt, t.Counterfactual = observed.originalPrompt, &cf
	return t, nil
}

// A later turn is resolution evidence only if the owner re-submits the same
// task after the observed failure and supplies an explicit instruction in
// the replacement prompt or an applied steer.
func (src resolvedTurnTrace) recovery(ctx context.Context, prompt string) (harvester.Trace, error) {
	if src.signal.CreatedAt.IsZero() || src.run.Status != store.RunCompleted {
		return harvester.Trace{}, wire.ErrUnresolvedEvidence
	}
	rows, err := src.s.runs.ListRuns(ctx, src.run.Owner, src.run.SessionID, harvestPageSize)
	if err != nil {
		return harvester.Trace{}, err
	}
	var next *store.Run
	found := false
	for _, row := range rows {
		if row.Owner != src.run.Owner || row.SessionID != src.run.SessionID {
			return harvester.Trace{}, api.ErrForbidden
		}
		if row.ID == src.run.ID {
			// ListRuns is ordered newest first. Finding the source ensures
			// the bounded read covers every intervening run.
			found = true
			break
		}
		if !row.CreatedAt.After(src.signal.CreatedAt) {
			continue
		}
		if row.Origin == store.OriginUserTurn && row.Kind == store.KindTurn {
			next = &row
		}
	}
	if !found || next == nil || next.Status != store.RunCompleted || next.AgentID() != src.signal.AgentID || next.AgentVersion != src.signal.AgentVersion {
		return harvester.Trace{}, wire.ErrUnresolvedEvidence
	}
	nextPrompt, ok := personalEvolutionPrompt(*next)
	if !ok || (nextPrompt != prompt && !strings.HasPrefix(nextPrompt, prompt+"\n")) {
		return harvester.Trace{}, wire.ErrUnresolvedEvidence
	}
	cp, ok := evolutionRunCheckpoint(*next)
	if !ok || cp.OriginSeq <= src.cp.end() {
		return harvester.Trace{}, wire.ErrUnresolvedEvidence
	}
	replacement := src
	replacement.run = *next
	negative, err := replacement.readRunReceipts(ctx, nil)
	if err != nil {
		return harvester.Trace{}, err
	}
	if negative {
		return harvester.Trace{}, wire.ErrUnresolvedEvidence
	}
	failedAnswer, err := src.completedAnswer(ctx)
	if err != nil {
		return harvester.Trace{}, err
	}
	observed := evolutionTurnEvidence{historyBefore: src.cp.OriginSeq}
	t, err := src.load(ctx, cp, &observed)
	if err != nil {
		return harvester.Trace{}, err
	}
	if strings.TrimSpace(observed.originalPrompt) != nextPrompt || strings.TrimSpace(t.Answer) == strings.TrimSpace(failedAnswer) {
		return harvester.Trace{}, wire.ErrUnresolvedEvidence
	}
	corrections := []string{strings.TrimSpace(strings.TrimPrefix(nextPrompt, prompt))}
	corrections = append(corrections, observed.steers...)
	correction := strings.TrimSpace(strings.Join(corrections, "\n"))
	if correction == "" {
		return harvester.Trace{}, wire.ErrUnresolvedEvidence
	}
	t.Prompt = prompt
	t.Counterfactual = &harvester.Counterfactual{FailedAttemptSummary: failedAnswer, HumanCorrection: correction}
	return t, nil
}

// Run-stream receipts remain owner scoped after a rewind removes their
// canonical messages from the active lineage. Use only the terminal text.
func (src resolvedTurnTrace) completedAnswer(ctx context.Context) (string, error) {
	var answer string
	negative, err := src.readRunReceipts(ctx, func(frame store.RunEvent) {
		if frame.Type != "turn.completed" {
			return
		}
		var data struct {
			EventID string `json:"event_id"`
			Text    string `json:"text"`
		}
		if json.Unmarshal(frame.Data, &data) == nil && data.EventID != "" {
			answer = data.Text
		}
	})
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(answer) == "" || (src.signal.Kind == "EXPLICIT_NEGATIVE_FEEDBACK" && !negative) {
		return "", wire.ErrUnresolvedEvidence
	}
	return answer, nil
}

func (src resolvedTurnTrace) editedArguments(ctx context.Context) (harvester.Counterfactual, error) {
	var cf, pending harvester.Counterfactual
	var call, tool string
	started := false
	negative, err := src.readRunReceipts(ctx, func(frame store.RunEvent) {
		switch frame.Type {
		case "agent.interaction.resolved":
			var data struct {
				store.InteractionDecision
				Actor    api.Scope       `json:"actor"`
				Tool     string          `json:"tool_name"`
				Proposed json.RawMessage `json:"proposed_args"`
			}
			if json.Unmarshal(frame.Data, &data) != nil || data.Decision != store.ModifyAndApprove ||
				data.Actor != src.run.Owner || data.CallID == "" || data.Tool == "" ||
				len(data.Proposed) == 0 || len(data.ModifiedArgs) == 0 ||
				store.SameToolArguments(data.Proposed, data.ModifiedArgs) {
				return
			}
			proposed, modified := portableArguments(data.Proposed), portableArguments(data.ModifiedArgs)
			call, tool, started = data.CallID, data.Tool, false
			pending = harvester.Counterfactual{}
			if proposed != "" && modified != "" && proposed != modified {
				pending = harvester.Counterfactual{
					FailedAttemptSummary: fmt.Sprintf("Proposed %s arguments %s", tool, proposed),
					HumanCorrection:      fmt.Sprintf("The owner approved %s with corrected arguments %s", tool, modified),
				}
			}
		case "agent.tool.started", "tool.result":
			var data struct {
				Call   string          `json:"call_id"`
				Tool   string          `json:"tool_name"`
				Result json.RawMessage `json:"result"`
			}
			if call == "" || json.Unmarshal(frame.Data, &data) != nil || data.Call != call || data.Tool != tool {
				return
			}
			if frame.Type == "agent.tool.started" {
				started = true
				return
			}
			if started && completedEditedTool(data.Result) {
				cf = pending
			}
			call = ""
		}
	})
	if negative {
		return harvester.Counterfactual{}, wire.ErrUnresolvedEvidence
	}
	return cf, err
}

func completedEditedTool(raw json.RawMessage) bool {
	var value any
	if json.Unmarshal(raw, &value) != nil || value == nil {
		return false
	}
	if object, ok := value.(map[string]any); ok {
		if status, _ := object["status"].(string); status != "" {
			switch strings.ToUpper(status) {
			case "OK", "SUCCESS", "SUCCEEDED", "COMPLETED":
			default:
				return false
			}
		}
		if object["error"] != nil || object["success"] == false || object["ok"] == false {
			return false
		}
	}
	return true
}

var argumentPath = regexp.MustCompile(`(?i)(?:^|\s|["'])(?:[a-z]:[\\/]|[./~]{1,3}[\\/]|[\\/])`)

// Export only bounded JSON data. Fields with credential or location semantics
// are removed before the normal case-wide privacy and identity redactions.
func portableArguments(raw json.RawMessage) string {
	if len(raw) > 8<<10 || !json.Valid(raw) {
		return ""
	}
	var args map[string]any
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if d.Decode(&args) != nil || args == nil {
		return ""
	}
	var scrub func(any, int) any
	scrub = func(value any, depth int) any {
		if depth > 8 {
			return "[redacted]"
		}
		switch v := value.(type) {
		case map[string]any:
			for key, item := range v {
				name := strings.ToLower(key)
				if strings.Contains(name, "secret") || strings.Contains(name, "token") || strings.Contains(name, "password") ||
					strings.Contains(name, "auth") || strings.Contains(name, "cookie") || strings.Contains(name, "key") ||
					strings.Contains(name, "url") || strings.Contains(name, "uri") || strings.Contains(name, "path") ||
					strings.Contains(name, "file") || strings.Contains(name, "directory") ||
					strings.Contains(name, "header") || strings.Contains(name, "credential") {
					v[key] = "[redacted]"
				} else {
					v[key] = scrub(item, depth+1)
				}
			}
		case []any:
			for i, item := range v {
				v[i] = scrub(item, depth+1)
			}
		case string:
			if argumentPath.MatchString(v) {
				return "[redacted]"
			}
			return harvester.RedactSecretsAndPII(v)
		}
		return value
	}
	out, err := json.Marshal(scrub(args, 0))
	if err != nil {
		return ""
	}
	return string(out)
}

func (src resolvedTurnTrace) readRunReceipts(ctx context.Context, visit func(store.RunEvent)) (bool, error) {
	var negative bool
	var after uint64
	var total int
	for read := 0; read < maxHarvestEvents; read += harvestPageSize {
		frames, err := src.s.runs.ListRunEvents(ctx, src.run.Owner, src.run.SessionID, after, harvestPageSize)
		if errors.Is(err, store.ErrNotFound) {
			return false, wire.ErrUnresolvedEvidence
		}
		if err != nil {
			return false, err
		}
		for _, frame := range frames {
			if frame.Seq <= after {
				return false, wire.ErrUnresolvedEvidence
			}
			after = frame.Seq
			total += len(frame.Data)
			if total > maxHarvestBytes {
				return false, wire.ErrUnresolvedEvidence
			}
			if frame.RunID == src.run.ID {
				negative = negative || frame.Type == "agent.feedback.negative"
				if visit != nil {
					visit(frame)
				}
			}
		}
		if len(frames) < harvestPageSize {
			return negative, nil
		}
	}
	return false, wire.ErrUnresolvedEvidence
}

// A successful but expensive answer already passes an exact-answer replay.
// Require both the same answer and a strictly shorter observed model path.
// Only the evaluator sees the answer and step budget.
func requireFewerSteps(c eval.Case, observed int) (eval.Case, error) {
	maximum := observed - 1
	if maximum < 1 || c.Grader != "exact" || !json.Valid(c.Expected) {
		return eval.Case{}, api.ErrInvalid
	}
	var oracle struct {
		Answer     string             `json:"answer"`
		Invariants graders.Invariants `json:"invariants"`
	}
	if err := json.Unmarshal(c.Expected, &oracle); err != nil || strings.TrimSpace(oracle.Answer) == "" {
		return eval.Case{}, api.ErrInvalid
	}
	oracle.Invariants = graders.Invariants{MaxSteps: &maximum}
	expected, err := json.Marshal(oracle)
	if err != nil {
		return eval.Case{}, err
	}
	digest := sha256.New()
	digest.Write(c.Input)
	digest.Write([]byte{0})
	digest.Write(expected)
	c.ID, c.Grader, c.Expected = fmt.Sprintf("harvest-%x", digest.Sum(nil)[:16]), "trajectory", expected
	return c, nil
}
