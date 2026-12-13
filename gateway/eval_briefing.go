package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
)

// A synthetic event is eligible only in a pinned creator or Arena trial. Its
// input contains neither an answer nor the expected disposition. The episode
// uses a fresh private Dot, never an app room, delivery channel or subscription.
func (d *NativeEvalDriver) briefingEpisode(ctx context.Context, req eval.EpisodeRequest) (eval.EpisodeResult, error) {
	if (!d.opts.creatorTrial && !d.opts.arena) || d.opts.agent == nil || d.opts.checkAgent == nil ||
		api.IsSystemAgentID(d.opts.agent.Definition.ID) {
		return eval.EpisodeResult{}, api.ErrForbidden
	}
	var in struct {
		Scenario string `json:"scenario"`
		Prompt   string `json:"prompt"`
		Payload  string `json:"event_payload"`
	}
	if decodeCallJSON(bytes.NewReader(req.Input), &in) != nil || in.Scenario != "harvested" || !replayText(in.Prompt, 4096) {
		return eval.EpisodeResult{}, api.ErrInvalid
	}
	raw, err := wire.CanonicalEventPayload(in.Payload)
	if err != nil {
		return eval.EpisodeResult{}, err
	}
	if err = d.opts.checkAgent(ctx); err != nil {
		return eval.EpisodeResult{}, err
	}
	trial := d.isolatedTrial([]string{})
	ep, err := trial.episode(ctx, req)
	if err != nil {
		return eval.EpisodeResult{}, err
	}
	ep.briefing = true
	// Personal and app briefings use the same analysis profile in the
	// durable driver. No provider continuations or executable tools are needed.
	err = ep.open(ctx, nil, func(cfg *engine.Config) {
		cfg.Primary.ToolNames, cfg.Primary.SkillNames = []string{}, []string{}
		cfg.Primary.CodeModeEnabled, cfg.Primary.ComputerAccess = false, false
	})
	if err == nil {
		err = ep.analyzeEvent(ctx, in.Prompt, json.RawMessage(raw))
	}
	result, collectErr := ep.result()
	return result, errors.Join(err, collectErr)
}

func (e *nativeEpisode) analyzeEvent(ctx context.Context, instruction string, payload json.RawMessage) error {
	if e.session.AppID != "" || e.session.LastSeq != 0 || e.trialQueue == nil {
		return api.ErrForbidden
	}
	events, err := json.Marshal([]map[string]any{{
		"seq_no": 1, "external_event_id": "fixture-1", "payload": payload,
	}})
	if err != nil {
		return err
	}
	input, err := json.Marshal(engine.RunInput{Text: instruction, Events: events,
		Participant: &api.Participant{ActorType: "HUMAN", ActorID: "fixture", DisplayName: "Fixture"}})
	if err != nil {
		return err
	}
	overrides, err := json.Marshal(e.overrides)
	if err != nil {
		return err
	}
	submitted, err := e.trialQueue.CreateRun(ctx, store.Run{ID: newUUID(), Owner: e.owner, SessionID: e.session.ID,
		Origin: store.OriginProactiveEventBatch, Input: input, Overrides: overrides, Mode: "immediate"})
	if err != nil {
		return err
	}
	run, err := e.awaitTrial(ctx, submitted)
	if err != nil {
		return err
	}
	if err = e.opts.checkAgent(ctx); err != nil {
		return err
	}
	history, err := e.store.History(ctx, e.owner, e.session.ID, 0, 2)
	if err != nil {
		return err
	}
	if !run.TaintState.IsTainted {
		return errors.New("event trial lacks input provenance")
	}
	// Only the durable status plus committed evidence can establish silence.
	// A timeout, a blank answer or text claiming suppression does not qualify.
	var decision string
	switch {
	case run.Status == store.RunCompletedSuppressed && len(history) == 0:
		decision = "suppress"
	case run.Status == store.RunCompleted && len(history) == 1 && history[0].Role == api.Assistant &&
		history[0].Modality == api.Text && strings.TrimSpace(history[0].Text) != "" &&
		history[0].DataSource(e.session) == "derived_answer":
		decision, e.answer = "publish", history[0].Text
	default:
		return errors.New("incomplete event trial")
	}
	e.observe(eval.EventDecisionEvent, eval.EventDecisionObservation{Decision: decision})
	return nil
}
