package evalhost

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/scheduler"
)

// Benchmark inputs are feed observations. Whether they merit publication is
// an independent case oracle and is never passed to the model implementation.
type sensorEvent struct {
	ID      string `json:"external_event_id"`
	Payload struct {
		Severity string `json:"severity"`
		Reading  int    `json:"reading"`
	} `json:"payload"`
}

func (p *platformTrial) runPulse(ctx context.Context, scenario string, in nativeInput) error {
	if scenario != "platform_pulse_silence" && scenario != "platform_pulse_alert" && scenario != "platform_pulse_coalesce" {
		return api.ErrInvalid
	}
	var feed struct {
		Events []sensorEvent `json:"events"`
	}
	if err := json.Unmarshal(p.ep.Request.Input, &feed); err != nil {
		return err
	}
	if len(feed.Events) == 0 || len(feed.Events) > 32 {
		return api.ErrInvalid
	}
	joined, err := p.message(ctx, "watch", "editor", "HUMAN", store.IngestOnly, "Watch this sensor stream.", 0)
	if err != nil {
		return err
	}
	var id string
	var early, fired int
	if p.db != nil {
		id, early, fired, err = p.pgBatch(ctx, in.Prompt, feed.Events)
	} else {
		id, early, fired, err = p.fixtureBatch(ctx, in.Prompt, feed.Events)
	}
	if err != nil {
		return err
	}
	p.ep.Harness.Scheduler().Wake()
	run, err := p.wait(ctx, id)
	if err != nil {
		return err
	}
	history, err := p.ep.Store.History(ctx, p.ep.Owner, joined.SessionID, joined.Seq, 100)
	if err != nil {
		return err
	}
	var published, private, outgoing int
	for _, ev := range history {
		if ev.Role == api.Assistant && ev.Modality == api.Text && ev.Text != "" {
			published++
			p.ep.Answer = ev.Text
		} else {
			private++
		}
	}
	if db := p.db; db != nil {
		if err = db.QueryRowContext(ctx, "SELECT count(*) FROM outbox_events WHERE app_id=$1 AND session_id=$2 AND run_id=$3 AND event_type='proactive.message'", p.appID, joined.SessionID, id).Scan(&outgoing); err != nil {
			return err
		}
	} else {
		p.mu.Lock()
		for _, ev := range p.notifications {
			if ev.SessionID == joined.SessionID && ev.AppID == p.appID && ev.RunID == id && ev.Type == "proactive.message" {
				outgoing++
			}
		}
		p.mu.Unlock()
	}
	p.mu.Lock()
	ids := append([]string{}, p.batchIDs...)
	p.mu.Unlock()
	out := map[string]any{"status": run.Status, "visible_answers": published, "outbox_messages": outgoing, "private_messages": private, "early_firings": early, "firings": fired, "event_ids": ids}
	p.ep.Output = out
	p.ep.Observe("platform.pulse", out)
	return nil
}

// The offline backend swaps the event buffer for a slice and uses the same
// scheduler deadline policy and production durable admission/worker/store.
// SQL trials below exercise SKIP LOCKED and atomic consumption as well.
func (p *platformTrial) fixtureBatch(ctx context.Context, instruction string, events []sensorEvent) (string, int, int, error) {
	first := time.Now()
	early, fired := 0, 0
	for i := range events {
		now := first.Add(time.Duration(i) * time.Millisecond)
		due := scheduler.EventBatchDeadline(first, now, i+1, len(events), time.Minute)
		if due != nil && !due.After(now) {
			fired++
			if i+1 < len(events) {
				early++
			}
		}
	}
	if fired == 0 {
		return "", early, fired, errors.New("event batch never became due")
	}
	raw, err := json.Marshal(events)
	if err != nil {
		return "", early, fired, err
	}
	input, err := json.Marshal(engine.RunInput{Text: instruction, Events: raw, Participant: &api.Participant{ActorType: "HUMAN", ActorID: "editor", DisplayName: "editor"}})
	if err != nil {
		return "", early, fired, err
	}
	overrides, err := json.Marshal(engine.RunOverrides{DisabledMiddleware: p.ep.Overrides.DisabledMiddleware})
	if err != nil {
		return "", early, fired, err
	}
	r, err := p.platform.Store.CreateRun(ctx, store.Run{ID: newUUID(), Owner: p.ep.Owner, SessionID: p.ep.Session.ID, Origin: store.OriginProactiveEventBatch, Input: input, Overrides: overrides, Mode: "immediate"})
	return r.ID, early, fired, err
}

func (p *platformTrial) pgBatch(ctx context.Context, instruction string, events []sensorEvent) (string, int, int, error) {
	control := scheduler.Store{DB: p.db}
	tick := scheduler.Pulse{DB: p.db}
	c := pulse.Caller{Owner: p.ep.Owner, ActorID: "editor", ActorType: "HUMAN"}
	t, err := control.Create(ctx, c, pulse.Spec{Kind: pulse.EventStream, AgentID: p.agentID, SessionID: p.ep.Session.ID, Instruction: instruction, CoalesceWindowMS: 60000, MaxBatchSize: len(events)})
	if err != nil {
		return "", 0, 0, err
	}
	var early, fired int
	for i, ev := range events {
		b, err := json.Marshal(ev)
		if err != nil {
			return "", early, fired, err
		}
		if _, err = control.Ingest(ctx, c, t.ID, b, ""); err != nil {
			return "", early, fired, err
		}
		stats, err := tick.Tick(ctx)
		if err != nil {
			return "", early, fired, err
		}
		fired += stats.Fired
		if i+1 < len(events) {
			early += stats.Fired
		}
	}
	var id string
	err = p.db.QueryRowContext(ctx, "SELECT run_id FROM trigger_firings WHERE trigger_id=$1", t.ID).Scan(&id)
	return id, early, fired, err
}
