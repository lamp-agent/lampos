package engine

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"
	"unicode"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

type CallTaskStatus struct {
	SessionID string               `json:"session_id"`
	RunID     string               `json:"run_id"`
	Status    string               `json:"status"`
	Summary   string               `json:"summary,omitempty"`
	Synthesis *SpecialistSynthesis `json:"synthesis,omitempty"`
}

var callTaskDefinition = providers.ToolDefinition{
	Name: "get_task_status", Description: "Check a delegated task by its session ID and read a brief result when it finishes.",
	Parameters: json.RawMessage(`{"type":"object","required":["session_id"],"properties":{"session_id":{"type":"string","minLength":1,"maxLength":128}},"additionalProperties":false}`),
}

// CallTaskStatus reads only the durable worker run delegated by this parent session.
// A standalone realtime replica asks the runtime for this bounded view.
func (h *DynamicHarness) CallTaskStatus(ctx context.Context, parent harness.Session, childID string) (CallTaskStatus, error) {
	var status CallTaskStatus
	if parent.Owner.Validate() != nil || !h.canDelegate(parent) || parent.ID == "" || parent.DotID == "" || childID == parent.ID {
		return status, api.ErrForbidden
	}
	if err := h.checkAgentRevision(ctx, parent, HarnessProfile{sessionID: parent.ID, AgentID: parent.AgentID, AgentVersion: parent.AgentVersion}); err != nil {
		return status, err
	}
	if parent.AppID != "" {
		if err := store.AuthorizeSessionParticipant(ctx, h.cfg.Store, parent); err != nil {
			return status, err
		}
	}
	if h.cfg.CallTaskLookup != nil {
		return h.cfg.CallTaskLookup(ctx, parent, childID)
	}
	if h.cfg.Durable == nil {
		return status, api.ErrForbidden
	}
	child, err := h.cfg.Store.Get(ctx, parent.Owner, childID)
	if err != nil {
		return status, err
	}
	if child.ID != childID || child.Kind != harness.Task || child.Owner != parent.Owner ||
		child.DotID != parent.DotID || child.ParentSessionID != parent.ID || child.AppID != parent.AppID || child.SpawnedFromEventID == "" {
		return status, api.ErrForbidden
	}
	id := dispatchID("delegated-run", child.ID)
	r, err := h.cfg.Durable.GetRun(ctx, parent.Owner, id)
	if err != nil {
		return status, err
	}
	if r.ID != id || r.Owner != parent.Owner || r.DotID != parent.DotID || r.SessionID != child.ID || r.ParentSessionID != parent.ID {
		return status, api.ErrForbidden
	}
	if parent.AppID != "" {
		actor, ok := api.InitiatingParticipant(ctx)
		if !ok || !r.InitiatedBy(actor) {
			return status, api.ErrForbidden
		}
	}
	if api.IsSystemAgentID(child.AgentID) {
		if err = h.checkSessionAgent(ctx, child); err != nil {
			return status, err
		}
	}
	status = CallTaskStatus{SessionID: child.ID, RunID: r.ID, Status: string(r.Status)}
	if r.Status != store.RunCompleted {
		return status, nil
	}
	// The child can already have later user turns and summaries. Read only
	// the canonical assistant event committed by this run's terminal step.
	var checkpoint struct{ WindowSeqs []uint64 }
	if err := json.Unmarshal(r.Checkpoint, &checkpoint); err != nil {
		return CallTaskStatus{}, err
	}
	if len(checkpoint.WindowSeqs) == 0 {
		return status, nil
	}
	seq := checkpoint.WindowSeqs[len(checkpoint.WindowSeqs)-1]
	history, ok := h.cfg.Store.(interface {
		History(context.Context, api.Scope, string, uint64, int) ([]harness.SessionEvent, error)
	})
	if !ok || seq == 0 {
		return status, nil
	}
	rows, err := history.History(ctx, parent.Owner, child.ID, seq-1, 1)
	if err != nil {
		return CallTaskStatus{}, err
	}
	if len(rows) != 1 || rows[0].ID != dispatchID("run-event", r.ID, strconv.Itoa(r.CheckpointStep), "0") ||
		rows[0].Seq != seq || rows[0].Owner != parent.Owner || rows[0].SessionID != child.ID || rows[0].DotID != parent.DotID || rows[0].Role != api.Assistant {
		return CallTaskStatus{}, api.ErrConflict
	}
	if api.IsSystemAgentID(child.AgentID) {
		status.Synthesis, err = specialistReceipt(rows[0].Text)
		if err != nil {
			return CallTaskStatus{}, err
		}
	} else {
		status.Summary = callSummary(rows[0].Text)
	}
	return status, nil
}

func callSummary(text string) string {
	const limit = 240
	brief := make([]rune, 0, limit+1)
	space := false
	for _, r := range text {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			space = len(brief) > 0
			continue
		}
		if space {
			brief = append(brief, ' ')
			space = false
		}
		brief = append(brief, r)
		if len(brief) > limit {
			brief[limit-1] = '…'
			return string(brief[:limit])
		}
	}
	return string(brief)
}

// One subscriber per active call observes only jobs accepted in that call.
// SQL remains the source of truth across runtime replicas and restarts.
type callTasks struct {
	ctx      context.Context
	cancel   context.CancelFunc
	trackIDs chan string
	done     chan struct{}
}

func (h *DynamicHarness) watchCallTasks(ctx context.Context, parent harness.Session, notify func(context.Context, CallTaskStatus) error) *callTasks {
	if h.cfg.Durable == nil && h.cfg.CallTaskLookup == nil || notify == nil {
		return nil
	}
	ctx, cancel := context.WithCancel(ctx)
	w := &callTasks{ctx: ctx, cancel: cancel, trackIDs: make(chan string, 2048), done: make(chan struct{})}
	go func() {
		defer close(w.done)
		tracked := make(map[string]bool)
		pending := make(map[string]bool)
		tick := time.NewTicker(500 * time.Millisecond)
		defer tick.Stop()
		check := func(id string) {
			status, err := h.CallTaskStatus(ctx, parent, id)
			if err != nil {
				if errors.Is(err, api.ErrForbidden) || errors.Is(err, api.ErrUnauthorizedForAgent) || errors.Is(err, store.ErrNotFound) || errors.Is(err, api.ErrConflict) {
					delete(pending, id)
				}
				return
			}
			switch store.RunStatus(status.Status) {
			case store.RunCompleted, store.RunFailed, store.RunCanceled, store.RunQuarantined:
				if notify(ctx, status) == nil {
					delete(pending, id)
				}
			}
		}
		for {
			var poll <-chan time.Time
			if len(pending) > 0 {
				poll = tick.C
			}
			select {
			case <-ctx.Done():
				return
			case id := <-w.trackIDs:
				if !tracked[id] {
					tracked[id] = true
					pending[id] = true
					check(id)
				}
			case <-poll:
				for id := range pending {
					if ctx.Err() != nil {
						return
					}
					check(id)
				}
			}
		}
	}()
	return w
}

func (w *callTasks) track(childID string) {
	if w == nil || childID == "" {
		return
	}
	select {
	case w.trackIDs <- childID:
	case <-w.ctx.Done():
	}
}

func (w *callTasks) close() {
	if w != nil {
		w.cancel()
		<-w.done
	}
}
