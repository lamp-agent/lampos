package engine

import (
	"context"
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/tools/media"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/mediagen"
)

type countingMedia struct {
	mediagen.Mock
	calls int
	fail  bool
}

func (m *countingMedia) Resolve(string) (string, mediagen.MediaGenProvider, error) {
	return "fixture", m, nil
}
func (m *countingMedia) Video(string) (mediagen.MediaGenProvider, error) { return m, nil }
func (m *countingMedia) GenerateImage(ctx context.Context, q mediagen.Request) (mediagen.Asset, error) {
	m.calls++
	if m.fail {
		return mediagen.Asset{}, errors.New("provider lost the response")
	}
	return m.Mock.GenerateImage(ctx, q)
}
func TestMediaDispatchReceiptSurvivesLostCanonicalCommit(t *testing.T) {
	for _, uncertain := range []bool{false, true} {
		name := "committed artifact"
		if uncertain {
			name = "lost provider response"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			db := store.NewMemory()
			queue := &controlledRuns{RunStore: db, dropToolCommit: !uncertain}
			modelCalls := 0
			model := scriptModel{next: func(_ context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				modelCalls++
				if modelCalls == 1 {
					return batch(emit, call("paid", "generate_media", `{"modality":"image","prompt":"red ball"}`))
				}
				return finish(emit)
			}}
			first, rescuer, s := durableReplicas(t, db, queue, &fixtures{}, model)
			p := &countingMedia{fail: uncertain}
			service := &media.Service{Router: p, Store: artifacts.NewMemoryWithSessions(db), Charge: ChargeMedia}
			for _, r := range []*DynamicHarness{first, rescuer} {
				r.cfg.Media = service
				r.cfg.Primary.ToolNames = append(r.cfg.Primary.ToolNames, media.Name)
			}
			if _, err := first.SubmitRun(ctx, s.Owner, s.ID, "different-sky", TurnInput{Text: "draw"}); err != nil {
				t.Fatal(err)
			}
			run, err := untilCodeStops(t, first, claimStepTest(t, db, "first"))
			if p.calls != 1 || modelCalls != 1 {
				t.Fatal("unexpected number of generation/model calls", p.calls, modelCalls)
			}
			if uncertain {
				if err != nil || run.Status != store.RunWaitingApproval || run.LastError != store.UncertainSideEffect {
					t.Fatal("outcome was not parked", run.Status, err)
				}
				return
			}
			if !errors.Is(err, errCheckpointIO) {
				t.Fatal("expected dropped canonical tool receipt", run.Status, err)
			}
			if err := db.ReleaseRunLease(ctx, run); err != nil {
				t.Fatal(err)
			}
			final, err := untilCodeStops(t, rescuer, claimStepTest(t, db, "rescuer"))
			if err != nil || final.Status != store.RunCompleted || modelCalls != 2 || p.calls != 1 {
				t.Fatal("rescue replayed a paid generation", final.Status, modelCalls, p.calls, err)
			}
		})
	}
}
