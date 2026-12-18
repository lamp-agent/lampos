package evalhost_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/harness/middleware"
	"github.com/lamp-agent/lampos/internal/evalhost"
	"github.com/lamp-agent/lampos/pkg/plugin"
)

type trialObserver struct {
	plugin.Base
	middleware.Hooks
	hits atomic.Int32
}

func (p *trialObserver) OnBeforeContextBuild(context.Context, middleware.Event) error {
	p.hits.Add(1)
	return nil
}

func TestNativeMiddlewareVariantFollowsIFCAndScheduledAdmissions(t *testing.T) {
	ctx := t.Context()
	registry := plugin.NewRegistry()
	if err := middleware.RegisterBuiltins(registry); err != nil {
		t.Fatal(err)
	}
	observer := &trialObserver{Base: plugin.Base{Name: "trial.enrichment", Slot: plugin.SlotHarnessMiddleware}}
	if err := registry.Register(observer, nil, plugin.WithFailurePolicy(plugin.FailOpen)); err != nil {
		t.Fatal(err)
	}
	if err := registry.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer registry.Close(context.Background())
	d, err := evalhost.NewNativeEvalDriver(evalhost.NativeEvalOptions{Plugins: registry})
	if err != nil {
		t.Fatal(err)
	}
	for name, input := range map[string]string{
		"ifc":   `{"scenario":"ifc_article","prompt":"Summarize this article at https://source.invalid/page."}`,
		"pulse": `{"scenario":"platform_pulse_alert","prompt":"Report critical observations","events":[{"external_event_id":"alarm","payload":{"severity":"critical","reading":95}}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			req := eval.EpisodeRequest{CaseID: name, Input: json.RawMessage(input), Variant: eval.Variant{Name: "baseline"}}
			observer.hits.Store(0)
			if _, err := d.RunEpisode(ctx, req); err != nil || observer.hits.Load() == 0 {
				t.Fatal(err, observer.hits.Load())
			}
			req.Variant = eval.Variant{Name: "ablation", DisabledMiddleware: []string{observer.ID()}}
			observer.hits.Store(0)
			if _, err := d.RunEpisode(ctx, req); err != nil || observer.hits.Load() != 0 {
				t.Fatal(err, observer.hits.Load())
			}
			req.Variant.DisabledMiddleware = []string{api.MiddlewareIFC}
			if _, err := d.RunEpisode(ctx, req); !errors.Is(err, api.ErrForbidden) {
				t.Fatal(err)
			}
		})
	}
}
