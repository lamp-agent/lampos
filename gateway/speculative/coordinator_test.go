package speculative

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestLimiterCoalescesConcurrentHintsByOwner(t *testing.T) {
	var l Limiter
	owner := api.Scope{TenantID: "a", UserID: "alice"}
	var ok atomic.Int32
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if l.Admit(owner) {
				ok.Add(1)
			}
		}()
	}
	wg.Wait()
	if ok.Load() != 1 || !l.Admit(api.Scope{TenantID: "b", UserID: "alice"}) {
		t.Fatal("unbounded or cross-tenant hint bucket")
	}
	l.recent[owner] = time.Now().Add(-time.Minute)
	if !l.Admit(owner) {
		t.Fatal("expired bucket blocked the next draft")
	}
}

func TestIndependentStagesStopOnRuntimeClose(t *testing.T) {
	var c Coordinator
	owner := api.Scope{TenantID: "t", UserID: "alice"}
	entered := make(chan string, 3)
	var finished atomic.Int32
	allow := func() bool { return true }
	var stages []Stage
	for _, name := range []string{"window", "memory", "computer"} {
		stages = append(stages, Stage{Name: name, Run: func(ctx context.Context) (bool, error) {
			entered <- name
			<-ctx.Done()
			finished.Add(1)
			return false, ctx.Err()
		}})
	}
	ctx, cancel := context.WithCancel(t.Context())
	if !c.Start(ctx, owner, allow, stages...) {
		t.Fatal("initial hint rejected")
	}
	cancel()
	defer c.Close()
	for range stages {
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("stages serialized")
		}
	}
	if finished.Load() != 0 || c.Start(t.Context(), owner, allow, stages...) {
		t.Fatal("request cancellation or duplicate submission affected the background work")
	}
	c.Close()
	if finished.Load() != 3 || c.Start(t.Context(), owner, allow, stages...) {
		t.Fatal("runtime shutdown leaked a stage")
	}
}

func TestPartiallyAdmittedHintCountsBusyStageOnce(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "")
	p, err := telemetry.Init(t.Context(), "prewarm-test", telemetry.Config{Exporter: "memory"})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Shutdown(context.Background())
	var c Coordinator
	defer c.Close()
	owner := api.Scope{TenantID: "t", UserID: "u"}
	allow := func() bool { return true }
	active := make(chan struct{})
	computer := Stage{Name: "computer", Run: func(ctx context.Context) (bool, error) {
		close(active)
		<-ctx.Done()
		return false, ctx.Err()
	}}
	window := Stage{Name: "window", Run: func(context.Context) (bool, error) { return true, nil }}
	if !c.Start(t.Context(), owner, allow, computer) {
		t.Fatal("computer stage rejected")
	}
	<-active
	if !c.Start(t.Context(), owner, allow, computer, window) {
		t.Fatal("free window stage rejected")
	}
	c.Close()
	var got metricdata.ResourceMetrics
	if err := p.Reader.Collect(t.Context(), &got); err != nil {
		t.Fatal(err)
	}
	for _, scope := range got.ScopeMetrics {
		for _, metric := range scope.Metrics {
			if metric.Name != "lamp_speculative_prewarm_total" {
				continue
			}
			for _, v := range metric.Data.(metricdata.Sum[int64]).DataPoints {
				stage, _ := v.Attributes.Value("stage")
				outcome, _ := v.Attributes.Value("outcome")
				if stage.AsString() == "computer" && outcome.AsString() == "shed" && v.Value == 1 {
					return
				}
			}
		}
	}
	t.Fatal("missing or duplicated shed count for busy computer")
}

func TestWorkspaceIntent(t *testing.T) {
	for text, want := range map[string]bool{
		"hello": false, "How is your day?": false, "代码是什么": false, "我今天想聊聊天": false, "Test my patience": false,
		"帮我修改项目中的配置文件": true, "打开浏览器访问这个网址": true, "Run the repository tests": true, "go test ./...": true,
		"Open https://docs.example/": true, "fix config.yaml": true,
	} {
		if got := (IntentClassifier{}).Actionable(text); got != want {
			t.Errorf("draft %q actionable=%t", text, got)
		}
	}
}
