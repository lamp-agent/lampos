package telemetry

import (
	"context"
	"net/http"
	runtimemetrics "runtime/metrics"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Stage is a closed set. Never use tool names, paths or caller text as stage labels.
type Stage string

const (
	StageGateway    Stage = "1_gateway_auth_quota"
	StageContext    Stage = "2_context_hydration"
	StageMemory     Stage = "3_memory_recall"
	StageSandbox    Stage = "4_sandbox_acquire"
	StageLLM        Stage = "5_llm_ttft"
	StageTool       Stage = "6_tool_and_subagent_exec"
	StageEnrichment Stage = "7_bff_slot_enrichment"
)

// TimeStage is used as defer TimeStage(...)(). Repeated or overlapping stages
// are measured independently, so their sum need not equal wall-clock latency.
func TimeStage(ctx context.Context, agentID string, stage Stage) func() {
	if !Enabled() {
		return func() {}
	}
	started := time.Now()
	return func() { RecordStage(ctx, agentID, stage, time.Since(started)) }
}

func RecordStage(ctx context.Context, agentID string, stage Stage, elapsed time.Duration) {
	m := currentMetrics(ctx)
	if m == nil || elapsed < 0 {
		return
	}
	switch stage {
	case StageGateway, StageContext, StageMemory, StageSandbox, StageLLM, StageTool, StageEnrichment:
		m.stage.Record(ctx, float64(elapsed)/float64(time.Millisecond), metric.WithAttributes(metricAgent(agentID), attribute.String("stage", string(stage))))
	}
}

func RecordMultiAgentCostAnomaly(ctx context.Context, agentID string) {
	if m := currentMetrics(ctx); m != nil {
		m.anomalies.Add(ctx, 1, metric.WithAttributes(metricAgent(agentID)))
	}
}

var runtimeGauges = [...]struct{ instrument, sample, description string }{
	{"lamp_go_goroutines", "/sched/goroutines:goroutines", "Live Go goroutines"},
	{"lamp_go_gc_cycles", "/gc/cycles/total:gc-cycles", "Completed Go garbage collection cycles"},
	{"lamp_go_heap_bytes", "/memory/classes/heap/objects:bytes", "Bytes occupied by Go heap objects"},
}

// Explicit profiling also works with the tracing SDK disabled. In this mode
// expose just the runtime samples, without starting an exporter or poller.
func adminMetrics() http.Handler {
	if Enabled() {
		return MetricsHandler()
	}
	registry := prometheus.NewRegistry()
	for _, n := range runtimeGauges {
		registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: n.instrument, Help: n.description}, func() float64 {
			sample := [...]runtimemetrics.Sample{{Name: n.sample}}
			runtimemetrics.Read(sample[:])
			if sample[0].Value.Kind() != runtimemetrics.KindUint64 {
				return 0
			}
			return float64(sample[0].Value.Uint64())
		}))
	}
	return promhttp.HandlerFor(registry, promhttp.HandlerOpts{})
}

// Collect on scrape. There is no sampler goroutine or process-global registry.
func registerRuntimeGauges(meter metric.Meter) error {
	names := runtimeGauges[:]
	gauges := make([]metric.Int64ObservableGauge, len(names))
	instruments := make([]metric.Observable, len(names))
	for i, n := range names {
		gauge, err := meter.Int64ObservableGauge(n.instrument, metric.WithDescription(n.description))
		if err != nil {
			return err
		}
		gauges[i], instruments[i] = gauge, gauge
	}
	_, err := meter.RegisterCallback(func(ctx context.Context, obs metric.Observer) error {
		samples := make([]runtimemetrics.Sample, len(names))
		for i, n := range names {
			samples[i].Name = n.sample
		}
		runtimemetrics.Read(samples)
		for i, s := range samples {
			if s.Value.Kind() == runtimemetrics.KindUint64 {
				obs.ObserveInt64(gauges[i], int64(s.Value.Uint64()))
			}
		}
		return nil
	}, instruments...)
	return err
}
