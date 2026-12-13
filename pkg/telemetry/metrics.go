package telemetry

import (
	"context"
	"errors"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"net/http"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/prometheus/otlptranslator"
	"go.opentelemetry.io/otel/attribute"
	promexport "go.opentelemetry.io/otel/exporters/prometheus"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
)

type metrics struct {
	provider *sdkmetric.MeterProvider
	reader   *sdkmetric.ManualReader
	handler  http.Handler

	stage        metric.Float64Histogram
	anomalies    metric.Int64Counter
	ttft         metric.Float64Histogram
	ttfa         metric.Float64Histogram
	wake         metric.Float64Histogram
	tokens       metric.Int64Counter
	runs         metric.Int64Counter
	outbox       metric.Int64Counter
	degraded     metric.Int64Counter
	ifcBlocks    metric.Int64Counter
	ratio        metric.Float64Gauge
	prewarm      metric.Int64Counter
	toolHits     metric.Int64Counter
	savedLatency metric.Float64Histogram
	lockAcquire  metric.Float64Histogram
	lockRejected metric.Int64Counter

	workflowRuns    metric.Int64Counter
	workflowTokens  metric.Int64Counter
	workflowLatency metric.Float64Histogram

	cacheMu sync.Mutex
	input   uint64
	cached  uint64
}

func newMetrics(memory bool, res *resource.Resource) (*metrics, error) {
	registry := prometheus.NewRegistry()
	exporter, err := promexport.New(
		promexport.WithRegisterer(registry),
		promexport.WithTranslationStrategy(otlptranslator.NoTranslation),
		promexport.WithoutScopeInfo(),
		promexport.WithoutTargetInfo(),
	)
	if err != nil {
		return nil, err
	}
	m := &metrics{handler: promhttp.HandlerFor(registry, promhttp.HandlerOpts{})}
	// Bound per-instrument series even with a large installed Agent catalog.
	opts := []sdkmetric.Option{sdkmetric.WithReader(exporter), sdkmetric.WithResource(res), sdkmetric.WithCardinalityLimit(2000)}
	if memory {
		m.reader = sdkmetric.NewManualReader()
		opts = append(opts, sdkmetric.WithReader(m.reader))
	}
	m.provider = sdkmetric.NewMeterProvider(opts...)
	meter := m.provider.Meter("github.com/lamp-agent/lampos/pkg/telemetry")
	histogram := func(name, description string) (metric.Float64Histogram, error) {
		return meter.Float64Histogram(name, metric.WithUnit("ms"), metric.WithDescription(description),
			metric.WithExplicitBucketBoundaries(0.1, 0.5, 1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000))
	}
	var ttftErr, ttfaErr, wakeErr, tokensErr, runsErr, outboxErr, ratioErr, ifcErr error
	var prewarmErr, hitsErr, savedErr, degradedErr error
	var workflowErr, workflowTokensErr, workflowLatencyErr error
	var stageErr, anomalyErr error
	var lockErr, rejectedErr error
	m.lockAcquire, lockErr = histogram("lamp_pg_lock_pool_acquire_ms", "Time to borrow a direct session writer connection, including failed attempts")
	m.lockRejected, rejectedErr = meter.Int64Counter("lamp_pg_lock_pool_rejected_total", metric.WithDescription("Session writer connections rejected by the pool wait timeout"))
	m.stage, stageErr = histogram("lamp_turn_stage_duration_ms", "Duration of each observed turn stage")
	m.anomalies, anomalyErr = meter.Int64Counter("lamp_multiagent_cost_anomaly_total", metric.WithDescription("Completed run trees exceeding the configured cost multiplier"))
	m.ttft, ttftErr = histogram("lamp_gen_ai_ttft_ms", "Time to first model token")
	m.ttfa, ttfaErr = histogram("lamp_realtime_ttfa_ms", "Time to first audio")
	m.wake, wakeErr = histogram("lamp_sandbox_wake_duration_ms", "Sandbox wake duration")
	m.tokens, tokensErr = meter.Int64Counter("lamp_gen_ai_tokens_total", metric.WithDescription("Provider token usage with cached input included in input"))
	m.runs, runsErr = meter.Int64Counter("lamp_agent_runs_total", metric.WithDescription("Terminal Agent runs"))
	m.outbox, outboxErr = meter.Int64Counter("lamp_outbox_deliveries_total", metric.WithDescription("Webhook delivery attempts"))
	m.degraded, degradedErr = meter.Int64Counter("lamp_cache_degraded_total", metric.WithDescription("Disposable cache failures and read fallback outcomes"))
	m.ifcBlocks, ifcErr = meter.Int64Counter("lamp_ifc_blocks_total", metric.WithDescription("Information flow decisions requiring approval or blocking dispatch"))
	m.ratio, ratioErr = meter.Float64Gauge("lamp_prefix_cache_hit_ratio", metric.WithUnit("1"), metric.WithDescription("Fraction of all input tokens served from the prefix cache"))
	m.prewarm, prewarmErr = meter.Int64Counter("lamp_speculative_prewarm_total", metric.WithDescription("Speculative stage outcomes"))
	m.toolHits, hitsErr = meter.Int64Counter("lamp_speculative_tool_Hits_total", metric.WithDescription("Formal tool calls reusing speculative work"))
	m.savedLatency, savedErr = histogram("lamp_speculative_saved_latency_ms", "Tool execution time overlapped with speculation")
	m.workflowRuns, workflowErr = meter.Int64Counter("lamp_crystallized_workflow_runs_total", metric.WithDescription("Crystallized browser workflow outcomes"))
	m.workflowTokens, workflowTokensErr = meter.Int64Counter("lamp_crystallized_workflow_saved_tokens_total", metric.WithDescription("Interactive planning tokens avoided by successful zero-vision replays, relative to recorded source workflows"))
	m.workflowLatency, workflowLatencyErr = histogram("lamp_crystallized_workflow_saved_latency_ms", "Nonnegative time saved on successful replay relative to the measured source workflow")
	if err = errors.Join(stageErr, anomalyErr, registerRuntimeGauges(meter), registerDefconGauge(meter), ttftErr, ttfaErr, wakeErr, tokensErr, runsErr, outboxErr, ratioErr, ifcErr,
		prewarmErr, hitsErr, savedErr, degradedErr, workflowErr, workflowTokensErr, workflowLatencyErr, lockErr, rejectedErr); err != nil {
		return nil, errors.Join(err, m.provider.Shutdown(context.Background()))
	}
	return m, nil
}

// Each service owns its own registry. Disabled services allocate neither
// instruments nor label sets on the recording path.
func currentMetrics(ctx context.Context) *metrics {
	if p := active.Load(); p != nil && !privateTelemetry(ctx) {
		return p.metrics
	}
	return nil
}

// MetricsHandler serves only the current service's instruments. A handler may
// be mounted before Init and remains safe to call during shutdown.
func MetricsHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if m := currentMetrics(r.Context()); m != nil {
			m.handler.ServeHTTP(w, r)
			return
		}
		http.NotFound(w, r)
	})
}

func RecordTTFT(ctx context.Context, elapsed time.Duration) {
	if privateTelemetry(ctx) {
		return
	}
	defcon.ReportFirstToken(ctx, elapsed)
	if m := currentMetrics(ctx); m != nil && elapsed >= 0 {
		m.ttft.Record(ctx, float64(elapsed)/float64(time.Millisecond))
		RecordStage(ctx, AgentID(ctx), StageLLM, elapsed)
	}
}

func RecordTTFA(ctx context.Context, elapsed time.Duration) {
	if m := currentMetrics(ctx); m != nil && elapsed >= 0 {
		m.ttfa.Record(ctx, float64(elapsed)/float64(time.Millisecond))
	}
}

func metricAgent(id string) attribute.KeyValue {
	if !api.ValidAgentID(id) {
		id = "unknown"
	}
	return attribute.String("agent_id", id)
}

// RecordTokens counts a single provider receipt. Cache hits are a subset of
// total input. The process-wide ratio weights requests by their input size.
func RecordTokens(ctx context.Context, agentID string, input, cached, output int64) {
	m := currentMetrics(ctx)
	if m == nil {
		return
	}
	input = max(0, input)
	cached = min(input, max(0, cached))
	agent := metricAgent(agentID)
	m.tokens.Add(ctx, input, metric.WithAttributes(agent, attribute.String("type", "input")))
	m.tokens.Add(ctx, cached, metric.WithAttributes(agent, attribute.String("type", "cached_input")))
	m.tokens.Add(ctx, max(0, output), metric.WithAttributes(agent, attribute.String("type", "output")))
	if input > 0 {
		m.cacheMu.Lock()
		m.input += uint64(input)
		m.cached += uint64(cached)
		m.ratio.Record(ctx, float64(m.cached)/float64(m.input))
		m.cacheMu.Unlock()
	}
}

func RecordSandboxWake(ctx context.Context, fromTier, driver string, elapsed time.Duration) {
	m := currentMetrics(ctx)
	if m == nil || elapsed < 0 {
		return
	}
	switch fromTier {
	case "HOT", "WARM", "COLD":
	default:
		fromTier = "unknown"
	}
	switch driver {
	case "docker", "docker_dev", "gvisor", "firecracker", "mock":
	default:
		driver = "unknown"
	}
	m.wake.Record(ctx, float64(elapsed)/float64(time.Millisecond),
		metric.WithAttributes(attribute.String("from_tier", fromTier), attribute.String("driver", driver)))
}

func RecordRun(ctx context.Context, agentID, origin, status string) {
	m := currentMetrics(ctx)
	if m == nil {
		return
	}
	switch status {
	case "COMPLETED", "COMPLETED_SUPPRESSED", "FAILED", "CANCELED", "QUARANTINED_POISON_PILL":
	default:
		return
	}
	switch origin {
	case "USER_TURN", "PROACTIVE_CRON", "PROACTIVE_EVENT_BATCH", "MEMORY_WEAVE":
	default:
		origin = "unknown"
	}
	m.runs.Add(ctx, 1, metric.WithAttributes(metricAgent(agentID), attribute.String("origin", origin), attribute.String("terminal_status", status)))
}

func RecordOutbox(ctx context.Context, status string) {
	m := currentMetrics(ctx)
	if m == nil {
		return
	}
	switch status {
	case "PENDING", "DELIVERED", "DEAD_LETTER":
	default:
		status = "unknown"
	}
	m.outbox.Add(ctx, 1, metric.WithAttributes(attribute.String("status", status)))
}

// RecordCacheDegraded excludes ordinary misses, request cancellation and cache keys.
func RecordCacheDegraded(ctx context.Context, outcome string) {
	if privateTelemetry(ctx) {
		return
	}
	if ctx.Err() == nil && (outcome == "fallback" || outcome == "limited") {
		defcon.Report(ctx, defcon.Sample{Brownout: true})
	}
	m := currentMetrics(ctx)
	if m == nil || ctx.Err() != nil {
		return
	}
	switch outcome {
	case "fallback", "limited", "write", "heartbeat":
		m.degraded.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", outcome)))
	}
}
