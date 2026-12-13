// Package telemetry instruments online and offline lamp services without
// coupling the engines to an exporter or to one another.
package telemetry

import (
	"context"
	"errors"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	semconv "go.opentelemetry.io/otel/semconv/v1.38.0"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

type Config struct {
	AdminListen           string   `yaml:"admin_listen" json:"admin_listen"`
	AdminTokenEnv         string   `yaml:"admin_token_env" json:"admin_token_env"`
	Exporter              string   `yaml:"exporter" json:"exporter"`
	LangfuseHost          string   `yaml:"langfuse_host" json:"langfuse_host"`
	LangfusePublicKey     string   `yaml:"langfuse_public_key" json:"-"`
	LangfuseSecretKey     string   `yaml:"langfuse_secret_key" json:"-"`
	Release               string   `yaml:"release" json:"release"`
	ContentCaptureMode    string   `yaml:"content_capture_mode" json:"content_capture_mode"`
	ContentSampleRatio    float64  `yaml:"content_sample_ratio" json:"content_sample_ratio"`
	DebugAppIDs           []string `yaml:"debug_app_ids" json:"-"`
	DebugSessionIDs       []string `yaml:"debug_session_ids" json:"-"`
	CostAnomalyMultiplier float64  `yaml:"cost_anomaly_multiplier" json:"cost_anomaly_multiplier"`
}

// Provider owns a process's tracer, meter and all exporter goroutines.
// Recorder and Reader expose synchronous observations only in memory mode.
type Provider struct {
	Recorder              *tracetest.SpanRecorder
	Reader                *sdkmetric.ManualReader
	traces                *sdktrace.TracerProvider
	tracer                trace.Tracer
	metrics               *metrics
	capture               capturePolicy
	release               string
	costAnomalyMultiplier float64
	closeOnce             sync.Once
	closeErr              error
}

var (
	// configured also serves log-only policy when no SDK is installed.
	configured atomic.Pointer[Provider]
	active     atomic.Pointer[Provider]
	lifecycle  sync.Mutex
)

func Enabled() bool { return active.Load() != nil }

// Init is called once by a command, before accepting requests. Without a
// configured exporter it starts no goroutines and allocates no SDK providers.
func Init(ctx context.Context, service string, cfg Config) (*Provider, error) {
	lifecycle.Lock()
	defer lifecycle.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if mode := os.Getenv("LAMP_TELEMETRY_EXPORTER"); mode != "" {
		cfg.Exporter = mode
	}
	otel.SetTextMapPropagator(propagators)
	if err := cfg.loadObservability(); err != nil {
		return nil, err
	}
	p := &Provider{capture: cfg.capturePolicy(), release: cfg.Release, costAnomalyMultiplier: cfg.CostAnomalyMultiplier}
	if cfg.Exporter == "" || cfg.Exporter == "none" {
		if active.Load() == nil {
			configured.Store(p)
		}
		return p, nil
	}
	if active.Load() != nil {
		return nil, errors.New("telemetry already running")
	}
	if strings.TrimSpace(service) == "" {
		return nil, errors.New("missing telemetry service name")
	}
	res := resource.NewSchemaless(semconv.ServiceName(service))
	opts := []sdktrace.TracerProviderOption{sdktrace.WithResource(res), sdktrace.WithSpanProcessor(AttributePropagatingProcessor{Release: cfg.Release})}
	switch cfg.Exporter {
	case "prometheus":
		// Standalone metrics with no trace collector or in-memory recorder.
		// Keep trace context propagation available across process boundaries.
		opts = append(opts, sdktrace.WithSampler(sdktrace.NeverSample()))
	case "memory":
		p.Recorder = tracetest.NewSpanRecorder()
		opts = append(opts, sdktrace.WithSpanProcessor(p.Recorder))
	case "langfuse":
		exporter, err := cfg.langfuseExporter(ctx)
		if err != nil {
			return nil, err
		}
		opts = append(opts, sdktrace.WithBatcher(safeExporter{exporter}))
	case "otlp_grpc", "otlp_http":
		exporter, err := newExporter(ctx, cfg)
		if err != nil {
			return nil, err
		}
		opts = append(opts, sdktrace.WithBatcher(safeExporter{exporter}))
	default:
		return nil, errors.New("unknown telemetry exporter")
	}
	p.traces = sdktrace.NewTracerProvider(opts...)
	m, err := newMetrics(p.Recorder != nil, res)
	if err != nil {
		_ = p.traces.Shutdown(ctx)
		return nil, err
	}
	p.tracer = p.traces.Tracer("github.com/lamp-agent/lampos")
	p.metrics, p.Reader = m, m.reader
	otel.SetTracerProvider(p.traces)
	otel.SetMeterProvider(m.provider)
	configured.Store(p)
	active.Store(p)
	return p, nil
}

func validateOTLPEndpoints() error {
	// Validate before the SDK parses and logs a malformed endpoint, which
	// could contain a credential. The SDK handles paths, TLS and batching.
	for _, key := range []string{"OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"} {
		if endpoint := os.Getenv(key); endpoint != "" {
			u, err := url.Parse(endpoint)
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
				return errors.New("invalid OTLP endpoint")
			}
		}
	}
	return nil
}

func newExporter(ctx context.Context, cfg Config) (sdktrace.SpanExporter, error) {
	if err := validateOTLPEndpoints(); err != nil {
		return nil, err
	}
	if cfg.Exporter == "otlp_grpc" {
		return otlptracegrpc.New(ctx)
	}
	if cfg.ContentCaptureMode == "FULL_DEV" {
		return otlptracehttp.New(ctx, otlptracehttp.WithHTTPClient(noRedirectClient()))
	}
	return otlptracehttp.New(ctx)
}

// Shutdown detaches the SDK before draining the batch processor. Callers
// must allow a fresh deadline after their service context is canceled.
func (p *Provider) Shutdown(ctx context.Context) error {
	if p == nil {
		return nil
	}
	configured.CompareAndSwap(p, nil)
	if p.traces == nil {
		return nil
	}
	p.closeOnce.Do(func() {
		lifecycle.Lock()
		if active.CompareAndSwap(p, nil) {
			otel.SetTracerProvider(noop.NewTracerProvider())
			otel.SetMeterProvider(metricnoop.NewMeterProvider())
		}
		lifecycle.Unlock()
		p.closeErr = errors.Join(p.traces.Shutdown(ctx), p.metrics.provider.Shutdown(ctx))
	})
	return p.closeErr
}

// OTLP errors can contain the collector response body or a transport URL.
// BatchSpanProcessor passes exporter errors to the process-wide error handler.
type safeExporter struct{ sdktrace.SpanExporter }

func (e safeExporter) ExportSpans(ctx context.Context, spans []sdktrace.ReadOnlySpan) error {
	if err := e.SpanExporter.ExportSpans(ctx, spans); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errors.New("OTLP trace export failed")
	}
	return nil
}
