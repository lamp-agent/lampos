package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

type tracedRunRepository interface {
	runRepository
	RunTraceStore
}

func TestMemoryRunTraceAcrossClaims(t *testing.T) {
	m := NewMemory()
	checkRunTraceAcrossClaims(t, m, m)
}

func TestPostgresRunTraceAcrossClaims(t *testing.T) {
	a, b := isolatedDispatchPools(t)
	checkRunTraceAcrossClaims(t, a, b)
}

func checkRunTraceAcrossClaims(t *testing.T, a, b tracedRunRepository) {
	t.Helper()
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	ctx := t.Context()
	provider, err := telemetry.Init(ctx, "durable-test", telemetry.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer provider.Shutdown(context.Background())
	owner := api.Scope{TenantID: newID(), UserID: "member"}
	_, room, err := a.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	in := Run{ID: newID(), Owner: owner, SessionID: room.ID, Input: json.RawMessage("{}")}
	admission, root := telemetry.Start(telemetry.Restore(ctx, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", "lamp=priority"), "admit")
	parent, state := telemetry.Serialize(admission)
	if _, err = a.CreateRun(admission, in); err != nil {
		t.Fatal(err)
	}
	root.End()
	retry, err := b.CreateRun(ctx, in)
	if err != nil || retry.TraceParent != parent || retry.TraceState != state || state == "" {
		t.Fatal("retry replaced admission trace", err)
	}
	first, err := a.ClaimRun(ctx, "a", time.Minute)
	if err != nil || first == nil {
		t.Fatal("first claim", err)
	}
	worker, span := telemetry.Start(telemetry.Restore(ctx, first.TraceParent, first.TraceState), "worker-a")
	if err = a.RecordRunSpan(worker, *first); err != nil {
		t.Fatal(err)
	}
	span.End()
	if err = a.ReleaseRunLease(ctx, *first); err != nil {
		t.Fatal(err)
	}
	next, err := b.ClaimRun(ctx, "b", time.Minute)
	if err != nil || next == nil || next.TraceParent != parent || next.TraceState != state {
		t.Fatal("takeover lost the original admission", err)
	}
	peer, peerSpan := telemetry.Start(telemetry.Restore(ctx, next.TraceParent, next.TraceState), "worker-b")
	if err = b.RecordRunSpan(peer, *next); err != nil {
		t.Fatal(err)
	}
	peerSpan.End()
	if err := a.RecordRunSpan(worker, *first); !errors.Is(err, ErrStaleLeaseFence) {
		t.Fatal("stale worker replaced invocation", err)
	}
	done, err := b.CommitRunStep(peer, *next, RunStep{Status: RunCompleted})
	if err != nil {
		t.Fatal(err)
	}
	workerParent, _ := telemetry.Serialize(peer)
	if p, s := done.InvocationTrace(); p != workerParent || s != state || p == parent {
		t.Fatal("receipt lost the producing invocation")
	}
	body, err := json.Marshal(done)
	if err != nil || bytes.Contains(body, []byte(root.SpanContext().TraceID().String())) || bytes.Contains(body, []byte(state)) {
		t.Fatal("trace context escaped into public run JSON", err)
	}
	if _, err = b.CommitRunStep(peer, *next, RunStep{Status: RunCompleted}); !errors.Is(err, ErrStaleLeaseFence) {
		t.Fatal("terminal step replay", err)
	}
	var all metricdata.ResourceMetrics
	if err := provider.Reader.Collect(ctx, &all); err != nil {
		t.Fatal(err)
	}
	var count int64
	for _, scope := range all.ScopeMetrics {
		for _, measurement := range scope.Metrics {
			if measurement.Name != "lamp_agent_runs_total" {
				continue
			}
			for _, point := range measurement.Data.(metricdata.Sum[int64]).DataPoints {
				agent, _ := point.Attributes.Value("agent_id")
				status, _ := point.Attributes.Value("terminal_status")
				if agent.AsString() != room.AgentID || status.AsString() != "COMPLETED" {
					t.Fatal("unexpected run labels", point.Attributes)
				}
				count += point.Value
			}
		}
	}
	if count != 1 {
		t.Fatal("terminal observations", count)
	}
}
