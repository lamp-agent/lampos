package scheduler

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"go.opentelemetry.io/otel/trace"
)

func TestPostgresFiringPropagatesCoalescedTraceAndWake(t *testing.T) {
	db, caller, sid := fixture(t)
	ctx := t.Context()
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	provider, err := telemetry.Init(ctx, "scheduler-test", telemetry.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer provider.Shutdown(context.Background())
	control := Store{DB: db}
	tr, err := control.Create(ctx, caller, pulse.Spec{Kind: pulse.EventStream, SessionID: sid, AgentID: "dot-default",
		Instruction: "watch", CoalesceWindowMS: 30000, MaxBatchSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	var producers []trace.SpanContext
	for i := range 2 {
		source, span := telemetry.Start(ctx, "event")
		producers = append(producers, span.SpanContext())
		body := fmt.Appendf(nil, `{"external_event_id":"event-%d","payload":{"number":%d}}`, i, i)
		_, err = control.Ingest(source, caller, tr.ID, body, "")
		span.End()
		if err != nil {
			t.Fatal(err)
		}
	}
	p := Pulse{DB: db}
	if stats, err := p.Tick(ctx); err != nil || stats.Fired != 1 {
		t.Fatal(stats, err)
	}
	var parent, state string
	err = db.QueryRow("SELECT trace_parent,trace_state FROM trigger_firings WHERE trigger_id=$1", tr.ID).Scan(&parent, &state)
	if err != nil || parent == "" {
		t.Fatal("missing firing trace", err)
	}
	firing := trace.SpanContextFromContext(telemetry.Restore(ctx, parent, state))
	if firing.TraceID() != producers[0].TraceID() {
		t.Fatal("batch detached from first producer")
	}
	runs := store.NewPostgres(db)
	first, err := runs.ClaimRun(ctx, "runtime-a", time.Minute)
	if err != nil || first == nil || first.TraceParent != parent || first.TraceState != state {
		t.Fatal("run detached from firing", err)
	}
	if strings.Contains(string(first.Input), firing.TraceID().String()) {
		t.Fatal("trace metadata leaked to model")
	}
	wait := store.RunStep{Status: store.RunWaitingTimer, WakeAt: time.Unix(1, 0)}
	if _, err := runs.CommitRunStep(ctx, *first, wait); err != nil {
		t.Fatal(err)
	}
	if stats, err := p.Tick(ctx); err != nil || stats.Thawed != 1 {
		t.Fatal(stats, err)
	}
	next, err := runs.ClaimRun(ctx, "runtime-b", time.Minute)
	if err != nil || next == nil || next.ID != first.ID || next.TraceParent != parent {
		t.Fatal("second runtime lost firing context", err)
	}
	var fired, thawed bool
	for _, span := range provider.Recorder.Ended() {
		switch span.Name() {
		case "scheduler.fire":
			fired = span.SpanContext().SpanID() == firing.SpanID() && span.Parent().SpanID() == producers[0].SpanID() &&
				len(span.Links()) == 1 && span.Links()[0].SpanContext.SpanID() == producers[1].SpanID()
		case "scheduler.thaw":
			thawed = span.Parent().SpanID() == firing.SpanID()
		}
	}
	if !fired || !thawed {
		t.Fatalf("missing producer link or detached wakeup, fired=%v thawed=%v", fired, thawed)
	}
}
