package store

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

func TestCostAnomalyAfterLateChildSettlement(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	t.Setenv("LAMP_COST_ANOMALY_MULTIPLIER", "2.5")
	provider, err := telemetry.Init(t.Context(), "lamp-test", telemetry.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer provider.Shutdown(context.Background())
	old := slog.Default()
	defer slog.SetDefault(old)
	var buf bytes.Buffer
	slog.SetDefault(slog.New(telemetry.NewLogHandler(&buf, nil)))
	db := NewMemory()
	ctx := t.Context()
	owner := api.Scope{TenantID: newID(), UserID: "user"}
	catalog := db.AgentRegistry()
	if _, err := catalog.Install(ctx, owner, "computer-operator", registry.InstallOptions{}); err != nil {
		t.Fatal(err)
	}
	_, room, err := db.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	admitted, err := db.CreateRun(ctx, Run{Owner: owner, SessionID: room.ID, Input: json.RawMessage("{}")})
	if err != nil {
		t.Fatal(err)
	}
	root := requireCrashTestClaim(t, ctx, db, admitted.ID, 0)
	event, err := db.AppendEvent(ctx, harness.SessionEvent{ID: newID(), Owner: owner, DotID: room.DotID, SessionID: room.ID, Role: api.User, Modality: api.Text, Text: "delegate"}, room.LastSeq)
	if err != nil {
		t.Fatal(err)
	}
	room.LastSeq = event.Seq
	task, err := harness.Spawn(room, event, newID())
	if err != nil {
		t.Fatal(err)
	}
	task.AgentID = "computer-operator"
	snapshot, err := catalog.Resolve(ctx, owner, task.AgentID, 0)
	if err != nil {
		t.Fatal(err)
	}
	task.AgentVersion = snapshot.Version.Version
	admitted, err = db.CreateChildRun(WithRunFence(ctx, root), task, Run{Owner: owner, SessionID: task.ID, Input: json.RawMessage("{}")})
	if err != nil {
		t.Fatal(err)
	}
	child := requireCrashTestClaim(t, ctx, db, admitted.ID, 0)
	if err := db.RecordRunUsage(ctx, root, "model", api.RunUsage{CostMicros: 10}); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordRunUsage(ctx, child, "model", api.RunUsage{CostMicros: 15}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.CommitRunStep(ctx, root, RunStep{Status: RunCompleted}); err != nil {
		t.Fatal(err)
	}
	ctx, span := telemetry.Start(t.Context(), "invoke_agent", telemetry.Agent(child.AgentID()), telemetry.Run(child.ID))
	defer span.End()
	RecordTraceUsage(ctx, db, root)
	if buf.Len() != 0 {
		t.Fatal("equality tripped the threshold")
	}
	if err := db.RecordRunUsage(ctx, child, "late", api.RunUsage{CostMicros: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.CommitRunStep(ctx, child, RunStep{Status: RunCompleted}); err != nil {
		t.Fatal(err)
	}
	var group sync.WaitGroup
	for i := 0; i < 12; i++ {
		group.Add(1)
		go func() { defer group.Done(); RecordTraceUsage(ctx, db, child) }()
	}
	group.Wait()
	var row map[string]any
	if err := json.Unmarshal(buf.Bytes(), &row); err != nil || row["level"] != "WARN" || row["run_id"] != root.ID || row["agent_id"] != root.AgentID() || row["trace_id"] != span.SpanContext().TraceID().String() || row["subtree_cost_micros"] != float64(26) {
		t.Fatalf("expected one correlated warning, got %s", buf.String())
	}
	rec := httptest.NewRecorder()
	telemetry.MetricsHandler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		if strings.HasPrefix(line, "lamp_multiagent_cost_anomaly_total{") && strings.Contains(line, `agent_id="`+root.AgentID()+`"`) && strings.HasSuffix(line, " 1") {
			return
		}
	}
	t.Fatal("missing or duplicated root anomaly metric")
}
