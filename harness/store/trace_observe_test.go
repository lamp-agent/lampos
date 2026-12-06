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
	db.runs = make(map[string]Run)
	owner := api.Scope{TenantID: newID(), UserID: "user"}
	root := Run{ID: newID(), Owner: owner, SessionID: newID(), agentID: "planner", Status: RunCompleted,
		SelfUsage: api.RunUsage{CostMicros: 10}, SubtreeUsage: api.RunUsage{CostMicros: 25, ChildRuns: 1}}
	child := Run{ID: newID(), Owner: owner, SessionID: newID(), agentID: "worker", ParentRunID: root.ID, Status: RunCompleted}
	db.runs[root.ID] = root
	db.runs[child.ID] = child
	ctx, span := telemetry.Start(t.Context(), "invoke_agent", telemetry.Agent(child.AgentID()), telemetry.Run(child.ID))
	defer span.End()
	RecordTraceUsage(ctx, db, root)
	if buf.Len() != 0 {
		t.Fatal("equality tripped the threshold")
	}
	root.SubtreeUsage.CostMicros++
	db.runs[root.ID] = root
	var group sync.WaitGroup
	for i := 0; i < 12; i++ {
		group.Add(1)
		go func() { defer group.Done(); RecordTraceUsage(ctx, db, child) }()
	}
	group.Wait()
	var row map[string]any
	if err := json.Unmarshal(buf.Bytes(), &row); err != nil || row["level"] != "WARN" || row["run_id"] != root.ID || row["agent_id"] != "planner" || row["trace_id"] != span.SpanContext().TraceID().String() || row["subtree_cost_micros"] != float64(26) {
		t.Fatalf("expected one correlated warning, got %s", buf.String())
	}
	rec := httptest.NewRecorder()
	telemetry.MetricsHandler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		if strings.HasPrefix(line, "lamp_multiagent_cost_anomaly_total{") && strings.Contains(line, `agent_id="planner"`) && strings.HasSuffix(line, " 1") {
			return
		}
	}
	t.Fatal("missing or duplicated root anomaly metric")
}
