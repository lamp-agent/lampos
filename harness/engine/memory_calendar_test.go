package engine

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestMemoryCalendarBoundaries(t *testing.T) {
	for _, tc := range []struct{ period, zone, at, from, until string }{
		{"上周二", "Asia/Shanghai", "2026-01-04T16:01:00Z", "2025-12-30T00:00:00+08:00", "2025-12-31T00:00:00+08:00"},
		{"Last Tuesday", "UTC", "2026-01-09T12:00:00Z", "2025-12-30T00:00:00Z", "2025-12-31T00:00:00Z"},
		{"本周二", "Asia/Shanghai", "2026-01-04T15:59:00Z", "2025-12-30T00:00:00+08:00", "2025-12-31T00:00:00+08:00"},
		{"上周", "America/New_York", "2026-03-09T05:00:00Z", "2026-03-02T00:00:00-05:00", "2026-03-09T00:00:00-04:00"},
		{"本周", "America/New_York", "2026-11-01T20:00:00Z", "2026-10-26T00:00:00-04:00", "2026-11-02T00:00:00-05:00"},
		{"昨天", "America/New_York", "2026-03-09T05:00:00Z", "2026-03-08T00:00:00-05:00", "2026-03-09T00:00:00-04:00"},
		{"today", "America/New_York", "2026-11-01T23:00:00Z", "2026-11-01T00:00:00-04:00", "2026-11-02T00:00:00-05:00"},
		{"今天", "America/Sao_Paulo", "2018-11-04T17:00:00Z", "2018-11-04T01:00:00-02:00", "2018-11-05T00:00:00-02:00"},
		{"today", "America/Havana", "2020-11-01T12:00:00Z", "2020-11-01T00:00:00-04:00", "2020-11-02T00:00:00-05:00"},
		{"yesterday", "Asia/Kathmandu", "2024-03-01T01:00:00Z", "2024-02-29T00:00:00+05:45", "2024-03-01T00:00:00+05:45"},
	} {
		t.Run(tc.period+"/"+tc.zone, func(t *testing.T) {
			now, err := time.Parse(time.RFC3339, tc.at)
			if err != nil {
				t.Fatal(err)
			}
			window, err := (relativeMemoryRange{"evidence", tc.period, tc.zone}).resolve(now)
			if err != nil || window.Axis != "evidence" || window.From.Format(time.RFC3339) != tc.from || window.Until.Format(time.RFC3339) != tc.until {
				t.Fatalf("got %+v (%v), want [%s,%s)", window, err, tc.from, tc.until)
			}
		})
	}
	// Samoa skipped Friday 2011-12-30. Do not silently return another day.
	anchor := time.Date(2011, 12, 31, 0, 0, 0, 0, time.UTC)
	if _, err := (relativeMemoryRange{"valid", "yesterday", "Pacific/Apia"}).resolve(anchor); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("accepted a skipped date: %v", err)
	}
}

func TestMemoryCalendarAuthorizedTool(t *testing.T) {
	ctx := t.Context()
	h, s := setup(t, Config{Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return nil, nil }})
	h.cfg.Memory = h.cfg.Store.(*store.Memory)
	p := DefaultPrimaryProfile()
	p.MemoryPolicy = registry.GlobalAndAgent
	p.ToolNames = []string{"memory_search", "search_memory"}
	defs, err := h.available(ctx, s, p)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range p.ToolNames {
		for _, data := range []string{
			`{"query":"moon","relative_range":{"axis":"valid","period":"last week","timezone":"UTC"}}`,
			`{"query":"moon","time_range":{"axis":"valid","from":"2026-01-01T00:00:00Z","until":"2026-01-02T00:00:00Z"}}`,
		} {
			if _, err := h.invoke(ctx, s, harness.SessionEvent{}, p, defs, call(uuid(), name, data)); err != nil {
				t.Fatal(name, err)
			}
		}
		for _, data := range []string{
			`{"query":"moon","relative_range":{"axis":"valid","period":"today","timezone":"UTC"},"time_range":{"axis":"valid","from":"2026-01-01T00:00:00Z","until":"2026-01-02T00:00:00Z"}}`,
			`{"query":"moon","relative_range":{"axis":"valid","period":"today"}}`,
			`{"query":"moon","relative_range":{"axis":"valid","period":"today","timezone":"Local"}}`,
			`{"query":"moon","relative_range":{"axis":"valid","period":"today","timezone":"CST"}}`,
			`{"query":"moon","relative_range":{"axis":"valid","period":"today","timezone":"Mars/Unknown"}}`,
			`{"query":"moon","relative_range":{"axis":"valid","period":"last Thursday afternoon","timezone":"UTC"}}`,
			`{"query":"moon","relative_range":{"axis":"valid","period":"today","timezone":"UTC","now":"2024-01-01"}}`,
		} {
			if _, err := h.invoke(ctx, s, harness.SessionEvent{}, p, defs, call(uuid(), name, data)); err == nil {
				t.Fatalf("accepted invalid relative range: %s", data)
			}
		}
	}
}

func TestPostgresMemoryCalendarSurvivesTakeover(t *testing.T) {
	ctx := t.Context()
	db, secondary := codePostgresPools(t)
	a, b := store.NewPostgres(db), store.NewPostgres(secondary)
	owner := api.Scope{TenantID: "calendar", UserID: "owner"}
	_, s, err := a.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO memories(id,dot_id,content,created_at) VALUES
 (gen_random_uuid(),$1,'launch before','2026-03-08T04:59:59Z'),
 (gen_random_uuid(),$1,'launch first','2026-03-08T05:00:00Z'),
 (gen_random_uuid(),$1,'launch last','2026-03-09T03:59:59Z'),
 (gen_random_uuid(),$1,'launch after','2026-03-09T04:00:00Z')`, s.DotID); err != nil {
		t.Fatal(err)
	}
	calls := 0
	model := scriptModel{next: func(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		calls++
		if calls == 1 {
			return batch(emit, call("date", "search_memory", `{"query":"launch","relative_range":{"axis":"recorded","period":"上周日","timezone":"America/New_York"}}`))
		}
		msg := req.Messages[len(req.Messages)-1]
		var rows []memoryMatch
		if msg.Role != api.Tool || msg.ToolCallID != "date" || len(msg.Parts) == 0 ||
			json.Unmarshal([]byte(msg.Parts[0].Text), &rows) != nil || len(rows) != 2 ||
			rows[0].Window == nil || rows[0].Window.Until.Sub(rows[0].Window.From) != 23*time.Hour {
			t.Fatalf("invalid calendar result after takeover: %+v", msg)
		}
		if rows[0].Fact > rows[1].Fact {
			rows[0], rows[1] = rows[1], rows[0]
		}
		if rows[0].Fact != "launch first" || rows[1].Fact != "launch last" {
			t.Fatalf("half-open boundary mismatch: %+v", rows)
		}
		return finish(emit)
	}}
	replica := func(id string, repo *store.Postgres, temporal memory.Reader) *DynamicHarness {
		t.Helper()
		p := DefaultPrimaryProfile()
		p.ToolNames, p.MemoryPolicy = []string{"search_memory"}, registry.GlobalAndAgent
		h, err := NewProfileFixture(Config{Store: repo, Durable: &controlledRuns{RunStore: repo}, RuntimeID: id,
			Primary: p, Memory: repo, TemporalMemory: temporal,
			Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(h.Close)
		return h
	}
	first, next := replica("a", a, memory.Postgres{DB: db}), replica("b", b, memory.Postgres{DB: secondary})
	run, err := first.SubmitRun(ctx, owner, s.ID, "calendar", TurnInput{Text: "上周日保存了哪些决定？"})
	if err != nil {
		t.Fatal(err)
	}
	// The test clock belongs to durable admission, never the tool arguments.
	if _, err := db.ExecContext(ctx, `UPDATE agent_runs SET created_at='2026-03-12T10:00:00Z' WHERE id=$1`, run.ID); err != nil {
		t.Fatal(err)
	}
	run = claimStepTest(t, a, "a")
	for i := 0; i < 6 && calls == 0; i++ {
		if run, err = first.ExecuteRunStep(ctx, run); err != nil {
			t.Fatal(err)
		}
	}
	if calls != 1 {
		t.Fatal("missing tool proposal")
	}
	if err := a.ReleaseRunLease(ctx, run); err != nil {
		t.Fatal(err)
	}
	run = claimStepTest(t, b, "b")
	for i := 0; i < 8 && run.Status == store.RunRunning; i++ {
		if run, err = next.ExecuteRunStep(ctx, run); err != nil {
			t.Fatal(err)
		}
	}
	if run.Status != store.RunCompleted || calls != 2 {
		t.Fatalf("status %s, model steps %d", run.Status, calls)
	}
}
