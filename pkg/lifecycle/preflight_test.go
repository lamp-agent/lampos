package lifecycle

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPreflightDependenciesAndSafeFailures(t *testing.T) {
	var calls atomic.Int32
	probes := []PreflightCheck{
		{Name: "schema", Mode: "sql", DependsOn: []string{"database"}, Probe: func(context.Context) error { calls.Add(1); return nil }},
		{Name: "database", Mode: "postgres", Probe: func(context.Context) error { return errors.New("secret DSN") }},
		{Name: "valkey", Mode: "ping", Probe: func(context.Context) error { calls.Add(1); return nil }},
	}
	got, err := RunPreflight(t.Context(), probes, time.Second)
	if !errors.Is(err, ErrPreflight) || len(got) != 3 || got[0].Status != "failed" || got[0].Code != "probe_failed" || got[1].Status != "blocked" || got[2].Status != "ok" || calls.Load() != 1 {
		t.Fatalf("unexpected preflight result %+v %v", got, err)
	}
	probes[1].DependsOn = []string{"schema"}
	if _, err = RunPreflight(t.Context(), probes, time.Second); err == nil || !strings.Contains(err.Error(), "cyclic") || calls.Load() != 1 {
		t.Fatal("invalid graph executed")
	}
}

func TestPreflightBudgetAndSchemaCode(t *testing.T) {
	checks := []PreflightCheck{{Name: "db", Mode: "sql", Probe: func(context.Context) error { return ErrSchemaMismatch }},
		{Name: "slow", Mode: "http", Probe: func(ctx context.Context) error { <-ctx.Done(); return nil }}}
	got, err := RunPreflight(t.Context(), checks, 15*time.Millisecond)
	if !errors.Is(err, ErrPreflight) || got[0].Code != "schema_mismatch" || got[1].Code != "timeout" {
		t.Fatal(got, err)
	}
}
