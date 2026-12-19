package pgstore

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func TestPostgresCrashMigrationPreservesUnfinishedRecovery(t *testing.T) {
	p, _ := isolatedDispatchPools(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	o := api.Scope{TenantID: "downgrade", UserID: contracts.NewID()}
	_, s, err := p.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	r, err := p.CreateRun(ctx, contracts.Run{Owner: o, SessionID: s.ID, Input: []byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	held, err := p.ClaimRun(ctx, "runtime", time.Minute)
	if err != nil || held == nil {
		t.Fatal(held, err)
	}
	if err := p.MarkPersonalComputerUsed(ctx, *held); err != nil {
		t.Fatal(err)
	}
	_, err = p.CommitRunStep(ctx, *held, contracts.RunStep{Status: contracts.RunWaitingApproval, Checkpoint: []byte(`{"phase":"TOOL_DISPATCHING"}`)})
	if err != nil {
		t.Fatal(err)
	}
	read := func(name string) string {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join("..", "..", "..", "deploy", "postgres", "migrations", name))
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	down := read("0002_durable_run_recovery.down.sql")
	conn, err := p.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	assertGuard := func(want string) {
		t.Helper()
		if _, err := conn.ExecContext(ctx, down); err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("expected downgrade guard %q, got %v", want, err)
		}
		if _, err := conn.ExecContext(ctx, "ROLLBACK"); err != nil {
			t.Fatal(err)
		}
	}
	assertGuard("personal computer references")
	if _, err := conn.ExecContext(ctx, "UPDATE agent_runs SET personal_computer_used=false WHERE id=$1", r.ID); err != nil {
		t.Fatal(err)
	}
	assertGuard("active crash-recovery checkpoints")
	if _, err := conn.ExecContext(ctx, "UPDATE agent_runs SET personal_computer_used=true WHERE id=$1", r.ID); err != nil {
		t.Fatal(err)
	}
	still, err := p.GetRun(ctx, o, r.ID)
	if err != nil || still.CheckpointPhase != "TOOL_DISPATCHING" || still.Status != contracts.RunWaitingApproval || !still.PersonalComputerUsed {
		t.Fatal(still, err)
	}
	if _, err := p.CancelRun(ctx, o, r.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, down); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, read("0002_durable_run_recovery.up.sql")); err != nil {
		t.Fatal(err)
	}
	still, err = p.GetRun(ctx, o, r.ID)
	if err != nil || still.Status != contracts.RunCanceled || still.PersonalComputerUsed {
		t.Fatal(still, err)
	}
}
