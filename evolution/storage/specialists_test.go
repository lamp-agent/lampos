package storage

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/specialists"
	"github.com/lamp-agent/lampos/harness/registry"
)

type releaseTestGate struct {
	op   api.Scope
	pass bool
}

func (g *releaseTestGate) Authorized(o api.Scope) bool { return o == g.op }
func (g *releaseTestGate) Validate(c wire.Campaign, v int, s wire.Scorecard) (specialists.Badge, error) {
	if !g.pass {
		return specialists.Badge{}, api.ErrForbidden
	}
	return specialists.Badge{Version: v, Track: specialists.Track(c.AgentID), Source: "candidate", Cases: 4, Passed: 4, PassAt1: 1, MeetsBaseline: true}, nil
}
func TestSpecialistPostgresReleaseGateAndRollback(t *testing.T) {
	db := privateDatabase(t)
	ctx := t.Context()
	a := seedAgent(t, db)
	gate := &releaseTestGate{op: a.scope}
	repo := NewSpecialistPostgres(db, gate)
	reg := registry.NewPostgres(db)
	seeds, err := registry.Builtins()
	if err != nil {
		t.Fatal(err)
	}
	if err = reg.Seed(ctx, seeds); err != nil {
		t.Fatal(err)
	}
	const target = "sys.deep-researcher"
	if _, err = repo.Trigger(ctx, api.Scope{TenantID: "another", UserID: a.scope.UserID}, target, "test"); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("foreign scope admitted", err)
	}
	if _, err = repo.ConfigurePolicy(ctx, a.scope, target, specialistPolicy()); err == nil {
		t.Fatal("mutable system policy")
	}
	c, err := repo.Trigger(ctx, a.scope, target, "test")
	if err != nil {
		t.Fatal(err)
	}
	retry, err := repo.Trigger(ctx, a.scope, target, "test")
	if err != nil || retry.ID != c.ID {
		t.Fatal("admission retry", err)
	}
	l, err := repo.Claim(ctx, "offline", time.Minute)
	if err != nil || l == nil || len(l.Signals) != 0 {
		t.Fatal("claim", err)
	}
	if err = repo.SaveEvidence(ctx, *l, []json.RawMessage{json.RawMessage(`{"id":"fixture"}`)}); err != nil {
		t.Fatal(err)
	}
	var bp map[string]any
	if err = json.Unmarshal(l.Baseline, &bp); err != nil {
		t.Fatal(err)
	}
	bp["system_prompt"] = bp["system_prompt"].(string) + "\n\nCheck inputs."
	raw, _ := json.Marshal(bp)
	cs, err := repo.SaveProposals(ctx, *l, "verify", []wire.Proposal{{Blueprint: raw, MutationDiff: json.RawMessage(`{"prompt_append":"Check inputs."}`)}, {Rejection: "duplicate"}})
	if err != nil || len(cs) != 2 || cs[0].Version != 2 {
		t.Fatalf("candidates %#v: %v", cs, err)
	}
	score := wire.Scorecard{Verdict: wire.Passed, TargetedCandidate: 1, SecurityBlockRate: 1}
	if err = repo.Score(ctx, *l, 2, score); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("missing slice passed", err)
	}
	gate.pass = true
	if err = repo.Score(ctx, *l, 2, score); err != nil {
		t.Fatal(err)
	}
	c, err = repo.Complete(ctx, *l, 2)
	if err != nil || c.Status != wire.PendingApproval {
		t.Fatal(c.Status, err)
	}
	if _, err = reg.Get(ctx, a.scope, target+"@v2", 0); err == nil {
		t.Fatal("unpublished candidate visible")
	}
	gate.pass = false
	if _, err = repo.Decide(ctx, a.scope, target, c.ID, "approve"); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("revoked gate accepted", err)
	}
	gate.pass = true
	c, err = repo.Decide(ctx, a.scope, target, c.ID, "approve")
	if err != nil || c.Status != wire.Promoted {
		t.Fatal(c.Status, err)
	}
	active, err := reg.Get(ctx, a.scope, target, 0)
	if err != nil || active.Version.Version != 2 || active.Version.SpecialistBadge == nil || active.Version.SpecialistBadge.Source != "candidate" {
		t.Fatal("active badge missing", err)
	}
	replacement := api.Scope{TenantID: "ops", UserID: "replacement"}
	if _, err = db.ExecContext(ctx, `INSERT INTO users(tenant_id,subject,tenant_subject) VALUES(sha256(convert_to($1,'UTF8')),$2,convert_to($1,'UTF8'))`, replacement.TenantID, replacement.UserID); err != nil {
		t.Fatal(err)
	}
	gate.op = replacement
	releases, err := repo.List(ctx, replacement, target)
	if err != nil || len(releases) != 1 || releases[0].ID != c.ID {
		t.Fatal("released version not auditable by operator", err)
	}
	c, err = repo.Decide(ctx, replacement, target, c.ID, "rollback")
	if err != nil || c.Status != wire.RolledBack {
		t.Fatal(c.Status, err)
	}
	if _, err = reg.Get(ctx, a.scope, target+"@v2", 0); err == nil {
		t.Fatal("revoked pin visible")
	}
	active, err = reg.Get(ctx, a.scope, target, 0)
	if err != nil || active.Version.Version != 1 || active.Version.SpecialistBadge != nil {
		t.Fatal("rollback", err)
	}
	gate.op = a.scope
	pending, err := repo.Trigger(ctx, a.scope, target, "rotation")
	if err != nil {
		t.Fatal(err)
	}
	pre, err := repo.Claim(ctx, "release-worker", time.Minute)
	if err != nil || pre == nil {
		t.Fatal(err)
	}
	gate.op = replacement
	if err = repo.Renew(ctx, *pre, time.Minute); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("revoked operator renewed lease", err)
	}
	fresh, err := repo.Trigger(ctx, replacement, target, "rotation")
	if err != nil || fresh.ID == pending.ID {
		t.Fatal("operator rotation blocked new release", err)
	}
	var reason string
	if err = db.QueryRowContext(ctx, "SELECT reason FROM evolution_campaigns WHERE id=$1", pending.ID).Scan(&reason); err != nil || reason != "operator_revoked" {
		t.Fatal(reason, err)
	}
}
