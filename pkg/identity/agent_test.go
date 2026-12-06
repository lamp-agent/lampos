package identity

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/skillbundle"
)

func TestBundleCapabilityGrammarAndFreshTurnRefresh(t *testing.T) {
	const lane = hands.WorkerLane
	name := strings.Repeat("s", 64)
	old := hands.SkillBundlePermission(lane, name, skillbundle.Digest([]byte("old")))
	newDigest := skillbundle.Digest([]byte("new"))
	next := hands.SkillBundlePermission(lane, name, newDigest)
	if !validScope(old) || len(old) > 256 || old == next {
		t.Fatal("invalid maximum-length bundle grant")
	}
	if validScope("skill_bundle:*") || validScope(old+"f") || covers([]string{"skill_bundle:*"}, old) {
		t.Fatal("accepted malformed or wildcard bundle proof")
	}
	for _, invalid := range []string{hands.SkillBundlePermission("", name, newDigest), hands.SkillBundlePermission(lane, name+"s", newDigest), hands.SkillBundlePermission(lane, name, "SHA256:bad")} {
		if invalid != "" {
			t.Fatal("invalid tuple yielded scope", invalid)
		}
	}
	mounted := make([]string, 0, 384)
	for i := range 256 {
		mounted = append(mounted, fmt.Sprintf("tool:x%d", i))
	}
	for i := range 128 {
		mounted = append(mounted, hands.SkillBundlePermission(lane, fmt.Sprintf("s%d", i), newDigest))
	}
	if !validGrantScopes(mounted) || validGrantScopes(append(mounted, old)) || validGrantScopes(append(mounted[:256:256], "tool:extra")) {
		t.Fatal("unexpected scope budget")
	}
	root, err := AgentRootGrant(owner, "dot", "source", "same-agent", 1, []string{old}, 1)
	if err != nil {
		t.Fatal(err)
	}
	initial, err := root.HandoffSnapshot("child", "same-agent", 1, []string{old})
	if err != nil {
		t.Fatal(err)
	}
	grant, err := RestoreParentGrant(initial, owner, "dot", "source")
	if err != nil {
		t.Fatal(err)
	}
	for _, scope := range []string{hands.SkillBundlePermission(hands.PersonalLane, name, newDigest), hands.SkillBundlePermission(lane, "another", newDigest), "tool:new"} {
		if _, err = grant.RefreshChildGrantSnapshot("child", "same-agent", 2, []string{scope}); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("expanded original mount", scope, err)
		}
	}
	if _, err = grant.RefreshChildGrantSnapshot("child", "same-agent", 1, []string{next}); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("changed bundle at unchanged revision", err)
	}
	fresh, err := grant.RefreshChildGrantSnapshot("child", "same-agent", 2, []string{next})
	if err != nil {
		t.Fatal(err)
	}
	current, err := RestoreParentGrant(fresh, owner, "dot", "source")
	if err != nil {
		t.Fatal(err)
	}
	spec := DelegationSpec{AgentID: "same-agent", AgentVersion: 2, DotID: "dot", ParentSessionID: "source", SessionID: "child", RunID: "new-run", LeaseEpoch: 1, Scopes: []string{next}}
	sign := authorities(t)[Runtime]
	check := func(context.Context, api.Scope, Actor) error { return nil }
	if _, _, err = sign.MintAgentPassport(t.Context(), grant, spec, check); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("historical grant changed digest", err)
	}
	_, claims, err := sign.MintAgentPassport(t.Context(), current, spec, check)
	if err != nil || !claims.Allows(next) || claims.Allows(old) {
		t.Fatal("incorrect fresh-turn permissions", err)
	}
}

func TestMaximumMountedSkillPassportAndDelegationSnapshot(t *testing.T) {
	keys := authorities(t)
	scopes := []string{"tool:run_skill_script", "computer:personal:exec"}
	for i := range 128 {
		name := fmt.Sprintf("%061d%03d", 0, i)
		scopes = append(scopes, "skill:"+name, hands.SkillBundlePermission(hands.PersonalLane, name, skillbundle.Digest([]byte(name))))
	}
	root, err := AgentRootGrant(owner, "dot", "primary", "operator", 1, scopes, 1)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := root.HandoffSnapshot("child", "operator", 1, scopes)
	if err != nil {
		t.Fatal(err)
	}
	grant, err := RestoreParentGrant(snapshot, owner, "dot", "primary")
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	raw, _, err := keys[Runtime].MintAgentPassport(ctx, grant, DelegationSpec{AgentID: "operator", AgentVersion: 1, DotID: "dot", ParentSessionID: "primary", SessionID: "child", RunID: "run", LeaseEpoch: 3, Scopes: scopes}, func(context.Context, api.Scope, Actor) error { return nil })
	if err != nil || len(raw) <= 32<<10 || len(raw) > MaxCredentialBytes {
		t.Fatalf("invalid credential length %d: %v", len(raw), err)
	}
	if _, err = keys[Computerd].VerifyPassport(raw, owner, "child", scopes[len(scopes)-1]); err != nil {
		t.Fatal(err)
	}
}

func TestPassportBindsHandoffToOneAgentVersionAndSession(t *testing.T) {
	for _, tool := range []string{"spawn_subagent", "spawn_swarm"} {
		t.Run(tool, func(t *testing.T) { testHandoffBinding(t, tool) })
	}
}
func testHandoffBinding(t *testing.T, tool string) {
	ctx := context.Background()
	keys := authorities(t)
	check := func(context.Context, api.Scope, Actor) error { return nil }
	capabilities := []string{"tool:" + tool, "handoff:operator"}
	root, err := AgentRootGrant(owner, "dot", "primary", "companion", 3, capabilities, 1)
	if err != nil {
		t.Fatal(err)
	}
	source := DelegationSpec{AgentID: "companion", AgentVersion: 3, DotID: "dot", SessionID: "primary", RunID: "source", LeaseEpoch: 4, Scopes: capabilities}
	bound, stop, err := keys[Runtime].BindAgentPassport(ctx, root, source, check)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	raw, err := SnapshotParentGrant(bound)
	if err != nil {
		t.Fatal(err)
	}
	parent, err := RestoreParentGrant(raw, owner, "dot", "primary")
	if err != nil {
		t.Fatal(err)
	}
	personal := []string{"computer:personal:exec", "tool:computer_exec"}
	target := DelegationSpec{AgentID: "operator", AgentVersion: 2, DotID: "dot", ParentSessionID: "primary", SessionID: "child", RunID: "child-run", LeaseEpoch: 1, Scopes: personal}
	if _, _, err := keys[Runtime].MintAgentPassport(ctx, parent, target, check); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("switched agent without handoff", err)
	}
	if _, err := parent.HandoffSnapshot("child", "other", 2, personal); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("authorized unlisted target", err)
	}
	raw, err = parent.HandoffSnapshot("child", "operator", 2, personal)
	if err != nil {
		t.Fatal(err)
	}
	delegator, err := RestoreParentGrant(raw, owner, "dot", "primary")
	if err != nil || delegator.Allows(personal[0]) || parent.Allows(personal[0]) {
		t.Fatal("changed the parent's own grants", err)
	}
	token, _, err := keys[Runtime].MintAgentPassport(ctx, delegator, target, check)
	if err != nil {
		t.Fatal(err)
	}
	c, err := keys[Computerd].VerifyPassport(token, owner, "child", personal[0])
	if err != nil || c.AgentID != "operator" || c.AgentVersion != 2 || c.Act.AgentID != c.AgentID || c.Act.Act.AgentID != "companion" || c.Act.Act.AgentVersion != 3 {
		t.Fatal("lost signed identities", err)
	}
	for _, mutate := range []func(*DelegationSpec){
		func(s *DelegationSpec) { s.AgentID = "companion" }, func(s *DelegationSpec) { s.AgentVersion++ },
		func(s *DelegationSpec) { s.SessionID = "another-child" }, func(s *DelegationSpec) { s.SessionID = "primary"; s.ParentSessionID = "" },
		func(s *DelegationSpec) { s.Scopes = []string{"computer:personal:install"} },
	} {
		bad := target
		mutate(&bad)
		if _, _, err := keys[Runtime].MintAgentPassport(ctx, delegator, bad, check); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("reused handoff outside destination or grant", bad, err)
		}
	}
	snapshot, err := delegator.RefreshChildGrantSnapshot("child", "operator", 3, target.Scopes)
	if err != nil {
		t.Fatal(err)
	}
	refreshed, err := RestoreParentGrant(snapshot, owner, "dot", "primary")
	if err != nil {
		t.Fatal(err)
	}
	next := target
	next.AgentVersion = 3
	if _, _, err := keys[Runtime].MintAgentPassport(ctx, refreshed, next, check); err != nil {
		t.Fatal("could not apply current child revision", err)
	}
	next.Scopes = []string{"computer:personal:install"}
	if _, _, err := keys[Runtime].MintAgentPassport(ctx, refreshed, next, check); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("a new revision widened the delegated ceiling", err)
	}
	if _, err := delegator.RefreshChildGrantSnapshot("child", "operator", 1, target.Scopes); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("rewound the delegated revision", err)
	}
	rollback, err := delegator.RefreshAssignedChildGrantSnapshot("child", "operator", 1, target.Scopes)
	if err != nil {
		t.Fatal(err)
	}
	assigned, err := RestoreParentGrant(rollback, owner, "dot", "primary")
	if err != nil {
		t.Fatal(err)
	}
	target.AgentVersion = 1
	_, rolledBack, err := keys[Runtime].MintAgentPassport(ctx, assigned, target, check)
	if err != nil || rolledBack.AgentVersion != 1 || rolledBack.Act.Act.AgentVersion != 3 || rolledBack.Act.Act.AgentID != "companion" {
		t.Fatal("assigned rollback changed the source or lost the destination", err)
	}
	if _, err = delegator.RefreshAssignedChildGrantSnapshot("child", "operator", 1, []string{"computer:personal:install"}); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("expanded a ceiling on rollback", err)
	}
	if _, err = delegator.RefreshAssignedChildGrantSnapshot("sibling", "operator", 1, target.Scopes); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("moved a grant to another session", err)
	}
}

func TestPassportRejectsMissingOrMalformedAgentReferences(t *testing.T) {
	keys := authorities(t)
	historical := Claims{Subject: owner.UserID, TenantID: owner.TenantID, Act: &Actor{DotID: "dot", SessionID: "old-session", RunID: "old-run", LeaseEpoch: 1}}
	verify := func(c Claims) (Claims, error) {
		t.Helper()
		raw, _, err := keys[Runtime].sign(passport, Computerd, c, PassportTTL)
		if err != nil {
			t.Fatal(err)
		}
		return keys[Computerd].VerifyPassport(raw, owner, "old-session", "")
	}
	if _, err := verify(historical); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("accepted unbound passport", err)
	}
	chain := historical
	chain.MaxSpawnDepth = 1
	lineage := *historical.Act
	chain.AgentID, chain.AgentVersion = api.DefaultAgentID, 1
	lineage.AgentID, lineage.AgentVersion = api.DefaultAgentID, 1
	lineage.ParentSessionID, lineage.SpawnDepth = "primary", 1
	lineage.Act = &Actor{DotID: "dot", SessionID: "primary", RunID: "parent", LeaseEpoch: 3}
	chain.Act = &lineage
	if _, err := verify(chain); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("accepted unbound ancestor", err)
	}
	for _, refs := range []struct {
		outer        string
		outerVersion int
		inner        string
		innerVersion int
	}{
		{"operator", 1, "operator", 2}, {"", 0, "operator", 1}, {"operator", 0, "operator", 0}, {"../agent", 1, "../agent", 1},
	} {
		bad := historical
		act := *bad.Act
		bad.Act = &act
		bad.AgentID, bad.AgentVersion, bad.Act.AgentID, bad.Act.AgentVersion = refs.outer, refs.outerVersion, refs.inner, refs.innerVersion
		if _, err := verify(bad); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("accepted inconsistent agent reference", refs, err)
		}
	}
}
