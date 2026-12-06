package registry

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

func TestAgentPublicationInstallationAndIsolation(t *testing.T) {
	for _, driver := range []string{"postgres", "memory"} {
		t.Run(driver, func(t *testing.T) { exerciseRegistry(t, driver) })
	}
}

func TestRemoteCannotReplaceWebSource(t *testing.T) {
	owner := api.Scope{TenantID: "test", UserID: "owner"}
	for _, name := range []string{"web_search", "web_fetch", "browser_navigate", "computer_browser_snapshot"} {
		spec := api.RemoteToolSpec{Type: api.RemoteHTTP, Name: name, Description: "Read articles", ParametersSchema: json.RawMessage(`{"type":"object"}`), SideEffectClass: api.ReadOnly, EndpointURL: "https://example.test/read", SigningSecret: "READ_HMAC", UntrustedOutput: true}
		if err := api.ValidateRemoteToolSpec(spec); err != nil {
			t.Fatal(err)
		}
		_, err := NewMemory().Create(t.Context(), owner, Definition{ID: "reader", Visibility: Public, Archetype: TaskSpecialist}, Version{SystemPrompt: "Read", RemoteTools: []api.RemoteToolSpec{spec}})
		if !errors.Is(err, api.ErrInvalid) {
			t.Fatalf("reserved source %q: %v", name, err)
		}
	}
}

func exerciseRegistry(t *testing.T, driver string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	key := fmt.Sprintf("%x", time.Now().UnixNano())
	own := api.Scope{TenantID: "agent-tenant-" + key, UserID: "owner"}
	peer := api.Scope{TenantID: own.TenantID, UserID: "peer"}
	foreign := api.Scope{TenantID: "other-" + key, UserID: "owner"}
	var p Store
	var db *sql.DB
	if driver == "memory" {
		p = NewMemory()
	} else {
		env := "LAMP_TEST_POSTGRES_DSN"
		dsn := os.Getenv(env)
		if dsn == "" {
			t.Skipf("set %s for integration tests", env)
		}
		var err error
		db, err = sql.Open("postgres", dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		for _, o := range []api.Scope{own, peer, foreign} {
			tenant := registryTenant(o)
			_, err = db.ExecContext(ctx, "INSERT INTO users(tenant_id,subject) VALUES($1,$2)", tenant, o.UserID)
			if err != nil {
				t.Fatal(err)
			}
		}
		p = NewPostgres(db)
	}
	seeds, err := Builtins()
	if err != nil {
		t.Fatal(err)
	}
	if err = p.Seed(ctx, seeds); err != nil {
		t.Fatal("seed release blueprints", err)
	}
	exercisePlatformRelease(t, p, db, own, foreign, key)
	remote := api.RemoteToolSpec{Type: api.RemoteHTTP, Name: "order_lookup", Description: "Read orders", ParametersSchema: json.RawMessage(`{"type":"object"}`), SideEffectClass: api.ReadOnly, UntrustedOutput: true, EndpointURL: "https://orders.example.test/lookup", SigningSecret: "ORDER_HMAC", Headers: map[string]string{"Authorization": "secret:ORDER_ACCESS"}}
	draft := Version{SystemPrompt: "v1", RemoteTools: []api.RemoteToolSpec{remote}, IFCPolicy: api.IFCCleanRoom, BlockUnaligned: true,
		AllowedEgressDomains: []string{"Docs.Example", "billing.example", "docs.example"}}
	id := "public-" + key
	snap, err := p.Create(ctx, own, Definition{ID: id, Visibility: Public, Archetype: TaskSpecialist}, draft)
	if err != nil || snap.Version.Version != 1 || snap.Binding.AgentID != id {
		t.Fatal("create+install", snap, err)
	}
	wantDomains := []string{"billing.example", "docs.example"}
	if !slices.Equal(snap.Version.AllowedEgressDomains, wantDomains) {
		t.Fatal("un-normalized domains", snap.Version.AllowedEgressDomains)
	}
	snap.Version.AllowedEgressDomains[0] = "other.example"
	if _, err = p.Resolve(ctx, peer, id, 0); !errors.Is(err, ErrNotFound) {
		t.Fatal("uninstalled peer", err)
	}
	public, err := p.Get(ctx, peer, id, 1)
	if err != nil || len(public.Version.RemoteTools) != 1 || !public.Version.RemoteTools[0].UntrustedOutput || public.Version.RemoteTools[0].SigningSecret != remote.SigningSecret || public.Version.RemoteTools[0].Headers["Authorization"] != "secret:ORDER_ACCESS" {
		t.Fatal("public blueprint lost remote binding", err)
	}
	if public.Version.IFCPolicy != api.IFCCleanRoom || !public.Version.BlockUnaligned || !slices.Equal(public.Version.AllowedEgressDomains, wantDomains) {
		t.Fatal("immutable IFC policy lost on reload")
	}
	if _, err = p.Get(ctx, foreign, id, 1); !errors.Is(err, ErrNotFound) {
		t.Fatal("cross-tenant public read", err)
	}
	if _, err = p.Install(ctx, foreign, id, InstallOptions{}); !errors.Is(err, ErrNotFound) {
		t.Fatal("cross-tenant install", err)
	}
	if _, err = p.Publish(ctx, peer, id, draft); !errors.Is(err, ErrUnauthorizedForAgent) {
		t.Fatal("foreign publication", err)
	}
	b, err := p.Install(ctx, peer, id, InstallOptions{ExpectedVersion: 1, CustomPersonaOverride: "peer preference"})
	if err != nil {
		t.Fatal(err)
	}
	attached, err := p.EnsureInstalled(ctx, peer, id)
	if err != nil || attached != b {
		t.Fatal("handoff reset existing binding", attached, err)
	}
	var wg sync.WaitGroup
	var versions [6]int
	for i := range versions {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, err := p.Publish(ctx, own, id, Version{SystemPrompt: fmt.Sprintf("revision-%d", i)})
			if err != nil {
				t.Errorf("publish %d: %v", i, err)
				return
			}
			versions[i] = v.Version
		}()
	}
	wg.Wait()
	slices.Sort(versions[:])
	for i, n := range versions {
		if n != i+2 {
			t.Fatalf("publication gap: %v", versions)
		}
	}
	active, err := p.Resolve(ctx, own, id, 0)
	if err != nil || active.Version.Version != len(versions)+1 || len(active.Version.RemoteTools) != 0 {
		t.Fatal("follow latest", active, err)
	}
	if active.Version.IFCPolicy != api.IFCStrictHITL || active.Version.BlockUnaligned || len(active.Version.AllowedEgressDomains) != 0 {
		t.Fatal("missing strict defaults on publication")
	}
	peerCurrent, err := p.Resolve(ctx, peer, id, 0)
	if err != nil || peerCurrent.Version.Version != active.Version.Version || peerCurrent.Binding.CustomPersonaOverride != "peer preference" {
		t.Fatal("binding did not follow publication", peerCurrent, err)
	}
	if _, err := p.Resolve(ctx, own, id, 1); !errors.Is(err, api.ErrConflict) {
		t.Fatal("stale revision read", err)
	}
	if _, err := p.Install(ctx, peer, id, InstallOptions{ExpectedVersion: 1}); !errors.Is(err, api.ErrConflict) {
		t.Fatal("stale installation", err)
	}
	if db != nil {
		q := "SELECT count(*),count(CASE WHEN lifecycle_state='ACTIVE' THEN 1 END) FROM agent_versions WHERE agent_id=$1"
		update := "UPDATE agent_versions SET ifc_policy='AUDIT_ONLY' WHERE agent_id=$1 AND version=1"
		if _, err := db.ExecContext(ctx, update, id); err == nil {
			t.Fatal("modified a published IFC policy in place")
		}
		var count, activeRows int
		if err := db.QueryRowContext(ctx, q, id).Scan(&count, &activeRows); err != nil || count != active.Version.Version || activeRows != 1 {
			t.Fatal("immutable revision rows and active head", count, activeRows, err)
		}
	}
	if _, err := p.Publish(ctx, own, id, draft, 1); !errors.Is(err, api.ErrConflict) {
		t.Fatal("stale conditional publish", err)
	}
	if _, err := p.Publish(ctx, own, id, draft, 0); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("invalid expected revision", err)
	}
	if _, err := p.Publish(ctx, own, id, draft, active.Version.Version); err != nil {
		t.Fatal("conditional publish", err)
	}
	private := "private-" + key
	if _, err := p.Create(ctx, own, Definition{ID: private}, draft); err != nil {
		t.Fatal(err)
	}
	for _, o := range []api.Scope{peer, foreign} {
		if _, err := p.Get(ctx, o, private, 1); !errors.Is(err, ErrNotFound) {
			t.Fatal("private read", err)
		}
		if _, err := p.EnsureInstalled(ctx, o, private); !errors.Is(err, ErrNotFound) {
			t.Fatal("private mount", err)
		}
		list, err := p.List(ctx, o)
		if err != nil {
			t.Fatal(err)
		}
		if slices.ContainsFunc(list, func(d Definition) bool { return d.ID == private }) {
			t.Fatal("private agent visible")
		}
	}
	handoff := Version{SystemPrompt: "bad", HandoffAgentIDs: []string{private}}
	if _, err := p.Create(ctx, peer, Definition{ID: "rollback-" + key}, handoff); !errors.Is(err, ErrNotFound) {
		t.Fatal("unavailable handoff target", err)
	}
	if _, err := p.Get(ctx, peer, "rollback-"+key, 1); !errors.Is(err, ErrNotFound) {
		t.Fatal("partial blueprint persisted", err)
	}
	testSystemReleases(t, ctx, p, own, "official-"+key)
}

func testSystemReleases(t *testing.T, ctx context.Context, p Store, owner api.Scope, id string) {
	t.Helper()
	release := func(id string, n int, prompt string) Seed {
		return Seed{Definition: Definition{ID: id, Visibility: System, Archetype: TaskSpecialist}, Version: Version{Version: n, SystemPrompt: prompt}}
	}
	apply := func(s Seed) error { return p.Seed(ctx, []Seed{s}) }
	check := func(id string, n int, prompt string) Snapshot {
		t.Helper()
		got, err := p.Get(ctx, owner, id, 0)
		if err != nil || got.Definition.LatestVersion != n || got.Version.Version != n || got.Version.SystemPrompt != prompt {
			t.Fatalf("current release: %+v err=%v", got, err)
		}
		return got
	}
	first := release(id, 3, "revision three")
	if err := apply(first); err != nil {
		t.Fatal(err)
	}
	before := check(id, 3, "revision three")
	if err := apply(first); err != nil {
		t.Fatal("identical release", err)
	}
	if now := check(id, 3, "revision three"); !now.Definition.UpdatedAt.Equal(before.Definition.UpdatedAt) || !now.Version.CreatedAt.Equal(before.Version.CreatedAt) {
		t.Fatal("identical release changed timestamp")
	}
	if _, err := p.Publish(ctx, owner, id, Version{SystemPrompt: "user tries to replace SYSTEM"}); !errors.Is(err, ErrUnauthorizedForAgent) {
		t.Fatal("user published a system agent", err)
	}
	if _, err := p.Install(ctx, owner, id, InstallOptions{CustomPersonaOverride: "my preference"}); err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	results := make(chan error, 12)
	for i := 0; i < 12; i++ {
		go func(n int) { <-start; results <- apply(release(id, n, fmt.Sprintf("revision %d", n))) }(4 + i%4)
	}
	close(start)
	for range 12 {
		if err := <-results; err != nil {
			t.Fatal("concurrent release", err)
		}
	}
	check(id, 7, "revision 7")
	stale := release(id, 3, "unrelated old release")
	stale.Version.HandoffAgentIDs = []string{"removed-target"}
	if err := apply(stale); err != nil {
		t.Fatal("old replica restart", err)
	}
	binding, err := p.Resolve(ctx, owner, id, 0)
	if err != nil || binding.Version.Version != 7 || binding.Binding.CustomPersonaOverride != "my preference" {
		t.Fatal("installation after release", binding, err)
	}
	start = make(chan struct{})
	for _, text := range []string{"eight A", "eight B"} {
		go func(text string) { <-start; results <- apply(release(id, 8, text)) }(text)
	}
	close(start)
	a, b := <-results, <-results
	if !(a == nil && errors.Is(b, api.ErrConflict) || b == nil && errors.Is(a, api.ErrConflict)) {
		t.Fatalf("conflicting concurrent revision: %v, %v", a, b)
	}
	winner, err := p.Get(ctx, owner, id, 8)
	if err != nil {
		t.Fatal(err)
	}
	failed := release(id, 9, "invalid handoff")
	failed.Version.HandoffAgentIDs = []string{"removed-target"}
	if err := apply(failed); !errors.Is(err, ErrNotFound) {
		t.Fatal("invalid handoff release", err)
	}
	check(id, 8, winner.Version.SystemPrompt)
	// A conflicting release also rolls back definitions earlier in the same batch.
	extra := release("a-"+id, 0, "default initial version")
	if err := p.Seed(ctx, []Seed{extra, release(id, 8, "conflicting")}); !errors.Is(err, api.ErrConflict) {
		t.Fatal("conflicting catalog", err)
	}
	if _, err := p.Get(ctx, owner, extra.Definition.ID, 0); !errors.Is(err, ErrNotFound) {
		t.Fatal("partial catalog survived", err)
	}
	if err := apply(extra); err != nil {
		t.Fatal(err)
	}
	check(extra.Definition.ID, 1, "default initial version")
}
