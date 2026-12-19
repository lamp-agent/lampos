package pgstore

import (
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func TestPostgresEvolutionSessionProjection(t *testing.T) {
	p, _ := isolatedDispatchPools(t)
	verifyEvolutionSessionProjection(t, p)
}

func verifyEvolutionSessionProjection(t *testing.T, repo *Postgres) {
	t.Helper()
	catalog := repo.AgentRegistry()
	ctx := t.Context()
	o := api.Scope{TenantID: contracts.NewID(), UserID: "Évolution-北京"}
	id := "review-" + contracts.NewID()
	_, _, err := repo.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	_, err = catalog.Create(ctx, o, registry.Definition{ID: id, Visibility: registry.Public, Archetype: registry.TaskSpecialist}, registry.Version{SystemPrompt: "Review the notes."})
	if err != nil {
		t.Fatal(err)
	}
	old, err := repo.OpenAgentSession(ctx, o, id, "before experiment")
	if err != nil || old.AgentVersion != 1 {
		t.Fatal(old.AgentVersion, err)
	}

	// Install an already gated candidate and enable routing on this public
	// agent. Registry writers and campaign gates have their own focused tests.
	write := func(query string, args ...any) {
		t.Helper()
		if _, err := repo.db.ExecContext(ctx, bindTimelineQuery(query), args...); err != nil {
			t.Fatal(err)
		}
	}
	otherTenant := api.Scope{TenantID: contracts.NewID(), UserID: o.UserID}
	foreignDot, _, err := repo.EnsureDot(ctx, otherTenant)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := catalog.Install(ctx, otherTenant, id, registry.InstallOptions{}); err == nil {
		t.Fatal("allowed a cross-tenant installation of a tenant-local public agent")
	}
	// A stale binding must not enroll the identically named user. Exercise the
	// database ownership check independently of the catalog's visibility guard.
	write(`INSERT INTO user_agent_bindings(user_id,agent_id,custom_persona_override)
		SELECT user_id,?,'' FROM dots WHERE id=@`, id, foreignDot.ID)
	insertForeign := func() string {
		t.Helper()
		sid := contracts.NewID()
		write(`INSERT INTO sessions(id,dot_id,kind,agent_id) VALUES(@,@,'TASK_SUBSESSION',?)`, sid, foreignDot.ID, id)
		return sid
	}
	foreignExisting := insertForeign()
	write(`INSERT INTO agent_versions(agent_id,version,parent_version,lifecycle_state,system_prompt,model_role_overrides,harness_defaults,tool_policy,remote_tools,mounted_skills,sandbox_policy,memory_policy,handoff_agent_ids)
		SELECT agent_id,2,1,'CANARY','Review the release notes.',model_role_overrides,harness_defaults,tool_policy,remote_tools,mounted_skills,sandbox_policy,memory_policy,handoff_agent_ids
		FROM agent_versions WHERE agent_id=? AND version=1`, id)
	if _, err := repo.db.ExecContext(ctx, "UPDATE agent_versions SET system_prompt='unexpected edit' WHERE agent_id=$1 AND version=2", id); err == nil {
		t.Fatal("changed an immutable candidate blueprint")
	}
	write("UPDATE agent_definitions SET evolution_policy=? WHERE id=?", `{"enabled":true,"mode":"AUTO_CANARY","canary_traffic_pct":20}`, id)
	for _, sid := range []string{foreignExisting, insertForeign()} {
		var assigned sql.NullInt64
		if err := repo.db.QueryRowContext(ctx, "SELECT evolution_version FROM sessions WHERE id=$1", sid).Scan(&assigned); err != nil || assigned.Valid {
			t.Fatalf("enrolled another tenant: pin %+v, err %v", assigned, err)
		}
		// Defense in depth for restores or out-of-band replication carrying an
		// invalid assignment: effective behavior still resolves to ACTIVE.
		write("UPDATE sessions SET evolution_version=2 WHERE id=@", sid)
		foreign, err := repo.Get(ctx, otherTenant, sid)
		if err != nil || foreign.AgentVersion != 1 {
			t.Fatalf("observed another tenant's experiment: version %d, err %v", foreign.AgentVersion, err)
		}
	}
	var pin int
	if err := repo.db.QueryRowContext(ctx, "SELECT evolution_version FROM sessions WHERE id=$1", old.ID).Scan(&pin); err != nil || pin != 1 {
		t.Fatalf("existing room pin %d: %v", pin, err)
	}
	ids := map[int]string{}
	for len(ids) < 2 {
		sid := contracts.NewID()
		sum := sha256.Sum256([]byte(o.UserID + "\x00" + sid))
		version := 1
		if binary.BigEndian.Uint32(sum[:4])%100 < 20 {
			version = 2
		}
		ids[version] = sid
	}
	for version, sid := range ids {
		s, err := repo.OpenAgentSession(ctx, o, id, "assigned room", sid)
		if err != nil || s.ID != sid || s.AgentVersion != version {
			t.Fatalf("expected %s@%d, got %s@%d: %v", sid, version, s.ID, s.AgentVersion, err)
		}
		// Retrying the public open under the same operation preserves the pin.
		retry, err := repo.OpenAgentSession(ctx, o, id, "assigned room", sid)
		if err != nil || retry.AgentVersion != version {
			t.Fatalf("retry revision: %d, %v", retry.AgentVersion, err)
		}
	}
	want := map[string]int{old.ID: 1, ids[1]: 1, ids[2]: 2}
	checkList := func(rows []harness.Session, err error) {
		t.Helper()
		if err != nil || len(rows) != len(want) {
			t.Fatalf("listed %d rows for %d sessions: %v", len(rows), len(want), err)
		}
		seen := map[string]bool{}
		for _, s := range rows {
			if seen[s.ID] || want[s.ID] != s.AgentVersion {
				t.Fatalf("unexpected projection %s@%d", s.ID, s.AgentVersion)
			}
			seen[s.ID] = true
		}
	}
	checkList(repo.ListTasks(ctx, o, "", 32))
	tasks, err := repo.WorkbenchTasks(ctx, o, "", 32)
	if err != nil {
		t.Fatal(err)
	}
	var rows []harness.Session
	for _, task := range tasks {
		rows = append(rows, task.Session)
	}
	checkList(rows, nil)
	wrong := o
	wrong.TenantID = contracts.NewID()
	if _, err := repo.Get(ctx, wrong, ids[2]); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("cross-tenant read: %v", err)
	}
	write("UPDATE agent_versions SET lifecycle_state='ARCHIVED',rolled_back=TRUE WHERE agent_id=? AND version=2", id)
	want[ids[2]] = 1
	checkList(repo.ListTasks(ctx, o, "", 32))
	recovered, err := repo.Get(ctx, o, ids[2])
	if err != nil || recovered.AgentVersion != 1 {
		t.Fatalf("rollback revision: %d, %v", recovered.AgentVersion, err)
	}
	if err := repo.db.QueryRowContext(ctx, "SELECT evolution_version FROM sessions WHERE id=$1", recovered.ID).Scan(&pin); err != nil || pin != 2 {
		t.Fatalf("lost original assignment: %d, %v", pin, err)
	}
	write("UPDATE agent_definitions SET evolution_policy=? WHERE id=?", `{"enabled":false,"mode":"DISABLED"}`, id)
	var remaining int
	if err := repo.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM sessions WHERE agent_id=$1 AND evolution_version IS NOT NULL", id).Scan(&remaining); err != nil || remaining != 0 {
		t.Fatalf("disabled experiment retained %d pins: %v", remaining, err)
	}
}
