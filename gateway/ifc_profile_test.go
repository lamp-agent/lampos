package gateway

import (
	"database/sql"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/engine"
)

func TestIFCProfileConfig(t *testing.T) {
	load := func(settings string) (Config, error) {
		return Load(strings.NewReader("listen: 127.0.0.1:8080\nprofiles:\n"+settings), func(string) string { return "" })
	}
	c, err := load(`  primary:
    ifc_policy: CLEAN_ROOM_VERIFY_THEN_HITL
    block_unaligned: true
    allowed_egress_domains: [Docs.Example, docs.example]
  worker:
    allowed_egress_domains: []
`)
	if err != nil {
		t.Fatal(err)
	}
	p := c.Profiles.Primary.apply(engine.DefaultPrimaryProfile())
	if p.IFCPolicy != api.IFCCleanRoom || !p.BlockUnaligned || !slices.Equal(p.AllowedEgressDomains, []string{"docs.example"}) {
		t.Fatal("operator profile lost IFC constraints")
	}
	w := c.Profiles.Worker.apply(engine.DefaultWorkerProfile())
	if w.IFCPolicy != "" || w.AllowedEgressDomains == nil || len(w.AllowedEgressDomains) != 0 {
		t.Fatal("explicit empty trust list must be distinct from inheritance")
	}
	for _, setting := range []string{"  primary: {ifc_policy: DISABLED}", "  worker: {allowed_egress_domains: ['*.example']}"} {
		if _, err := load(setting); !errors.Is(err, api.ErrInvalid) {
			t.Errorf("invalid setting %q accepted or unexpected error: %v", setting, err)
		}
	}
}

func TestIFCSchemaRequiresActiveTaintGuard(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN for PostgreSQL readiness tests")
	}
	db, err := sql.Open("postgres", agentFixturePostgres(t, dsn))
	if err != nil {
		t.Fatal("open isolated test database")
	}
	defer db.Close()
	ctx := t.Context()
	if err := checkIFCSchema(ctx, db); err != nil {
		t.Fatal(err)
	}
	for _, ddl := range []string{"ALTER TABLE agent_runs DISABLE TRIGGER guard_run_taint", "DROP TRIGGER guard_run_taint ON agent_runs", "ALTER TABLE agent_runs DROP COLUMN taint_state"} {
		if _, err := db.ExecContext(ctx, ddl); err != nil {
			t.Fatal(err)
		}
		if err := checkIFCSchema(ctx, db); err == nil {
			t.Fatal("accepted incomplete IFC schema after", ddl)
		}
	}
}
