package gateway

import (
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/interop"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
)

func interopPolicyDB(t *testing.T) *sql.DB {
	t.Helper()
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN")
	}
	db, err := sql.Open("postgres", agentFixturePostgres(t, dsn))
	if err != nil {
		t.Fatal("open isolated database")
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func TestInteropPostgresMigrationAndReadiness(t *testing.T) {
	db := interopPolicyDB(t)
	ctx := t.Context()
	if err := checkInteropSchema(ctx, db); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE agent_runs DISABLE TRIGGER run_a2a_push`); err != nil {
		t.Fatal(err)
	}
	if checkInteropSchema(ctx, db) == nil {
		t.Fatal("disabled push trigger accepted")
	}
	for _, dir := range []string{"down", "up"} {
		raw, err := os.ReadFile(filepath.Join("..", "deploy", "postgres", "migrations", "0018_agent_interop_mcp_a2a."+dir+".sql"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.ExecContext(ctx, string(raw)); err != nil {
			t.Fatalf("%s: %v", dir, err)
		}
		if err := checkInteropSchema(ctx, db); (err == nil) != (dir == "up") {
			t.Fatalf("%s readiness: %v", dir, err)
		}
	}
}

func TestInteropRateWindowRollsForward(t *testing.T) {
	m := interopPolicyStore{}
	if !m.charge("a", "app", 2, 1, 1) || m.charge("a", "app", 2, 1, 1) || !m.charge("a", "", 2, 2, 1) || m.charge("a", "", 2, 2, 1) ||
		!m.charge("a", "app", 2, 1, 2) || m.charge("a", "app", 2, 1, 1) {
		t.Fatal("failed application charge spent Agent quota or clock reversal reset a window")
	}
}

func TestInteropSplitPolicyRevocationAndRPM(t *testing.T) {
	f := newInteropFixture(t, true)
	f.cfg.MCPServerEnabled = true
	f.cfg.RateLimitRPM = 1
	f.enable()
	const card = interopA2APath + "/agent.json"
	f.other.request("GET", interopPolicyPath+"/card", "", nil, nil, 403, 404)
	f.a.request("PUT", interopPolicyPath, "", map[string]any{"external_caller_trust_level": "TRUSTED_OWNER"}, nil, 400)
	f.b.request("GET", interopPolicyPath+"/card", "", nil, nil, 200)
	f.a.request("GET", card, "", nil, nil, 200)
	// Keep the second request in the same bucket even at a minute boundary.
	if _, err := f.db.ExecContext(t.Context(), `UPDATE interop_rate_limits SET window_start=window_start+interval '1 hour' WHERE agent_id=$1`, interopAgent); err != nil {
		t.Fatal(err)
	}
	f.b.request("POST", interopMCPPath, "", map[string]any{"jsonrpc": "2.0", "method": "ping", "id": 1}, nil, 429)
	f.a.request("PUT", interopPolicyPath, "", interop.Config{}, nil, 200)
	f.b.request("GET", card, "", nil, nil, 403, 404)
}

func TestInteropPolicyOwnershipAndSharedLimit(t *testing.T) {
	for _, driver := range []string{"memory", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			ctx := t.Context()
			s := &service{roles: Roles{Harness: true}, config: Config{Storage: StorageConfig{Driver: driver}}}
			replica := s
			if driver == "postgres" {
				s.db = interopPolicyDB(t)
				r := store.NewPostgres(s.db)
				s.repo, s.agents = r, r.AgentRegistry()
				replica = &service{db: s.db, agents: s.agents, roles: s.roles, config: s.config}
			} else {
				r := store.NewMemory()
				s.repo, s.agents = r, r.AgentRegistry()
			}
			const agent = "interop-review"
			creator := api.Scope{TenantID: "tenant", UserID: "creator"}
			peer := api.Scope{TenantID: "tenant", UserID: "peer"}
			other := api.Scope{TenantID: "other", UserID: "creator"}
			app := api.Scope{TenantID: "app.shop", UserID: "external"}
			for _, owner := range []api.Scope{creator, peer, other, app} {
				if _, _, err := s.repo.EnsureDot(ctx, owner); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := s.agents.Create(ctx, creator, registry.Definition{ID: agent, Visibility: registry.Public, Archetype: registry.Companion}, registry.Version{SystemPrompt: "Review the document."}); err != nil {
				t.Fatal(err)
			}
			c, err := s.interopConfig(ctx, creator, agent, nil)
			if err != nil || c.A2AEnabled || c.MCPServerEnabled || c.ExternalCallerTrustLevel != interop.UntrustedExternal || c.RateLimitRPM != 60 {
				t.Fatal("unsafe default", c, err)
			}
			if _, err := s.interopAccess(ctx, creator, agent, "", "mcp", true); !errors.Is(err, api.ErrForbidden) {
				t.Fatal("exposed without opt in", err)
			}
			put := interop.Config{MCPServerEnabled: true, A2AEnabled: true, RateLimitRPM: 5, ExposedSkillsSummary: []string{"Review"}}
			for _, o := range []api.Scope{peer, other} {
				for _, p := range []*interop.Config{nil, &put} {
					if _, err := s.interopConfig(ctx, o, agent, p); !errors.Is(err, api.ErrForbidden) {
						t.Fatal("foreign management allowed", err)
					}
				}
			}
			if _, err := s.interopConfig(ctx, creator, api.DefaultAgentID, &put); !errors.Is(err, api.ErrForbidden) {
				t.Fatal("user changed SYSTEM policy", err)
			}
			if _, err := s.interopConfig(ctx, creator, agent, &put); err != nil {
				t.Fatal(err)
			}
			put.ExposedSkillsSummary[0] = "edited"
			got, err := replica.interopConfig(ctx, creator, agent, nil)
			if err != nil || len(got.ExposedSkillsSummary) != 1 || got.ExposedSkillsSummary[0] != "Review" {
				t.Fatal("policy was not isolated", got, err)
			}
			if _, err := replica.interopAccess(ctx, peer, agent, "", "a2a", true); !errors.Is(err, api.ErrForbidden) {
				t.Fatal("uninstalled agent authorized", err)
			}
			if _, err := s.agents.Install(ctx, peer, agent, registry.InstallOptions{}); err != nil {
				t.Fatal(err)
			}
			// Move the first charge's window forward in this isolated fixture so
			// a test started at xx:xx:59.999 cannot straddle a minute boundary.
			pinWindow := func(id string) {
				t.Helper()
				if s.db != nil {
					if _, err := s.db.ExecContext(ctx, `UPDATE interop_rate_limits SET window_start=window_start+interval '1 hour' WHERE agent_id=$1`, id); err != nil {
						t.Fatal(err)
					}
					return
				}
				for k, w := range s.interopPolicy.limits {
					if k.agent == id {
						w.minute += 60
						s.interopPolicy.limits[k] = w
					}
				}
			}
			if _, err := s.interopAccess(ctx, creator, agent, "", "mcp", true); err != nil {
				t.Fatal(err)
			}
			pinWindow(agent)
			// Both users and both protocols consume the same Agent ceiling.
			var wg sync.WaitGroup
			var ok atomic.Int32
			for i := range 24 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					service, o, protocol := s, creator, "mcp"
					if i%2 != 0 {
						service, o, protocol = replica, peer, "a2a"
					}
					_, err := service.interopAccess(ctx, o, agent, "", protocol, true)
					if err == nil {
						ok.Add(1)
					} else if !errors.Is(err, api.ErrQuotaExceeded) {
						t.Error(err)
					}
				}()
			}
			wg.Wait()
			if ok.Load() != 4 {
				t.Fatalf("admitted %d additional calls, want 4", ok.Load())
			}
			if _, err := replica.interopAccess(ctx, peer, agent, "", "a2a", false); err != nil {
				t.Fatal("stream recheck consumed quota", err)
			}
			if _, err := s.interopConfig(ctx, creator, agent, &interop.Config{}); err != nil {
				t.Fatal(err)
			}
			if _, err := replica.interopAccess(ctx, peer, agent, "", "a2a", false); !errors.Is(err, api.ErrForbidden) {
				t.Fatal("stream recheck missed revocation", err)
			}
			// Operators may expose a built-in; the app can only further restrict it.
			sys := interop.Config{MCPServerEnabled: true, A2AEnabled: true, RateLimitRPM: 2, ExternalCallerTrustLevel: interop.TrustedDelegate}
			if s.db != nil {
				raw, _ := json.Marshal(sys)
				if _, err := s.db.ExecContext(ctx, `UPDATE agent_definitions SET interop_config=$2 WHERE id=$1`, api.DefaultAgentID, string(raw)); err != nil {
					t.Fatal(err)
				}
			} else {
				s.interopPolicy.configs[api.DefaultAgentID] = sys
			}
			cfg := TenantAppConfig{ID: "shop", Name: "Shop", APIKeyEnv: "KEY", Allowed: []string{api.DefaultAgentID}, Revision: 1, InteropConfig: &interop.Config{MCPServerEnabled: true, RateLimitRPM: 1}}
			key := newUUID()
			provision := func() error {
				s.config.TenantApps = []TenantAppConfig{cfg}
				return s.initTenantApps(ctx, func(string) string { return key })
			}
			if err := provision(); err != nil {
				t.Fatal(err)
			}
			for _, id := range []string{"", "mismatch", "shop"} {
				if _, err := s.interopAccess(ctx, app, api.DefaultAgentID, id, "a2a", true); !errors.Is(err, api.ErrForbidden) {
					t.Fatal("app policy bypass", id, err)
				}
			}
			c, err = s.interopAccess(ctx, app, api.DefaultAgentID, "shop", "mcp", true)
			if err != nil || c.ExternalCallerTrustLevel != interop.UntrustedExternal || c.RateLimitRPM != 1 {
				t.Fatal("app override missing", c, err)
			}
			pinWindow(api.DefaultAgentID)
			if _, err = s.interopAccess(ctx, app, api.DefaultAgentID, "shop", "mcp", true); !errors.Is(err, api.ErrQuotaExceeded) {
				t.Fatal("app RPM ignored", err)
			}
			cfg.InteropConfig = nil
			if s.db != nil && provision() == nil {
				t.Fatal("same revision app policy change accepted")
			}
			cfg.Revision++
			if err := provision(); err != nil {
				t.Fatal(err)
			}
			c, err = s.interopAccess(ctx, app, api.DefaultAgentID, "shop", "a2a", true)
			if err != nil || c.ExternalCallerTrustLevel != interop.TrustedDelegate || c.RateLimitRPM != 2 {
				t.Fatal("failed to inherit or rejected charge spent global quota", c, err)
			}
		})
	}
}
