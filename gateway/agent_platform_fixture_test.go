package gateway

import (
	"context"
	"database/sql"
	"io"
	"log/slog"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/pgpool"
	"github.com/lamp-agent/lampos/providers"
)

// A dedicated schema keeps the runtime's background claimers away from other
// tests. Both the session pool and admission pool receive this exact DSN.
func agentFixturePostgres(t *testing.T, dsn string) string {
	return agentFixturePostgresThrough(t, dsn, 0)
}

func agentFixturePostgresThrough(t *testing.T, dsn string, version int) string {
	t.Helper()
	admin, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal("invalid test PostgreSQL connection settings")
	}
	t.Cleanup(func() { _ = admin.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var vector bool
	if err := admin.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_extension e JOIN pg_namespace n ON e.extnamespace=n.oid WHERE e.extname='vector' AND n.nspname='public')`).Scan(&vector); err != nil || !vector {
		t.Fatalf("test PostgreSQL requires the vector extension in public: %v", err)
	}
	schema := "lamp_agent_fixture_" + strings.ReplaceAll(newUUID(), "-", "")
	if _, err := admin.ExecContext(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := admin.ExecContext(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			t.Fatal("invalid test PostgreSQL URL")
		}
		q := u.Query()
		q.Set("search_path", schema+",public")
		u.RawQuery = q.Encode()
		dsn = u.String()
	} else {
		dsn += " search_path=" + schema + ",public"
	}
	scoped, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal("invalid schema-scoped PostgreSQL configuration")
	}
	defer scoped.Close()
	var current string
	if err := scoped.QueryRowContext(ctx, "SELECT current_schema()").Scan(&current); err != nil || current != schema {
		t.Fatalf("incorrect schema before applying migrations: %q, %v", current, err)
	}
	files, err := filepath.Glob(filepath.Join("..", "deploy", "postgres", "migrations", "*.up.sql"))
	if err != nil || len(files) == 0 {
		t.Fatalf("missing PostgreSQL migrations: %v", err)
	}
	if version > 0 {
		if version > len(files) {
			t.Fatalf("schema version %d exceeds %d migrations", version, len(files))
		}
		files = files[:version]
	}
	for _, name := range files {
		migration, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if err := pgpool.ApplyMigration(ctx, scoped, migration); err != nil {
			t.Fatalf("applying %s: %v", filepath.Base(name), err)
		}
	}
	return dsn
}

func newSplitAgentFixture(t *testing.T, observedModelURL string) (baseURL, ownerToken, foreignToken string) {
	t.Helper()
	baseURL, ownerToken, foreignToken, _ = splitAgentServers(t, observedModelURL, false, nil)
	return
}

type splitReplicaFixture struct {
	workerTools []string
	secondURL   string
	// Additional users in the two generated tenants, for administrative API tests.
	addPrincipals func(owner, foreign Principal) []Principal
}

type splitDeviceGateway struct {
	*httptest.Server
	now func() time.Time
}

func splitAgentServers(t *testing.T, observedModelURL string, pairedWorkspaces bool, cloud *timelineTestVolume) (baseURL, ownerToken, foreignToken string, deviceTLS *splitDeviceGateway) {
	t.Helper()
	return splitAgentReplicaServers(t, observedModelURL, pairedWorkspaces, cloud, nil)
}

func splitAgentReplicaServers(t *testing.T, observedModelURL string, pairedWorkspaces bool, cloud *timelineTestVolume, replica *splitReplicaFixture) (baseURL, ownerToken, foreignToken string, deviceTLS *splitDeviceGateway) {
	t.Helper()
	dsn, addr := os.Getenv("LAMP_TEST_POSTGRES_DSN"), os.Getenv("LAMP_TEST_VALKEY_ADDR")
	if addr == "" {
		addr = os.Getenv("LAMP_TEST_REDIS_ADDR")
	}
	if dsn == "" || addr == "" || os.Getenv("LAMP_TEST_S3_ENDPOINT") == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN, LAMP_TEST_VALKEY_ADDR, and LAMP_TEST_S3_* for the split agent integration test")
	}
	t.Setenv("LAMP_POSTGRES_DSN", agentFixturePostgres(t, dsn))
	t.Setenv("LAMP_VALKEY_URL", (&url.URL{Scheme: "redis", Host: addr}).String())
	t.Setenv("LAMP_RUNTIME_TOKEN", "")
	t.Setenv("LAMP_CALL_SIGNING_KEY", newUUID())
	ownerToken, foreignToken = newUUID(), newUUID()
	t.Setenv("LAMP_SPLIT_OWNER_TOKEN", ownerToken)
	t.Setenv("LAMP_SPLIT_FOREIGN_TOKEN", foreignToken)

	// These service fixtures share one signing timeline. Advance it by
	// monotonic elapsed time so a host wall-clock correction between an RPC's
	// signing and verification cannot turn a timeline test into a clock test.
	anchor := time.Now()
	fixtureNow := func() time.Time { return anchor.Add(time.Since(anchor)) }
	keys, err := identity.NewDevelopmentAuthoritiesWithClock(fixtureNow)
	if err != nil {
		t.Fatal(err)
	}
	routes := make(map[providers.Role][]string)
	for _, role := range []providers.Role{providers.DotChat, providers.Compactor, providers.DotRealtime, providers.Worker, providers.Judge, providers.MemoryEmbedding} {
		routes[role] = []string{"local"}
	}
	endpoints := map[string]providers.Endpoint{
		"local": {Protocol: "loopback", Model: "echo", Timeout: 10 * time.Second, MaxConcurrency: 4},
	}
	if observedModelURL != "" {
		endpoints["observed"] = providers.Endpoint{Protocol: "openai-chat", BaseURL: strings.TrimRight(observedModelURL, "/") + "/v1", Model: "agent-fixture", Timeout: 10 * time.Second, MaxConcurrency: 4}
		routes[providers.Worker] = []string{"observed"}
	}
	runtimeConfig := Config{
		Storage: StorageConfig{Driver: "postgres"}, MediaDir: t.TempDir(), CacheTTL: time.Minute,
		Objects:     ObjectConfig{Endpoint: os.Getenv("LAMP_TEST_S3_ENDPOINT"), Region: os.Getenv("LAMP_TEST_S3_REGION"), Bucket: os.Getenv("LAMP_TEST_S3_BUCKET"), AccessKeyEnv: "LAMP_TEST_S3_ACCESS_KEY", SecretKeyEnv: "LAMP_TEST_S3_SECRET_KEY", SessionTokenEnv: "LAMP_TEST_S3_SESSION_TOKEN"},
		Providers:   providers.Config{Routes: routes, Endpoints: endpoints},
		authorities: map[string]*identity.Authority{identity.Runtime: keys[identity.Runtime]},
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	if replica != nil {
		runtimeConfig.Profiles.Worker.Tools = replica.workerTools
		// The concurrent-edit test holds a live model response under one
		// healthy lease. Its database clock can step by 24s on WSL. Keep the
		// usual 5s heartbeat; crash-takeover tests exercise actual expiry.
		runtimeConfig.Durable.LeaseTTL = 90 * time.Second
		runtimeConfig.Durable.Heartbeat = 5 * time.Second
	}
	serve := func(server *httptest.Server, config Config, roles Roles) string {
		t.Helper()
		s, err := newService(t.Context(), config, roles, logger, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.close)
		server.Config.Handler = s.handler(func() bool { return true })
		server.Start()
		t.Cleanup(server.Close)
		return server.URL
	}
	public := httptest.NewUnstartedServer(nil)
	t.Cleanup(func() { _ = public.Listener.Close() })
	if pairedWorkspaces {
		// Keep device proof issuance and both verification hops on a shared
		// timeline distinct from wall time so a mixed-clock check is observable.
		runtimeConfig.Edge = EdgeConfig{Enabled: true, Gateways: map[string]string{"ingress": "http://" + public.Listener.Addr().String()},
			proofClock: func() time.Time { return fixtureNow().Add(-2 * time.Minute) }}
		runtimeConfig.Profiles.Worker.Tools = []string{"edge_read_file", "edge_list_files", "edge_write_file"}
	}
	internal := httptest.NewUnstartedServer(nil)
	t.Cleanup(func() { _ = internal.Listener.Close() })
	tenant, subject := newUUID(), newUUID()
	if cloud != nil {
		cloud.owner = api.Scope{TenantID: tenant, UserID: subject}
		runtimeConfig.Hands = cloud.start(t, keys[identity.Computerd], "http://"+internal.Listener.Addr().String())
	}
	back := serve(internal, runtimeConfig, Roles{Harness: true})
	// The gateway gets neither a runtime signing key nor a direct repository.
	edge := Config{
		Storage: StorageConfig{Driver: "postgres"}, RuntimeURL: back,
		Principals: []Principal{
			{TenantID: tenant, UserID: subject, TokenEnv: "LAMP_SPLIT_OWNER_TOKEN"},
			{TenantID: newUUID(), UserID: subject, TokenEnv: "LAMP_SPLIT_FOREIGN_TOKEN"},
		},
		authorities: map[string]*identity.Authority{identity.Gateway: keys[identity.Gateway]},
	}
	if pairedWorkspaces {
		edge.Edge = runtimeConfig.Edge
		edge.Edge.GatewayID = "ingress"
	}
	if replica != nil && replica.addPrincipals != nil {
		edge.Principals = append(edge.Principals, replica.addPrincipals(edge.Principals[0], edge.Principals[1])...)
	}
	if cloud != nil {
		edge.Hands = runtimeConfig.Hands
	}
	baseURL = serve(public, edge, Roles{Gateway: true})
	if replica != nil {
		edge.RuntimeURL = serve(httptest.NewUnstartedServer(nil), runtimeConfig, Roles{Harness: true})
		replica.secondURL = serve(httptest.NewUnstartedServer(nil), edge, Roles{Gateway: true})
	}
	if pairedWorkspaces {
		deviceTLS = &splitDeviceGateway{httptest.NewTLSServer(public.Config.Handler), fixtureNow}
		t.Cleanup(deviceTLS.Close)
	}
	return
}
