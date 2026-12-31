package gateway

import (
	"bufio"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/app"
	"github.com/lamp-agent/lampos/gateway/connectors"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/scheduler"
	"github.com/lamp-agent/lampos/scheduler/rpc"
)

// The browser's local consent page binds the synthetic code to Google's
// requested PKCE challenge. Never delegate either host to a network client.
func calendarBrowserExchange(r *http.Request, redirect string) (*http.Response, error) {
	if r.Method != http.MethodPost || r.URL.String() != "https://oauth2.googleapis.com/token" ||
		r.ParseForm() != nil || r.PostForm.Get("redirect_uri") != redirect ||
		r.PostForm.Get("client_id") != "calendar-fixture" || r.PostForm.Get("grant_type") != "authorization_code" ||
		!connectors.ValidOAuthNonce(r.PostForm.Get("code_verifier")) {
		return nil, errors.New("unexpected calendar exchange")
	}
	grant, challenge, ok := strings.Cut(r.PostForm.Get("code"), ".")
	digest := sha256.Sum256([]byte(r.PostForm.Get("code_verifier")))
	if !ok || challenge != base64.RawURLEncoding.EncodeToString(digest[:]) || (grant != "watch" && grant != "prepare") {
		return nil, errors.New("incorrect calendar consent proof")
	}
	token, scope := "prep-read-token", googleScope+"calendar.readonly"
	if grant == "prepare" {
		token, scope = "prep-write-token", scope+" "+googleScope+"calendar.events.owned"
	}
	body, err := json.Marshal(map[string]any{"access_token": token, "token_type": "Bearer", "scope": scope, "expires_in": 3600})
	if err != nil {
		return nil, err
	}
	return &http.Response{StatusCode: 200, Request: r, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(string(body)))}, nil
}

type browserCalendar struct {
	fake        *fixtureCalendar
	db          *sql.DB
	runtime     *service
	owner       splitAgentClient
	bff, ticket string
	reading     chan struct{}
	resume      chan struct{}
}

// Use a dedicated migrated schema and authenticated HTTP between every role.
// The only external OAuth/API traffic terminates at the fixture transport.
func startBrowserCalendar(t *testing.T, origin string) *browserCalendar {
	t.Helper()
	dsn, cache := os.Getenv("LAMP_TEST_POSTGRES_DSN"), os.Getenv("LAMP_TEST_VALKEY_ADDR")
	if dsn == "" || cache == "" || os.Getenv("LAMP_TEST_S3_ENDPOINT") == "" {
		t.Fatal("calendar browser acceptance requires the disposable golden services")
	}
	dbURL, dbErr := url.Parse(dsn)
	objURL, objErr := url.Parse(os.Getenv("LAMP_TEST_S3_ENDPOINT"))
	cacheHost, _, cacheErr := net.SplitHostPort(cache)
	if dbErr != nil || objErr != nil || cacheErr != nil || dbURL.Hostname() != "127.0.0.1" || objURL.Hostname() != "127.0.0.1" || cacheHost != "127.0.0.1" {
		t.Fatal("calendar browser acceptance requires loopback services")
	}
	redirect := origin + "/v1/connectors/google/callback"
	tenant, user := newUUID(), newUUID()
	ticket, operator := newUUID(), newUUID()
	t.Setenv("LAMP_TEST_CALENDAR_LOGIN", ticket)
	t.Setenv("LAMP_TEST_CALENDAR_SETUP", operator)
	t.Setenv("LAMP_TEST_CALENDAR_SECRET", newUUID())
	t.Setenv("LAMP_ENVELOPE_KEYS", `{"active":"fixture","keys":{"fixture":"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="}}`)
	t.Setenv("LAMP_CALL_SIGNING_KEY", newUUID())
	t.Setenv("LAMP_RUNTIME_TOKEN", "")
	t.Setenv("LAMP_VALKEY_URL", (&url.URL{Scheme: "redis", Host: cache}).String())
	dsn = agentFixturePostgres(t, dsn)
	t.Setenv("LAMP_POSTGRES_DSN", dsn)
	t.Setenv("LAMP_POSTGRES_DIRECT_DSN", dsn)
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	control := httptest.NewServer(rpc.NewHandler(&scheduler.Store{DB: db}, keys[identity.Scheduler]))
	t.Cleanup(control.Close)
	scopes := []string{googleScope + "calendar.readonly", googleScope + "calendar.events.owned"}
	base := Config{Storage: StorageConfig{Driver: "postgres"}, SchedulerURL: control.URL, CacheTTL: time.Minute,
		Connectors: []ConnectorOAuthConfig{{Provider: "google", ClientID: "calendar-fixture", ClientSecretEnv: "LAMP_TEST_CALENDAR_SECRET", RedirectURL: redirect, Scopes: scopes}}}
	open := func(cfg Config, roles Roles) (*service, string) {
		t.Helper()
		s, err := newService(t.Context(), cfg, roles, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.close)
		server := httptest.NewServer(s.handler(func() bool { return true }))
		t.Cleanup(server.Close)
		return s, server.URL
	}
	cfg := base
	cfg.authorities = map[string]*identity.Authority{identity.Runtime: keys[identity.Runtime]}
	cfg.MediaDir = t.TempDir()
	cfg.Objects = ObjectConfig{Endpoint: os.Getenv("LAMP_TEST_S3_ENDPOINT"), Region: os.Getenv("LAMP_TEST_S3_REGION"), Bucket: os.Getenv("LAMP_TEST_S3_BUCKET"), AccessKeyEnv: "LAMP_TEST_S3_ACCESS_KEY", SecretKeyEnv: "LAMP_TEST_S3_SECRET_KEY"}
	cfg.Providers = providers.Config{Routes: map[providers.Role][]string{}, Endpoints: map[string]providers.Endpoint{"loop": {Protocol: "loopback", Model: "echo", Timeout: 10 * time.Second, MaxConcurrency: 4}}}
	for _, role := range []providers.Role{providers.DotChat, providers.Compactor, providers.DotRealtime, providers.Worker, providers.Judge, providers.MemoryEmbedding} {
		cfg.Providers.Routes[role] = []string{"loop"}
	}
	runtime, internal := open(cfg, Roles{Harness: true})
	original := time.Now().UTC().Truncate(time.Minute).Add(3 * time.Hour)
	fake := &fixtureCalendar{original: original, start: original}
	reading, resume := make(chan struct{}, 1), make(chan struct{})
	done := t.Context().Done()
	runtime.connectorVault.Client.Transport = snapshotTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "oauth2.googleapis.com" {
			return calendarBrowserExchange(r, redirect)
		}
		// Keep the foreground run in progress until the browser observes QUEUED.
		if r.Method == "GET" && strings.HasPrefix(r.URL.Path, "/calendar/v3/calendars/primary/events/") {
			select {
			case reading <- struct{}{}:
			default:
				return nil, errors.New("concurrent calendar readback")
			}
			select {
			case <-resume:
			case <-done:
				return nil, context.Canceled
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
		}
		return fake.roundTrip(r)
	})
	edge := base
	edge.authorities = map[string]*identity.Authority{identity.Gateway: keys[identity.Gateway]}
	edge.RuntimeURL = internal
	edge.Principals = []Principal{{TenantID: tenant, UserID: user, TokenEnv: "LAMP_TEST_CALENDAR_SETUP"}}
	edge.PasswordlessBootstrap = []BootstrapGrant{{TenantID: tenant, UserID: user, Handle: "calendar", TokenEnv: "LAMP_TEST_CALENDAR_LOGIN"}}
	_, public := open(edge, Roles{Gateway: true})
	owner := splitAgentClient{t, public + agentAPIPrefix, operator}
	const agent = "lumi-calendar"
	owner.request("POST", "/agents", "", createAgent{ID: agent, Visibility: registry.Private, Archetype: registry.Companion, Version: registry.Version{
		SystemPrompt: "Help with scheduling.", ToolPolicy: registry.ToolPolicy{AlwaysLoadedTools: []string{"gcal_list_events", "gcal_create_event"}, ConnectorScopes: map[string][]string{"google": scopes}},
	}}, nil, 201)
	owner.request("POST", "/agents/"+agent+"/sessions", "", map[string]string{"title": "Calendar"}, nil, 201)
	bff, err := app.Open(t.Context(), app.Config{GatewayURL: public, ViewDir: t.TempDir(), Lumi: app.LumiConfig{TenantID: tenant, CreatorID: user, AgentID: agent}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bff.Close() })
	web := httptest.NewServer(bff)
	t.Cleanup(web.Close)
	return &browserCalendar{
		fake: fake, db: db, runtime: runtime, owner: owner, bff: web.URL, ticket: ticket,
		reading: reading, resume: resume,
	}
}

func (f *browserCalendar) scan(t *testing.T, ctx context.Context, shift time.Duration, expected int64) {
	t.Helper()
	f.fake.change(f.fake.original.Add(shift), "")
	var id string
	if err := f.db.QueryRowContext(ctx, `UPDATE triggers SET next_fire_at=clock_timestamp()-interval '1 second'
      WHERE snapshot->>'kind'='google_calendar_prep' AND status='ACTIVE' RETURNING id`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	pulse := scheduler.Pulse{DB: f.db}
	if stats, err := pulse.Tick(ctx); err != nil || stats.Fired != 1 {
		t.Fatalf("calendar scheduler fired %d: %v", stats.Fired, err)
	}
	var run string
	if err := f.db.QueryRowContext(ctx, "SELECT run_id FROM trigger_firings WHERE trigger_id=$1 ORDER BY fired_at DESC LIMIT 1", id).Scan(&run); err != nil {
		t.Fatal(err)
	}
	f.runtime.kernel.Scheduler().Wake()
	for {
		var result store.Run
		f.owner.request("GET", "/runs/"+run, "", nil, &result, 200)
		if result.Status == store.RunCompletedSuppressed {
			break
		}
		if result.Status != store.RunQueued && result.Status != store.RunRunning {
			t.Fatalf("unexpected scan state %s", result.Status)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
	metrics := readInboxMetrics(t, f.owner, "/inbox/metrics")
	if metrics.Pending != expected || metrics.Proposed != expected || metrics.Approved != 0 {
		t.Fatal("incorrect proposal count before approval")
	}
	f.fake.mu.Lock()
	defer f.fake.mu.Unlock()
	if f.fake.foreground != 0 || f.fake.writes != 0 {
		t.Fatal("calendar write grant used before approval")
	}
}

func (f *browserCalendar) confirmPending(t *testing.T) {
	t.Helper()
	select {
	case <-f.reading:
	case <-time.After(10 * time.Second):
		t.Fatal("calendar did not request readback")
	}
	defer close(f.resume)
	m := readInboxMetrics(t, f.owner, "/inbox/metrics")
	if m.CalendarApproved != 1 || m.Queued != 1 || m.Verified != 0 || m.VerifiedRate != nil {
		t.Fatal("unverified write counted as completed")
	}
	f.fake.mu.Lock()
	defer f.fake.mu.Unlock()
	if f.fake.writes != 1 || f.fake.verified != 0 {
		t.Fatal("expected one write awaiting confirmation")
	}
}

func (f *browserCalendar) verify(t *testing.T) {
	t.Helper()
	m := readInboxMetrics(t, f.owner, "/inbox/metrics")
	if m.Proposed != 1 || m.CalendarApproved != 1 || m.Verified != 1 || m.Queued != 0 ||
		m.AdoptionRate == nil || *m.AdoptionRate != 1 || m.VerifiedRate == nil || *m.VerifiedRate != 1 {
		t.Fatal("calendar receipt not verified")
	}
	f.fake.mu.Lock()
	defer f.fake.mu.Unlock()
	start, _ := f.fake.block["start"].(map[string]any)
	end, _ := f.fake.block["end"].(map[string]any)
	if f.fake.writes != 1 || f.fake.verified != 1 ||
		start["dateTime"] != f.fake.start.Add(-15*time.Minute).Format(time.RFC3339) || end["dateTime"] != f.fake.start.Format(time.RFC3339) {
		t.Fatal("approved interval did not match the single calendar write and readback")
	}
}

// TestCalendarPrepBrowser requires a built web workspace. The test uses
// normal bootstrap login and an explicitly authorized private companion.
func TestCalendarPrepBrowser(t *testing.T) {
	if os.Getenv("LAMP_TEST_CALENDAR_BROWSER") != "1" {
		t.Skip("set LAMP_TEST_CALENDAR_BROWSER=1 with isolated golden services")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "node", "tests/calendar-prep-live-browser.cjs")
	dir, err := filepath.EvalSymlinks("../web")
	if err != nil {
		t.Fatal(err)
	}
	cmd.Dir = dir
	// No database, object-store or operator credentials in the browser process.
	for _, name := range []string{
		"PATH", "HOME", "TEMP", "TMP", "TMPDIR", "USERPROFILE", "SystemRoot", "LOCALAPPDATA",
		"ProgramFiles", "ProgramFiles(x86)", "WSL_INTEROP", "LAMP_UI_PLAYWRIGHT",
		"LAMP_UI_BROWSER_CHANNEL", "LAMP_UI_BROWSER_EXECUTABLE", "PLAYWRIGHT_BROWSERS_PATH",
	} {
		if value, ok := os.LookupEnv(name); ok {
			cmd.Env = append(cmd.Env, name+"="+value)
		}
	}
	input, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	output, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			cancel()
			_ = cmd.Wait()
		}
	}()
	// Let Next bind an ephemeral loopback port before registering its callback.
	lines := bufio.NewScanner(output)
	if !lines.Scan() {
		t.Fatal("calendar browser failed to bind, check Node and Playwright")
	}
	port, ok := strings.CutPrefix(lines.Text(), "CALENDAR PORT ")
	n, err := strconv.ParseUint(port, 10, 16)
	if !ok || err != nil || n == 0 {
		t.Fatal("invalid calendar browser port")
	}
	fixture := startBrowserCalendar(t, "http://127.0.0.1:"+port)
	// Only private stdin carries the one-use ticket. Do not log browser
	// requests, callback query strings, provider codes or response bodies.
	send := json.NewEncoder(input)
	original := fixture.fake.original
	if err = send.Encode(map[string]any{"app": fixture.bff, "ticket": fixture.ticket,
		"original": original, "updated": original.Add(-20 * time.Minute)}); err != nil {
		t.Fatal(err)
	}
	var subscribed, approved, finished bool
	for lines.Scan() {
		event, ok := strings.CutPrefix(lines.Text(), "CALENDAR ")
		if !ok {
			continue
		}
		switch event {
		case "subscribed":
			if subscribed {
				t.Fatal("duplicate subscription")
			}
			subscribed = true
			fixture.scan(t, ctx, 0, 0)
			fixture.scan(t, ctx, -20*time.Minute, 1)
			if err = send.Encode("moved"); err != nil {
				t.Fatal(err)
			}
		case "queued":
			if !subscribed || approved {
				t.Fatal("unexpected approval")
			}
			approved = true
			fixture.confirmPending(t)
		case "verified":
			if !approved || finished {
				t.Fatal("unexpected confirmation")
			}
			fixture.verify(t)
			finished = true
		case "build", "browser", "login", "consent", "schedule", "proposal", "approve", "receipt", "metrics", "reopen":
			t.Log("browser stage", event)
		}
	}
	if err = cmd.Wait(); err != nil || !finished || lines.Err() != nil {
		t.Fatalf("calendar browser failed: process=%v scanner=%v receipt=%v", err, lines.Err(), finished)
	}
}
