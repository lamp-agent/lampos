package gateway

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/interop"
)

// Both gateways and runtimes use their real authenticated RPCs. Only the
// operator's configuration of the built-in and application keys is seeded.
func TestInteropSplitAppKeyAccessAndTaskIsolation(t *testing.T) {
	ctx := t.Context()
	replica := &splitReplicaFixture{}
	first, _, _, _ := splitAgentReplicaServers(t, "", false, nil, replica)
	second := replica.secondURL
	db, err := sql.Open("postgres", os.Getenv("LAMP_POSTGRES_DSN"))
	if err != nil {
		t.Fatal("open isolated application database")
	}
	defer db.Close()
	const agent = api.DefaultAgentID
	const endpoint = "/a2a/v1/agents/" + agent
	const card = endpoint + "/agent.json"
	const task = "shared-task-id"
	const message = "Private quarterly report"
	if _, err = db.ExecContext(ctx, `UPDATE agent_definitions SET interop_config='{"mcp_server_enabled":true,"a2a_enabled":true,"rate_limit_rpm":100}' WHERE id=$1 AND visibility='SYSTEM'`, agent); err != nil {
		t.Fatal(err)
	}
	keys := map[string]string{"SHOP": newUUID(), "RETAIL": newUUID()}
	shop := TenantAppConfig{ID: "shop", Name: "Shop", APIKeyEnv: "SHOP", Allowed: []string{agent}, Revision: 1, InteropConfig: &interop.Config{A2AEnabled: true, RateLimitRPM: 40}}
	retail := TenantAppConfig{ID: "retail", Name: "Retail", APIKeyEnv: "RETAIL", Allowed: []string{agent}, Revision: 1}
	provision := func() {
		t.Helper()
		s := service{roles: Roles{Harness: true}, db: db, config: Config{Storage: StorageConfig{Driver: "postgres"}, TenantApps: []TenantAppConfig{shop, retail}}}
		if err := s.initTenantApps(ctx, func(k string) string { return keys[k] }); err != nil {
			t.Fatal(err)
		}
	}
	provision()
	type principal struct{ key, user, actor, kind string }
	alice := principal{"SHOP", "room-owner", "alice", "HUMAN"}
	client := &http.Client{Timeout: 20 * time.Second}
	request := func(base string, p principal, path string, input any, want int) []byte {
		t.Helper()
		method := http.MethodGet
		var body []byte
		if input != nil {
			method = http.MethodPost
			var err error
			if body, err = json.Marshal(input); err != nil {
				t.Fatal(err)
			}
		}
		r, err := http.NewRequestWithContext(ctx, method, base+path, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Accept", "application/json")
		r.Header.Set("X-Lamp-App-Key", keys[p.key])
		r.Header.Set("X-Lamp-User-ID", p.user)
		r.Header.Set("X-Lamp-Actor-ID", p.actor)
		r.Header.Set("X-Lamp-Actor-Type", p.kind)
		if p.kind == "AGENT" {
			r.Header.Set("X-Lamp-Bot-Hop-Count", "1")
		}
		res, err := client.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		raw, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
		if err != nil || res.StatusCode != want {
			t.Fatalf("%s %s: status %d want %d, read error %v", method, path, res.StatusCode, want, err)
		}
		return raw
	}
	explicit := request(first, alice, card, nil, 200)
	if got := request(first, alice, defaultCard, nil, 200); !bytes.Equal(got, explicit) {
		t.Fatal("default card and authorized companion card diverged")
	}
	request(second, alice, "/mcp/v1/agents/"+agent, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "ping"}, 403)
	send := map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tasks/send", "params": map[string]any{"id": task, "message": map[string]any{
		"role": "user", "parts": []map[string]string{{"type": "text", "text": message}},
	}}}
	get := map[string]any{"jsonrpc": "2.0", "id": 2, "method": "tasks/get", "params": map[string]any{"id": task, "historyLength": 8}}
	check := func(raw []byte, wantError int) string {
		t.Helper()
		var frame struct {
			Error  *struct{ Code int }
			Result *struct {
				ID, SessionID string
				Status        struct{ State string }
			}
		}
		if err := json.Unmarshal(raw, &frame); err != nil {
			t.Fatal(err)
		}
		if wantError != 0 {
			if frame.Error == nil || frame.Error.Code != wantError || frame.Result != nil || bytes.Contains(raw, []byte(message)) {
				t.Fatal("another principal accessed the task")
			}
			return ""
		}
		if frame.Error != nil {
			t.Fatalf("business RPC failed with code %d", frame.Error.Code)
		}
		if frame.Result == nil || frame.Result.ID != task || !validCallID(frame.Result.SessionID) || frame.Result.Status.State != "completed" {
			t.Fatalf("invalid completed task: %+v", frame.Result)
		}
		return frame.Result.SessionID
	}
	sid := check(request(first, alice, endpoint, send, 200), 0)
	if check(request(second, alice, endpoint, get, 200), 0) != sid || check(request(second, alice, endpoint, send, 200), 0) != sid {
		t.Fatal("cross-replica query or idempotent submission changed the session")
	}
	for _, other := range []principal{
		{"RETAIL", alice.user, alice.actor, alice.kind},
		{alice.key, "different-owner", alice.actor, alice.kind},
		{alice.key, alice.user, "another-human", alice.kind},
		{alice.key, alice.user, alice.actor, "AGENT"},
	} {
		check(request(second, other, endpoint, get, 200), -32001)
	}
	// The external ID belongs to the caller's namespace. A second authorized
	// app can reuse it for new work without aliasing the original room.
	otherApp := principal{"RETAIL", alice.user, alice.actor, alice.kind}
	retailSession := check(request(second, otherApp, endpoint, send, 200), 0)
	if retailSession == sid || check(request(first, alice, endpoint, get, 200), 0) != sid {
		t.Fatal("task ID reuse crossed application boundaries")
	}
	var count int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM interop_tasks t JOIN agent_runs r ON r.id=t.run_id
		JOIN sessions s ON s.id=t.session_id AND s.id=r.session_id
		WHERE t.task_id=$1 AND t.app_id='shop' AND t.user_id=$2 AND t.actor_id=$3 AND t.actor_type='HUMAN'
		AND s.app_id=t.app_id AND s.agent_id=t.agent_id AND s.id=$4 AND s.topology='DIRECT'`, task, alice.user, alice.actor, sid).Scan(&count); err != nil || count != 1 {
		t.Fatal("missing canonical app task", count, err)
	}
	shop.Revision++
	shop.InteropConfig = &interop.Config{}
	provision()
	request(second, alice, card, nil, 403)
	request(second, alice, defaultCard, nil, 403)
	request(first, alice, endpoint, get, 403)
	request(second, otherApp, card, nil, 200)
	if check(request(first, otherApp, endpoint, get, 200), 0) != retailSession {
		t.Fatal("restricting one application changed a different application's task")
	}
}
