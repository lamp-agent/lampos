package gateway

import (
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/s3"
	"github.com/lamp-agent/lampos/pkg/compliance"
	"github.com/redis/go-redis/v9"
)

func TestRuntimeErasureStorageBinding(t *testing.T) {
	t.Setenv("LAMP_ERASURE_ENABLED", "true")
	// Two isolated runtime replicas must agree without overwriting the binding.
	splitAgentReplicaServers(t, "", false, nil, &splitReplicaFixture{})
	db, err := sql.Open("postgres", os.Getenv("LAMP_POSTGRES_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	cfg := s3.Config{Endpoint: os.Getenv("LAMP_TEST_S3_ENDPOINT"), Region: os.Getenv("LAMP_TEST_S3_REGION"), Bucket: os.Getenv("LAMP_TEST_S3_BUCKET")}
	opts, err := redis.ParseURL(os.Getenv("LAMP_VALKEY_URL"))
	if err != nil {
		t.Fatal(err)
	}
	expected, err := compliance.NewStorageBinding(cfg, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err = expected.Verify(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	opts.DB++
	other, err := compliance.NewStorageBinding(cfg, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err = other.Verify(t.Context(), db); !errors.Is(err, compliance.ErrBindingMismatch) {
		t.Fatal("a different Valkey database matched the runtime binding", err)
	}
}

// The public gateway has no repository. Every admission and lookup must cross
// the signed runtime boundary. The scheduler is deliberately stopped here so
// the first phase is stable while the two administrators retry their requests.
func TestSplitErasureAdmissionAndTenantIsolation(t *testing.T) {
	t.Setenv("LAMP_ERASURE_ENABLED", "false")
	t.Setenv("LAMP_ERASURE_ADMINS", "")
	target, targetToken, otherToken := newUUID(), newUUID(), newUUID()
	t.Setenv("LAMP_SPLIT_TARGET_TOKEN", targetToken)
	t.Setenv("LAMP_SPLIT_OTHER_TARGET_TOKEN", otherToken)
	var a, b api.Scope
	replica := &splitReplicaFixture{addPrincipals: func(owner, foreign Principal) []Principal {
		a = api.Scope{TenantID: owner.TenantID, UserID: owner.UserID}
		b = api.Scope{TenantID: foreign.TenantID, UserID: foreign.UserID}
		return []Principal{
			{TenantID: a.TenantID, UserID: target, TokenEnv: "LAMP_SPLIT_TARGET_TOKEN"},
			{TenantID: b.TenantID, UserID: target, TokenEnv: "LAMP_SPLIT_OTHER_TARGET_TOKEN"},
		}
	}}
	base, token, foreignToken, _ := splitAgentReplicaServers(t, "", false, nil, replica)
	owner := splitAgentClient{t, base, token}
	peer := splitAgentClient{t, replica.secondURL, token}
	foreign := splitAgentClient{t, replica.secondURL, foreignToken}
	victim := splitAgentClient{t, replica.secondURL, targetToken}
	other := splitAgentClient{t, base, otherToken}
	for _, client := range []splitAgentClient{owner, foreign, victim, other} {
		client.request("POST", "/v1/me/bootstrap", "", nil, nil, http.StatusOK)
	}
	if a.TenantID == b.TenantID || a.UserID != b.UserID {
		t.Fatal("expected distinct tenants with the same administrator subject")
	}
	authorize := func(admins ...api.Scope) {
		t.Helper()
		entries := make([]map[string]string, len(admins))
		for i, admin := range admins {
			entries[i] = map[string]string{"tenant_id": admin.TenantID, "user_id": admin.UserID}
		}
		raw, err := json.Marshal(entries)
		if err != nil {
			t.Fatal(err)
		}
		t.Setenv("LAMP_ERASURE_ADMINS", string(raw))
	}
	type receipt struct {
		Job   string          `json:"job_id"`
		Phase string          `json:"phase"`
		Final json.RawMessage `json:"erasure_receipt"`
	}
	path := "/v1/agent-api/users/" + target + "/erase"
	authorize(a)
	owner.request("POST", path, "", nil, nil, http.StatusForbidden)
	t.Setenv("LAMP_ERASURE_ENABLED", "true")
	foreign.request("POST", path, "", nil, nil, http.StatusForbidden)
	owner.request("POST", "/v1/agent-api/users/"+a.UserID+"/erase", "", nil, nil, http.StatusForbidden)
	owner.request("POST", path, "", map[string]string{"tenant_id": b.TenantID}, nil, http.StatusBadRequest)
	owner.request("POST", path+"?tenant_id="+b.TenantID, "", nil, nil, http.StatusBadRequest)
	var initial receipt
	owner.request("POST", path, "", nil, &initial, http.StatusAccepted)
	if initial.Job == "" || initial.Phase != "SANDBOX" || len(initial.Final) != 0 {
		t.Fatal("expected an admitted job without a final erasure receipt")
	}
	check := func(client splitAgentClient, method string, status int, expected string) {
		t.Helper()
		var got receipt
		client.request(method, path, "", nil, &got, status)
		if got.Job != expected || got.Phase != "SANDBOX" || len(got.Final) != 0 {
			t.Fatal("idempotent retry or lookup changed the admission")
		}
	}
	check(peer, "POST", http.StatusAccepted, initial.Job)
	victim.request("POST", "/v1/me/bootstrap", "", nil, nil, http.StatusForbidden)
	other.request("POST", "/v1/me/bootstrap", "", nil, nil, http.StatusOK)
	check(owner, "GET", http.StatusOK, initial.Job)
	foreign.request("GET", path, "", nil, nil, http.StatusForbidden)
	authorize(a, b, api.Scope{TenantID: a.TenantID, UserID: target})
	victim.request("POST", "/v1/agent-api/users/"+a.UserID+"/erase", "", nil, nil, http.StatusForbidden)
	foreign.request("GET", path, "", nil, nil, http.StatusNotFound)
	var second receipt
	foreign.request("POST", path, "", nil, &second, http.StatusAccepted)
	if second.Job == "" || second.Job == initial.Job {
		t.Fatal("tenant-scoped subjects unexpectedly shared an erasure job")
	}
	check(foreign, "GET", http.StatusOK, second.Job)
	other.request("POST", "/v1/me/bootstrap", "", nil, nil, http.StatusForbidden)
	check(owner, "GET", http.StatusOK, initial.Job)

	// Business subjects can contain encoded slashes. An app-specific grant
	// never delegates the administrator's personal tenant or another app.
	appPath := "/v1/agent-api/apps/shop/users/member%2F123/erase"
	owner.request("POST", appPath, "", nil, nil, http.StatusForbidden)
	raw, err := json.Marshal([]map[string]string{{"tenant_id": a.TenantID, "user_id": a.UserID, "app_id": "shop"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("LAMP_ERASURE_ADMINS", string(raw))
	owner.request("POST", path, "", nil, nil, http.StatusForbidden)
	owner.request("POST", "/v1/agent-api/apps/other/users/member%2F123/erase", "", nil, nil, http.StatusForbidden)
	var business receipt
	owner.request("POST", appPath, "", nil, &business, http.StatusAccepted)
	if business.Job == "" || business.Job == initial.Job {
		t.Fatal("missing scoped app job")
	}
	var observed receipt
	peer.request("GET", appPath, "", nil, &observed, http.StatusOK)
	if observed.Job != business.Job {
		t.Fatal("business job not durable")
	}
}

func TestErasureStartupRejectsUnknownFlagAndVolatileStore(t *testing.T) {
	for _, flag := range []string{"TRUE", "true"} {
		t.Setenv("LAMP_ERASURE_ENABLED", flag)
		if s, err := newService(t.Context(), Config{Storage: StorageConfig{Driver: "memory"}}, Roles{Gateway: true, Harness: true}, nil, nil); err == nil {
			s.close()
			t.Fatal("allowed unsafe erasure profile")
		}
	}
}
