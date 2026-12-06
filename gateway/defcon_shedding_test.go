package gateway

import (
	"encoding/json"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

func TestDefconReadonlyRunAdmissionAndAuthorizedHistory(t *testing.T) {
	t.Setenv("LAMP_RUNTIME_TOKEN", strings.Repeat("r", 32))
	runtime := httptest.NewServer(testAPI(t, Roles{Harness: true}))
	defer runtime.Close()
	edge, err := newService(t.Context(), Config{RuntimeURL: runtime.URL, Storage: StorageConfig{Driver: "memory"}, Principals: []Principal{{"tenant-a", "alice", "LAMP_TEST_ALICE_TOKEN"}, {"tenant-b", "alice", "LAMP_TEST_BOB_TOKEN"}}}, Roles{Gateway: true}, slog.Default(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edge.close()
	h := edge.handler(func() bool { return true })
	const token = "alice-secret"
	root := requestAPI(t, h, "POST", "/v1/dot/messages", token, `{"text":"hello","idempotency_key":"first"}`, "", 202)
	var admission struct {
		Session string `json:"session_id"`
	}
	if err := json.Unmarshal(root.Body.Bytes(), &admission); err != nil || admission.Session == "" {
		t.Fatal(root.Body)
	}
	c, err := defcon.New(defcon.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	restore, err := defcon.Install(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(restore)
	if err = c.Override(t.Context(), defcon.SafeReadonly); err != nil {
		t.Fatal(err)
	}
	retry := requestAPI(t, h, "POST", "/v1/dot/messages", token, `{"text":"hello","idempotency_key":"first"}`, "", 202)
	if retry.Body.String() != root.Body.String() {
		t.Fatal("receipt changed", retry.Body)
	}
	rejected := requestAPI(t, h, "POST", "/v1/dot/messages", token, `{"text":"new","idempotency_key":"next"}`, "", 429)
	var f fault.Envelope
	if err = json.Unmarshal(rejected.Body.Bytes(), &f); err != nil || f.Code != "maintenance_mode" || f.Category != fault.CapacityExhausted || rejected.Header().Get("Retry-After") == "" {
		t.Fatalf("admission %+v %v", f, err)
	}
	history := "/v1/sessions/" + admission.Session + "/events"
	requestAPI(t, h, "GET", history, token, "", "", 200)
	requestAPI(t, h, "GET", history, "bob-secret", "", "", 404)
	if err = c.Override(t.Context(), defcon.Normal); err != nil {
		t.Fatal(err)
	}
	requestAPI(t, h, "POST", "/v1/dot/messages", token, `{"text":"new","idempotency_key":"next"}`, "", 202)
}
