package gateway

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

func TestPublicDEFCONOperator(t *testing.T) {
	c, _ := defcon.New(defcon.Config{}, nil)
	stop, err := defcon.Install(c)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	keys := &access{keys: []credentials{{api.Scope{TenantID: "a", UserID: "ops"}, sha256.Sum256([]byte("operator"))}, {api.Scope{TenantID: "b", UserID: "ops"}, sha256.Sum256([]byte("stranger"))}}}
	svc := &service{roles: Roles{Gateway: true}, access: keys, config: Config{Resilience: ResilienceConfig{Operators: []ResilienceOperator{{"a", "ops"}}}}}
	ts := httptest.NewServer(svc.handler(func() bool { return true }))
	defer ts.Close()
	check := func(method, token, body string, app bool, want int) defcon.Snapshot {
		t.Helper()
		r, _ := http.NewRequest(method, ts.URL+"/v1/agent-api/admin/resilience/defcon", bytes.NewBufferString(body))
		r.Header.Set("Authorization", "Bearer "+token)
		if app {
			r.Header.Set("X-Lamp-App-Key", "fixture")
		}
		resp, err := ts.Client().Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("%s status %d want %d", method, resp.StatusCode, want)
		}
		var state defcon.Snapshot
		if want == 200 {
			if err = json.NewDecoder(resp.Body).Decode(&state); err != nil {
				t.Fatal(err)
			}
		}
		return state
	}
	check("PUT", "stranger", `{"mode":"manual","level":3}`, false, 403)
	check("PUT", "unrecognized", `{"mode":"manual","level":3}`, false, 401)
	check("PUT", "operator", `{"mode":"manual","level":3}`, true, 403)
	check("PUT", "operator", `{"mode":"manual","level":4}`, false, 422)
	if s := check("GET", "operator", "", false, 200); s.Level != defcon.Normal || s.Revision != 0 {
		t.Fatal(s)
	}
	if s := check("PUT", "operator", `{"mode":"manual","level":3}`, false, 200); !s.Manual || s.Level != defcon.SafeReadonly {
		t.Fatal(s)
	}
	if s := check("PUT", "operator", `{"mode":"auto"}`, false, 200); s.Manual || s.Level != defcon.Normal {
		t.Fatal(s)
	}
}
