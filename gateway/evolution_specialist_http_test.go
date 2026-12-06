package gateway

import (
	"crypto/sha256"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func TestSpecialistEvolutionPublicRequiresSignedOperator(t *testing.T) {
	t.Setenv("LAMP_SPECIALIST_ADMINS", `[{"tenant_id":"ops","user_id":"admin"}]`)
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "ops", UserID: "admin"}
	f := &ownerEvolutionFixture{owner: owner, agent: "sys.deep-researcher", operations: map[string]string{}}
	edge := &service{roles: Roles{Gateway: true}, config: Config{EvolutionControl: f}, access: &access{userAuthority: keys[identity.Gateway]}}
	edge.access.keys = append(edge.access.keys, credentials{digest: sha256.Sum256([]byte("static")), owner: owner})
	mux := http.NewServeMux()
	edge.mountEvolution(mux)
	signed, err := keys[identity.Gateway].MintAccess(owner)
	if err != nil {
		t.Fatal(err)
	}
	other, err := keys[identity.Gateway].MintAccess(api.Scope{TenantID: "elsewhere", UserID: owner.UserID})
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []struct {
		token, path string
		status      int
	}{{"static", "trigger", 403}, {other, "trigger", 403}, {signed, "trigger", 202}, {signed, "policy", 403}} {
		method := "POST"
		if q.path == "policy" {
			method = "PUT"
		}
		r := httptest.NewRequest(method, agentAPIPrefix+"/agents/"+f.agent+"/evolution/"+q.path, nil)
		r.Header.Set("Authorization", "Bearer "+q.token)
		r.Header.Set("Idempotency-Key", newUUID())
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		if w.Code != q.status {
			t.Fatalf("%s got %d want %d: %s", q.path, w.Code, q.status, w.Body.String())
		}
	}
}
