package hands

import (
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/traffic"
)

func TestDrillPhysicalComputerDeniedBeforeResources(t *testing.T) {
	s := &Service{}
	handler, err := s.Handler("fixture")
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "drill_rack", UserID: "drill_owner"}
	comp, err := traffic.ForOwner(owner.TenantID, owner.UserID)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := traffic.WithContext(t.Context(), comp)
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range []api.Scope{owner, {TenantID: "live", UserID: "user"}} {
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/hands/run", strings.NewReader("{}"))
		req.Header.Set("Authorization", "Bearer fixture")
		req.Header.Set("X-Lamp-Tenant", base64.RawURLEncoding.EncodeToString([]byte(target.TenantID)))
		req.Header.Set("X-Lamp-User", base64.RawURLEncoding.EncodeToString([]byte(target.UserID)))
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != 403 {
			t.Fatal(w.Code)
		}
		if _, err := s.Run(ctx, target, wire.RunRequest{}); !errors.Is(err, api.ErrForbidden) {
			t.Fatal(err)
		}
		if _, err := s.AttachOrStartJob(ctx, target, wire.StartJobRequest{}); !errors.Is(err, api.ErrForbidden) {
			t.Fatal(err)
		}
	}
}
