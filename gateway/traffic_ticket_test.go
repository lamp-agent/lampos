package gateway

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

func TestServingTicketsRejectShadowIssuerAndReader(t *testing.T) {
	a := &access{signingKey: make([]byte, 32)}
	now := time.Now()
	end := now.Add(time.Minute).Unix()
	// Model a valid ticket issued before the namespace was reserved. Present
	// it to the real reader to prove rejection independently of issuance.
	priorTicket := func(purpose string, ticket any) string {
		t.Helper()
		raw, err := json.Marshal(ticket)
		if err != nil {
			t.Fatal(err)
		}
		payload := base64.RawURLEncoding.EncodeToString(raw)
		mac := hmac.New(sha256.New, a.signingKey)
		mac.Write([]byte(purpose + payload))
		return payload + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	}
	for _, o := range []api.Scope{{TenantID: "drill_test", UserID: "drill_user"}, {TenantID: "app.shop", UserID: "drill_user"}} {
		call := callTicket{CallID: "call", SessionID: "session", Owner: o, Expires: end}
		if _, err := a.issue(call); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("issued live call ticket to reserved owner", err)
		}
		if _, err := a.verify(priorTicket("lamp.call.v1.", call), call.CallID, now); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("accepted live call ticket with reserved owner", err)
		}
		artifact := artifactPermit{artifactScope: artifactScope{Owner: o, Session: "session"}, ID: "artifact", Exp: end}
		if _, err := a.signArtifact(artifact); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("issued live artifact ticket to reserved owner", err)
		}
		if _, err := a.verifyArtifact(priorTicket("lamp.artifact.v2.", artifact), artifact.Session, artifact.ID, now); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("accepted live artifact ticket with reserved owner", err)
		}
		desktop := desktopTicket{Owner: o, SessionID: "session", AgentID: api.DefaultAgentID, AgentVersion: 1, Lease: "lease", Mode: "view", Expires: end}
		if _, err := a.signDesktop(desktop); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("issued live desktop ticket to reserved owner", err)
		}
		protocols := []string{"binary", desktopTicketProtocol + priorTicket("lamp.desktop.v1.", desktop)}
		if _, ok := a.verifyDesktopTicket(protocols, desktop.Lease, now); ok {
			t.Fatal("accepted live desktop ticket with reserved owner")
		}
	}
}
