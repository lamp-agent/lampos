package identity

import (
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
)

func TestSpeculativeWakeIsScopedAndCannotAuthorizeARun(t *testing.T) {
	now := time.Unix(1830000000, 0)
	keys, err := NewDevelopmentAuthoritiesWithClock(func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "org", UserID: "account"}
	q := hands.SpeculativeWakeRequest{SessionID: "primary", AgentID: "specialist", AgentVersion: 4, HoldMS: 90000}
	runtime, computer := keys[Runtime], keys[Computerd]
	token, err := runtime.MintSpeculativeWake(owner, q)
	if err != nil {
		t.Fatal(err)
	}
	if c, err := computer.VerifySpeculativeWake(token, owner, q); err != nil || c.VerifiedDeadline().IsZero() {
		t.Fatal("valid wake grant rejected", err)
	}
	for _, mutate := range []func(*hands.SpeculativeWakeRequest){
		func(v *hands.SpeculativeWakeRequest) { v.SessionID = "other" },
		func(v *hands.SpeculativeWakeRequest) { v.AgentID = "other" },
		func(v *hands.SpeculativeWakeRequest) { v.AgentVersion++ },
		func(v *hands.SpeculativeWakeRequest) { v.HoldMS++ },
	} {
		other := q
		mutate(&other)
		if _, err := computer.VerifySpeculativeWake(token, owner, other); err == nil {
			t.Fatal("accepted changed wake binding")
		}
	}
	for _, other := range []api.Scope{{TenantID: "org", UserID: "other"}, {TenantID: "other", UserID: "account"}} {
		if _, err := computer.VerifySpeculativeWake(token, other, q); err == nil {
			t.Fatal("accepted foreign wake grant")
		}
	}
	if _, err := keys[Gateway].MintSpeculativeWake(owner, q); err == nil {
		t.Fatal("gateway issued a runtime capability")
	}
	if _, err := computer.VerifyPassport(token, owner, q.SessionID, ""); err == nil {
		t.Fatal("wake grant accepted as run passport")
	}
	if _, err := computer.UserControlClaims(token, owner, q.SessionID); err == nil || ValidUserControlScope(hands.SpeculativeWakeScope) {
		t.Fatal("wake grant accepted as a manual operation")
	}
	now = now.Add(speculativeWakeLifetime)
	if _, err := computer.VerifySpeculativeWake(token, owner, q); err == nil {
		t.Fatal("expired wake grant accepted")
	}
}
