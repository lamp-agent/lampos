package identity

import (
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

func TestAccessDeadlineUsesFractionalRemainderAtVerification(t *testing.T) {
	start := time.Unix(1700000000, 0)
	wall := start
	keys, err := NewDevelopmentAuthoritiesWithClock(func() time.Time { return wall })
	if err != nil {
		t.Fatal(err)
	}
	authority := keys[Gateway]
	owner := api.Scope{TenantID: "tenant", UserID: "user"}
	personal, err := authority.MintAccess(owner)
	if err != nil {
		t.Fatal(err)
	}
	app, err := authority.MintAppService("shop", "account", "alex", "HUMAN")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, token string
		ttl         time.Duration
		verify      func(string) (Claims, error)
	}{
		{"personal", personal, AccessTTL, authority.VerifyAccessClaims}, {"app", app, AppServiceTTL, authority.VerifyAppService},
	} {
		t.Run(tc.name, func(t *testing.T) {
			remaining := 175 * time.Millisecond
			wall = start.Add(tc.ttl - remaining)
			before := time.Now()
			c, err := tc.verify(tc.token)
			if err != nil {
				t.Fatal(err)
			}
			after := time.Now()
			if d := c.VerifiedDeadline(); d.Before(before.Add(remaining)) || d.After(after.Add(remaining)) {
				t.Fatalf("deadline outside the signed remainder: %v", d)
			}
			wall = start.Add(tc.ttl)
			if _, err = tc.verify(tc.token); err == nil {
				t.Fatal("expired wall-clock credential accepted")
			}
			wall = start.Add(-time.Second)
			after = time.Now()
			c, err = tc.verify(tc.token)
			if err != nil || c.VerifiedDeadline().Before(after.Add(tc.ttl)) || c.VerifiedDeadline().After(time.Now().Add(tc.ttl)) {
				t.Fatal("issuer clock skew enlarged the signed lifetime", err)
			}
		})
	}
}
