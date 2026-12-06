package identity

import (
	"time"

	"github.com/lamp-agent/lampos/api"
)

const AppServiceTTL = 5 * time.Minute
const appService = "lamp-app-service+jwt"

// MintAppService issues a server credential bound to the application, business
// account and attributed participant selected during authenticated key exchange.
func (a *Authority) MintAppService(id, user, actor, typ string) (string, error) {
	if a == nil || a.role != Gateway || !validID(id) || !api.ValidExternalID(user) || (api.Participant{ActorID: actor, DisplayName: actor, ActorType: typ}).Validate() != nil {
		return "", api.ErrForbidden
	}
	v, _, err := a.sign(appService, Gateway, Claims{AppID: id, Subject: user, ActorID: actor, ActorType: typ, TenantID: "app." + id}, AppServiceTTL)
	return v, err
}

func (a *Authority) VerifyAppService(raw string) (Claims, error) {
	c, issuer, err := a.verify(raw, appService, AppServiceTTL)
	if err != nil || a.role != Gateway || issuer != Gateway || !validID(c.AppID) || !api.ValidExternalID(c.Subject) || (api.Participant{ActorID: c.ActorID, DisplayName: c.ActorID, ActorType: c.ActorType}).Validate() != nil || c.TenantID != "app."+c.AppID {
		return Claims{}, api.ErrForbidden
	}
	return c, nil
}
