// Package traffic identifies the data compartment of an authenticated owner.
package traffic

import (
	"context"
	"fmt"
	"strings"

	"github.com/lamp-agent/lampos/api"
)

type Class string

const (
	Live        Class = "LIVE"
	DrillShadow Class = "DRILL_SHADOW"
)

// ErrChaosOnRealUserForbidden covers mixed namespaces, forged class labels
// and attempts to bind an existing request to another owner.
var ErrChaosOnRealUserForbidden = fmt.Errorf("%w: drill compartment mismatch", api.ErrForbidden)

type Compartment struct {
	Class    Class  `json:"traffic_class"`
	DrillID  string `json:"drill_id,omitempty"`
	TenantID string `json:"tenant_id"`
	UserID   string `json:"user_id"`
	AppID    string `json:"app_id,omitempty"`
}

// Reserved includes alternate and malformed spellings that may not enter
// the live namespace. Valid shadow identities use the canonical syntax.
func Reserved(id string) bool {
	id = strings.ToLower(strings.TrimSpace(id))
	id = strings.TrimPrefix(id, "app.")
	return strings.HasPrefix(id, "drill_") || strings.HasPrefix(id, "__drill_") || strings.HasPrefix(id, "__chaos_")
}

func ValidSyntheticID(id string) bool {
	if !strings.HasPrefix(id, "drill_") || len(id) <= len("drill_") || len(id) > 64 {
		return false
	}
	for i, b := range []byte(id[len("drill_"):]) {
		if b >= 'a' && b <= 'z' || b >= '0' && b <= '9' || i > 0 && (b == '_' || b == '-') {
			continue
		}
		return false
	}
	return true
}

// ForOwner derives the same value after a process restart using canonical
// ownership fields. A business tenant is app.<app_id>; personal tenants use
// their own identifier. One synthetic tenant is allocated per drill.
func ForOwner(tenant, user string) (Compartment, error) {
	if (api.Scope{TenantID: tenant, UserID: user}).Validate() != nil {
		return Compartment{}, ErrChaosOnRealUserForbidden
	}
	c := Compartment{Class: Live, TenantID: tenant, UserID: user}
	id := tenant
	if app, ok := strings.CutPrefix(tenant, "app."); ok {
		if app == "" {
			return Compartment{}, ErrChaosOnRealUserForbidden
		}
		id, c.AppID = app, app
	}
	if !Reserved(id) && !Reserved(user) {
		return c, nil
	}
	if !ValidSyntheticID(id) || !ValidSyntheticID(user) {
		return Compartment{}, ErrChaosOnRealUserForbidden
	}
	c.Class, c.DrillID = DrillShadow, id
	return c, nil
}

func (c Compartment) Validate() error {
	want, err := ForOwner(c.TenantID, c.UserID)
	if err != nil || want != c {
		return ErrChaosOnRealUserForbidden
	}
	return nil
}

// ForRequest resolves an authenticated or persisted owner and cross-checks
// any compartment already bound by this request's caller.
func ForRequest(ctx context.Context, tenant, user string) (Compartment, error) {
	if ctx == nil {
		return Compartment{}, ErrChaosOnRealUserForbidden
	}
	c, err := ForOwner(tenant, user)
	if err != nil {
		return Compartment{}, err
	}
	if current, ok := FromContext(ctx); ok && current != c {
		return Compartment{}, ErrChaosOnRealUserForbidden
	}
	return c, nil
}

type contextKey struct{}

// WithContext binds a value copy to this call. Descendants can retain it but
// cannot replace its source, owner, class or drill identifier.
func WithContext(ctx context.Context, c Compartment) (context.Context, error) {
	if ctx == nil || c.Validate() != nil {
		return nil, ErrChaosOnRealUserForbidden
	}
	if old, ok := FromContext(ctx); ok {
		if old != c {
			return nil, ErrChaosOnRealUserForbidden
		}
		return ctx, nil
	}
	return context.WithValue(ctx, contextKey{}, c), nil
}

func FromContext(ctx context.Context) (Compartment, bool) {
	if ctx == nil {
		return Compartment{}, false
	}
	c, ok := ctx.Value(contextKey{}).(Compartment)
	return c, ok
}
