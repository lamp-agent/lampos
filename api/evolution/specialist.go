package evolution

import (
	"encoding/json"
	"io"
	"strings"

	"github.com/lamp-agent/lampos/api"
)

// SpecialistAdmin is evaluated on both sides of the workload-authenticated
// control channel. Application principals can never be platform operators.
func SpecialistAdmin(config string, actor api.Scope) bool {
	if actor.Validate() != nil || strings.HasPrefix(actor.TenantID, "app.") || len(config) > 64<<10 {
		return false
	}
	var allow []struct {
		Tenant string `json:"tenant_id"`
		User   string `json:"user_id"`
	}
	d := json.NewDecoder(strings.NewReader(config))
	d.DisallowUnknownFields()
	if d.Decode(&allow) != nil || d.Decode(new(any)) != io.EOF {
		return false
	}
	matched := false
	for _, a := range allow {
		if (api.Scope{TenantID: a.Tenant, UserID: a.User}).Validate() != nil || strings.HasPrefix(a.Tenant, "app.") {
			return false
		}
		matched = matched || a.Tenant == actor.TenantID && a.User == actor.UserID
	}
	return matched
}
