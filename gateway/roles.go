package gateway

import (
	"fmt"
	"strings"
)

// Roles selects listeners and handlers in one lampd process.
type Roles struct {
	Gateway, Harness, Realtime bool
}

func (r Roles) combined() bool { return r.Gateway && r.Harness && r.Realtime }

func ParseRoles(value string) (Roles, error) {
	if value == "all" {
		return Roles{true, true, true}, nil
	}
	var roles Roles
	for _, role := range strings.Split(value, ",") {
		switch strings.TrimSpace(role) {
		case "gateway":
			roles.Gateway = true
		case "harness":
			roles.Harness = true
		case "realtime":
			roles.Realtime = true
		default:
			return Roles{}, fmt.Errorf("unknown lampd role %q", role)
		}
	}
	return roles, nil
}

func (r Roles) Names() []string {
	var roles []string
	if r.Gateway {
		roles = append(roles, "gateway")
	}
	if r.Harness {
		roles = append(roles, "harness")
	}
	if r.Realtime {
		roles = append(roles, "realtime")
	}
	return roles
}
