package pulse

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
)

// SigningKey is an operator-owned grant. A public trigger may select a named
// reference, but never supplies a key or an environment variable name.
type SigningKey struct {
	Ref      string   `yaml:"ref"`
	KeyEnv   string   `yaml:"key_env"`
	TenantID string   `yaml:"tenant_id"`
	AppID    string   `yaml:"app_id"`
	AgentIDs []string `yaml:"agent_ids"`
}

func NewSigningKeyResolver(config []SigningKey, getenv func(string) string) (func(context.Context, Caller, string, string) ([]byte, error), error) {
	type scope struct{ tenant, agent, ref string }
	grants := map[scope][]byte{}
	for _, c := range config {
		if getenv == nil || !api.ValidExternalID(c.Ref) || len(c.Ref) > 128 || (c.TenantID == "") == (c.AppID == "") || (c.KeyEnv == "") || len(c.AgentIDs) == 0 {
			return nil, errors.New("invalid scheduler stream signing grant")
		}
		tenant := c.TenantID
		if c.AppID != "" {
			if !api.ValidExternalID(c.AppID) {
				return nil, errors.New("invalid scheduler stream application grant")
			}
			tenant = "app." + c.AppID
		} else if !api.ValidExternalID(tenant) || strings.HasPrefix(tenant, "app.") {
			return nil, errors.New("invalid scheduler stream tenant grant")
		}
		val := getenv(c.KeyEnv)
		if len(val) < 32 || len(val) > 1024 {
			return nil, errors.New("scheduler stream signing key requires 32 to 1024 bytes")
		}
		for _, agent := range c.AgentIDs {
			k := scope{tenant, agent, c.Ref}
			if !api.ValidAgentID(agent) || grants[k] != nil {
				return nil, errors.New("invalid or duplicate scheduler stream signing grant")
			}
			grants[k] = []byte(val)
		}
	}
	return func(ctx context.Context, caller Caller, agent, ref string) ([]byte, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if caller.Owner.Validate() != nil {
			return nil, api.ErrForbidden
		}
		val := grants[scope{caller.Owner.TenantID, agent, ref}]
		if val == nil {
			return nil, api.ErrForbidden
		}
		return slices.Clone(val), nil
	}, nil
}
