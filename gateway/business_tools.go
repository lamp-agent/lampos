package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/tools/remote"
	"github.com/lamp-agent/lampos/pkg/identity"
)

type BusinessToolConfig struct {
	Endpoints []BusinessEndpoint `yaml:"endpoints"`
}

type BusinessEndpoint struct {
	URL             string              `yaml:"url"`
	AllowedAgents   []string            `yaml:"allowed_agent_ids"`
	AllowedApps     []string            `yaml:"allowed_app_ids"`
	MinimumEffect   api.SideEffectClass `yaml:"side_effect_class"`
	UntrustedOutput bool                `yaml:"untrusted_output"`
	Secrets         map[string]string   `yaml:"secrets"`
}

type businessTools struct {
	bridge       *remote.Bridge
	authority    *identity.Authority
	destinations map[string]BusinessEndpoint
}

func newBusinessTools(cfg BusinessToolConfig, authority *identity.Authority, getenv func(string) string) (*businessTools, error) {
	b := &businessTools{authority: authority, destinations: make(map[string]BusinessEndpoint)}
	var urls []string
	for _, e := range cfg.Endpoints {
		if _, ok := b.destinations[e.URL]; ok || len(e.AllowedAgents) == 0 || len(e.AllowedAgents) > 256 || len(e.AllowedApps) > 256 {
			return nil, errors.New("invalid remote tool endpoint grants")
		}
		for _, id := range e.AllowedAgents {
			if !api.ValidAgentID(id) {
				return nil, api.ErrInvalid
			}
		}
		for _, id := range e.AllowedApps {
			if !validAppID(id) {
				return nil, api.ErrInvalid
			}
		}
		if e.MinimumEffect == "" {
			e.MinimumEffect = api.ExternalMutation
		}
		if !e.MinimumEffect.Valid() {
			return nil, api.ErrInvalid
		}
		for ref, env := range e.Secrets {
			if !api.ValidRemoteSecretRef(ref) || !api.ValidRemoteSecretRef(env) {
				return nil, errors.New("invalid remote credential reference")
			}
		}
		b.destinations[e.URL] = e
		urls = append(urls, e.URL)
	}
	var err error
	b.bridge, err = remote.New(remote.Config{AllowedEndpoints: urls, ResolveSecret: func(endpoint, ref string) (string, bool) {
		env := b.destinations[endpoint].Secrets[ref]
		if env == "" {
			return "", false
		}
		value := getenv(env)
		return value, value != ""
	}})
	return b, err
}

func effectRank(t api.SideEffectClass) int {
	switch t {
	case api.ReadOnly:
		return 1
	case api.Idempotent:
		return 2
	case api.ExternalMutation:
		return 3
	}
	return 0
}

func (b *businessTools) declaration(agent string, spec api.RemoteToolSpec) (BusinessEndpoint, bool) {
	url, err := remote.Endpoint(spec)
	if b == nil || err != nil || !b.bridge.Allows(spec) {
		return BusinessEndpoint{}, false
	}
	e, ok := b.destinations[url]
	if !ok || !slices.Contains(e.AllowedAgents, agent) || effectRank(spec.SideEffectClass) < effectRank(e.MinimumEffect) || e.UntrustedOutput && !spec.UntrustedOutput {
		return BusinessEndpoint{}, false
	}
	if spec.Type == api.RemoteHTTP && e.Secrets[spec.SigningSecret] == "" {
		return BusinessEndpoint{}, false
	}
	for _, v := range spec.Headers {
		if ref, ok := strings.CutPrefix(v, "secret:"); ok && e.Secrets[ref] == "" {
			return BusinessEndpoint{}, false
		}
	}
	return e, true
}

func (b *businessTools) Allows(s harness.Session, spec api.RemoteToolSpec) bool {
	e, ok := b.declaration(s.AgentID, spec)
	if !ok {
		return false
	}
	if s.AppID == "" {
		return len(e.AllowedApps) == 0 && !strings.HasPrefix(s.Owner.TenantID, "app.")
	}
	return s.Owner.TenantID == "app."+s.AppID && slices.Contains(e.AllowedApps, s.AppID)
}

func (s *service) validateRemotePublication(owner api.Scope, id string, specs []api.RemoteToolSpec) error {
	app, appScoped := strings.CutPrefix(owner.TenantID, "app.")
	for _, spec := range specs {
		if err := api.ValidateRemoteToolSpec(spec); err != nil {
			return err
		}
		e, ok := s.businessTools.declaration(id, spec)
		if !ok || appScoped && !slices.Contains(e.AllowedApps, app) {
			return api.ErrForbidden
		}
		if err := remote.ValidateDescriptor(spec); err != nil {
			return err
		}
	}
	return nil
}

func (b *businessTools) Invoke(ctx context.Context, s harness.Session, spec api.RemoteToolSpec, args json.RawMessage, key string) (json.RawMessage, error) {
	if !b.Allows(s, spec) {
		return nil, api.ErrForbidden
	}
	endpoint, err := remote.Endpoint(spec)
	if err != nil {
		return nil, err
	}
	token, err := b.authority.MintRemotePassport(ctx, s.Owner, s.ID, s.AppID, s.AgentID, s.AgentVersion, spec.Name, endpoint)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", api.ErrToolNotDispatched, err)
	}
	return b.bridge.Invoke(ctx, spec, args, token, key)
}
