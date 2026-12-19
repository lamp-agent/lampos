package gateway

import (
	"errors"
	"os"

	"github.com/lamp-agent/lampos/gateway/channels"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/pkg/pgpool"
	"github.com/lamp-agent/lampos/providers"
	"github.com/redis/go-redis/v9"
)

// ValidateStart checks role-specific requirements before opening telemetry,
// listeners, pools or worker jobs. A remote gateway can serve without access
// to the runtime's private provider credentials or its transaction pool.
func (c Config) ValidateStart(roles Roles, getenv func(string) string) error {
	if getenv == nil {
		getenv = os.Getenv
	}
	if !roles.Harness && c.RuntimeURL == "" {
		return errors.New("dedicated gateway and realtime require runtime_url")
	}
	if (roles.Harness || roles.Realtime) && !roles.Gateway && c.Storage.Driver == "memory" {
		return errors.New("dedicated runtime and realtime require shared session storage")
	}
	if err := c.validateErasure(roles, getenv); err != nil {
		return err
	}
	if err := c.validateDefcon(roles, getenv); err != nil {
		return err
	}
	if roles.Gateway && c.Resilience.ChaosEnabled {
		if _, err := newDrillRouter(c.Resilience, getenv); err != nil {
			return err
		}
	}
	if _, err := c.configuredAccess(roles, getenv); err != nil {
		return err
	}
	if err := c.validateOrganizationRBAC(); err != nil {
		return err
	}
	if err := c.validateConnectors(roles, getenv); err != nil {
		return err
	}
	if roles.Harness {
		if _, err := c.runtimeCheckpoints(&engine.Config{}, getenv); err != nil {
			return err
		}
	}
	if roles.Gateway {
		if err := channels.Validate(c.Channels); err != nil {
			return err
		}
	}
	if roles.Gateway && len(c.OIDC.Providers) > 0 {
		if c.Storage.Driver != "postgres" {
			return errors.New("oidc requires PostgreSQL storage")
		}
		if !c.OrganizationRBAC.Enabled {
			return errors.New("oidc requires organization_rbac.enabled")
		}
		if _, err := newOIDCService(c.OIDC, getenv); err != nil {
			return err
		}
	}
	if c.Edge.Enabled && c.Storage.Driver == "memory" && roles.Gateway != roles.Harness {
		return errors.New("edge with memory storage requires embedded runtime and gateway")
	}
	if c.Objects != (ObjectConfig{}) {
		if _, err := c.Objects.client(getenv); err != nil {
			return errors.New("invalid object_storage configuration or credentials")
		}
	}
	if roles.Realtime && c.LiveKit.URL != "" {
		if _, err := c.LiveKit.Signer(getenv); err != nil {
			return err
		}
	}
	combined := roles.combined()
	persistent := (roles.Harness || roles.Realtime) && c.Storage.Driver != "memory"
	erasureOn := getenv("LAMP_ERASURE_ENABLED") == "true"
	if persistent {
		if err := pgpool.Validate(getenv("LAMP_POSTGRES_DSN"), 32, getenv); err != nil {
			return err
		}
		if _, err := pgpool.LockSettings(getenv); err != nil {
			return err
		}
		switch {
		case erasureOn && c.Objects.Endpoint == "":
			return errors.New("erasure requires object_storage and Valkey")
		case !combined && c.Objects.Endpoint == "":
			return errors.New("postgres storage requires object_storage for durable artifacts")
		case c.Objects.Endpoint == "" && c.MediaDir == "":
			return errors.New("postgres storage requires object_storage or media_dir for durable artifacts")
		}
	}
	cacheURL := cacheAddress(getenv)
	needsValkey := !combined && (persistent || roles.Gateway && c.needsGatewayCache(getenv)) ||
		combined && persistent && (cacheURL != "" || c.requiresSharedCache(erasureOn))
	if needsValkey {
		if _, err := redis.ParseURL(cacheURL); err != nil {
			return errors.New("set a valid LAMP_VALKEY_URL")
		}
	}
	for role, names := range c.Providers.Routes {
		if role == providers.Judge || role == providers.UserSim || role == providers.EvolutionArchitect {
			continue
		}
		if role == providers.DotRealtime && roles.Realtime || role != providers.DotRealtime && roles.Harness {
			if err := c.Providers.ValidateCredentials(names, getenv); err != nil {
				return err
			}
		}
	}
	return nil
}

func cacheAddress(getenv func(string) string) string {
	if addr := getenv("LAMP_VALKEY_URL"); addr != "" {
		return addr
	}
	return getenv("LAMP_REDIS_URL")
}

// These features require shared coordination even on a single persistent server.
func (c Config) requiresSharedCache(erasureOn bool) bool {
	return erasureOn || c.LiveKit.URL != "" || c.Resilience.ChaosEnabled || len(c.Channels) > 0 || c.Edge.AdvertiseURL != ""
}

// A split gateway shares transport sessions and discovery with its replicas
// even when rate limiting and realtime calls are disabled.
func (c Config) needsGatewayCache(getenv func(string) string) bool {
	return c.Storage.Driver == "postgres" || c.RealtimeURL != "" || c.RealtimePublicURL != "" ||
		c.LiveKit.URL != "" || cacheAddress(getenv) != ""
}

func (cfg Config) validateErasure(roles Roles, getenv func(string) string) error {
	switch getenv("LAMP_ERASURE_ENABLED") {
	case "", "false":
	case "true":
		if (roles.Harness || roles.Gateway) && cfg.Storage.Driver != "postgres" {
			return errors.New("erasure requires PostgreSQL storage")
		}
	default:
		return errors.New("LAMP_ERASURE_ENABLED must be true or false")
	}
	return nil
}
