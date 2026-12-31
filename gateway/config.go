// Package gateway composes the server and exposes its public control plane.
package gateway

import (
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/gateway/channels"
	"github.com/lamp-agent/lampos/gateway/connectors"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/scheduler"
)

type WebToolsConfig = connectors.WebToolsConfig

type ContextPolicy struct {
	ActiveToolThreshold int `yaml:"active_tool_threshold"`
	MaxInlineToolBytes  int `yaml:"max_inline_tool_bytes"`
	KeepFullToolTurns   int `yaml:"keep_full_tool_turns"`
	LeaseTTLTurns       int `yaml:"lease_ttl_turns"`
}

type DispatchConfig struct {
	MaxWorkers        int `yaml:"max_workers"`
	TenantMaxWorkers  int `yaml:"tenant_max_workers"`
	ClusterMaxWorkers int `yaml:"cluster_max_workers"`
	QueueCapacity     int `yaml:"queue_capacity"`
}

type DurableConfig struct {
	// ToolContinuationMode declares the non-secret tool-loop policy shared
	// by Runtime and the offline Arena. Runtime checks the actual writer.
	ToolContinuationMode string        `yaml:"tool_continuation_mode"`
	MaxSwarmFanout       int           `yaml:"max_swarm_fanout"`
	MaxCrashTakeovers    *int          `yaml:"max_crash_takeovers"`
	MaxRemoteFailures    uint8         `yaml:"max_remote_failures"`
	MaxSpawnDepth        *int          `yaml:"max_spawn_depth"`
	LeaseTTL             time.Duration `yaml:"lease_ttl"`
	Heartbeat            time.Duration `yaml:"heartbeat_interval"`
	PollInterval         time.Duration `yaml:"poll_interval"`
	DrainStepTimeout     time.Duration `yaml:"drain_step_timeout"`
}
type Config struct {
	Resilience   ResilienceConfig `yaml:"resilience"`
	DrainWindow  time.Duration    `yaml:"drain_window"`
	AppPluginURL string           `yaml:"app_plugin_url"`
	// RegisterPlugins supplies trusted, statically linked runtime adapters.
	RegisterPlugins     func(*plugin.Registry) error `yaml:"-" json:"-"`
	InteropPublicOrigin string                       `yaml:"interop_public_origin"`
	Speculative         SpeculativeConfig            `yaml:"speculative"`
	Telemetry           telemetry.Config             `yaml:"telemetry"`
	EvolutionURL        string                       `yaml:"evolution_url"`
	EvolutionControl    evolution.Control            `yaml:"-"`
	Edge                EdgeConfig                   `yaml:"edge"`
	SchedulerURL        string                       `yaml:"scheduler_url"`
	Scheduler           scheduler.Settings           `yaml:"scheduler"`
	PreviewBaseURL      string                       `yaml:"preview_base_url"`
	RemoteTooling       BusinessToolConfig           `yaml:"remote_tools"`
	Eval                struct {
		ReportDir      string   `yaml:"report_dir"`
		RedactPatterns []string `yaml:"redact_patterns"`
	} `yaml:"eval"`
	DevEphemeralIdentity     bool          `yaml:"dev_ephemeral_identity"`
	Durable                  DurableConfig `yaml:"durable"`
	authorities              map[string]*identity.Authority
	bundlePublisher          skills.BundlePublisher
	PasswordlessLocalFixture bool                   `yaml:"passwordless_local_fixture"`
	PasswordlessBootstrap    []BootstrapGrant       `yaml:"passwordless_bootstrap"`
	OIDC                     OIDCConfig             `yaml:"oidc"`
	OrganizationRBAC         OrganizationRBACConfig `yaml:"organization_rbac"`
	Connectors               []ConnectorOAuthConfig `yaml:"connectors"`
	Channels                 []channels.Config      `yaml:"channels"`
	TenantApps               []TenantAppConfig      `yaml:"tenant_apps"`
	MaxBotHops               int                    `yaml:"max_bot_hops"`
	Dispatch                 DispatchConfig         `yaml:"dispatch"`
	internalOnly             bool
	ContextPolicy            ContextPolicy    `yaml:"context_policy"`
	Quota                    quota.Limits     `yaml:"quota"`
	Hands                    HandsConfig      `yaml:"hands"`
	DevHands                 bool             `yaml:"dev_mock_hands"`
	RateLimit                RateLimitConfig  `yaml:"rate_limit"`
	Objects                  ObjectConfig     `yaml:"object_storage"`
	WebTools                 WebToolsConfig   `yaml:"web_tools"`
	ApprovalTools            []string         `yaml:"requires_approval"`
	MCP                      []MCPConfig      `yaml:"mcp"`
	Storage                  StorageConfig    `yaml:"storage"`
	Profiles                 ProfileConfig    `yaml:"profiles"`
	Principals               []Principal      `yaml:"principals"`
	SkillsDir                string           `yaml:"skills_dir"`
	MediaDir                 string           `yaml:"media_dir"`
	RealtimePublicURL        string           `yaml:"realtime_public_url"`
	RealtimeURL              string           `yaml:"realtime_url"`
	LiveKit                  LiveKitConfig    `yaml:"livekit"`
	WorkbenchOrigin          string           `yaml:"workbench_origin"`
	RuntimeURL               string           `yaml:"runtime_url"`
	Listen                   string           `yaml:"listen"`
	SyncCallContext          bool             `yaml:"sync_call_context"`
	RealtimeSoftQuota        bool             `yaml:"realtime_soft_quota"`
	CacheTTL                 time.Duration    `yaml:"session_cache_ttl"`
	Providers                providers.Config `yaml:"providers"`
	// An issue feed can be enabled independently of outbound OAuth tools.
	GitHubIssueHooks []GitHubIssueHookConfig `yaml:"github_issue_hooks"`
}

func Load(r io.Reader, getenv func(string) string) (Config, error) {
	c := Config{SyncCallContext: true, CacheTTL: 24 * time.Hour, Storage: StorageConfig{Driver: "memory"}}
	if err := lifecycle.DecodeYAML(r, &c); err != nil {
		return c, fmt.Errorf("decode config: %w", err)
	}
	if c.Storage.Driver != "memory" && c.Storage.Driver != "postgres" {
		return c, fmt.Errorf("unsupported storage.driver %q: use postgres or memory", c.Storage.Driver)
	}
	if err := c.Speculative.defaults(); err != nil {
		return c, err
	}
	var err error
	c.ApprovalTools, err = registry.NormalizeToolNames(c.ApprovalTools)
	if err != nil {
		return c, fmt.Errorf("requires_approval: %w", err)
	}
	for _, profile := range []*ProfileSettings{&c.Profiles.Primary, &c.Profiles.Worker} {
		if profile.ModelRole == providers.SecurityVerifier || slices.Contains(profile.AllowedRoles, providers.SecurityVerifier) {
			return c, fmt.Errorf("%w: %s is reserved for isolated intent verification", api.ErrInvalid, providers.SecurityVerifier)
		}
		if profile.IFCPolicy != "" && !api.ValidIFCPolicy(profile.IFCPolicy) {
			return c, fmt.Errorf("%w: invalid profile ifc_policy", api.ErrInvalid)
		}
		if profile.AllowedEgressDomains != nil {
			profile.AllowedEgressDomains, err = registry.NormalizeEgressDomains(profile.AllowedEgressDomains)
			if err != nil {
				return c, err
			}
		}
	}
	if getenv == nil {
		getenv = os.Getenv
	}
	c.DrainWindow, err = lifecycle.Window(c.DrainWindow, getenv)
	if err != nil {
		return c, err
	}
	if v := getenv("LAMP_APP_PLUGIN_URL"); v != "" {
		c.AppPluginURL = v
	}
	if c.AppPluginURL != "" {
		origin, err := interopOrigin(c.AppPluginURL)
		if err != nil {
			return c, errors.New("app_plugin_url requires an HTTPS origin or loopback development origin")
		}
		c.AppPluginURL = origin
	}
	if v := getenv("LAMP_EDGE_GATEWAY_ID"); v != "" {
		c.Edge.GatewayID = v
	}
	if v := getenv("LAMP_EDGE_ADVERTISE_URL"); v != "" {
		c.Edge.AdvertiseURL = v
	}
	c.Edge.DiscoveryTTL = c.Edge.discoveryTTL()
	if err := c.Edge.validate(); err != nil {
		return c, err
	}
	if v := getenv("LAMP_LISTEN"); v != "" {
		c.Listen = v
	}
	if v := getenv("LAMP_EVAL_REPORT_DIR"); v != "" {
		c.Eval.ReportDir = v
	}
	if v := getenv("LAMP_HANDS_URL"); v != "" {
		c.Hands.URL = v
		c.Hands.Hosts = nil
	}
	if v := getenv("LAMP_REALTIME_PUBLIC_URL"); v != "" {
		c.RealtimePublicURL = v
	}
	if v := getenv("LAMP_REALTIME_URL"); v != "" {
		c.RealtimeURL = v
	}
	if c.RealtimeURL != "" {
		if _, err := callProxyTarget(c.RealtimeURL); err != nil {
			return c, err
		}
	}
	if c.RealtimePublicURL != "" {
		if _, err := callAddress(c.RealtimePublicURL, "check"); err != nil {
			return c, err
		}
	}
	if err := c.LiveKit.Validate(); err != nil {
		return c, err
	}
	if v := getenv("LAMP_INTEROP_PUBLIC_ORIGIN"); v != "" {
		c.InteropPublicOrigin = v
	}
	if c.InteropPublicOrigin != "" {
		origin, e := interopOrigin(c.InteropPublicOrigin)
		if e != nil {
			return c, e
		}
		c.InteropPublicOrigin = origin
	}
	if v := getenv("LAMP_WORKBENCH_ORIGIN"); v != "" {
		c.WorkbenchOrigin = v
	}
	if v := getenv("LAMP_PREVIEW_BASE_URL"); v != "" {
		c.PreviewBaseURL = v
	}
	if c.WorkbenchOrigin != "" {
		origin, err := browserOrigin(c.WorkbenchOrigin)
		if err != nil {
			return c, err
		}
		c.WorkbenchOrigin = origin
	}
	if v := getenv("LAMP_SCHEDULER_URL"); v != "" {
		c.SchedulerURL = v
	}
	if v := getenv("LAMP_EVOLUTION_URL"); v != "" {
		c.EvolutionURL = v
	}
	if v := getenv("LAMP_RUNTIME_URL"); v != "" {
		c.RuntimeURL = v
	}
	if v := getenv("LAMP_SYNC_CALL_CONTEXT"); v != "" {
		b, e := strconv.ParseBool(v)
		if e != nil {
			return c, fmt.Errorf("LAMP_SYNC_CALL_CONTEXT: %w", e)
		}
		c.SyncCallContext = b
	}
	if v := getenv("LAMP_REALTIME_SOFT_QUOTA"); v != "" {
		b, e := strconv.ParseBool(v)
		if e != nil {
			return c, fmt.Errorf("LAMP_REALTIME_SOFT_QUOTA: %w", e)
		}
		c.RealtimeSoftQuota = b
	}
	if v := getenv("LAMP_SESSION_CACHE_TTL"); v != "" {
		t, e := time.ParseDuration(v)
		if e != nil {
			return c, fmt.Errorf("LAMP_SESSION_CACHE_TTL: %w", e)
		}
		c.CacheTTL = t
	}
	if err := lifecycle.TCPListen(c.Listen, false); err != nil {
		return c, err
	}
	switch c.Durable.ToolContinuationMode {
	case "", continuationDisabled, continuationCheckpoint:
	default:
		return c, errors.New("durable.tool_continuation_mode must be checkpoint or disabled")
	}
	if c.Durable.MaxSpawnDepth != nil && (*c.Durable.MaxSpawnDepth < 0 || *c.Durable.MaxSpawnDepth > 32) {
		return c, errors.New("max_spawn_depth must be 0 to 32")
	}
	if limit := c.Durable.MaxCrashTakeovers; limit != nil {
		if err := store.ValidateCrashTakeoverLimit(*limit); err != nil {
			return c, err
		}
	}
	if c.Durable.Heartbeat < 0 || c.Durable.LeaseTTL < 0 || c.Durable.PollInterval < 0 || c.Durable.DrainStepTimeout < 0 {
		return c, errors.New("durable intervals must be positive")
	}
	if c.Durable.LeaseTTL == 0 {
		c.Durable.LeaseTTL = 15 * time.Second
	}
	if c.Durable.Heartbeat == 0 {
		c.Durable.Heartbeat = 5 * time.Second
	}
	if c.Durable.DrainStepTimeout == 0 {
		c.Durable.DrainStepTimeout = 20 * time.Second
	}
	if c.Durable.Heartbeat >= c.Durable.LeaseTTL {
		return c, errors.New("durable heartbeat_interval must be shorter than lease_ttl")
	}
	if c.Durable.MaxSwarmFanout < 0 || c.Durable.MaxSwarmFanout > 32 {
		return c, errors.New("max_swarm_fanout must be between 1 and 32 or zero for default")
	}
	if c.CacheTTL <= 0 {
		return c, errors.New("session cache TTL must be positive")
	}
	if err := c.Quota.Validate(); err != nil {
		return c, fmt.Errorf("quota: %w", err)
	}
	if len(c.Providers.Endpoints) > 0 || len(c.Providers.Routes) > 0 {
		if _, err := providers.NewRegistry(c.Providers); err != nil {
			return c, fmt.Errorf("provider configuration: %w", err)
		}
	}
	return c, nil
}
