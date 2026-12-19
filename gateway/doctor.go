package gateway

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
	"github.com/lamp-agent/lampos/pkg/pgpool"
	"github.com/lamp-agent/lampos/pkg/plugin"
	resiliencehost "github.com/lamp-agent/lampos/pkg/resilience/host"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/mediagen"
	"github.com/redis/go-redis/v9"
)

// runDoctor is the read-only dependency entry point of the lampd distribution.
// It never starts a server, seeds a database or allocates a model or sandbox job.
func runDoctor(ctx context.Context, args []string, getenv func(string) string, out, usage io.Writer) int {
	file := getenv("LAMP_CONFIG")
	if file == "" {
		file = "deploy/configs/lamp.dev.yaml"
	}
	flags := flag.NewFlagSet("lampd doctor", flag.ContinueOnError)
	flags.SetOutput(usage)
	flags.StringVar(&file, "config", file, "path to the lamp YAML configuration")
	budget := flags.Duration("timeout", 10*time.Second, "overall preflight deadline")
	selection := flags.String("roles", "all", "all or the local gateway,harness,realtime roles")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	roles, err := ParseRoles(*selection)
	if err != nil || flags.NArg() != 0 || *budget <= 0 || *budget > time.Minute {
		fmt.Fprintln(usage, "invalid doctor arguments")
		return 2
	}
	config, err := os.Open(file)
	if err != nil {
		fmt.Fprintln(usage, "configuration unavailable")
		return 1
	}
	cfg, err := Load(config, getenv)
	_ = config.Close()
	if err != nil {
		fmt.Fprintln(usage, "configuration invalid")
		return 1
	}
	ctx, cancel := context.WithTimeout(ctx, *budget)
	defer cancel()
	report, err := checkDeployment(ctx, cfg, roles, getenv)
	if err != nil && report == nil {
		fmt.Fprintln(usage, "invalid preflight plan")
		return 1
	}
	if writeErr := json.NewEncoder(out).Encode(struct {
		Healthy bool                    `json:"healthy"`
		Checks  []lifecycle.CheckResult `json:"checks"`
	}{err == nil, report}); writeErr != nil {
		return 1
	}
	if err != nil {
		return 1
	}
	return 0
}

func checkDeployment(ctx context.Context, cfg Config, roles Roles, getenv func(string) string) ([]lifecycle.CheckResult, error) {
	checks := []lifecycle.PreflightCheck{{Name: "config", Mode: "server", Probe: func(context.Context) error {
		return cfg.ValidateStart(roles, getenv)
	}}}
	add := func(name, mode string, probe func(context.Context) error, deps ...string) {
		if len(deps) == 0 {
			deps = []string{"config"}
		}
		checks = append(checks, lifecycle.PreflightCheck{Name: name, Mode: mode, DependsOn: deps, Probe: probe})
	}
	all := roles.combined()
	add("identity", "workload-keys", func(context.Context) error {
		keys, err := cfg.hostAuthorities(roles, true, true)
		if err == nil && roles.Gateway && cfg.Resilience.ChaosEnabled {
			_, err = identity.NewChaosVerifier([]byte(getenv("LAMP_DRILL_PUBLIC_JWKS")), keys[identity.Gateway])
		}
		return err
	})
	if getenv("LAMP_DEFCON_VALKEY_URL") != "" {
		add("defcon", "shared-register", func(ctx context.Context) error {
			return resiliencehost.CheckRegister(ctx, cfg.Resilience.Defcon, getenv)
		})
	}
	if !roles.Harness && cfg.RuntimeURL != "" {
		add("runtime", "http-readiness", func(ctx context.Context) error { return checkReadiness(ctx, cfg.RuntimeURL) })
	}
	local := func(context.Context) error { return nil }
	driver := cfg.Storage.Driver
	var db *sql.DB
	defer func() {
		if db != nil {
			_ = db.Close()
		}
	}()
	ownsSessions := roles.Harness || roles.Realtime
	if driver == "memory" {
		add("database", "memory", local)
	} else if ownsSessions || roles.Gateway && cfg.Edge.Enabled {
		dsn := getenv("LAMP_POSTGRES_DSN")
		add("database", driver, func(ctx context.Context) error {
			var err error
			db, err = pgpool.Open(ctx, dsn, 4, getenv)
			if err != nil {
				return err
			}
			return db.PingContext(ctx)
		})
		add("database.schema", "migration-pin", func(ctx context.Context) error { return lifecycle.CheckSchema(ctx, db, driver) }, "database")
		if ownsSessions && pgpool.DirectDSN(dsn, getenv) != dsn {
			add("database.direct", "migration-pin", func(ctx context.Context) error {
				direct, err := sql.Open(driver, pgpool.DirectDSN(dsn, getenv))
				if err != nil {
					return err
				}
				defer direct.Close()
				return lifecycle.CheckSchema(ctx, direct, driver)
			}, "database")
		}
	}
	addr := cacheAddress(getenv)
	erasureOn := getenv("LAMP_ERASURE_ENABLED") == "true"
	if addr == "" && (driver == "memory" || all && driver == "postgres" && !cfg.requiresSharedCache(erasureOn)) {
		add("valkey", "in-process", local)
	} else if ownsSessions || roles.Gateway && cfg.needsGatewayCache(getenv) {
		add("valkey", "ping", func(ctx context.Context) error {
			opts, err := redis.ParseURL(addr)
			if err != nil {
				return err
			}
			opts.MaxRetries = -1
			opts.ContextTimeoutEnabled = true
			cache := redis.NewClient(opts)
			defer cache.Close()
			return cache.Ping(ctx).Err()
		})
	}
	if cfg.Objects.Endpoint != "" {
		probeName := "artifacts"
		if driver == "memory" {
			add("artifacts", "memory", local)
			probeName = "media"
		}
		add(probeName, "signed-bucket-head", func(ctx context.Context) error {
			c, err := cfg.Objects.client(getenv)
			if err != nil {
				return err
			}
			return c.HeadBucket(ctx)
		})
	} else {
		if driver == "memory" {
			add("artifacts", "memory", local)
		} else if all && driver == "postgres" && cfg.MediaDir != "" {
			add("artifacts", "local-directory", func(context.Context) error {
				return checkLocalVolume(filepath.Join(cfg.MediaDir, "artifacts"))
			})
		} else {
			add("artifacts", "disabled", func(context.Context) error { return lifecycle.ErrNotConfigured })
		}
		if cfg.MediaDir != "" {
			add("media", "local-directory", func(context.Context) error { return checkLocalVolume(cfg.MediaDir) })
		}
	}
	sandboxEndpoints := []string{}
	if cfg.Hands.URL != "" {
		sandboxEndpoints = append(sandboxEndpoints, cfg.Hands.URL)
	}
	var hosts []string
	for h := range cfg.Hands.Hosts {
		hosts = append(hosts, h)
	}
	slices.Sort(hosts)
	for _, h := range hosts {
		sandboxEndpoints = append(sandboxEndpoints, cfg.Hands.Hosts[h])
	}
	if len(sandboxEndpoints) == 0 {
		if all && cfg.DevHands {
			add("sandbox", "embedded-fixture", local)
		} else {
			add("sandbox", "disabled", func(context.Context) error { return lifecycle.ErrNotConfigured })
		}
	}
	for i, addr := range sandboxEndpoints {
		add(fmt.Sprintf("sandbox.%03d", i+1), "http-readiness", func(ctx context.Context) error { return checkReadiness(ctx, addr) })
	}
	if ownsSessions {
		checks = append(checks, modelChecks(cfg, roles, getenv)...)
	}
	return lifecycle.RunPreflight(ctx, checks, 4*time.Second)
}

// A missing media directory is created by the owning service on first write.
// Probe its nearest existing ancestor with an exclusively created empty file.
func checkLocalVolume(path string) error {
	current, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	for {
		info, err := os.Stat(current)
		if err == nil {
			if !info.IsDir() {
				return errors.New("media root is not a directory")
			}
			break
		}
		if !os.IsNotExist(err) {
			return err
		}
		parent := filepath.Dir(current)
		if parent == current {
			return err
		}
		current = parent
	}
	f, err := os.CreateTemp(current, ".lamp-preflight-*")
	if err != nil {
		return err
	}
	return errors.Join(f.Close(), os.Remove(f.Name()))
}

func checkReadiness(ctx context.Context, addr string) error {
	origin, err := url.Parse(addr)
	if err != nil || origin.User != nil || origin.RawQuery != "" || origin.Fragment != "" || origin.Host == "" || (origin.Scheme != "http" && origin.Scheme != "https") {
		return errors.New("invalid service endpoint")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin.JoinPath("readyz").String(), nil)
	if err != nil {
		return err
	}
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return errors.New("service is not ready")
	}
	return nil
}

func modelChecks(cfg Config, roles Roles, getenv func(string) string) []lifecycle.PreflightCheck {
	selected := make(map[string]bool)
	if roles.combined() {
		for name := range cfg.Providers.Endpoints {
			selected[name] = true
		}
	} else {
		for role, route := range cfg.Providers.Routes {
			if role == providers.Judge || role == providers.UserSim || role == providers.EvolutionArchitect ||
				role == providers.DotRealtime && !roles.Realtime || role != providers.DotRealtime && !roles.Harness {
				continue
			}
			for _, name := range route {
				selected[name] = true
				e := cfg.Providers.Endpoints[name]
				if e.Protocol == "composed-sts" || e.Protocol == "composed_sts" {
					selected[e.Chat], selected[e.TTS], selected[e.ASR] = true, true, true
				}
			}
		}
	}
	names := make([]string, 0, len(selected))
	for name := range selected {
		names = append(names, name)
	}
	slices.Sort(names)
	labels := make(map[string]string, len(names))
	for i, name := range names {
		labels[name] = fmt.Sprintf("model.%03d", i+1)
	}
	regs := plugin.NewRegistry()
	var registration error
	if cfg.RegisterPlugins != nil {
		registration = cfg.RegisterPlugins(regs)
	}
	var checks []lifecycle.PreflightCheck
	for _, name := range names {
		e := cfg.Providers.Endpoints[name]
		c := lifecycle.PreflightCheck{Name: labels[name], Mode: "model-catalog", DependsOn: []string{"config"}}
		switch {
		case e.Protocol == "composed-sts" || e.Protocol == "composed_sts":
			c.Mode = "composed"
			c.DependsOn = []string{labels[e.ASR], labels[e.Chat], labels[e.TTS]}
			c.Probe = func(context.Context) error { return e.Validate() }
		case e.Protocol == "loopback" || e.Protocol == "scripted-loopback" || e.Protocol == "media-mock":
			c.Mode = "embedded-fixture"
			c.Probe = func(context.Context) error { return e.Validate() }
		case strings.HasPrefix(e.Protocol, "plugin-"):
			c.Mode = "compiled-provider"
			c.Probe = func(context.Context) error {
				if registration != nil {
					return registration
				}
				var err error
				switch e.Protocol {
				case "plugin-chat":
					_, err = providers.ResolvePlugin[providers.ProviderPlugin](regs, e.PluginID)
				case "plugin-embeddings":
					_, err = providers.ResolvePlugin[providers.EmbeddingPlugin](regs, e.PluginID)
				case "plugin-realtime":
					_, err = providers.ResolvePlugin[providers.RealtimePlugin](regs, e.PluginID)
				case "plugin-media":
					_, err = providers.ResolvePlugin[mediagen.ProviderPlugin](regs, e.PluginID)
				default:
					return errors.New("unsupported provider plugin protocol")
				}
				return err
			}
		default:
			c.Mode = providers.EndpointProbeMode(e)
			c.Probe = func(ctx context.Context) error { return providers.ProbeEndpoint(ctx, e, getenv, nil) }
		}
		checks = append(checks, c)
	}
	return checks
}
