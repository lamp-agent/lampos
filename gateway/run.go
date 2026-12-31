package gateway

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"regexp"
	"sync/atomic"
	"time"

	"github.com/lamp-agent/lampos/api"
	wireevo "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
	"github.com/lamp-agent/lampos/pkg/plugin"
	resiliencehost "github.com/lamp-agent/lampos/pkg/resilience/host"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

// DevHandsStarter starts the development mock on loopback using a scoped,
// one-launch service credential. Production entrypoints leave it unset.
type ServiceAuthority = identity.Authority
type LeaseChecker = identity.LeaseCheck
type BundleSource interface {
	OpenBundle(context.Context, string) (io.ReadCloser, error)
}
type DevHandsStarter func(ctx context.Context, authority *ServiceAuthority, check LeaseChecker, bundles BundleSource) (url string, stop func(), err error)

// Main runs the agent roles without embedding a computer host.
func Main(args []string) int {
	return mainWithRoles(args, "", nil, nil)
}

// DevAppMount composes an optional consumer of the public gateway at the
// development entrypoint. The factory receives the gateway's real HTTP origin.
type DevAppMount func(context.Context, string, string) (http.Handler, func() error, error)

type DevEvolutionStarter func(context.Context, string, *slog.Logger) (wireevo.Control, func() error, error)

func DevMain(args []string, start DevHandsStarter, app DevAppMount, evolution ...DevEvolutionStarter) int {
	if len(args) > 0 && args[0] == "doctor" {
		ctx, cancel := lifecycle.ProcessContext()
		defer cancel()
		return runDoctor(ctx, args[1:], os.Getenv, os.Stdout, os.Stderr)
	}
	return mainWithRoles(args, "", start, app, evolution...)
}

// hostAuthorities loads only keys owned by this process. Ephemeral keys are
// confined to an explicitly selected combined loopback memory fixture.
func (cfg Config) hostAuthorities(roles Roles, combinedLauncher, embeddedHands bool) (map[string]*identity.Authority, error) {
	all := roles.combined()
	startHands := embeddedHands && all && cfg.DevHands && !cfg.Hands.enabled()
	if startHands && cfg.Storage.Driver != "memory" {
		return nil, errors.New("dev_mock_hands requires cmd/lampd with memory storage")
	}
	host, _, _ := net.SplitHostPort(cfg.Listen)
	ip := net.ParseIP(host)
	local := host == "localhost" || ip != nil && ip.IsLoopback()
	if combinedLauncher && all && local && cfg.Storage.Driver == "memory" && (cfg.PasswordlessLocalFixture || cfg.DevEphemeralIdentity) {
		return identity.NewDevelopmentAuthorities()
	}
	authorities := make(map[string]*identity.Authority)
	for _, role := range []struct {
		name    string
		enabled bool
	}{{identity.Gateway, roles.Gateway}, {identity.Runtime, roles.Harness}, {identity.Realtime, roles.Realtime}, {identity.Computerd, startHands}} {
		if role.enabled {
			key, err := identity.LoadAuthority(role.name)
			if err != nil {
				return nil, err
			}
			authorities[role.name] = key
		}
	}
	return authorities, nil
}

func GatewayMain(args []string) int {
	return mainWithRoles(args, "gateway", nil, nil)
}

func RealtimeMain(args []string) int {
	return mainWithRoles(args, "realtime", nil, nil)
}

// RuntimeMain serves the authenticated internal control and streaming APIs.
func RuntimeMain(args []string) int {
	return mainWithRoles(args, "harness", nil, nil)
}

func mainWithRoles(args []string, fixedRoles string, start DevHandsStarter, app DevAppMount, evolution ...DevEvolutionStarter) int {
	if len(args) == 1 && args[0] == "--version" {
		fmt.Println("LampOS v" + lifecycle.ReleaseVersion)
		return 0
	}
	ctx, stop := lifecycle.ProcessContext()
	defer stop()
	telemetry.InstallLogging()
	identity.SetKeyRotationObserver(telemetry.AuditKeyRotation)
	logger := slog.Default()
	if err := run(ctx, args, logger, os.Stderr, fixedRoles, start, app, evolution...); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		logger.Error("lampd stopped", "error", err, "reason", safeStartupMessage(err))
		return 1
	}
	return 0
}

var startupURLPattern = regexp.MustCompile(`[A-Za-z][A-Za-z0-9+.-]*://[^\s"'<>]+`)

func safeStartupMessage(err error) string {
	if err == nil {
		return ""
	}
	msg := startupURLPattern.ReplaceAllString(err.Error(), "[redacted-url]")
	if len(msg) > 300 {
		msg = msg[:300]
	}
	return msg
}

// Run validates configuration, constructs the requested roles and serves until ctx ends.
func Run(ctx context.Context, args []string, logger *slog.Logger, usage io.Writer) error {
	return run(ctx, args, logger, usage, "", nil, nil)
}

func run(ctx context.Context, args []string, logger *slog.Logger, usage io.Writer, selection string, start DevHandsStarter, app DevAppMount, evolution ...DevEvolutionStarter) error {
	return runDistribution(ctx, args, logger, usage, selection, start, app, nil, evolution...)
}

// RunWithPlugins is the entry point for a statically linked distribution.
// Registration is local to this host. No global imports or shared objects are required.
func RunWithPlugins(ctx context.Context, args []string, logger *slog.Logger, usage io.Writer, register func(*plugin.Registry) error) error {
	return runDistribution(ctx, args, logger, usage, "", nil, nil, register)
}

func runDistribution(ctx context.Context, args []string, logger *slog.Logger, usage io.Writer, selection string, start DevHandsStarter, app DevAppMount, register func(*plugin.Registry) error, evolution ...DevEvolutionStarter) error {
	if err := lifecycle.ConfigureMemory(); err != nil {
		return err
	}
	defaultConfig := os.Getenv("LAMP_CONFIG")
	if defaultConfig == "" {
		defaultConfig = "deploy/configs/lamp.dev.yaml"
	}
	standalone := selection != ""
	flags := flag.NewFlagSet("lampd", flag.ContinueOnError)
	flags.SetOutput(usage)
	path := flags.String("config", defaultConfig, "path to the lamp YAML configuration")
	if selection == "" {
		flags.StringVar(&selection, "roles", "all", "all or a comma-separated list of gateway,harness,realtime")
	}
	var embedEvolution bool
	if len(evolution) > 0 && evolution[0] != nil {
		flags.BoolVar(&embedEvolution, "evolution", false, "run the offline evolution worker against the shared PostgreSQL primary")
	}
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected positional argument %q", flags.Arg(0))
	}
	roles, err := ParseRoles(selection)
	if err != nil {
		return err
	}
	file, err := os.Open(*path)
	if err != nil {
		return fmt.Errorf("open configuration: %w", err)
	}
	cfg, err := Load(file, os.Getenv)
	_ = file.Close()
	if err != nil {
		return err
	}
	cfg.RegisterPlugins = register
	cfg.internalOnly = roles.Harness && !roles.Gateway
	if err := cfg.ValidateStart(roles, os.Getenv); err != nil {
		return err
	}
	all := roles.combined()
	serviceName := "lampd"
	if standalone || !all {
		switch roles {
		case Roles{Gateway: true}:
			serviceName = "lamp-gateway"
		case Roles{Harness: true}:
			serviceName = "lamp-runtime"
		case Roles{Realtime: true}:
			serviceName = "lamp-realtime"
		}
	}
	cfg.authorities, err = cfg.hostAuthorities(roles, !standalone && all, start != nil && all)
	if err != nil {
		return fmt.Errorf("initialize workload identities: %w", err)
	}
	if embedEvolution && (!roles.Gateway || !roles.Harness || cfg.Storage.Driver != "postgres") {
		return errors.New("--evolution requires a combined gateway/runtime using PostgreSQL")
	}
	if embedEvolution && cfg.EvolutionURL != "" {
		return errors.New("choose either embedded evolution or evolution_url")
	}
	stopTelemetry, err := resiliencehost.Start(ctx, serviceName, cfg.Telemetry, cfg.Resilience.Defcon)
	if err != nil {
		return err
	}
	defer stopTelemetry()
	var localRuntime atomic.Pointer[service]
	if cfg.DevHands && start != nil && !cfg.Hands.enabled() && all {
		bundles := skillbundle.NewMemory()
		cfg.bundlePublisher = bundles
		endpoint, stopHands, err := start(ctx, cfg.authorities[identity.Computerd], func(ctx context.Context, owner api.Scope, actor identity.Actor) error {
			runtime := localRuntime.Load()
			if runtime == nil {
				return api.ErrForbidden
			}
			return runtime.checkLease(ctx, owner, actor)
		}, bundles)
		if err != nil {
			return fmt.Errorf("start development Hands: %w", err)
		}
		defer stopHands()
		cfg.Hands = HandsConfig{URL: endpoint}
	}
	if embedEvolution {
		control, stop, err := evolution[0](ctx, *path, logger)
		if err != nil {
			return err
		}
		cfg.EvolutionControl = control
		defer stop()
	}
	s, err := newService(ctx, cfg, roles, logger, nil)
	if err != nil {
		return fmt.Errorf("initialize lampd: %w", err)
	}
	localRuntime.Store(s)
	// A remote tool or provider can ignore cancellation. Once the scheduler has
	// fenced that epoch, an uncooperative callback must not delay process exit.
	forcedDrain := false
	defer func() {
		if forcedDrain {
			go s.close()
			return
		}
		s.close()
	}()
	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "tcp", cfg.Listen)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	defer listener.Close()
	var ready atomic.Bool
	ready.Store(true)
	logger.Info("lampd listening", "address", listener.Addr().String(), "roles", roles.Names())
	shutdown := lifecycle.Options{Window: cfg.DrainWindow, StopAdmission: func() { ready.Store(false) }}
	if s.kernel != nil && s.kernel.Scheduler() != nil {
		shutdown.StopAdmission = func() {
			ready.Store(false)
			s.kernel.Scheduler().BeginDrain()
		}
		shutdown.Drain = func(ctx context.Context) error {
			err := s.kernel.Drain(ctx)
			forcedDrain = errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)
			if forcedDrain {
				logger.Warn("durable drain reached step deadline; handing off unfinished epochs")
				if errors.Is(err, context.DeadlineExceeded) {
					return nil
				}
			}
			return err
		}
	}
	var bff http.Handler
	if all && roles.Gateway && app != nil {
		host, port, err := net.SplitHostPort(listener.Addr().String())
		if err != nil {
			return err
		}
		if ip := net.ParseIP(host); ip != nil && ip.IsUnspecified() {
			host = "127.0.0.1"
		}
		var closeApp func() error
		bff, closeApp, err = app(ctx, "http://"+net.JoinHostPort(host, port), cfg.MediaDir)
		if err != nil {
			return fmt.Errorf("mount development app: %w", err)
		}
		defer closeApp()
		if source, ok := bff.(interface {
			PluginDescriptors(context.Context) []plugin.Descriptor
		}); ok {
			s.appInventory = source.PluginDescriptors
		}
	}
	return serve(ctx, listener, s.handlerWithApp(ready.Load, bff), shutdown)
}

func serve(ctx context.Context, listener net.Listener, handler http.Handler, shutdown lifecycle.Options) error {
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 60 * time.Second}
	return lifecycle.Serve(ctx, server, listener, shutdown)
}
