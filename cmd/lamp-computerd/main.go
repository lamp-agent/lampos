// Command lamp-computerd runs the isolated computer-plane service.
package main

import (
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/computer/cluster"
	"github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	resiliencehost "github.com/lamp-agent/lampos/pkg/resilience/host"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

func main() {
	telemetry.InstallLogging()
	if err := run(os.Args[1:]); err != nil {
		slog.Error("computer service stopped", "error", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	flags := flag.NewFlagSet("lamp-computerd", flag.ContinueOnError)
	var cfg hands.Config
	var docker hands.DockerConfig
	var addr, driver, hosts, runtimeURL string
	var clusterConfig string
	var bundleEndpoint, bundleBucket, bundleRegion string
	var bundleCacheBytes int64
	var devBearer bool
	flags.StringVar(&clusterConfig, "cluster-config", "", "JSON configuration for the cluster control or node role")
	flags.StringVar(&addr, "listen", "127.0.0.1:8092", "private listen address")
	flags.StringVar(&cfg.HostID, "host-id", "local", "stable ID for this computer host")
	flags.StringVar(&hosts, "hosts", "", "comma-separated computer host IDs with identical membership on every host")
	flags.StringVar(&driver, "driver", "docker", "docker or explicit development mock")
	flags.StringVar(&bundleEndpoint, "bundle-endpoint", os.Getenv("LAMP_S3_ENDPOINT"), "S3 endpoint for the runtime's published skill bundles")
	flags.StringVar(&bundleBucket, "bundle-bucket", os.Getenv("LAMP_S3_BUCKET"), "S3 bucket for published skill bundles")
	flags.StringVar(&bundleRegion, "bundle-region", os.Getenv("LAMP_S3_REGION"), "S3 region for published skill bundles")
	flags.Int64Var(&bundleCacheBytes, "bundle-cache-bytes", 0, "standalone Docker host skill cache capacity in bytes (default 256 MiB)")
	flags.StringVar(&cfg.JobDir, "job-dir", os.Getenv("LAMP_HANDS_JOB_DIR"), "private directory for durable job receipts")
	flags.StringVar(&runtimeURL, "runtime-url", os.Getenv("LAMP_RUNTIME_URL"), "private runtime origin for checking agent leases")
	flags.BoolVar(&devBearer, "dev-bearer", false, "use a fixture bearer on a loopback-only listener")
	flags.BoolVar(&cfg.EnableEval, "enable-eval", false, "enable isolated, run-scoped evaluation workspaces on this host")
	flags.IntVar(&cfg.Workers, "workers", 2, "single-use prewarmed containers")
	flags.IntVar(&cfg.MaxDesktops, "max-desktops", 128, "maximum simultaneously active desktop entries")
	flags.DurationVar(&cfg.IdleTimeout, "idle-timeout", 15*time.Minute, "pause inactive personal computers")
	flags.DurationVar(&cfg.MaxRuntime, "max-runtime", time.Minute, "maximum script and command duration")
	flags.DurationVar(&cfg.ReapInterval, "reap-interval", 30*time.Second, "idle scan interval")
	flags.StringVar(&docker.WorkerImage, "worker-image", "lamp-worker:dev", "trusted lightweight image")
	flags.StringVar(&docker.SWEManifest, "swe-manifest", "", "approved SWE-bench instance images for the isolated evaluation host")
	flags.StringVar(&docker.DesktopImage, "desktop-image", "lamp-desktop:dev", "trusted desktop image")
	flags.Func("sandbox-envelope", "standalone ephemeral Docker resource envelope as a JSON object", docker.SetEnvelope)
	flags.BoolVar(&docker.DevPersonalVolume, "dev-personal-volume", false, "enable the loopback personal-volume test fixture with --dev-bearer")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if docker.DevPersonalVolume && (driver != "docker" || !devBearer) {
		return errors.New("--dev-personal-volume requires the Docker driver and --dev-bearer")
	}
	if docker.SWEManifest != "" && (!cfg.EnableEval || driver != "docker") {
		return errors.New("--swe-manifest requires --enable-eval and the Docker driver")
	}
	if docker.Envelope != nil && driver != "docker" {
		return errors.New("standalone resource envelope requires the Docker driver")
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}
	ctx, cancel := lifecycle.ProcessContext()
	defer cancel()
	window, err := lifecycle.Window(0, os.Getenv)
	if err != nil {
		return err
	}
	var clusterFlag bool
	flags.Visit(func(f *flag.Flag) {
		if f.Name == "cluster-config" {
			clusterFlag = true
		}
	})
	if clusterFlag {
		if flags.NFlag() != 1 || clusterConfig == "" {
			return errors.New("use --cluster-config FILE on its own; configure the selected cluster role in that file")
		}
		serve, err := cluster.PrepareFile(clusterConfig, nil)
		if err != nil {
			return err
		}
		stopTelemetry, err := resiliencehost.Start(ctx, "lamp-computerd", telemetry.Config{}, defcon.Config{})
		if err != nil {
			return err
		}
		defer stopTelemetry()
		return serve(ctx)
	}
	if err := lifecycle.TCPListen(addr, true); err != nil {
		return err
	}
	if devBearer {
		host, _, err := net.SplitHostPort(addr)
		if err != nil || net.ParseIP(host) == nil || !net.ParseIP(host).IsLoopback() {
			return errors.New("dev-bearer requires an IP loopback listener")
		}
	}
	if hosts != "" {
		cfg.Hosts = strings.Split(hosts, ",")
	}
	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("invalid computer host configuration: %w", err)
	}
	var backend hands.Driver
	switch driver {
	case "mock":
		backend = hands.NewMock()
	case "docker":
		d, err := hands.NewDocker(docker)
		if err != nil {
			return err
		}
		backend = d
	default:
		return fmt.Errorf("unknown computer driver %q", driver)
	}
	if bundleEndpoint != "" || bundleBucket != "" {
		source, err := hands.NewS3BundleSource(bundleEndpoint, bundleBucket, bundleRegion, os.Getenv("LAMP_S3_ACCESS_KEY"), os.Getenv("LAMP_S3_SECRET_KEY"), os.Getenv("LAMP_S3_SESSION_TOKEN"))
		if err != nil {
			return fmt.Errorf("configure skill bundle store: %w", err)
		}
		cfg.BundleSource = source
	} else if dir := os.Getenv("LAMP_SKILL_BUNDLE_DIR"); dir != "" {
		source, err := hands.NewDirectoryBundleSource(dir)
		if err != nil {
			return fmt.Errorf("configure development skill bundle directory: %w", err)
		}
		cfg.BundleSource = source
	}
	var makeHandler func(*hands.Service) (http.Handler, error)
	if devBearer {
		for _, key := range []string{"LAMP_COMPUTERD_SIGNING_KEY_FILE", "LAMP_COMPUTERD_ED25519_SEED", "LAMP_IDENTITY_JWKS", "LAMP_IDENTITY_JWKS_FILE"} {
			if os.Getenv(key) != "" {
				return errors.New("dev-bearer conflicts with configured workload identity")
			}
		}
		token := os.Getenv("LAMP_HANDS_TOKEN")
		if strings.TrimSpace(token) == "" {
			return errors.New("set LAMP_HANDS_TOKEN for dev-bearer")
		}
		makeHandler = func(s *hands.Service) (http.Handler, error) { return s.Handler(token) }
	} else {
		authority, err := hands.LoadComputerAuthority()
		if err != nil {
			return err
		}
		check, err := hands.NewLeaseChecker(runtimeURL, authority)
		if err != nil {
			return fmt.Errorf("configure the runtime lease-check origin: %w", err)
		}
		makeHandler = func(s *hands.Service) (http.Handler, error) { return s.SignedHandler(authority, check) }
	}
	stopTelemetry, err := resiliencehost.Start(ctx, "lamp-computerd", telemetry.Config{}, defcon.Config{})
	if err != nil {
		return err
	}
	defer stopTelemetry()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	defer ln.Close()
	if driver == "docker" {
		if cfg.JobDir == "" {
			cfg.JobDir = "/var/lib/lamp-hands/jobs"
		}
		// An advisory lock protects recovery from a second controller process on
		// this host. Docker hosts must have a single deployment-owned controller.
		dir := os.Getenv("LAMP_HANDS_LOCK_DIR")
		if dir == "" {
			dir = os.TempDir()
		}
		unlock, err := lockHost(filepath.Join(dir, "lamp-hands-controller.lock"))
		if err != nil {
			return err
		}
		defer unlock()
		if cfg.BundleSource != nil {
			cache, err := hands.NewBundleCache(filepath.Join(cfg.JobDir, "skill-bundles-v1"), bundleCacheBytes, cfg.BundleSource)
			if err != nil {
				return fmt.Errorf("open local skill cache: %w", err)
			}
			defer cache.Close()
			cfg.BundleSource = cache
		}
	}
	s, err := hands.New(ctx, cfg, backend)
	if err != nil {
		return err
	}
	defer s.Close()
	handler, err := makeHandler(s)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: telemetry.WithLocalMetrics(handler), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: hands.MaxRequestHeaderBytes}
	slog.Info("computer service listening", "host", cfg.HostID, "driver", driver, "address", ln.Addr())
	return lifecycle.Serve(ctx, srv, ln, lifecycle.Options{DefaultProbes: true, Window: window})
}
