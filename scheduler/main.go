package scheduler

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
	"github.com/lamp-agent/lampos/pkg/pgpool"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	resiliencehost "github.com/lamp-agent/lampos/pkg/resilience/host"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/scheduler/rpc"
	_ "github.com/lib/pq"
	"github.com/redis/go-redis/v9"
)

func Main(args []string) int {
	return MainWithPlugins(args, nil)
}

// MainWithPlugins is the entry point for a compiled scheduler distribution.
func MainWithPlugins(args []string, register PluginRegistration) int {
	telemetry.InstallLogging()
	identity.SetKeyRotationObserver(telemetry.AuditKeyRotation)
	log := slog.Default()
	ctx, stop := lifecycle.ProcessContext()
	defer stop()
	if err := serve(ctx, args, log, register); err != nil {
		log.Error("scheduler startup failed", "error", err)
		return 1
	}
	return 0
}
func serve(ctx context.Context, args []string, log *slog.Logger, register PluginRegistration) error {
	flags := flag.NewFlagSet("lamp-scheduler", flag.ContinueOnError)
	def := os.Getenv("LAMP_CONFIG")
	if def == "" {
		def = "deploy/configs/lamp.scheduler.yaml"
	}
	config := flags.String("config", def, "scheduler YAML configuration")
	listen := flags.String("listen", os.Getenv("LAMP_SCHEDULER_LISTEN"), "scheduler HTTP address")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected scheduler argument")
	}
	file, err := os.Open(*config)
	if err != nil {
		return err
	}
	defer file.Close()
	var cfg struct {
		Resilience struct {
			Defcon defcon.Config `yaml:"defcon"`
		} `yaml:"resilience"`
		DrainWindow time.Duration    `yaml:"drain_window"`
		Scheduler   Settings         `yaml:"scheduler"`
		Telemetry   telemetry.Config `yaml:"telemetry"`
	}
	if err = lifecycle.DecodeYAML(file, &cfg); err != nil {
		return err
	}
	if cfg.DrainWindow, err = lifecycle.Window(cfg.DrainWindow, os.Getenv); err != nil {
		return err
	}
	if err = cfg.Scheduler.defaults(); err != nil {
		return err
	}
	if *listen != "" {
		cfg.Scheduler.Listen = *listen
	}
	if err := lifecycle.TCPListen(cfg.Scheduler.Listen, true); err != nil {
		return err
	}
	if origin := os.Getenv("LAMP_RUNTIME_URL"); origin != "" {
		cfg.Scheduler.MediaRuntimeURL = origin
	}
	verifier, err := identity.LoadWorkloadVerifier(identity.Scheduler)
	if err != nil {
		return err
	}
	dsn := os.Getenv("LAMP_POSTGRES_DSN")
	if dsn == "" {
		return errors.New("set LAMP_POSTGRES_DSN")
	}
	addr := os.Getenv("LAMP_VALKEY_URL")
	if addr == "" {
		addr = os.Getenv("LAMP_REDIS_URL")
	}
	opt, err := redis.ParseURL(addr)
	if err != nil {
		return errors.New("set a valid LAMP_VALKEY_URL")
	}
	if err := pgpool.Validate(dsn, 32, os.Getenv); err != nil {
		return err
	}
	var mediaPoll func(context.Context) (bool, error)
	if cfg.Scheduler.MediaRuntimeURL != "" {
		authority, err := identity.LoadAuthority(identity.Scheduler)
		if err != nil {
			return err
		}
		mediaPoll, err = mediaRuntimePoll(cfg.Scheduler.MediaRuntimeURL, authority)
		if err != nil {
			return err
		}
	}
	stopTelemetry, err := resiliencehost.Start(ctx, "lamp-scheduler", cfg.Telemetry, cfg.Resilience.Defcon)
	if err != nil {
		return err
	}
	defer stopTelemetry()
	db, err := pgpool.Open(ctx, dsn, 32, os.Getenv)
	if err != nil {
		return errors.New("invalid scheduler PostgreSQL configuration")
	}
	defer db.Close()
	cache := redis.NewClient(opt)
	defer cache.Close()
	host, err := OpenWithPlugins(ctx, db, cache, cfg.Scheduler, log, register)
	if err != nil {
		return fmt.Errorf("initialize scheduler: %w", err)
	}
	defer host.Close()
	host.mediaPoll = mediaPoll
	ln, err := net.Listen("tcp", cfg.Scheduler.Listen)
	if err != nil {
		return err
	}
	srv := http.Server{Handler: host.Handler(rpc.NewHandler(host.Control, verifier)), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 20 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 32 << 10}
	work, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); host.Run(work, dsn) }()
	err = lifecycle.Serve(ctx, &srv, ln, lifecycle.Options{Window: cfg.DrainWindow, StopAdmission: cancel})
	cancel()
	<-done
	return err
}
