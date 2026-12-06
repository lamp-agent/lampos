// Command lamp-evolved serves the offline evolution control plane.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/lamp-agent/lampos/api/evolution/controlrpc"
	"github.com/lamp-agent/lampos/internal/evolved"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

func main() {
	telemetry.InstallLogging()
	identity.SetKeyRotationObserver(telemetry.AuditKeyRotation)
	ctx, stop := lifecycle.ProcessContext()
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		slog.ErrorContext(ctx, "lamp-evolved stopped", "error", err)
		os.Exit(1)
	}
}
func run(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("lamp-evolved", flag.ContinueOnError)
	listen := os.Getenv("LAMP_EVOLUTION_LISTEN")
	if listen == "" {
		listen = "127.0.0.1:8095"
	}
	config := os.Getenv("LAMP_CONFIG")
	if config == "" {
		config = "deploy/configs/lamp.dev.yaml"
	}
	flags.StringVar(&config, "config", config, "lamp provider and skill storage configuration")
	flags.StringVar(&listen, "listen", listen, "private control listener")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}
	if err := lifecycle.TCPListen(listen, true); err != nil {
		return err
	}
	window, err := lifecycle.Window(0, os.Getenv)
	if err != nil {
		return err
	}
	auth, err := identity.LoadAuthority(identity.Evolved)
	if err != nil {
		return err
	}
	log := slog.Default()
	deployment, err := evolved.Prepare(config)
	if err != nil {
		return err
	}
	lc := net.ListenConfig{}
	l, err := lc.Listen(ctx, "tcp", listen)
	if err != nil {
		return err
	}
	defer l.Close()
	control, closeWorker, err := deployment.Open(ctx, log)
	if err != nil {
		return err
	}
	defer closeWorker()
	mux := http.NewServeMux()
	mux.Handle(controlrpc.Path, controlrpc.NewHandler(control, func(token string) error { _, err := auth.VerifyWorkload(token, identity.Gateway); return err }))
	handler := telemetry.WithLocalMetrics(telemetry.Middleware("evolved.request", mux))
	server := http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 20 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second}
	log.Info("lamp-evolved listening", "address", l.Addr().String())
	return lifecycle.Serve(ctx, &server, l, lifecycle.Options{Window: window, DefaultProbes: true})
}
