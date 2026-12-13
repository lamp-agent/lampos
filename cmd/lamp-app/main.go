// Command lamp-app serves the consumer application over a standalone Agent gateway.
package main

import (
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/lamp-agent/lampos/app"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	resiliencehost "github.com/lamp-agent/lampos/pkg/resilience/host"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

func setting(name, fallback string) string {
	if s := os.Getenv(name); s != "" {
		return s
	}
	return fallback
}

func pluginCallerVerifier() (func(string) error, error) {
	switch os.Getenv("LAMP_APP_PLUGIN_INVENTORY") {
	case "", "false":
		return nil, nil
	case "true":
		verifier, err := identity.LoadWorkloadVerifier(identity.App)
		if err != nil {
			return nil, err
		}
		return func(raw string) error {
			_, err := verifier.VerifyWorkload(raw, identity.Gateway)
			return err
		}, nil
	default:
		return nil, errors.New("LAMP_APP_PLUGIN_INVENTORY must be true or false")
	}
}

func run() error {
	listen := flag.String("listen", setting("LAMP_APP_LISTEN", "127.0.0.1:8084"), "application listen address")
	gateway := flag.String("gateway", setting("LAMP_GATEWAY_URL", "http://127.0.0.1:8080"), "public Agent gateway origin")
	dir := flag.String("view-dir", setting("LAMP_APP_VIEW_DIR", "var/app-views"), "local single-instance projection directory")
	business := flag.String("business-rpc-url", os.Getenv("LAMP_APP_ENTITY_RPC_URL"), "configured business entity resolver URL")
	printListen := flag.Bool("print-listen", false, "write bound address to stdout for a supervising process")
	flag.Parse()
	if flag.NArg() != 0 {
		return fmt.Errorf("unexpected argument")
	}
	dsn, err := app.ProjectionDSN(os.Getenv)
	if err != nil {
		return err
	}
	if err := lifecycle.TCPListen(*listen, true); err != nil {
		return err
	}
	window, err := lifecycle.Window(0, os.Getenv)
	if err != nil {
		return err
	}
	verify, err := pluginCallerVerifier()
	if err != nil {
		return err
	}
	start, err := app.Prepare(app.Config{GatewayURL: *gateway, ViewDir: *dir, PostgresDSN: dsn, BusinessRPCURL: *business, ResponseDirectives: os.Getenv("LAMP_APP_RESPONSE_DIRECTIVES"), VerifyPluginCaller: verify, Lumi: app.LumiFromEnv(os.Getenv)})
	if err != nil {
		return err
	}
	ctx, cancel := lifecycle.ProcessContext()
	defer cancel()
	stopTelemetry, err := resiliencehost.Start(ctx, "lamp-app", telemetry.Config{}, defcon.Config{})
	if err != nil {
		return err
	}
	defer stopTelemetry()
	a, err := start(ctx)
	if err != nil {
		return err
	}
	defer a.Close()
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	if *printListen {
		if _, err := fmt.Fprintln(os.Stdout, listener.Addr().String()); err != nil {
			return err
		}
	}
	server := &http.Server{Handler: telemetry.WithLocalMetrics(a), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 60 * time.Second}
	slog.Info("lamp-app listening", "address", listener.Addr().String())
	return lifecycle.Serve(ctx, server, listener, lifecycle.Options{Window: window})
}
func main() {
	telemetry.InstallLogging()
	identity.SetKeyRotationObserver(telemetry.AuditKeyRotation)
	if err := run(); err != nil {
		slog.Error("lamp-app stopped", "error", err)
		os.Exit(1)
	}
}
