// Command lampd runs lamp's server roles.
package main

import (
	"context"
	"net/http"
	"os"
	"path/filepath"

	"github.com/lamp-agent/lampos/app"
	"github.com/lamp-agent/lampos/internal/evolved"
	"github.com/lamp-agent/lampos/internal/host/allinone"
)

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "init":
			os.Exit(runInit(os.Args[2:], os.Stdout, os.Stderr))
		case "import-skill":
			os.Exit(runImportSkill(os.Args[2:], os.Stdout, os.Stderr))
		}
	}
	os.Exit(allinone.RunDev(os.Args[1:], startDevHands, mountApp, evolved.Dev))
}

func mountApp(ctx context.Context, origin, mediaDir string) (http.Handler, func() error, error) {
	dsn, err := app.ProjectionDSN(os.Getenv)
	if err != nil {
		return nil, nil, err
	}
	dir := os.Getenv("LAMP_APP_VIEW_DIR")
	if dir == "" {
		if mediaDir == "" {
			mediaDir = "var/media"
		}
		dir = filepath.Join(filepath.Dir(mediaDir), "app-views")
	}
	server, err := app.Open(ctx, app.Config{GatewayURL: origin, ViewDir: dir, PostgresDSN: dsn, BusinessRPCURL: os.Getenv("LAMP_APP_ENTITY_RPC_URL"), ResponseDirectives: os.Getenv("LAMP_APP_RESPONSE_DIRECTIVES"), Lumi: app.LumiFromEnv(os.Getenv)})
	if err != nil {
		return nil, nil, err
	}
	return server, server.Close, nil
}
