package main

import (
	"errors"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestStartupRefusesLocalViewsForErasure(t *testing.T) {
	flags, args := flag.CommandLine, os.Args
	defer func() { flag.CommandLine = flags; os.Args = args }()
	dir := t.TempDir()
	flag.CommandLine = flag.NewFlagSet("lamp-app", flag.ContinueOnError)
	os.Args = []string{"lamp-app", "-view-dir", dir, "-listen", "invalid"}
	t.Setenv("LAMP_ERASURE_ENABLED", "true")
	t.Setenv("LAMP_ERASURE_BFF", "separate")
	t.Setenv("LAMP_APP_POSTGRES_DSN", "")
	if err := run(); err == nil || !strings.Contains(err.Error(), "LAMP_APP_POSTGRES_DSN") {
		t.Fatalf("wrong startup result %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "views.db")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("local journal created before validation")
	}
}
