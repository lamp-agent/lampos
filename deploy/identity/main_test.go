package main

import (
	"github.com/lamp-agent/lampos/pkg/identity"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestProvisionedSchedulerSignsForRuntime(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "keys")
	if err := generate(dir); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LAMP_IDENTITY_JWKS", "")
	t.Setenv("LAMP_IDENTITY_JWKS_FILE", filepath.Join(dir, "jwks.json"))
	bundle, err := os.ReadFile(filepath.Join(dir, "scheduler.env"))
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Fields(string(bundle)) {
		name, value, ok := strings.Cut(line, "=")
		if !ok || !strings.HasPrefix(name, "LAMP_SCHEDULER_") {
			t.Fatal("invalid scheduler key bundle")
		}
		t.Setenv(name, value)
	}
	issuer, err := identity.LoadAuthority(identity.Scheduler)
	if err != nil {
		t.Fatal(err)
	}
	v, err := identity.LoadWorkloadVerifier(identity.Runtime)
	if err != nil {
		t.Fatal(err)
	}
	token, err := issuer.MintWorkload(identity.Runtime)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = v.VerifyWorkload(token, identity.Scheduler); err != nil {
		t.Fatal("scheduler credential not trusted")
	}
	if _, err = v.VerifyWorkload(token, identity.Gateway); err == nil {
		t.Fatal("scheduler impersonated gateway")
	}
}
