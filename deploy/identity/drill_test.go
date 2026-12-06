package main

import (
	"bytes"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func TestOfflineDrillProvisionAndSign(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "dedicated")
	var logs bytes.Buffer
	generate := []string{"drill-keygen", "--out", dir}
	if runtime.GOOS == "windows" {
		if err := drillCommand(generate, &logs); err == nil {
			t.Fatal("secret generation requires verified private permissions")
		}
		return
	}
	if err := drillCommand(generate, &logs); err != nil {
		t.Fatal(err)
	}
	if err := drillCommand(generate, &logs); err == nil {
		t.Fatal("overwrote existing key set")
	}
	pubPath := filepath.Join(dir, "drill.jwks.json")
	public, err := os.ReadFile(pubPath)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(public, []byte("PRIVATE")) || bytes.Contains(public, []byte(`"d":`)) {
		t.Fatal("published key contains private material")
	}
	keys, err := identity.NewChaosVerifier(public)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "grant.token")
	private := filepath.Join(dir, "drill.seed.pem")
	args := []string{"drill-token", "--key", private, "--out", path, "--tenant", "app.drill_orders", "--user", "drill_alex", "--ttl", "20s", "--faults", "llm.http_503"}
	if err := drillCommand(args, &logs); err != nil {
		t.Fatal(err)
	}
	if err := drillCommand(args, &logs); err == nil {
		t.Fatal("overwrote a previous token")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{private, path} {
		info, err := os.Stat(p)
		if err != nil || info.Mode().Perm() != 0600 {
			t.Fatal("secret permissions", err)
		}
	}
	owner, _ := traffic.ForOwner("app.drill_orders", "drill_alex")
	grant, err := keys.VerifyChaosToken(strings.TrimSpace(string(raw)), owner)
	if err != nil || grant.Compartment != owner || len(grant.FaultRules) != 1 || grant.FaultRules[0] != "llm.http_503" {
		t.Fatal("grant failed verification", err)
	}
	other, _ := traffic.ForOwner("app.drill_orders", "drill_sam")
	if _, err := keys.VerifyChaosToken(strings.TrimSpace(string(raw)), other); err == nil {
		t.Fatal("grant crossed owners")
	}
	if logs.Len() != 0 {
		t.Fatal("credential command wrote unexpected output")
	}
	for _, override := range [][]string{{"--tenant", "live", "--user", "user"}, {"--ttl", "2m1s"}, {"--faults", "unknown"}, {"--faults", "llm.http_503,llm.http_503"}, {"--key", pubPath}} {
		testPath := filepath.Join(dir, "denied")
		a := append(append([]string{}, args...), "--out", testPath)
		if err := drillCommand(append(a, override...), &logs); err == nil {
			t.Fatal("invalid request signed")
		}
		if _, err := os.Lstat(testPath); !os.IsNotExist(err) {
			t.Fatal("invalid request created output")
		}
	}
}
