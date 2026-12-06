package cluster

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRoleConfigurationRejectsMixedAndIncompleteAuth(t *testing.T) {
	for _, key := range []string{"LAMP_COMPUTERD_SIGNING_KEY_FILE", "LAMP_COMPUTERD_ED25519_SEED", "LAMP_IDENTITY_JWKS", "LAMP_IDENTITY_JWKS_FILE"} {
		t.Setenv(key, "")
	}
	t.Setenv("LAMP_CLUSTER_NODE_TOKEN", "node-fixture")
	t.Setenv("LAMP_HANDS_TOKEN", "hands-fixture")
	c := ServeConfig{Role: "control", Listen: "127.0.0.1:9000", DevBearer: true, Control: &ControlConfig{
		ID: "control", Nodes: map[string]string{"node": "http://127.0.0.1:9001"}, JobDir: t.TempDir(),
	}}
	if err := validateServeConfig(c); err != nil {
		t.Fatal(err)
	}
	for _, mut := range []func(*ServeConfig){
		func(v *ServeConfig) { v.Node = &NodeConfig{} },
		func(v *ServeConfig) { v.Listen = "0.0.0.0:9000" },
		func(v *ServeConfig) { v.DevBearer = false },
		func(v *ServeConfig) { v.TLS.CAFile = "ca.pem" },
	} {
		v := c
		mut(&v)
		if validateServeConfig(v) == nil {
			t.Fatal("accepted invalid role or authentication configuration")
		}
	}
	for _, key := range []string{"LAMP_IDENTITY_JWKS", "LAMP_COMPUTERD_SIGNING_KEY_FILE"} {
		t.Setenv(key, "active")
		if validateServeConfig(c) == nil {
			t.Fatalf("development fallback accepted configured workload identity %s", key)
		}
		t.Setenv(key, "")
	}
}

func TestServeFileStrictRoleSchema(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cluster.json")
	for _, raw := range []string{
		`{"role":"node","node":{"unexpected":true}}`,
		`{"role":"control","control":{"heartbeat_ttl":30}}`,
		`{"role":"control","control":{"heartbeat_ttl":"-1s"}}`,
		`{}{}`,
		strings.Repeat(" ", 128<<10) + "{}",
	} {
		if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
			t.Fatal(err)
		}
		if ServeFile(t.Context(), path) == nil {
			t.Fatal("accepted invalid configuration")
		}
	}
	var cfg ControlConfig
	if err := json.Unmarshal([]byte(`{"heartbeat_ttl":"30s"}`), &cfg); err != nil || time.Duration(cfg.HeartbeatTTL) != 30*time.Second {
		t.Fatal(cfg, err)
	}
}
