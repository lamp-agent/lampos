package gateway

import (
	"io"
	"log/slog"
	"strings"
	"testing"
)

func TestDedicatedServiceRoleConfiguration(t *testing.T) {
	t.Setenv("LAMP_RUNTIME_URL", "")
	config := []string{"--config", "../deploy/configs/lamp.loopback.yaml"}
	for _, tc := range []struct {
		name, fixed, selected, want string
	}{
		{"runtime", "harness", "", "shared session storage"},
		{"lampd runtime", "", "harness", "shared session storage"},
		{"gateway", "gateway", "", "require runtime_url"},
		{"lampd gateway", "", "gateway", "require runtime_url"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := config
			if tc.selected != "" {
				args = append(args, "--roles", tc.selected)
			}
			err := run(t.Context(), args, slog.Default(), io.Discard, tc.fixed, nil, nil)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("role setup returned %v, want %q", err, tc.want)
			}
		})
	}
}
