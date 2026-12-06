package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Exercise the operator-facing flags with no Docker binary or workload keys.
// Each case must fail at configuration, before opening the host journal.
func TestStandaloneProfileAdmission(t *testing.T) {
	for _, tc := range []struct {
		name  string
		flags []string
		want  string
	}{
		{"dev volume requires fixture credentials", []string{"--dev-personal-volume"}, "--dev-bearer"},
		{"dev volume requires loopback", []string{"--dev-personal-volume", "--dev-bearer", "--listen", "0.0.0.0:0"}, "loopback"},
		{"strict envelope cannot permit dev volume", []string{"--dev-personal-volume", "--dev-bearer", "--sandbox-envelope", "{}"}, "conflicts"},
		{"filtered network requires managed node", []string{"--sandbox-envelope", `{"egress_mode":"filtered"}`}, "managed node"},
		{"SWE requires dedicated evaluation", []string{"--swe-manifest", "invalid"}, "--enable-eval"},
		{"no network shortcut", []string{"--desktop-network"}, "flag provided but not defined"},
		{"ambiguous duplicate envelopes", []string{"--sandbox-envelope", "{}", "--sandbox-envelope", "{}"}, "more than once"},
		{"single source of resource limits", []string{"--sandbox-envelope", "{}", "--memory-mb", "2048"}, "flag provided but not defined"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			jobs := filepath.Join(t.TempDir(), "jobs")
			args := append([]string{"--driver", "docker", "--job-dir", jobs}, tc.flags...)
			if err := run(args); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
			if _, err := os.Stat(jobs); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("created journal for invalid profile", err)
			}
		})
	}
}
