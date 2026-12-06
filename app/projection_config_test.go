package app

import (
	"strings"
	"testing"
)

func TestProjectionDSNMatchesErasureStore(t *testing.T) {
	for _, tc := range []struct {
		name, enabled, mode, primary, app, want string
		invalid                                 bool
	}{
		{"dev local", "", "", "", "", "", false},
		{"dev shared", "false", "", "primary-secret", "app-secret", "app-secret", false},
		{"bad switch", "enabled", "primary", "primary-secret", "", "", true},
		{"implicit local", "true", "", "", "", "", true},
		{"no views deployment", "true", "none", "primary-secret", "app-secret", "", true},
		{"bad mode", "true", "other", "primary-secret", "app-secret", "", true},
		{"primary missing", "true", "primary", " ", "app-secret", "", true},
		{"primary", "true", "primary", "primary-secret", "", "primary-secret", false},
		{"primary explicit", "true", "primary", "primary-secret", "primary-secret", "primary-secret", false},
		{"conflicting database", "true", "primary", "primary-secret", "app-secret", "", true},
		{"separate missing", "true", "separate", "primary-secret", "\n ", "", true},
		{"separate", "true", "separate", "primary-secret", "app-secret", "app-secret", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := map[string]string{"LAMP_ERASURE_ENABLED": tc.enabled, "LAMP_ERASURE_BFF": tc.mode, "LAMP_POSTGRES_DSN": tc.primary, "LAMP_APP_POSTGRES_DSN": tc.app}
			got, err := ProjectionDSN(func(key string) string { return env[key] })
			if (err != nil) != tc.invalid || got != tc.want {
				t.Fatalf("wrong database selection or validation: %v", err)
			}
			if err != nil && strings.Contains(err.Error(), "secret") {
				t.Fatal("DSN leaked in validation error")
			}
		})
	}
}
