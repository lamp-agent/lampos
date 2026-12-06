package gateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestDesktopWorkbenchOriginConfiguration(t *testing.T) {
	const base = "listen: '127.0.0.1:8080'\nworkbench_origin: 'https://rack.example.test'\n"
	for _, tc := range []struct{ env, want string }{
		{"", "https://rack.example.test"}, {"http://127.0.0.1:3184", "http://127.0.0.1:3184"},
		{"https://Rack.example.test:443", "https://rack.example.test"}, {"http://[::1]:3184", "http://[::1]:3184"},
		{"*", ""}, {"https://*.example.test", ""}, {"https://rack.example.test/path", ""},
		{"https://operator@rack.example.test", ""}, {"https://rack.example.test?trust=1", ""},
		{"https://rack.example.test#origin", ""}, {"ws://rack.example.test", ""}, {"https://rack.example.test:70000", ""},
	} {
		c, err := Load(strings.NewReader(base), func(k string) string {
			if k == "LAMP_WORKBENCH_ORIGIN" {
				return tc.env
			}
			return ""
		})
		if tc.want == "" {
			if err == nil {
				t.Errorf("accepted %q", tc.env)
			}
			continue
		}
		if err != nil || c.WorkbenchOrigin != tc.want {
			t.Errorf("origin %q: got %q, %v", tc.env, c.WorkbenchOrigin, err)
		}
	}
}

func TestDesktopOriginUpgrade(t *testing.T) {
	local := Config{PasswordlessLocalFixture: true, Listen: "127.0.0.1:8080", Storage: StorageConfig{Driver: "memory"}}
	rack := Config{WorkbenchOrigin: "https://desk.example.test"}
	for _, tc := range []struct {
		name              string
		cfg               Config
		origin, forwarded string
		allow             bool
	}{
		{"dev IP", local, "http://127.0.0.1:3000", "127.0.0.1:3000", true},
		{"dev localhost", local, "http://localhost:3000", "localhost:3000", true},
		{"different local port", local, "http://127.0.0.1:3001", "", false},
		{"private listener same origin", Config{}, "same", "", true},
		{"native client", Config{}, "", "", true},
		{"rack reverse proxy", rack, "https://desk.example.test", "", true},
		{"rack scheme differs", rack, "http://desk.example.test", "", false},
		{"rack port differs", rack, "https://desk.example.test:4000", "", false},
		{"unlisted origin", rack, "https://different.example.test", "different.example.test", false},
		{"rack excludes dev origin", rack, "http://localhost:3000", "localhost:3000", false},
		{"IPv6 rack", Config{WorkbenchOrigin: "http://[::1]:4100"}, "http://[::1]:4100", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &service{roles: Roles{Gateway: true, Harness: true}, config: tc.cfg}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"binary"}, OriginPatterns: s.desktopOrigins(r)})
				if err == nil {
					conn.CloseNow()
				}
			}))
			defer srv.Close()
			headers := http.Header{}
			origin := tc.origin
			if origin == "same" {
				origin = srv.URL
			}
			if origin != "" {
				headers.Set("Origin", origin)
			}
			if tc.forwarded != "" {
				headers.Set("X-Forwarded-Host", tc.forwarded)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			conn, res, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http"), &websocket.DialOptions{HTTPHeader: headers, Subprotocols: []string{"binary"}})
			if conn != nil {
				defer conn.CloseNow()
			}
			if err != nil && res != nil && res.Body != nil {
				defer res.Body.Close()
			}
			if tc.allow {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil || res == nil || res.StatusCode != http.StatusForbidden {
				t.Fatalf("unlisted origin got response %v, err %v", res, err)
			}
		})
	}
}
