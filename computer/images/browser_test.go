package images_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/drivers/dockerdev"
	"github.com/lamp-agent/lampos/computer/guestd"
	"github.com/lamp-agent/lampos/computer/security"
)

// Exercise the image's actual Chromium command line and filtered relay. A
// successful navigation alone is insufficient: a TLS interstitial and an HTTP
// proxy error are also navigations, so verify both document title and body.
func TestChromiumFilteredOrigins(t *testing.T) {
	image := os.Getenv("LAMP_TEST_FILTERED_DESKTOP_IMAGE")
	if image == "" {
		t.Skip("set LAMP_TEST_FILTERED_DESKTOP_IMAGE to a Phase 7 Chromium desktop image")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	d, err := dockerdev.New(dockerdev.Config{Image: image, GuestKey: key, AllowedOrigins: []string{"https://example.com"}})
	if err != nil {
		t.Fatal(err)
	}
	id := "filtered-chrome-" + rand.Text()
	s := drivers.Spec{Owner: api.Scope{TenantID: "image-test", UserID: id}, SandboxID: id, NodeID: "image-test-node", Fence: 1, Generation: 1, Security: security.Default()}
	s.Security.EgressMode = security.EgressFiltered
	s.Security.DiskQuotaMB = 128
	t.Cleanup(func() {
		clean, stop := context.WithTimeout(context.Background(), 25*time.Second)
		defer stop()
		if err := d.Destroy(clean, s); err != nil {
			t.Error(err)
		}
	})
	if err = d.Boot(ctx, s, nil); err != nil {
		t.Fatal(err)
	}
	token, err := drivers.GuestToken(key, s)
	if err != nil {
		t.Fatal(err)
	}
	c, err := guestd.NewClient(s.InstanceID(), token, func(ctx context.Context) (net.Conn, error) { return d.DialGuest(ctx, s) })
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	call := func(q wire.DesktopRequest) json.RawMessage {
		t.Helper()
		out, err := c.Browser(ctx, q)
		if err != nil {
			t.Fatal(q.Action, err)
		}
		return out
	}
	snapshot := wire.DesktopRequest{SessionID: "desktop-test", AgentID: "dot-default", AgentVersion: 1, Action: "snapshot"}
	start := time.Now()
	for {
		if _, err := c.Browser(ctx, snapshot); err == nil {
			break
		}
		if time.Since(start) > 25*time.Second {
			t.Fatal("Chromium did not become ready")
		}
		time.Sleep(150 * time.Millisecond)
	}
	// Only inspect the browser process inside this newly allocated fixture.
	// Validate the exact pins installed by guestd; never print its environment.
	const pinCheck = `import os,pathlib
pins=os.environ["LAMP_GUEST_EGRESS_SPKI"]
assert pins
for p in pathlib.Path("/proc").glob("[0-9]*/cmdline"):
    try:
        args=p.read_bytes().decode(errors="replace").split("\0")
    except OSError:
        continue
    if "--remote-debugging-port=9222" not in args:
        continue
    assert "--proxy-server=http://127.0.0.1:17382" in args
    assert "--ignore-certificate-errors-spki-list="+pins in args
    assert "--ignore-certificate-errors" not in args
    break
else:
    raise RuntimeError("no Chromium process")
`
	j, err := c.ExecCommand(ctx, guestd.ExecRequest{SessionID: "desktop-test", AgentID: "dot-default", AgentVersion: 1, Key: "check-image-pins", Argv: []string{"python3", "-I", "-c", pinCheck}}, nil)
	if err != nil || j.ExitCode == nil || *j.ExitCode != 0 {
		t.Fatal("Chromium missing the guest's scoped proxy or SPKI configuration", err)
	}
	loaded := false
	var navigation struct{ ErrorText string }
	var page string
	for attempt := 0; attempt < 3 && !loaded; attempt++ {
		result := call(wire.DesktopRequest{SessionID: "desktop-test", AgentID: "dot-default", AgentVersion: 1, Action: "navigate", URL: "https://example.com/"})
		navigation.ErrorText = ""
		if err := json.Unmarshal(result, &navigation); err != nil {
			t.Fatal(err)
		}
		end := time.Now().Add(8 * time.Second)
		for time.Now().Before(end) {
			raw := call(snapshot)
			page = string(raw)
			if isExamplePage(raw) {
				loaded = true
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	if !loaded {
		var tree struct {
			Nodes []struct{ Role, Name struct{ Value string } }
		}
		_ = json.Unmarshal([]byte(page), &tree)
		var names []string
		for _, node := range tree.Nodes {
			if name := node.Name.Value; name != "" && len(names) < 5 {
				names = append(names, node.Role.Value+"="+name[:min(85, len(name))])
			}
		}
		t.Errorf("missing example.com document and body: Chromium error %q, public page labels %q", navigation.ErrorText, names)
	}
	call(wire.DesktopRequest{SessionID: "desktop-test", AgentID: "dot-default", AgentVersion: 1, Action: "navigate", URL: "http://not-approved.invalid/"})
	end := time.Now().Add(8 * time.Second)
	for {
		raw := call(snapshot)
		if strings.Contains(string(raw), "service origin denied") && !isExamplePage(raw) {
			break
		}
		if time.Now().After(end) {
			t.Fatal("missing explicit relay denial for the disallowed HTTP origin")
		}
		time.Sleep(150 * time.Millisecond)
	}
	raw := call(wire.DesktopRequest{SessionID: "desktop-test", AgentID: "dot-default", AgentVersion: 1, Action: "navigate", URL: "https://not-approved.invalid/"})
	var nav struct {
		ErrorText string `json:"errorText"`
	}
	if err := json.Unmarshal(raw, &nav); err != nil || nav.ErrorText != "net::ERR_TUNNEL_CONNECTION_FAILED" {
		t.Fatalf("disallowed HTTPS tunnel: got browser error %q", nav.ErrorText)
	}
}

func isExamplePage(raw json.RawMessage) bool {
	var tree struct {
		Nodes []struct {
			Role struct{ Value string }
			Name struct{ Value string }
		}
	}
	if json.Unmarshal(raw, &tree) != nil {
		return false
	}
	var title, body bool
	for _, n := range tree.Nodes {
		switch n.Role.Value {
		case "RootWebArea":
			title = n.Name.Value == "Example Domain"
		case "StaticText":
			body = body || strings.Contains(n.Name.Value, "documentation examples") || strings.Contains(n.Name.Value, "illustrative examples in documents")
		}
	}
	return title && body
}
