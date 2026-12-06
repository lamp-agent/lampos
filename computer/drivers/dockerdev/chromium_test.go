package dockerdev

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	hands "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/guestd"
	"github.com/lamp-agent/lampos/computer/security"
)

func TestChromiumRuntimeLinksDockerExportOnly(t *testing.T) {
	const profile = "browser-profile"
	input := func(name string, mode int64) *bytes.Buffer {
		var b bytes.Buffer
		w := tar.NewWriter(&b)
		for _, v := range []struct {
			h    tar.Header
			body string
		}{
			{tar.Header{Name: "workspace", Typeflag: tar.TypeDir, Mode: mode}, ""},
			{tar.Header{Name: "workspace/" + profile + "/Default/Bookmarks", Typeflag: tar.TypeReg, Size: 4}, "keep"},
			{tar.Header{Name: name, Typeflag: tar.TypeSymlink, Linkname: "volatile"}, ""},
			{tar.Header{Name: ".lamp-state/instance", Typeflag: tar.TypeReg, Size: 1}, "x"},
			{tar.Header{Name: ".lamp-state/session-index-v1.json", Typeflag: tar.TypeReg, Mode: 0600, Size: 2}, "{}"},
		} {
			if err := w.WriteHeader(&v.h); err != nil {
				t.Fatal(err)
			}
			if _, err := io.WriteString(w, v.body); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		return &b
	}
	var out bytes.Buffer
	name := "workspace/" + profile + "/SingletonLock"
	if err := workspaceTar(t.Context(), &out, input(name, 01770), 100, true, "x", "none"); err != nil {
		t.Fatal(err)
	}
	rd := tar.NewReader(&out)
	bookmark, sessionIndex := false, false
	for {
		h, err := rd.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if h.Name == "workspace" && h.Mode != 0770 {
			t.Fatal("unexpected workspace mode", h.Mode)
		}
		if h.Name == name {
			t.Fatal("exported running lock")
		}
		bookmark = bookmark || h.Name == "workspace/"+profile+"/Default/Bookmarks"
		if h.Name == ".lamp-state/session-index-v1.json" {
			b, err := io.ReadAll(rd)
			sessionIndex = err == nil && string(b) == "{}" && h.Mode == 0600 && h.Uid == 0
		}
	}
	if !bookmark {
		t.Fatal("lost bookmark")
	}
	if !sessionIndex {
		t.Fatal("lost private session index")
	}
	if err := workspaceTar(t.Context(), io.Discard, input(name, 0770), 100, false, "x", "none"); err == nil {
		t.Fatal("import accepted a link")
	}
	if err := workspaceTar(t.Context(), io.Discard, input("workspace/SingletonLock", 01770), 100, true, "x", "none"); err == nil {
		t.Fatal("unrelated link accepted")
	}
}

// Test an actual Chromium origin across two independently booted desktops.
// A one-request guest loopback server supplies a page and then exits so both
// snapshots are idle. The second page can recover the value only from the
// browser's persistent origin storage in its restored Chromium profile.
func TestDockerChromiumColdRestore(t *testing.T) {
	image := os.Getenv("LAMP_DOCKERDEV_TEST_DESKTOP_IMAGE")
	if image == "" {
		t.Skip("set LAMP_DOCKERDEV_TEST_DESKTOP_IMAGE to a built Ubuntu desktop guest")
	}
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	d, err := New(Config{Image: image, GuestKey: key})
	if err != nil {
		t.Fatal(err)
	}
	exerciseChromiumColdRestore(t, d, d, key)
}

func exerciseChromiumColdRestore(t *testing.T, source, destination drivers.HypervisorDriver, key []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	s := drivers.Spec{Owner: api.Scope{TenantID: "desktop-test", UserID: "browser-" + rand.Text()}, SandboxID: "profile", NodeID: "desktop-a", Fence: 1, Generation: 1, Security: security.Default()}
	s.Security.DiskQuotaMB = 128
	var archive bytes.Buffer
	for round := 0; round < 2; round++ {
		var restore io.Reader
		d := source
		if round == 1 {
			d = destination
			s.NodeID = "desktop-b"
			s.Generation++
			s.Fence++
			restore = &archive
		}
		instance := s
		t.Cleanup(func() {
			cleanup, stop := context.WithTimeout(context.Background(), 20*time.Second)
			defer stop()
			if err := d.Destroy(cleanup, instance); err != nil {
				t.Error(err)
			}
		})
		if err := d.Boot(ctx, s, restore); err != nil {
			t.Fatal("boot desktop", err)
		}
		token, err := drivers.GuestToken(key, s)
		if err != nil {
			t.Fatal(err)
		}
		c, err := guestd.NewClient(s.InstanceID(), token, func(ctx context.Context) (net.Conn, error) { return d.DialGuest(ctx, instance) })
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.Close)
		until := func(action string, fn func() bool) {
			t.Helper()
			deadline := time.Now().Add(20 * time.Second)
			for !fn() {
				if time.Now().After(deadline) {
					t.Fatal("desktop timeout", round, action)
				}
				time.Sleep(100 * time.Millisecond)
			}
		}
		until("Chromium startup", func() bool {
			_, e := c.Browser(ctx, hands.DesktopRequest{SessionID: "desktop-test", AgentID: "dot-default", AgentVersion: 1, Action: "snapshot"})
			return e == nil
		})
		const value = "lamp-origin-value-kept"
		script := ""
		if round == 0 {
			script = "localStorage.setItem('lamp-probe','" + value + "');"
		}
		page := "<body><script>" + script + `document.body.textContent=localStorage.getItem('lamp-probe')+' '+screen.width+'x'+screen.height+
            ' canvas='+!!document.createElement('canvas').getContext('2d')+
            ' webgl='+!!document.createElement('canvas').getContext('webgl');</script></body>`
		tag := strconv.Itoa(round)
		ready := "http-ready-" + tag
		const server = "import http.server,sys,pathlib\nclass Server(http.server.HTTPServer):\n allow_reuse_address=True\nclass Handler(http.server.BaseHTTPRequestHandler):\n def do_GET(self):\n  self.send_response(200);self.send_header('Content-Type','text/html');self.end_headers();self.wfile.write(sys.argv[1].encode())\ns=Server(('127.0.0.1',18436),Handler);pathlib.Path(sys.argv[2]).touch();s.handle_request()"
		job, err := c.AttachOrStartJob(ctx, guestd.ExecRequest{SessionID: "desktop-test", AgentID: "dot-default", AgentVersion: 1, Key: "serve-page-" + tag, Argv: []string{"python3", "-c", server, page, ready}, TimeoutMS: 20000})
		if err != nil {
			t.Fatal(err)
		}
		until("page server", func() bool { _, e := c.Stat(ctx, "sessions/desktop-test/"+ready); return e == nil })
		if _, err = c.Browser(ctx, hands.DesktopRequest{SessionID: "desktop-test", AgentID: "dot-default", AgentVersion: 1, Action: "navigate", URL: "http://127.0.0.1:18436/profile-" + tag}); err != nil {
			t.Fatal(err)
		}
		until("persistent origin data", func() bool {
			v, e := c.Browser(ctx, hands.DesktopRequest{SessionID: "desktop-test", AgentID: "dot-default", AgentVersion: 1, Action: "snapshot"})
			if e != nil || !strings.Contains(string(v), value) {
				return false
			}
			if !bytes.Contains(v, []byte("1600x900 canvas=true")) {
				t.Fatal("desktop resolution or 2D canvas changed", string(v))
			}
			t.Logf("restored=%t screen=1600x900 canvas=true webgl=%t", round == 1, bytes.Contains(v, []byte("webgl=true")))
			return true
		})
		peer, err := c.Browser(ctx, hands.DesktopRequest{SessionID: "second-session", AgentID: "dot-default", AgentVersion: 1, Action: "snapshot"})
		if err != nil || bytes.Contains(peer, []byte(value)) {
			t.Fatal("second session did not receive its own tab", err)
		}
		until("page server exited", func() bool { j, e := c.GetJob(ctx, job.ID); return e == nil && j.ExitCode != nil && *j.ExitCode == 0 })
		if round == 0 {
			// Chromium has used both LevelDB and SQLite for DOM storage.
			// Wait for the origin database itself, excluding the page's HTTP cache.
			const waitForStorage = `printf 'cwd=%s workspace=%s\n' "$PWD" "$LAMP_WORKSPACE_ROOT"
cd "$LAMP_WORKSPACE_ROOT/browser-profile/Default"
for i in $(seq 1 100); do
    grep -aFql lamp-origin-value-kept LocalStorage LocalStorage-wal 'Local Storage'/leveldb/*.log 'Local Storage'/leveldb/*.ldb 2>/dev/null && exit 0
    sleep .1
done
ls -ld -- LocalStorage* 'Local Storage'/leveldb* 'Local Storage'/leveldb/* >&2
exit 1`
			var output bytes.Buffer
			flush, err := c.ExecCommand(ctx, guestd.ExecRequest{SessionID: "desktop-test", AgentID: "dot-default", AgentVersion: 1, Key: "check-profile-flush", Argv: []string{"sh", "-ec", waitForStorage}, TimeoutMS: 15000}, func(e guestd.Event) error {
				if e.Receipt == nil && output.Len() < 4096 {
					output.Write(e.Data[:min(len(e.Data), 4096-output.Len())])
				}
				return nil
			})
			if err != nil || flush.ExitCode == nil || *flush.ExitCode != 0 {
				exit := "unknown"
				if flush.ExitCode != nil {
					exit = strconv.Itoa(*flush.ExitCode)
				}
				t.Fatalf("Chromium did not commit origin data: status=%s exit=%s error=%v guest output=%q", flush.Status, exit, err, output.String())
			}
			c.Close()
			if err = d.Pause(ctx, s); err != nil {
				t.Fatal(err)
			}
			if err = d.ExportWorkspace(ctx, s, &archive); err != nil {
				t.Fatal("export desktop", err)
			}
		} else {
			if _, err = c.Browser(ctx, hands.DesktopRequest{SessionID: "desktop-test", AgentID: "dot-default", AgentVersion: 1, Action: "screenshot"}); err != nil {
				t.Fatal("restored desktop screenshot", err)
			}
		}
		c.Close()
		if err = d.Destroy(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
}
