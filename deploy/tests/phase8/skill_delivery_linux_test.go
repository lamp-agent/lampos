//go:build linux

package phase8_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/s3"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/guestd"
	"github.com/lamp-agent/lampos/computer/node"
	"github.com/lamp-agent/lampos/computer/security"
	"github.com/lamp-agent/lampos/computer/skillcache"
	"github.com/lamp-agent/lampos/computer/snapshot"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/providers"
)

// The fixture supplies an isolated filesystem and a loopback guest transport in
// place of a hypervisor. All publishing, node, guest and job paths are real.
type fixtureDriver struct {
	drivers.HypervisorDriver
	addr string
}

func (d fixtureDriver) Boot(context.Context, drivers.Spec, io.Reader) error { return nil }
func (d fixtureDriver) DialGuest(ctx context.Context, _ drivers.Spec) (net.Conn, error) {
	return (&net.Dialer{}).DialContext(ctx, "tcp", d.addr)
}

type fetchCounter struct {
	gets       atomic.Int32
	contenders chan struct{}
}

func (f *fetchCounter) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method == http.MethodGet {
		f.gets.Add(1)
		// Hold the cold fetch until all ten contenders have entered the node RPC.
		select {
		case <-r.Context().Done():
			return nil, r.Context().Err()
		case <-f.contenders:
		}
	}
	return http.DefaultTransport.RoundTrip(r)
}

type httpObjects struct{ data atomic.Pointer[[]byte] }

func (o *httpObjects) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	const prefix = "/fixture/skills/bundles/"
	if !strings.HasPrefix(r.URL.Path, prefix) || !strings.HasSuffix(r.URL.Path, ".tar.gz") || !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	digest := "sha256:" + strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, prefix), ".tar.gz")
	if !skillbundle.ValidDigest(digest) {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	switch r.Method {
	case http.MethodPut:
		data, err := io.ReadAll(io.LimitReader(r.Body, skillbundle.MaxCompressed+1))
		if err != nil || len(data) > skillbundle.MaxCompressed || skillbundle.Digest(data) != digest || r.Header.Get("Content-Type") != skillbundle.MediaType {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		o.data.Store(&data)
	case http.MethodGet:
		data := o.data.Load()
		if data == nil || skillbundle.Digest(*data) != digest {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(*data)))
		_, _ = w.Write(*data)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func TestHotDeliveryAndSharedWorkspace(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("guestd needs root to run guest commands as UID 1000")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	counter := &fetchCounter{contenders: make(chan struct{})}
	cfg := s3.Config{Endpoint: os.Getenv("LAMP_TEST_S3_ENDPOINT"), Region: os.Getenv("LAMP_TEST_S3_REGION"),
		Bucket: os.Getenv("LAMP_TEST_S3_BUCKET"), AccessKey: os.Getenv("LAMP_TEST_S3_ACCESS_KEY"),
		SecretKey: os.Getenv("LAMP_TEST_S3_SECRET_KEY"), SessionToken: os.Getenv("LAMP_TEST_S3_SESSION_TOKEN")}
	if cfg.Endpoint == "" {
		objectServer := httptest.NewServer(&httpObjects{})
		defer objectServer.Close()
		cfg = s3.Config{Endpoint: objectServer.URL, Bucket: "fixture", AccessKey: "fixture", SecretKey: "fixture"}
	} else {
		t.Log("using configured S3 integration endpoint")
	}
	cfg.HTTPClient = &http.Client{Transport: counter}
	artifact, err := s3.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	const skill = "probe"
	const path = "scripts/test.sh"
	const script = `#!/bin/sh
set -eu
test "$(id -u)" = 1000
test "$PWD" = "$LAMP_WORKSPACE_ROOT/sessions/$LAMP_SESSION_ID"
test "$PWD" = "$LAMP_SESSION_DIR"
test "$LAMP_SHARED_DIR" = "$LAMP_WORKSPACE_ROOT/shared"
test ! -w "$0"
test ! -w "$(dirname "$0")"
case "$1" in
write)
  printf '{"session":"%s"}' "$LAMP_SESSION_ID" >result.json
  printf '%s' "$PWD"
  ;;
read)
  cat result.json; echo
  cat "$LAMP_WORKSPACE_ROOT/sessions/ses_A/result.json"; echo
  cat "$LAMP_WORKSPACE_ROOT/sessions/index.json"
  ;;
esac
`
	skillRoot := t.TempDir()
	if err := os.MkdirAll(filepath.Join(skillRoot, skill, "scripts"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(skillRoot, skill, "SKILL.md"), []byte("---\nname: probe\ndescription: session probe\n---\nRun the probe."), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(skillRoot, skill, path), []byte(strings.ReplaceAll(script, "\n", "\r\n")), 0600); err != nil {
		t.Fatal(err)
	}
	registry, err := skills.NewFSWithStore(ctx, skillRoot, nil, artifact)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := registry.ScriptDigest(ctx, []string{skill}, providers.ToolCall{Name: "run_skill_script", Arguments: `{"skill":"probe","script":"scripts/test.sh"}`})
	if err != nil {
		t.Fatal(err)
	}

	base, err := os.MkdirTemp("", "lamp-phase8-guest-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(base)
	if err := os.Chmod(base, 0711); err != nil {
		t.Fatal(err)
	}
	workspace := filepath.Join(base, "workspace")
	guestSkills := filepath.Join(base, "skills")
	spec := drivers.Spec{Owner: api.Scope{TenantID: "tenant-a", UserID: "alice"}, SandboxID: "pc", NodeID: "node", Generation: 1, Fence: 1, Security: security.Default()}
	guestKey := bytes.Repeat([]byte{'k'}, 32)
	token, err := drivers.GuestToken(guestKey, spec)
	if err != nil {
		t.Fatal(err)
	}
	server, err := guestd.New(ctx, guestd.Config{InstanceID: spec.InstanceID(), DiskID: spec.DiskID(), Token: token, EnableExec: true,
		Workspace: workspace, StateDir: filepath.Join(base, "state"), SkillDir: guestSkills})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go server.Serve(l)
	d := fixtureDriver{addr: l.Addr().String()}
	archive, err := snapshot.New(snapshot.NewMemory(), "fixture", snapshot.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	a, err := node.New(node.Config{ID: spec.NodeID, StateDir: t.TempDir(), GuestKey: guestKey, Personal: d, Workers: d, Archive: archive, BundleSource: skillcache.S3Source{Client: artifact}})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	const concurrency = 10
	var requests atomic.Int32
	handler := node.Handler(a, "test-node")
	nodeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/ensure-skill") && requests.Add(1) == concurrency {
			close(counter.contenders)
		}
		handler.ServeHTTP(w, r)
	}))
	defer nodeServer.Close()
	remote, err := node.NewRemote(map[string]string{spec.NodeID: nodeServer.URL}, nodeServer.Client(), "test-node")
	if err != nil {
		t.Fatal(err)
	}
	defer remote.Close()
	if err := remote.Boot(ctx, spec, nil); err != nil {
		t.Fatal(err)
	}
	results := make(chan error, concurrency)
	for range concurrency {
		go func() { results <- remote.EnsureSkillBundle(ctx, spec, digest) }()
	}
	for range concurrency {
		if err := <-results; err != nil {
			t.Fatal("ensure skill", err)
		}
	}
	if err := remote.EnsureSkillBundle(ctx, spec, digest); err != nil {
		t.Fatal(err)
	}
	if got := counter.gets.Load(); got != 1 {
		t.Fatalf("%d object downloads, want 1", got)
	}
	installed := filepath.Join(guestSkills, strings.TrimPrefix(digest, "sha256:"))
	for _, p := range []string{installed, filepath.Join(installed, ".ready"), filepath.Join(installed, path)} {
		fi, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		if fi.Mode().Perm() != 0555 {
			t.Fatalf("installed %s: mode %v", p, fi.Mode())
		}
	}
	body, err := os.ReadFile(filepath.Join(installed, path))
	if err != nil || string(body) != script {
		t.Fatalf("unexpected installed LF script: %v", err)
	}
	client, err := remote.Guest(ctx, spec)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	run := func(id, kind, title, action string) (string, error) {
		var out, diagnostic bytes.Buffer
		q := guestd.ExecRequest{AgentID: "dot-default", AgentVersion: 1, Key: id + "-" + action, SessionID: id, SessionKind: kind, SessionTitle: title,
			Skill: &guestd.BundleCommand{Digest: digest, Name: skill, Path: path, Args: []string{action}}}
		job, err := client.ExecCommand(ctx, q, func(e guestd.Event) error {
			switch e.Stream {
			case "stdout":
				out.Write(e.Data)
			case "stderr":
				diagnostic.Write(e.Data)
			}
			return nil
		})
		if err == nil && job.Status != "SUCCEEDED" {
			err = fmt.Errorf("guest returned %s: %s", job.Status, diagnostic.String())
		}
		return out.String(), err
	}
	const primary = "PRIMARY_DOT"
	const task = "TASK_SUBSESSION"
	for _, session := range []struct{ id, kind, title string }{{"ses_A", primary, "Main"}, {"ses_B", task, "Research"}} {
		go func() {
			cwd, err := run(session.id, session.kind, session.title, "write")
			if err == nil && cwd != filepath.Join(workspace, "sessions", session.id) {
				err = fmt.Errorf("unexpected cwd %q", cwd)
			}
			results <- err
		}()
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	got, err := run("ses_B", task, "Research", "read")
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.SplitN(got, "\n", 3)
	if len(lines) != 3 || lines[0] != `{"session":"ses_B"}` || lines[1] != `{"session":"ses_A"}` {
		t.Fatalf("cross-session read: %q", got)
	}
	var index []struct {
		ID      string    `json:"session_id"`
		Kind    string    `json:"session_kind"`
		Title   string    `json:"title"`
		Updated time.Time `json:"updated_at"`
	}
	if json.Unmarshal([]byte(lines[2]), &index) != nil || len(index) != 2 || index[0].ID != "ses_A" || index[1].ID != "ses_B" ||
		index[0].Kind != primary || index[1].Kind != task || index[0].Title != "Main" || index[1].Title != "Research" || index[0].Updated.IsZero() || index[1].Updated.IsZero() {
		t.Fatalf("invalid session discovery manifest: %s", lines[2])
	}
	// Even direct access to this listener cannot authenticate a different owner's token.
	other := spec
	other.Owner.UserID = "bob"
	otherToken, err := drivers.GuestToken(guestKey, other)
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := guestd.NewClient(spec.InstanceID(), otherToken, func(ctx context.Context) (net.Conn, error) { return d.DialGuest(ctx, spec) })
	if err != nil {
		t.Fatal(err)
	}
	defer foreign.Close()
	if _, err = foreign.ReadFile(ctx, "sessions/ses_A/result.json"); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("foreign credential: %v", err)
	}
}
