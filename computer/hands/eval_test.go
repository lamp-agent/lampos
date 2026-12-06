package hands

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func TestEvalProbeOverSignedRPC(t *testing.T) {
	verifyEvalRPC(t, NewMock())
}

func TestDockerEvalProbeOverSignedRPC(t *testing.T) {
	if runtime.GOOS != "linux" || os.Getenv("LAMP_TEST_HANDS_DOCKER") != "1" {
		t.Skip("requires local worker and desktop Docker images")
	}
	worker, desktop := os.Getenv("LAMP_TEST_HANDS_WORKER_IMAGE"), os.Getenv("LAMP_TEST_HANDS_DESKTOP_IMAGE")
	if worker == "" {
		worker = "lamp-worker:dev"
	}
	if desktop == "" {
		desktop = "lamp-desktop:dev"
	}
	driver, err := NewDocker(DockerConfig{WorkerImage: worker, DesktopImage: desktop})
	if err != nil {
		t.Fatal(err)
	}
	verifyEvalRPC(t, driver)
}

func verifyEvalRPC(t *testing.T, driver Driver) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	s := fixture(t, driver, Config{HostID: "eval-test-" + freshID(), EnableEval: true})
	keys := testAuthorities(t)
	const session, run = "episode", "trial"
	var revoked atomic.Bool
	var watchAdmission atomic.Bool
	admitted := make(chan struct{}, 1)
	check := func(_ context.Context, owner api.Scope, act identity.Actor) error {
		r, s, epoch := act.RunID, act.SessionID, act.LeaseEpoch
		if revoked.Load() || owner != alice || act.AgentID != api.DefaultAgentID || act.AgentVersion != 1 || r != run || s != session || epoch != 1 {
			return api.ErrForbidden
		}
		if watchAdmission.Swap(false) {
			admitted <- struct{}{}
		}
		return nil
	}
	handler, err := s.SignedHandler(keys[identity.Computerd], check)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewTLSServer(handler)
	defer server.Close()
	client := func(scopes ...string) *wire.Client {
		t.Helper()
		runtime := keys[identity.Runtime]
		workload, err := runtime.MintWorkload(identity.Computerd)
		if err != nil {
			t.Fatal(err)
		}
		grant, err := identity.AgentRootGrant(alice, "dot", session, api.DefaultAgentID, 1, scopes, 0)
		if err != nil {
			t.Fatal(err)
		}
		pass, _, err := runtime.MintAgentPassport(ctx, grant, identity.DelegationSpec{AgentID: api.DefaultAgentID, AgentVersion: 1, DotID: "dot", SessionID: session, RunID: run, LeaseEpoch: 1, Scopes: scopes}, func(ctx context.Context, owner api.Scope, a identity.Actor) error {
			return check(ctx, owner, a)
		})
		if err != nil {
			t.Fatal(err)
		}
		c, err := wire.NewSignedClient(server.URL, func(_ context.Context, _ api.Scope, id string, h http.Header) error {
			h.Set("Authorization", "Bearer "+workload)
			h.Set(wire.SessionHeader, base64.RawURLEncoding.EncodeToString([]byte(id)))
			h.Set(identity.PassportHeader, pass)
			return nil
		}, server.Client())
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	manage := client(wire.ScopeEvalSetup, wire.ScopeEvalClose)
	actuate := client(wire.EvalToolScope("computer_exec"), wire.EvalToolScope("computer_browser_type"))
	read := client(wire.ScopeEvalProbe)
	setup := wire.EvalSetupRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: session, RunID: run, Files: map[string]string{"docs/note.txt": "before", "empty": "", "page.html": `<!DOCTYPE html><html><body><div class="state">Ready <b>now</b></div><input id="entry" type="text"></body></html>`}, Page: "page.html"}
	setup.Directories = []string{"archive", "docs/empty-dir"}
	denied := func(err error) {
		t.Helper()
		if !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("expected denial, got %v", err)
		}
	}
	denied(read.SetupEval(ctx, alice, setup))
	q := wire.ProbeRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: session, RunID: run, Kind: "file_text", Path: "docs/note.txt"}
	_, err = read.Probe(ctx, alice, q)
	denied(err)
	if err = manage.SetupEval(ctx, alice, setup); err != nil {
		t.Fatal(err)
	}
	terminal := client(wire.EvalToolScope("computer_terminal"))
	if out, err := terminal.CandidateProbe(ctx, alice, q); err != nil || out.Value != "before" {
		t.Fatalf("permitted candidate read: %+v, %v", out, err)
	}
	_, err = terminal.Probe(ctx, alice, q)
	denied(err)
	_, err = read.CandidateProbe(ctx, alice, q)
	denied(err)
	dom := q
	dom.Kind, dom.Path, dom.Selector = "dom_text", "", "#entry"
	_, err = terminal.CandidateProbe(ctx, alice, dom)
	denied(err)
	visual := wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: session, RunID: run,
		Action: wire.DesktopSnapshotAction, DesktopSnapshot: &wire.DesktopSnapshotOptions{Width: 128}}
	_, err = read.EvalComputer(ctx, alice, visual)
	denied(err)
	view := client(wire.EvalToolScope("computer_desktop_snapshot"))
	if image, err := view.EvalComputer(ctx, alice, visual); err != nil || visual.ValidateDesktopGUIResult(image) != nil {
		t.Fatalf("authorized evaluation desktop snapshot failed: %v", err)
	}
	visual.SessionID = "other"
	_, err = view.EvalComputer(ctx, alice, visual)
	denied(err)
	visual.SessionID = session
	visual.Action, visual.DesktopSnapshot = "snapshot", nil
	_, err = view.EvalComputer(ctx, alice, visual)
	denied(err)
	probe := func(kind, path, selector string, want wire.ProbeResult) {
		t.Helper()
		out, err := read.Probe(ctx, alice, wire.ProbeRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: session, RunID: run, Kind: kind, Path: path, Selector: selector})
		if err != nil || out != want {
			t.Fatalf("%s(%q,%q) got %+v, %v, want %+v", kind, path, selector, out, err, want)
		}
	}
	probe("file_text", "docs/note.txt", "", wire.ProbeResult{Exists: true, Value: "before"})
	probe("file_exists", "empty", "", wire.ProbeResult{Exists: true})
	probe("command_exit", "docs/note.txt", "", wire.ProbeResult{Exists: true})
	probe("command_exit", "docs", "", wire.ProbeResult{ExitCode: 1})
	probe("command_exit", "unknown/missing", "", wire.ProbeResult{ExitCode: 1})
	probe("file_text", "missing", "", wire.ProbeResult{ExitCode: 1})
	probe("dom_text", "", ".state", wire.ProbeResult{Exists: true, Value: "Ready now"})
	probe("dom_exists", "", "#absent", wire.ProbeResult{ExitCode: 1})
	act := wire.EvalActionRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: session, RunID: run, Action: "write_file", Path: "docs/note.txt", Text: "after"}
	denied(read.EvalAction(ctx, alice, act))
	denied(manage.EvalAction(ctx, alice, act))
	if err = actuate.EvalAction(ctx, alice, act); err != nil {
		t.Fatal(err)
	}
	if err = manage.SetupEval(ctx, alice, setup); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256([]byte("after"))
	probe("file_sha256", "docs/note.txt", "", wire.ProbeResult{Exists: true, Value: hex.EncodeToString(digest[:])})
	rename := wire.EvalActionRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: session, RunID: run, Action: "rename_directory", Path: "docs", Destination: "archive/notes"}
	denied(read.EvalAction(ctx, alice, rename))
	for _, dest := range []string{"archive", "empty", "docs/inside", "../outside", "missing/notes"} {
		bad := rename
		bad.Destination = dest
		if err := actuate.EvalAction(ctx, alice, bad); !errors.Is(err, api.ErrInvalid) {
			t.Fatalf("rename to %q: %v", dest, err)
		}
	}
	if err := actuate.EvalAction(ctx, alice, rename); err != nil {
		t.Fatal(err)
	}
	probe("directory_exists", "docs", "", wire.ProbeResult{ExitCode: 1})
	probe("directory_exists", "empty", "", wire.ProbeResult{ExitCode: 1})
	probe("directory_exists", "archive/notes/empty-dir", "", wire.ProbeResult{Exists: true})
	probe("file_exists", "archive/notes", "", wire.ProbeResult{ExitCode: 1})
	probe("file_text", "archive/notes/note.txt", "", wire.ProbeResult{Exists: true, Value: "after"})
	act = wire.EvalActionRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: session, RunID: run, Action: "type", Selector: "#entry", Text: "typed"}
	if err = actuate.EvalAction(ctx, alice, act); err != nil {
		t.Fatal(err)
	}
	probe("dom_text", "", "#entry", wire.ProbeResult{Exists: true, Value: "typed"})
	_, err = read.Probe(ctx, bob, q)
	denied(err)
	cross := q
	cross.RunID = "other"
	_, err = read.Probe(ctx, alice, cross)
	denied(err)
	cross = q
	cross.SessionID = "other"
	_, err = read.Probe(ctx, alice, cross)
	denied(err)
	_, err = manage.Probe(ctx, alice, q)
	denied(err)
	// Revoke after the request's admission check, while it is waiting for
	// another actor that holds this workspace's execution gate.
	_, release, err := s.acquireEval(ctx, alice, session, run, useEval)
	if err != nil {
		t.Fatal(err)
	}
	watchAdmission.Store(true)
	result := make(chan error, 1)
	go func() { _, err := read.Probe(ctx, alice, q); result <- err }()
	select {
	case <-admitted:
	case <-ctx.Done():
		release()
		t.Fatal(ctx.Err())
	}
	revoked.Store(true)
	release()
	select {
	case err := <-result:
		denied(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_, err = read.Probe(ctx, alice, q)
	denied(err)
	revoked.Store(false)
	invalid := q
	invalid.Path = "../elsewhere"
	_, err = read.Probe(ctx, alice, invalid)
	if !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("invalid path: %v", err)
	}
	invalid = q
	invalid.Kind = "execute"
	_, err = read.Probe(ctx, alice, invalid)
	if !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("invalid getter: %v", err)
	}
	if err = manage.CloseEval(ctx, alice, session, run); err != nil {
		t.Fatal(err)
	}
	// A lost close acknowledgement can be retried after the sandbox is gone.
	if err := manage.CloseEval(ctx, alice, session, run); err != nil {
		t.Fatal(err)
	}
	_, err = read.Probe(ctx, alice, q)
	denied(err)
}

func TestEvalDirectoryLayoutLimits(t *testing.T) {
	p := strings.Repeat("x/", wire.MaxEvalDirectoryDepth)
	if err := validateEvalSetup(wire.EvalSetupRequest{Files: map[string]string{p + "leaf": "ok"}}); err != nil {
		t.Fatal(err)
	}
	for _, q := range []wire.EvalSetupRequest{
		{Directories: []string{"."}},
		{Directories: []string{p + "too-deep"}},
		{Files: map[string]string{p + "extra/file": "x"}},
		{Directories: []string{"a/child"}, Files: map[string]string{"a": "x"}},
		{Files: map[string]string{"a": "x", "a/file": "y"}},
	} {
		if !errors.Is(validateEvalSetup(q), api.ErrInvalid) {
			t.Fatal("accepted invalid layout", q.Directories)
		}
	}
	wide := wire.EvalSetupRequest{}
	for i := 0; i <= wire.MaxEvalDirectories/2; i++ {
		wide.Directories = append(wide.Directories, fmt.Sprintf("d%d/leaf", i))
	}
	if !errors.Is(validateEvalSetup(wide), api.ErrInvalid) {
		t.Fatal("unbounded implicit parents")
	}
	a := wire.EvalSetupRequest{Directories: []string{"left", "right"}}
	b := wire.EvalSetupRequest{Directories: []string{"right", "left"}}
	if evalSetupHash(a) != evalSetupHash(b) {
		t.Fatal("equivalent directory sets have different retry identities")
	}
}

func TestEvalIsolationAndLifecycle(t *testing.T) {
	ctx := context.Background()
	m := NewMock()
	s := fixture(t, m, Config{EnableEval: true, MaxDesktops: 2})
	a := wire.EvalSetupRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: "s", RunID: "r", Files: map[string]string{"v": "alice"}}
	b := a
	b.Files = map[string]string{"v": "bob"}
	if err := s.SetupEval(ctx, alice, a); err != nil {
		t.Fatal(err)
	}
	if err := s.SetupEval(ctx, bob, b); err != nil {
		t.Fatal(err)
	}
	q := wire.ProbeRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: "s", RunID: "r", Kind: "file_text", Path: "v"}
	for _, tc := range []struct {
		owner api.Scope
		text  string
	}{{alice, "alice"}, {bob, "bob"}} {
		v, err := s.Probe(ctx, tc.owner, q)
		if err != nil || v.Value != tc.text {
			t.Fatalf("scope %v %v", v, err)
		}
	}
	if err := s.SetupEval(ctx, alice, b); !errors.Is(err, api.ErrConflict) {
		t.Fatal(err)
	}
	third := a
	third.RunID = "other"
	if err := s.SetupEval(ctx, alice, third); !errors.Is(err, ErrCapacity) {
		t.Fatal(err)
	}
	s.reapEval(time.Now().Add(24*time.Hour), false)
	if err := s.SetupEval(ctx, alice, third); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Probe(ctx, alice, q); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	if err := fixture(t, NewMock(), Config{}).SetupEval(ctx, alice, a); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	for _, source := range []string{`<script></script>`, `<img src="https://example.invalid/image">`, `<input onclick="noop()">`} {
		bad := wire.EvalSetupRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: "s", RunID: "other", Files: map[string]string{"page": source}, Page: "page"}
		if err := s.SetupEval(ctx, alice, bad); !errors.Is(err, api.ErrInvalid) {
			t.Fatalf("unsupported markup accepted: %v", err)
		}
	}
}
