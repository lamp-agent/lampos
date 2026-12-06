//go:build linux

package guestd

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func TestGuestBundleStrictUmask(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("requires the dedicated Linux guest daemon UID")
	}
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	// Run the native install and UID 1000 job under the image entrypoint's
	// umask, without changing the mask of any other test or goroutine.
	cmd := exec.CommandContext(t.Context(), "/bin/sh", "-c", `umask 077; exec "$@"`,
		"guestd-test", bin, "-test.run=^Test(BundleCommandExecutesImmutableFileAsGuest|GuestBundleRootPermissions)$")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("guest with umask 077: %v\n%s", err, out)
	}
}

func TestGuestBundleRootPermissions(t *testing.T) {
	state, _ := guestJobDirs(t)
	parent := filepath.Dir(state)
	root := filepath.Join(parent, "skills")
	if _, err := openBundleStore(root, true); err != nil {
		t.Fatal(err)
	}
	expectMode := func(want os.FileMode) {
		t.Helper()
		st, err := os.Stat(root)
		if err != nil {
			t.Fatal(err)
		}
		if st.Mode().Perm() != want {
			t.Fatalf("skill root mode %04o, want %04o", st.Mode().Perm(), want)
		}
	}
	expectMode(0755)
	if err := os.Chmod(root, 0711); err != nil {
		t.Fatal(err)
	}
	if _, err := openBundleStore(root, true); err != nil {
		t.Fatal(err)
	}
	expectMode(0711)
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := openBundleStore(root, true); err == nil {
		t.Fatal("accepted a preexisting root inaccessible to the guest")
	}
	link := filepath.Join(parent, "alias")
	if err := os.Symlink(root, link); err != nil {
		t.Fatal(err)
	}
	if _, err := openBundleStore(link, true); err == nil {
		t.Fatal("accepted a symlink as the skill root")
	}
	expectMode(0700)
	writable := filepath.Join(parent, "shared")
	if err := os.Mkdir(writable, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(writable, 0777); err != nil {
		t.Fatal(err)
	}
	untrusted := filepath.Join(writable, "skills")
	if _, err := openBundleStore(untrusted, true); err == nil {
		t.Fatal("accepted a guest-writable parent")
	}
	if _, err := os.Lstat(untrusted); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("created a skill root below a guest-writable directory: %v", err)
	}
}

func TestBundleCommandExecutesImmutableFileAsGuest(t *testing.T) {
	state, workspace := guestJobDirs(t)
	cfg := Config{InstanceID: "bundle-job", Token: strings.Repeat("a", 40), EnableExec: true, Workspace: workspace,
		StateDir: state, SkillDir: filepath.Join(filepath.Dir(state), "skills")}
	_, c, _, _ := rpcGuest(t, cfg)
	script := `set -eu
test "$(id -u)" = 1000
test ! -w "$0"
test ! -w "$(dirname "$0")"
test ! -w "$(dirname "$(dirname "$0")")"
test ! -w "$(dirname "$(dirname "$(dirname "$0")")")"
printf '%s/%s/' "$1" "$LAMP_SKILL_FORMAT"
cat
`
	digest, data := guestBundleFixture(t, "scripts/probe.sh", script)
	if err := c.EnsureSkillBundle(t.Context(), digest, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	skill := BundleCommand{Digest: digest, Name: "tiny-skill", Path: "scripts/probe.sh",
		Args: []string{"literal value"}, Env: map[string]string{"LAMP_SKILL_FORMAT": "json"}}
	q := ExecRequest{SessionID: "test", AgentID: "dot-default", AgentVersion: 1, Key: "run", Skill: &skill, Stdin: []byte(`{"ok":true}`)}
	var stdout bytes.Buffer
	result, err := c.ExecCommand(t.Context(), q, func(e Event) error {
		if e.Stream == "stdout" {
			stdout.Write(e.Data)
		}
		return nil
	})
	if err != nil || result.Status != "SUCCEEDED" || stdout.String() != `literal value/json/{"ok":true}` {
		t.Fatalf("job=%+v stdout=%q err=%v", result, stdout.String(), err)
	}
	attached, err := c.AttachOrStartJob(t.Context(), q)
	if err != nil || attached.ID != result.ID || attached.Status != "SUCCEEDED" {
		t.Fatal(attached, err)
	}
	override := map[string]any{
		"agent_id": q.AgentID, "agent_version": q.AgentVersion, "session_id": q.SessionID, "idempotency_key": "override",
		"skill": map[string]string{"skill_name": skill.Name, "bundle_digest": digest, "script_rel_path": skill.Path, "language": "python"},
	}
	if err := c.json(t.Context(), "POST", "/v1/jobs", override, &JobReceipt{}); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("guest accepted a caller-selected interpreter", err)
	}
	if _, err := c.GetJob(t.Context(), JobID("override")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("invalid interpreter override created a job", err)
	}
	q.Key = "other"
	skill.Name = "different-skill"
	if _, err := c.AttachOrStartJob(t.Context(), q); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("wrong skill name accepted", err)
	}
	skill.Name = "tiny-skill"
	skill.Env = map[string]string{"PATH": "/user/home"}
	if _, err := c.AttachOrStartJob(t.Context(), q); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("interpreter environment override accepted", err)
	}
	skill.Env = nil
	skill.Path = "SKILL.md"
	if _, err := c.AttachOrStartJob(t.Context(), q); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("guide accepted as executable script", err)
	}
	skill.Path = "scripts/probe.txt"
	if _, err := c.AttachOrStartJob(t.Context(), q); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("unsupported script extension accepted", err)
	}
}

func TestGuestBundleReopenVerifiesPreviouslySealedTree(t *testing.T) {
	state, _ := guestJobDirs(t)
	root := filepath.Join(filepath.Dir(state), "skills")
	b, err := openBundleStore(root, true)
	if err != nil {
		t.Fatal(err)
	}
	digest, data := guestBundleFixture(t, "scripts/start.sh", "true\n")
	if err := b.ensure(t.Context(), digest, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	if _, err := openBundleStore(root, true); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(b.directory(digest), "scripts", "start.sh")
	if err := os.Chmod(p, 0777); err != nil {
		t.Fatal(err)
	}
	if _, err := openBundleStore(root, true); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("unsealed preexisting file was trusted", err)
	}
}
