//go:build linux

package images_test

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// Exercise the same privileged personal-volume entry points as standalone Docker.
func TestStandaloneSessionInitializationAndSelectivePurge(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("requires python3 from the Linux image")
	}
	script, err := filepath.Abs("session.py")
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	if os.Geteuid() != 0 {
		t.Skip("requires root personal-volume administration")
	}
	write := func(path, data string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(root, path), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	run := func(wantSuccess bool, call string, args ...string) {
		t.Helper()
		program := "import runpy,sys; module=runpy.run_path(sys.argv[1]); module[sys.argv[2]](sys.argv[3],sys.argv[4:]) if sys.argv[2]=='personal' else module[sys.argv[2]](sys.argv[3])"
		argv := append([]string{"-I", "-c", program, script, call, root}, args...)
		out, err := exec.CommandContext(t.Context(), python, argv...).CombinedOutput()
		if (err == nil) != wantSuccess {
			t.Fatalf("%s returned %v: %s", call, err, out)
		}
	}
	check := func(path, want string) {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(root, path))
		if err != nil || string(data) != want {
			t.Fatal(path, string(data), err)
		}
	}
	run(true, "initialize_personal")
	run(true, "personal", "--create-personal", "ses_A", "dot-default", "1", "TASK_SUBSESSION", "A")
	run(true, "personal", "--create-personal", "ses_B", "dot-default", "1", "TASK_SUBSESSION", "B")
	run(false, "personal", "--prepare-personal", "", "dot-default", "1", "", "")
	write("browser-profile/Cookies", "preserve")
	run(true, "initialize_personal")
	check("browser-profile/Cookies", "preserve")
	write("sessions/ses_A/note", "discard")
	write("sessions/ses_B/note", "sibling")
	write("shared/note", "shared")
	if err := os.Symlink(filepath.Join(root, "shared"), filepath.Join(root, "sessions", "ses_A", "link")); err != nil {
		t.Fatal(err)
	}
	run(true, "personal", "--purge-personal", "ses_A")
	run(true, "personal", "--purge-personal", "ses_A")
	run(false, "personal", "--create-personal", "ses_A", "dot-default", "1", "TASK_SUBSESSION", "A")
	if _, err := os.Stat(filepath.Join(root, "sessions", "ses_A")); !os.IsNotExist(err) {
		t.Fatal("purged session still visible", err)
	}
	check("shared/note", "shared")
	check("sessions/ses_B/note", "sibling")
	index, err := os.ReadFile(filepath.Join(root, "sessions", "index.json"))
	var rows []struct {
		Session string `json:"session_id"`
	}
	if err != nil || json.Unmarshal(index, &rows) != nil || len(rows) != 1 || rows[0].Session != "ses_B" {
		t.Fatal("incorrect surviving index", string(index), err)
	}
}
func TestStandaloneAgentNamespaceRefusesAnOccupiedName(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("directory initialization requires the guest administration UID")
	}
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("requires python3")
	}
	script, err := filepath.Abs("session.py")
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	target := filepath.Join(root, "existing")
	if err := os.Mkdir(target, 0700); err != nil {
		t.Fatal(err)
	}
	reserved := filepath.Join(root, "agents")
	run := func() error {
		program := "import os,runpy,sys; base=os.open(sys.argv[2],os.O_DIRECTORY); runpy.run_path(sys.argv[1])['initialize_agents'](base)"
		return exec.CommandContext(t.Context(), python, "-I", "-c", program, script, root).Run()
	}
	if err := os.Symlink(target, reserved); err != nil {
		t.Fatal(err)
	}
	if run() == nil {
		t.Fatal("accepted an existing symlink for the agent namespace")
	}
	if link, err := os.Readlink(reserved); err != nil || link != target {
		t.Fatal("changed existing link", link, err)
	}
	if err := os.Remove(reserved); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(reserved, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chown(reserved, 1000, 1000); err != nil {
		t.Fatal(err)
	}
	if run() == nil {
		t.Fatal("accepted a user-owned namespace parent")
	}
}
