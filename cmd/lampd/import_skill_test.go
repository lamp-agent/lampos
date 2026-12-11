package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestImportSkillCommand(t *testing.T) {
	var stdout, stderr bytes.Buffer
	run := func(args ...string) int {
		stdout.Reset()
		stderr.Reset()
		return runImportSkill(args, &stdout, &stderr)
	}
	src := filepath.Join(t.TempDir(), "Daily Notes")
	if err := os.Mkdir(src, 0700); err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(src, "SKILL.md")
	if err := os.WriteFile(source, []byte("---\ndescription: Daily notes\nallowed-tools: Read\n---\nSummarize the day."), 0600); err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(t.TempDir(), "skills")
	if code := run(src, "--out", dest); code != 0 {
		t.Fatalf("directory import: %d, %s", code, &stderr)
	}
	expected := filepath.Join(dest, "daily-notes", "SKILL.md")
	if !strings.Contains(stdout.String(), expected) {
		t.Fatalf("missing imported path: %s", &stdout)
	}
	if code := run(source, "--out", dest); code != 1 || !strings.Contains(stderr.String(), "--overwrite") {
		t.Fatalf("duplicate import: %d, %s", code, &stderr)
	}
	if err := os.WriteFile(source, []byte("---\nname: Daily Notes\ndescription: Daily notes\n---\nRecord the highlights."), 0600); err != nil {
		t.Fatal(err)
	}
	if code := run(source, "--out", dest, "--overwrite"); code != 0 {
		t.Fatalf("file import: %d, %s", code, &stderr)
	}
	if b, err := os.ReadFile(expected); err != nil || !strings.Contains(string(b), "Record the highlights.") {
		t.Fatalf("missing replacement: %v", err)
	}
	if code := run(source, "unexpected"); code != 2 || !strings.Contains(stderr.String(), "usage:") {
		t.Fatalf("unexpected positional arg: %d, %s", code, &stderr)
	}
}
