//go:build !windows

package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestPrivateCredentialModes(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "device")
	if err := prepareDirectory(dir); err != nil {
		t.Fatal(err)
	}
	if err := savePrivate(dir, "key.json", "test-value"); err != nil {
		t.Fatal(err)
	}
	var got string
	if err := readPrivate(dir, "key.json", &got); err != nil || got != "test-value" {
		t.Fatalf("owner cannot reopen credential: %v", err)
	}
	if err := os.Chmod(filepath.Join(dir, "key.json"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := readPrivate(dir, "key.json", &got); err == nil {
		t.Fatal("accepted a public key file")
	}
}
