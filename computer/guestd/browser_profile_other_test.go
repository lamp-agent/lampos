//go:build !linux

package guestd

import (
	"os/exec"
	"testing"
)

func chromiumTestProfile(t *testing.T, _ *exec.Cmd) string { return t.TempDir() }
