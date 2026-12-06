//go:build unix

package workspace

import (
	"errors"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
)

func TestEdgeWorkspaceRefusesFIFO(t *testing.T) {
	f := newFixture(t)
	if err := syscall.Mkfifo(filepath.Join(f.root, "pipe"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := f.w.Execute(t.Context(), f.sign(edge.Read, "pipe")); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("fifo", err)
	}
}
