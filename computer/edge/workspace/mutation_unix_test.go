//go:build unix

package workspace

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/lamp-agent/lampos/api/edge"
)

var readDuringReplace = os.ReadFile

func TestMutationDuringAncestorReplacementStaysContained(t *testing.T) {
	f, _, _ := writable(t)
	outside := t.TempDir()
	sentinel := filepath.Join(outside, "edit")
	if err := os.WriteFile(sentinel, []byte("private"), 0600); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(f.root, "dir")
	parked := filepath.Join(f.root, "moved")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	stop, started, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		var err error
		defer func() { done <- err }()
		for i := 0; ; i++ {
			if err = os.Rename(dir, parked); err == nil {
				err = os.Symlink(outside, dir)
			}
			if i == 0 {
				close(started)
			}
			if err != nil {
				return
			}
			if err = os.Remove(dir); err != nil {
				return
			}
			if err = os.Rename(parked, dir); err != nil {
				return
			}
			select {
			case <-stop:
				return
			default:
			}
		}
	}()
	<-started
	for i := 0; i < 40; i++ {
		q := f.signRequest(edge.Request{Operation: edge.Write, ToolCallID: fmt.Sprint(i), Path: "dir/edit", Content: []byte("inside")})
		_, _ = f.w.Execute(t.Context(), q)
	}
	close(stop)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(sentinel); err != nil || string(b) != "private" {
		t.Fatal("mutation reached outside the mount", err)
	}
}
