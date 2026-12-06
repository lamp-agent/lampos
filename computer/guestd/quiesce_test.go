package guestd

import (
	"net/http/httptest"
	"testing"
)

func TestFilesystemFreezeRequiresExplicitDedicatedGuestVolume(t *testing.T) {
	s := &Server{cfg: Config{Workspace: t.TempDir(), StateDir: t.TempDir()}}
	t.Setenv("LAMP_GUEST_FS_FREEZE", "")
	if err := s.freezeFS(true); err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	s.exportFrozen(w, httptest.NewRequest("GET", "/v1/archive", nil))
	if w.Code != 409 {
		t.Fatal("unenforced filesystem freeze exported data")
	}
	t.Setenv("LAMP_GUEST_FS_FREEZE", "1")
	if err := s.freezeFS(true); err == nil {
		t.Fatal("workspace outside guest volume admitted")
	}
}
