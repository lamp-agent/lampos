package guestd

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"

	"github.com/lamp-agent/lampos/computer/snapshot"
)

const archiveComplete = "X-Lamp-Archive-Complete"

// The dispatcher authenticates the host and holds the quiescence lock for
// this entire stream. Read only the two private volume roots.
func (s *Server) exportFrozen(w http.ResponseWriter, r *http.Request) {
	root := filepath.Dir(s.cfg.Workspace)
	if os.Getenv("LAMP_GUEST_FS_FREEZE") != "1" || filepath.Join(root, "workspace") != s.cfg.Workspace || filepath.Join(root, ".lamp-state") != s.cfg.StateDir {
		http.Error(w, "unsupported guest volume layout", 409)
		return
	}
	w.Header().Set("Content-Type", "application/x-tar")
	w.Header().Set("Trailer", archiveComplete)
	if err := snapshot.PackGuest(r.Context(), root, w, snapshot.Limits{MaxBytes: min(s.cfg.WorkspaceQuotaBytes, 5<<30)}); err != nil {
		return
	}
	w.Header().Set(archiveComplete, "1")
}

func (c *Client) ExportFrozen(ctx context.Context, w io.Writer) error {
	res, err := c.do(ctx, "GET", "/v1/archive", nil)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if _, err = io.Copy(w, res.Body); err != nil {
		return err
	}
	if res.Trailer.Get(archiveComplete) != "1" {
		return errors.New("incomplete frozen workspace archive")
	}
	return nil
}
