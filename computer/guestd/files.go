package guestd

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
)

var errQuota = errors.New("guest workspace quota exceeded")

type FileInfo struct {
	Path      string    `json:"path"`
	Directory bool      `json:"directory"`
	Size      int64     `json:"size"`
	Modified  time.Time `json:"modified"`
}

func filePath(p string) bool {
	// Daemon-owned browser evidence is available only through the scoped RPC.
	first, _, _ := strings.Cut(p, "/")
	if strings.EqualFold(strings.TrimRight(first, ". "), ".lamp") {
		return false
	}
	return len(p) > 0 && len(p) <= 1024 && p != "." && fs.ValidPath(p) && !strings.ContainsAny(p, "\\:\x00") && strings.Count(p, "/") < 32 && !strings.ContainsFunc(p, func(r rune) bool { return r < 32 || r == 127 })
}
func (s *Server) checkPath(p string, parents bool) error {
	if !filePath(p) {
		return api.ErrInvalid
	}
	if parents {
		p = path.Dir(p)
	}
	for ; p != "."; p = path.Dir(p) {
		i, err := s.root.Lstat(p)
		if err != nil {
			return err
		}
		if i.Mode()&fs.ModeSymlink != 0 || !(i.IsDir() || i.Mode().IsRegular()) || (!i.IsDir() && !singleLink(i)) {
			return api.ErrForbidden
		}
	}
	return nil
}
func (s *Server) stat(w http.ResponseWriter, r *http.Request) {
	p := r.URL.Query().Get("path")
	if err := s.checkPath(p, false); err != nil {
		writeError(w, err)
		return
	}
	i, err := s.root.Lstat(p)
	if err != nil {
		writeError(w, err)
		return
	}
	if !i.IsDir() && (!i.Mode().IsRegular() || !singleLink(i)) {
		writeError(w, api.ErrForbidden)
		return
	}
	writeJSON(w, FileInfo{p, i.IsDir(), i.Size(), i.ModTime().UTC()})
}
func (s *Server) files(w http.ResponseWriter, r *http.Request) {
	p := r.URL.Query().Get("path")
	if !filePath(p) {
		writeError(w, api.ErrInvalid)
		return
	}
	defer s.beginActivity()()
	if r.Method == http.MethodPut {
		s.filesMu.Lock()
		defer s.filesMu.Unlock()
		if err := s.writeFile(r, p); err != nil {
			writeError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if err := s.checkPath(p, false); err != nil {
		writeError(w, err)
		return
	}
	f, err := s.root.OpenFile(p, os.O_RDONLY|safeReadFlags(), 0)
	if err != nil {
		writeError(w, err)
		return
	}
	defer f.Close()
	i, err := f.Stat()
	if err != nil {
		writeError(w, err)
		return
	}
	if !i.Mode().IsRegular() || !singleLink(i) {
		writeError(w, api.ErrForbidden)
		return
	}
	if i.Size() > s.cfg.WorkspaceQuotaBytes {
		writeError(w, errQuota)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	// HTTP clients see a premature EOF if another process truncates the file.
	w.Header().Set("Content-Length", strconv.FormatInt(i.Size(), 10))
	_, _ = io.CopyN(w, f, i.Size())
}
func (s *Server) writeFile(r *http.Request, p string) error {
	// Only guestd creates the managed session and agent directory entries.
	parentName := path.Dir(p)
	if strings.EqualFold(p, "sessions") || strings.EqualFold(parentName, "sessions") || strings.EqualFold(p, "agents") || strings.EqualFold(parentName, "agents") {
		return api.ErrForbidden
	}
	if err := s.checkPath(p, true); err != nil {
		return err
	}
	if i, err := s.root.Lstat(p); err == nil {
		if !i.Mode().IsRegular() || !singleLink(i) {
			return api.ErrForbidden
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	available, err := s.availableQuota(r.Context(), p)
	if err != nil {
		return err
	}
	if available < 0 || r.ContentLength > available {
		return errQuota
	}
	tmp, err := os.CreateTemp(s.cfg.StateDir, ".upload-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	n, err := io.Copy(tmp, io.LimitReader(r.Body, available))
	if err != nil {
		return err
	}
	if n == available {
		var extra [1]byte
		n, err := io.ReadFull(r.Body, extra[:])
		if n != 0 {
			return errQuota
		}
		if err != io.EOF {
			return err
		}
	}
	if err = assignWorkspaceFile(tmp, s.cfg.EnableExec); err != nil {
		return err
	}
	if err = tmp.Sync(); err != nil {
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	parent, err := s.root.OpenRoot(path.Dir(p))
	if err != nil {
		return err
	}
	defer parent.Close()
	// Verify the opened parent too. A concurrent rename of a user-owned
	// parent between validation and OpenRoot must not publish over the index.
	if s.sessions != nil {
		dest, err := parent.Stat(".")
		if err != nil {
			return err
		}
		for _, dir := range []*os.File{s.sessions.parent, s.sessions.agents} {
			reserved, err := dir.Stat()
			if err != nil {
				return err
			}
			if os.SameFile(dest, reserved) {
				return api.ErrForbidden
			}
		}
	}
	return publishFile(tmp.Name(), parent, path.Base(p))
}

func (s *Server) availableQuota(ctx context.Context, p string) (int64, error) {
	available := s.cfg.WorkspaceQuotaBytes
	count := 0
	err := fs.WalkDir(s.root.FS(), ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err = ctx.Err(); err != nil {
			return err
		}
		count++
		if count > 100000 || strings.Count(name, "/") > 64 {
			return errQuota
		}
		if d.Type().IsRegular() && name != p {
			i, err := d.Info()
			if err != nil {
				return err
			}
			if i.Size() > available {
				return errQuota
			}
			available -= i.Size()
		}
		return nil
	})
	return available, err
}
