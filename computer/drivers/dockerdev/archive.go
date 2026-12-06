package dockerdev

import (
	"archive/tar"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/snapshot"
)

// Rewrite the two portable roots into a fresh volume. Reject links and
// device files, and assign ownership from the trusted root rather than
// restoring IDs or elevated mode bits from a tenant's archive.
func workspaceTar(ctx context.Context, dst io.Writer, src io.Reader, limit int64, fromDocker bool, diskID, policy string) error {
	w := tar.NewWriter(dst)
	for _, dir := range []string{"workspace", ".lamp-state"} {
		uid := 0
		if dir == "workspace" {
			uid = 1000
		}
		if err := w.WriteHeader(&tar.Header{Name: dir + "/", Typeflag: tar.TypeDir, Mode: 0700, Uid: uid, Gid: uid}); err != nil {
			return err
		}
	}
	if src == nil {
		if err := w.WriteHeader(&tar.Header{Name: ".lamp-state/egress-policy", Typeflag: tar.TypeReg, Mode: 0600, Size: int64(len(policy))}); err != nil {
			return err
		}
		if _, err := io.WriteString(w, policy); err != nil {
			return err
		}
		return w.Close()
	}
	r, err := snapshot.NewTarReader(ctx, src, snapshot.Limits{MaxBytes: min(limit, 5<<30)})
	if err != nil {
		return err
	}
	seen := map[string]bool{}
	var size int64
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		h, err := r.Next()
		if errors.Is(err, io.EOF) {
			if !seen[".lamp-state/instance"] {
				return fmt.Errorf("%w: missing workspace owner binding", api.ErrForbidden)
			}
			if policy != "none" && !seen[".lamp-state/egress-policy"] {
				return fmt.Errorf("%w: missing filtered egress policy binding", api.ErrForbidden)
			}
			return w.Close()
		}
		if err != nil {
			return err
		}
		p := strings.TrimPrefix(strings.TrimSuffix(h.Name, "/"), "./")
		if p == "." && h.Typeflag == tar.TypeDir {
			continue
		}
		if fromDocker {
			if p == "lamp" && h.Typeflag == tar.TypeDir {
				continue
			}
			p = strings.TrimPrefix(p, "lamp/")
			if p == "workspace" && h.Typeflag == tar.TypeDir {
				h.Mode &^= 01000 // restored by guestd before unprivileged processes start
			}
			if h.Typeflag == tar.TypeSymlink && snapshot.ChromiumRuntimeLink(p) {
				if seen[p] || len(seen) >= 100000 || h.Size != 0 {
					return api.ErrInvalid
				}
				seen[p] = true
				continue
			}
		}
		root, _, child := strings.Cut(p, "/")
		if !fs.ValidPath(p) || strings.ContainsAny(p, "\\:\x00") || (root != "workspace" && root != ".lamp-state") || h.Mode&07000 != 0 || (h.Typeflag != tar.TypeReg && h.Typeflag != tar.TypeDir) || h.Size < 0 || h.Size > limit-size || len(seen) >= 100000 || seen[p] {
			return fmt.Errorf("%w: invalid workspace archive entry", api.ErrInvalid)
		}
		seen[p] = true
		if !child {
			if h.Typeflag != tar.TypeDir {
				return api.ErrInvalid
			}
			continue
		}
		// Retain the stable owner/sandbox binding and replay receipts.
		// Partial uploads belong only to the old physical instance.
		if p == ".lamp-state/session-index-v1.json" && (h.Typeflag != tar.TypeReg || h.Size > 16<<20) {
			return api.ErrInvalid
		}
		tree, _, _ := strings.Cut(strings.TrimPrefix(p, ".lamp-state/"), "/")
		if root == ".lamp-state" && p != ".lamp-state/instance" && p != ".lamp-state/egress-policy" && p != ".lamp-state/session-index-v1.json" && tree != "jobs" && tree != "shadow-cas" && tree != "snapshot-receipts" {
			size += h.Size
			continue
		}
		if h.Typeflag == tar.TypeDir && h.Size != 0 {
			return api.ErrInvalid
		}
		size += h.Size
		header := &tar.Header{Name: p, Mode: h.Mode & 0777, Typeflag: h.Typeflag, Size: h.Size, ModTime: h.ModTime}
		if root == "workspace" && !snapshot.PrivateGuestPath(p) {
			header.Uid, header.Gid = 1000, 1000
		} else {
			header.Mode &= 0700
		}
		if err := w.WriteHeader(header); err != nil {
			return err
		}
		if p == ".lamp-state/instance" || p == ".lamp-state/egress-policy" {
			want := diskID
			if p == ".lamp-state/egress-policy" {
				want = policy
			}
			if h.Typeflag != tar.TypeReg || h.Size != int64(len(want)) {
				return api.ErrForbidden
			}
			b, err := io.ReadAll(io.LimitReader(r, h.Size))
			if err != nil {
				return err
			}
			if string(b) != want {
				return fmt.Errorf("%w: mismatched workspace binding %s", api.ErrForbidden, p)
			}
			if _, err = w.Write(b); err != nil {
				return err
			}
			continue
		}
		if _, err := io.CopyN(w, r, h.Size); err != nil {
			return err
		}
	}
}

func (d *Driver) importTar(ctx context.Context, id string, src io.Reader, limit int64, diskID, policy string) error {
	r, w := io.Pipe()
	done := make(chan error, 1)
	go func() {
		err := workspaceTar(ctx, w, src, limit, false, diskID, policy)
		w.CloseWithError(err)
		done <- err
	}()
	resp, err := d.request(ctx, "PUT", "/containers/"+id+"/archive?path=%2Fhome%2Flamp&noOverwriteDirNonDir=1", r, "application/x-tar")
	r.Close()
	if resp != nil {
		resp.Close()
	}
	return errors.Join(err, <-done)
}
