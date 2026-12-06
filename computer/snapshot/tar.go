// Package snapshot transfers portable, owner-scoped workspace archives.
package snapshot

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"golang.org/x/text/unicode/norm"
)

type Limits struct {
	MaxBytes, MaxCompressedBytes, MaxFileBytes int64
	MaxEntries                                 int
}

func (l Limits) bounded() (Limits, error) {
	if l.MaxBytes == 0 {
		l.MaxBytes = 1 << 30
	}
	if l.MaxCompressedBytes == 0 {
		l.MaxCompressedBytes = (1 << 30) + (16 << 20)
	}
	if l.MaxFileBytes == 0 {
		l.MaxFileBytes = l.MaxBytes
	}
	if l.MaxEntries == 0 {
		l.MaxEntries = 100000
	}
	if l.MaxBytes < 1 || l.MaxBytes > 5<<30 || l.MaxCompressedBytes < 1 || l.MaxCompressedBytes > 5<<30 || l.MaxFileBytes < 1 || l.MaxFileBytes > l.MaxBytes || l.MaxEntries < 1 || l.MaxEntries > 100000 {
		return Limits{}, fmt.Errorf("%w: invalid snapshot limits", api.ErrInvalid)
	}
	return l, nil
}

var errArchive = fmt.Errorf("%w: invalid workspace archive", api.ErrInvalid)
var errLimit = fmt.Errorf("%w: workspace exceeds snapshot limit", api.ErrInvalid)

// Include per-entry header, alignment and PAX metadata in the decompression limit.
func (l Limits) tarLimit() int64 { return l.MaxBytes + int64(l.MaxEntries)*4096 + (1 << 20) }

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

type member struct {
	name          string
	dir, explicit bool
}
type members struct {
	byName  map[string]member
	entries int
	bytes   int64
	limits  Limits
}

func inventory(l Limits) *members { return &members{byName: map[string]member{}, limits: l} }

func safeName(name string, dir bool) (string, error) {
	if dir && (name == "." || name == "./") {
		return ".", nil
	}
	name = strings.TrimPrefix(name, "./")
	if dir {
		name = strings.TrimSuffix(name, "/")
	}
	if !fs.ValidPath(name) || name == "." || len(name) > 1024 || strings.Count(name, "/") >= 64 {
		return "", errArchive
	}
	for _, s := range strings.Split(name, "/") {
		if len(s) > 255 || strings.HasSuffix(s, ".") || strings.HasSuffix(s, " ") || strings.ContainsAny(s, "\\:<>\"|?*") || strings.IndexFunc(s, func(r rune) bool { return r < 32 || r == 127 }) >= 0 {
			return "", errArchive
		}
		base, _, _ := strings.Cut(s, ".")
		base = strings.ToUpper(strings.TrimRight(base, " "))
		if base == "CON" || base == "PRN" || base == "AUX" || base == "NUL" || base == "CONIN$" || base == "CONOUT$" {
			return "", errArchive
		}
		if strings.HasPrefix(base, "COM") || strings.HasPrefix(base, "LPT") {
			r, n := utf8.DecodeRuneInString(base[3:])
			if n == len(base)-3 && (r >= '0' && r <= '9' || strings.ContainsRune("¹²³", r)) {
				return "", errArchive
			}
		}
	}
	return name, nil
}

func (m *members) add(h *tar.Header) (*tar.Header, error) {
	dir := h.Typeflag == tar.TypeDir
	if !dir && h.Typeflag != tar.TypeReg && h.Typeflag != tar.TypeRegA || h.Linkname != "" || h.Mode < 0 || h.Mode&07000 != 0 || h.Size < 0 || dir && h.Size != 0 {
		return nil, errArchive
	}
	for key := range h.PAXRecords {
		if strings.HasPrefix(key, "GNU.sparse") || strings.HasPrefix(key, "SCHILY.") {
			return nil, errArchive
		}
	}
	name, err := safeName(h.Name, dir)
	if err != nil {
		return nil, err
	}
	m.entries++
	if m.entries > m.limits.MaxEntries || h.Size > m.limits.MaxFileBytes || h.Size > m.limits.MaxBytes-m.bytes {
		return nil, errLimit
	}
	m.bytes += h.Size
	parts := strings.Split(name, "/")
	for i := range parts {
		p := strings.Join(parts[:i+1], "/")
		key := norm.NFC.String(strings.ToLower(p))
		last := i == len(parts)-1
		old, ok := m.byName[key]
		wantDir := !last || dir
		if ok && (old.name != p || old.dir != wantDir || last && old.explicit) {
			return nil, errArchive
		}
		m.byName[key] = member{name: p, dir: wantDir, explicit: old.explicit || last}
	}
	if len(m.byName) > m.limits.MaxEntries {
		return nil, errLimit
	}
	kind := byte(tar.TypeReg)
	if dir {
		kind = tar.TypeDir
	}
	return &tar.Header{Name: name, Typeflag: kind, Size: h.Size, Mode: h.Mode & 0777, ModTime: h.ModTime, Format: tar.FormatPAX}, nil
}

type counted struct {
	io.Reader
	n int64
}

func (r *counted) Read(p []byte) (int, error) { n, e := r.Reader.Read(p); r.n += int64(n); return n, e }

// archive/tar accepts a missing end marker and hides PAX records from Next.
// Require two actual zero blocks at the end of the final header read.
type tarMarker struct {
	input    io.Reader
	inHeader bool
	zeros    int64
}

func (r *tarMarker) Read(p []byte) (int, error) {
	n, err := r.input.Read(p)
	if r.inHeader {
		nonzero := len(bytes.TrimRight(p[:n], "\x00"))
		if nonzero > 0 {
			r.zeros = 0
		}
		r.zeros += int64(n - nonzero)
	}
	return n, err
}

// TarReader exposes raw tar entries and requires a complete bounded stream.
// A successful EOF follows two terminating zero blocks and valid trailing
// padding. Callers validate permitted members and paths for their own format.
type TarReader struct {
	ctx    context.Context
	raw    *counted
	marker *tarMarker
	tar    *tar.Reader
	limit  int64
	done   bool
}

func NewTarReader(ctx context.Context, src io.Reader, limits Limits) (*TarReader, error) {
	if src == nil {
		return nil, errArchive
	}
	l, err := limits.bounded()
	if err != nil {
		return nil, err
	}
	limit := l.tarLimit()
	raw := &counted{Reader: io.LimitReader(contextReader{ctx, src}, limit+1)}
	marker := &tarMarker{input: raw}
	return &TarReader{ctx: ctx, raw: raw, marker: marker, tar: tar.NewReader(marker), limit: limit}, nil
}

func (r *TarReader) Read(p []byte) (int, error) { return r.tar.Read(p) }

func (r *TarReader) Next() (*tar.Header, error) {
	if r.done {
		return nil, io.EOF
	}
	if err := r.ctx.Err(); err != nil {
		return nil, err
	}
	// Some consumers omit private transient files. Data skipped between
	// members must never count towards the terminal header's zero blocks.
	if _, err := io.Copy(io.Discard, r.tar); err != nil {
		return nil, err
	}
	r.marker.inHeader = true
	r.marker.zeros = 0
	h, err := r.tar.Next()
	r.marker.inHeader = false
	if r.raw.n > r.limit {
		return nil, errLimit
	}
	if err != io.EOF {
		if err != nil && r.ctx.Err() != nil {
			return nil, r.ctx.Err()
		}
		if errors.Is(err, tar.ErrHeader) || errors.Is(err, tar.ErrInsecurePath) {
			return nil, fmt.Errorf("%w: malformed tar", errArchive)
		}
		return h, err
	}
	if r.marker.zeros < 1024 {
		return nil, io.ErrUnexpectedEOF
	}
	var tail [8192]byte
	for {
		n, err := r.raw.Read(tail[:])
		if r.raw.n > r.limit {
			return nil, errLimit
		}
		if len(bytes.Trim(tail[:n], "\x00")) != 0 {
			return nil, errArchive
		}
		if err == io.EOF {
			if err := r.ctx.Err(); err != nil {
				return nil, err
			}
			r.done = true
			return nil, io.EOF
		}
		if err != nil {
			return nil, err
		}
	}
}

func visitTar(ctx context.Context, src io.Reader, l Limits, visit func(*tar.Header, io.Reader) error) error {
	t, err := NewTarReader(ctx, src, l)
	if err != nil {
		return err
	}
	m := inventory(l)
	for {
		h, err := t.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		clean, err := m.add(h)
		if err != nil {
			return err
		}
		if clean.Name != "." {
			if err := visit(clean, t); err != nil {
				return err
			}
		}
	}
}

func cleanTar(ctx context.Context, src io.Reader, dst io.Writer, l Limits) error {
	t := tar.NewWriter(dst)
	err := visitTar(ctx, src, l, func(h *tar.Header, r io.Reader) error {
		if err := t.WriteHeader(h); err != nil {
			return err
		}
		_, err := io.CopyN(t, r, h.Size)
		return err
	})
	if err != nil {
		return err
	}
	return errors.Join(ctx.Err(), t.Close())
}
