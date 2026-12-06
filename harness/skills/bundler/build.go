// Package bundler encodes deterministic content-addressed archives of registered skills.
package bundler

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/skillbundle"
)

type Bundle struct {
	Digest string
	Data   []byte
}

// Build accepts the declared resource files from one trusted package snapshot.
func Build(ctx context.Context, name string, files map[string]string) (Bundle, error) {
	if !skillbundle.ValidName(name) {
		return Bundle{}, fmt.Errorf("%w: invalid skill name", api.ErrInvalid)
	}
	names := slices.Sorted(maps.Keys(files))
	if err := skillbundle.ValidatePaths(names); err != nil {
		return Bundle{}, fmt.Errorf("%w: %w", api.ErrInvalid, err)
	}
	var buf bytes.Buffer
	z := gzip.NewWriter(&buf)
	z.Name = name
	archive := tar.NewWriter(z)
	total := 0
	for _, p := range names {
		if err := ctx.Err(); err != nil {
			return Bundle{}, err
		}
		content := files[p]
		total += len(content)
		if len(content) > skillbundle.MaxFile || total > skillbundle.MaxExpanded {
			return Bundle{}, fmt.Errorf("%w: oversized skill", api.ErrInvalid)
		}
		content = CanonicalFile(p, content)
		hdr := &tar.Header{Name: p, Mode: skillbundle.Mode(p), Size: int64(len(content)), Typeflag: tar.TypeReg, ModTime: time.Unix(0, 0), Format: tar.FormatUnknown}
		if err := archive.WriteHeader(hdr); err != nil {
			return Bundle{}, fmt.Errorf("encode skill file: %w", err)
		}
		if _, err := io.WriteString(archive, content); err != nil {
			return Bundle{}, err
		}
	}
	if err := archive.Close(); err != nil {
		return Bundle{}, err
	}
	if err := z.Close(); err != nil {
		return Bundle{}, err
	}
	if buf.Len() > skillbundle.MaxCompressed {
		return Bundle{}, fmt.Errorf("%w: oversized archive", api.ErrInvalid)
	}
	data := buf.Bytes()
	return Bundle{Data: data, Digest: skillbundle.Digest(data)}, nil
}

// CanonicalFile returns the bytes included in the immutable archive.
func CanonicalFile(path, content string) string {
	if (path == "SKILL.md" || strings.HasPrefix(path, "scripts/")) && utf8.ValidString(content) && !strings.ContainsRune(content, 0) {
		return strings.ReplaceAll(content, "\r\n", "\n")
	}
	return content
}
