package skillbundle

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"
)

type contextReader struct {
	ctx context.Context
	src io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.src.Read(p)
}

// Read verifies the entire archive. A consumer must stage callback writes privately
// and publish them only after Read succeeds, including the final digest check.
func Read(ctx context.Context, digest string, src io.Reader, file func(string, int64, io.Reader) error) error {
	_, err := ReadManifest(ctx, digest, src, file)
	return err
}

// ReadManifest returns the skill name bound into the verified archive bytes.
func ReadManifest(ctx context.Context, digest string, src io.Reader, file func(string, int64, io.Reader) error) (string, error) {
	if !ValidDigest(digest) || src == nil {
		return "", errInvalid
	}
	h := sha256.New()
	limited := &io.LimitedReader{R: contextReader{ctx, src}, N: MaxCompressed + 1}
	raw := bufio.NewReader(io.TeeReader(limited, h))
	z, err := gzip.NewReader(raw)
	if err != nil {
		return "", fmt.Errorf("open skill gzip: %w", err)
	}
	defer z.Close()
	z.Multistream(false)
	if !ValidName(z.Name) || z.Comment != "" || len(z.Extra) > 0 || !z.ModTime.IsZero() || z.OS != 255 {
		return "", errInvalid
	}
	if err := readEntries(ctx, z, file); err != nil {
		return "", err
	}
	// Checking EOF here also verifies the gzip checksum/trailer.
	var tail [1]byte
	if _, err = io.ReadFull(z, tail[:]); err != io.EOF {
		if err != nil {
			return "", err
		}
		return "", fmt.Errorf("%w: trailing tar content", errInvalid)
	}
	if _, err = raw.ReadByte(); err != io.EOF {
		if err != nil {
			return "", err
		}
		return "", fmt.Errorf("%w: trailing compressed content", errInvalid)
	}
	if limited.N <= 0 || "sha256:"+hex.EncodeToString(h.Sum(nil)) != digest {
		return "", fmt.Errorf("%w: digest or size", errInvalid)
	}
	return z.Name, nil
}

func readEntries(ctx context.Context, z io.Reader, file func(string, int64, io.Reader) error) error {
	var block, zero [512]byte
	paths := pathSet{}
	var last string
	count := 0
	var total int64
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := io.ReadFull(z, block[:]); err != nil {
			return fmt.Errorf("read skill tar header: %w", err)
		}
		if block == zero {
			if _, err := io.ReadFull(z, block[:]); err != nil {
				return fmt.Errorf("read skill tar trailer: %w", err)
			}
			if block != zero {
				return errInvalid
			}
			break
		}
		hdr, err := readFileHeader(block, z)
		if err != nil {
			return fmt.Errorf("read skill tar metadata: %w", err)
		}
		if hdr.Size < 0 || hdr.Size > MaxFile || hdr.Mode != Mode(hdr.Name) ||
			hdr.Linkname != "" || hdr.Uid != 0 || hdr.Gid != 0 || hdr.Uname != "" || hdr.Gname != "" ||
			hdr.Devmajor != 0 || hdr.Devminor != 0 || !hdr.ModTime.Equal(time.Unix(0, 0)) {
			return errInvalid
		}
		count++
		if count > MaxFiles || hdr.Name <= last {
			return errInvalid
		}
		total += hdr.Size
		if total > MaxExpanded {
			return errInvalid
		}
		if err := paths.add(hdr.Name); err != nil {
			return err
		}
		last = hdr.Name
		entry := &io.LimitedReader{R: contextReader{ctx, z}, N: hdr.Size}
		if file == nil {
			_, err = io.Copy(io.Discard, entry)
		} else {
			err = file(hdr.Name, hdr.Size, entry)
		}
		if err != nil {
			return err
		}
		if entry.N != 0 {
			return fmt.Errorf("%w: incomplete entry", errInvalid)
		}
		pad := (512 - hdr.Size%512) % 512
		if _, err = io.ReadFull(z, block[:pad]); err != nil {
			return err
		}
		if !slices.Equal(block[:pad], zero[:pad]) {
			return errInvalid
		}
	}
	if !paths["skill.md"].file {
		return fmt.Errorf("%w: missing guide", errInvalid)
	}
	return nil
}

// Non-ASCII filenames and long path components require one PAX path record.
// Accept exactly that record and its ordinary file header. Limiting metadata
// before handing it to archive/tar prevents hidden or unbounded meta-records.
func readFileHeader(first [512]byte, src io.Reader) (*tar.Header, error) {
	switch first[156] {
	case tar.TypeReg:
		h, err := tar.NewReader(bytes.NewReader(first[:])).Next()
		if err != nil {
			return nil, err
		}
		if h.Format != tar.FormatUSTAR {
			return nil, errInvalid
		}
		return h, nil
	case tar.TypeXHeader:
		var tail [1024]byte
		if _, err := io.ReadFull(src, tail[:]); err != nil {
			return nil, err
		}
		if tail[512+156] != tar.TypeReg {
			return nil, errInvalid
		}
		record := string(bytes.TrimRight(tail[:512], "\x00"))
		count, field, ok := strings.Cut(record, " ")
		value, okPath := strings.CutPrefix(field, "path=")
		name, terminated := strings.CutSuffix(value, "\n")
		if !ok || count != strconv.Itoa(len(record)) || !okPath || !terminated || !ValidPath(name) {
			return nil, errInvalid
		}
		h, err := tar.NewReader(io.MultiReader(bytes.NewReader(first[:]), bytes.NewReader(tail[:]))).Next()
		if err != nil {
			return nil, err
		}
		if h.Format != tar.FormatPAX || len(h.PAXRecords) != 1 || h.PAXRecords["path"] != name || h.Name != name {
			return nil, errInvalid
		}
		return h, nil
	default:
		return nil, errInvalid
	}
}
