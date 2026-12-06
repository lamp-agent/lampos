package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/boundary"
)

// The volume mirrors the owner/key layout of the lamp-media bucket. Deployments can
// mount a shared volume or inject another media resolver in engine.Config.
type mediaVolume struct {
	directory string
}

const mediaLimit = 4 << 20

var validMediaID = regexp.MustCompile("^[0-9a-f]{64}$")

func mediaPrefix(owner api.Scope) string { return ownerkeys.Digest(owner) }

const attachmentPixelLimit = 32 << 20

var attachmentImagePolicy = boundary.Policy{
	MaxBytes: mediaLimit, MaxPixels: attachmentPixelLimit,
	AllowedMIME: []string{"image/jpeg", "image/png", "image/gif", "image/webp"},
}

func inspectAttachment(r io.Reader) (boundary.VerifiedMedia, error) {
	image, err := boundary.InspectAndSanitize(r, attachmentImagePolicy)
	if errors.Is(err, boundary.ErrTooLarge) || errors.Is(err, boundary.ErrInvalidPayload) || errors.Is(err, boundary.ErrUnsupportedMedia) {
		return boundary.VerifiedMedia{}, fmt.Errorf("%w: %w", api.ErrInvalid, err)
	}
	return image, err
}

func (m mediaVolume) save(ctx context.Context, owner api.Scope, image boundary.VerifiedMedia) (api.Attachment, string, error) {
	if err := traffic.RequireLive(ctx, owner.TenantID, owner.UserID); err != nil {
		return api.Attachment{}, "", err
	}
	if m.directory == "" {
		return api.Attachment{}, "", fmt.Errorf("media volume unavailable")
	}
	if image.MIME() == "" {
		return api.Attachment{}, "", api.ErrInvalid
	}
	body := image.Bytes()
	if err := ctx.Err(); err != nil {
		return api.Attachment{}, "", err
	}
	digest := sha256.Sum256(body)
	id := hex.EncodeToString(digest[:])
	prefix := mediaPrefix(owner)
	dir := filepath.Join(m.directory, prefix)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return api.Attachment{}, "", err
	}
	tmp, err := os.CreateTemp(dir, ".upload-")
	if err != nil {
		return api.Attachment{}, "", err
	}
	defer os.Remove(tmp.Name())
	_, writeErr := io.Copy(tmp, bytes.NewReader(body))
	closeErr := tmp.Close()
	if writeErr != nil {
		return api.Attachment{}, "", writeErr
	}
	if closeErr != nil {
		return api.Attachment{}, "", closeErr
	}
	dest := filepath.Join(dir, id)
	if err = os.Rename(tmp.Name(), dest); err != nil {
		// A concurrent identical upload may have won on Windows.
		if existing, e := os.ReadFile(dest); e != nil || !bytes.Equal(existing, body) {
			return api.Attachment{}, "", err
		}
	}
	return api.Attachment{URI: "s3://lamp-media/" + prefix + "/" + id, MIME: image.MIME()}, id, nil
}

func (m mediaVolume) read(owner api.Scope, id string) ([]byte, api.Attachment, error) {
	if err := traffic.RequireLive(context.Background(), owner.TenantID, owner.UserID); err != nil {
		return nil, api.Attachment{}, err
	}
	if !validMediaID.MatchString(id) || m.directory == "" {
		return nil, api.Attachment{}, api.ErrInvalid
	}
	prefix := mediaPrefix(owner)
	handle, err := os.Open(filepath.Join(m.directory, prefix, id))
	if err != nil {
		return nil, api.Attachment{}, err
	}
	defer handle.Close()
	image, err := inspectAttachment(handle)
	if err != nil {
		return nil, api.Attachment{}, err
	}
	b := image.Bytes()
	digest := sha256.Sum256(b)
	if hex.EncodeToString(digest[:]) != id {
		return nil, api.Attachment{}, api.ErrInvalid
	}
	return b, api.Attachment{URI: "s3://lamp-media/" + prefix + "/" + id, MIME: image.MIME()}, nil
}

func (m mediaVolume) resolve(ctx context.Context, owner api.Scope, a api.Attachment) (string, error) {
	if err := traffic.RequireLive(ctx, owner.TenantID, owner.UserID); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	id, ok := strings.CutPrefix(a.URI, "s3://lamp-media/"+mediaPrefix(owner)+"/")
	if !ok {
		return "", api.ErrForbidden
	}
	b, ref, err := m.read(owner, id)
	if err != nil {
		return "", err
	}
	return "data:" + ref.MIME + ";base64," + base64.StdEncoding.EncodeToString(b), nil
}
