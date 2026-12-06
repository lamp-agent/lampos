package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/api/s3"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/boundary"
)

type ObjectConfig struct {
	Endpoint        string `yaml:"endpoint"`
	Region          string `yaml:"region"`
	Bucket          string `yaml:"bucket"`
	AccessKeyEnv    string `yaml:"access_key_env"`
	SecretKeyEnv    string `yaml:"secret_key_env"`
	SessionTokenEnv string `yaml:"session_token_env"`
}

func (o ObjectConfig) client(getenv func(string) string) (*s3.Client, error) {
	return s3.New(s3.Config{Endpoint: o.Endpoint, Region: o.Region, Bucket: o.Bucket, AccessKey: getenv(o.AccessKeyEnv), SecretKey: getenv(o.SecretKeyEnv), SessionToken: getenv(o.SessionTokenEnv)})
}
func mediaKey(o api.Scope, id string) string {
	return ownerkeys.Media(o) + id
}
func (s *service) presignImage(w http.ResponseWriter, r *http.Request, o api.Scope) {
	if s.shadowOnly {
		fail(w, api.ErrForbidden)
		return
	}
	if _, err := traffic.ForRequest(r.Context(), o.TenantID, o.UserID); err != nil {
		fail(w, err)
		return
	}
	if s.objects == nil {
		callProblem(w, 503, "object_storage_unavailable")
		return
	}
	ctrl := http.NewResponseController(w)
	_ = ctrl.SetReadDeadline(time.Now().Add(45 * time.Second))
	defer ctrl.SetReadDeadline(time.Time{})
	var q struct {
		ID   string `json:"sha256"`
		Size int64  `json:"bytes"`
		MIME string `json:"media_type"`
	}
	if err := decodeCallJSON(http.MaxBytesReader(w, r.Body, 4096), &q); err != nil || !validMediaID.MatchString(q.ID) || q.Size <= 0 || q.Size > mediaLimit {
		fail(w, api.ErrInvalid)
		return
	}
	switch q.MIME {
	case "image/png", "image/jpeg", "image/gif", "image/webp":
	default:
		fail(w, api.ErrInvalid)
		return
	}
	// The owner may have entered erasure while the request body was arriving.
	// Keep the grant inside the scheduler's six-minute drain window.
	if !s.allowMediaUpload(w, r, o) {
		return
	}
	const ttl = 5 * time.Minute
	location, err := s.objects.PresignUpload(r.Context(), mediaKey(o, q.ID), q.MIME, q.Size, ttl)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 201, map[string]any{"method": "PUT", "url": location, "attachment_id": q.ID, "expires_at": time.Now().UTC().Add(ttl), "headers": map[string]string{"Content-Type": q.MIME, "Content-Length": strconv.FormatInt(q.Size, 10)}})
}
func (s *service) saveMedia(ctx context.Context, o api.Scope, image boundary.VerifiedMedia) (api.Attachment, string, error) {
	if s.shadowOnly {
		return api.Attachment{}, "", api.ErrForbidden
	}
	if _, err := traffic.ForRequest(ctx, o.TenantID, o.UserID); err != nil {
		return api.Attachment{}, "", err
	}
	if image.MIME() == "" {
		return api.Attachment{}, "", api.ErrInvalid
	}
	if s.objects == nil {
		return s.media.save(ctx, o, image)
	}
	b, mime := image.Bytes(), image.MIME()
	digest := sha256.Sum256(b)
	id := hex.EncodeToString(digest[:])
	key := mediaKey(o, id)
	if err := s.objects.Put(ctx, key, mime, b); err != nil {
		return api.Attachment{}, "", err
	}
	return api.Attachment{URI: "s3://" + s.config.Objects.Bucket + "/" + key, MIME: mime}, id, nil
}
func (s *service) readMedia(ctx context.Context, o api.Scope, id string) ([]byte, api.Attachment, error) {
	if s.shadowOnly {
		return nil, api.Attachment{}, api.ErrForbidden
	}
	if _, err := traffic.ForRequest(ctx, o.TenantID, o.UserID); err != nil {
		return nil, api.Attachment{}, err
	}
	if s.objects == nil {
		return s.media.read(o, id)
	}
	if !validMediaID.MatchString(id) {
		return nil, api.Attachment{}, api.ErrInvalid
	}
	key := mediaKey(o, id)
	b, err := s.objects.Get(ctx, key, mediaLimit)
	if err != nil {
		var status *s3.StatusError
		if errors.As(err, &status) && status.StatusCode == http.StatusNotFound {
			return nil, api.Attachment{}, fs.ErrNotExist
		}
		return nil, api.Attachment{}, err
	}
	digest := sha256.Sum256(b)
	if hex.EncodeToString(digest[:]) != id {
		return nil, api.Attachment{}, fmt.Errorf("%w: attachment digest mismatch", api.ErrInvalid)
	}
	image, err := inspectAttachment(bytes.NewReader(b))
	if err != nil {
		return nil, api.Attachment{}, err
	}
	return b, api.Attachment{URI: "s3://" + s.config.Objects.Bucket + "/" + key, MIME: image.MIME()}, nil
}
func (s *service) resolveMedia(ctx context.Context, o api.Scope, a api.Attachment) (string, error) {
	if s.shadowOnly {
		return "", api.ErrForbidden
	}
	if _, err := traffic.ForRequest(ctx, o.TenantID, o.UserID); err != nil {
		return "", err
	}
	if s.objects == nil {
		return s.media.resolve(ctx, o, a)
	}
	id, ok := strings.CutPrefix(a.URI, "s3://"+s.config.Objects.Bucket+"/"+mediaKey(o, ""))
	if !ok {
		return "", api.ErrForbidden
	}
	b, ref, err := s.readMedia(ctx, o, id)
	if err != nil {
		return "", err
	}
	return "data:" + ref.MIME + ";base64," + base64.StdEncoding.EncodeToString(b), nil
}
