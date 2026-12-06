package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/s3"
)

func TestGatewayPresignedUploadAndScopedRead(t *testing.T) {
	const path = "/v1/me/dot/images/presign"
	owner := api.Scope{TenantID: "team", UserID: "alice"}
	image, err := base64.StdEncoding.DecodeString("R0lGODlhAQABAIAAAAAAAP///ywAAAAAAQABAAACAUwAOw==")
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(image)
	id := hex.EncodeToString(sum[:])
	var mu sync.Mutex
	objects := map[string][]byte{}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodPut:
			q := r.URL.Query()
			if q.Get("X-Amz-SignedHeaders") != "content-length;content-type;host" || q.Get("X-Amz-Signature") == "" ||
				r.Header.Get("Content-Type") != "image/gif" || r.ContentLength != int64(len(image)) {
				http.Error(w, "invalid upload request", http.StatusForbidden)
				return
			}
			data, err := io.ReadAll(io.LimitReader(r.Body, mediaLimit+1))
			if err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			objects[r.URL.Path] = data
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			if r.Header.Get("Authorization") == "" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			data, ok := objects[r.URL.Path]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Write(data)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer backend.Close()
	cfg := Config{Objects: ObjectConfig{Endpoint: backend.URL, Bucket: "media-test"}}
	client, err := s3.New(s3.Config{Endpoint: backend.URL, Bucket: cfg.Objects.Bucket, AccessKey: "fixture", SecretKey: "local-test"})
	if err != nil {
		t.Fatal(err)
	}
	auth := &access{keys: []credentials{{owner: owner, digest: sha256.Sum256([]byte("user-token"))}}}
	s := &service{config: cfg, objects: client, roles: Roles{Gateway: true}, access: auth}
	h := s.handler(func() bool { return true })
	body := fmt.Sprintf(`{"sha256":"%s","bytes":%d,"media_type":"image/gif"}`, id, len(image))
	requestAPI(t, h, "POST", path, "", body, "", 401)
	for _, invalid := range []string{
		strings.Replace(body, id, "no-digest", 1),
		strings.Replace(body, "image/gif", "application/json", 1),
		fmt.Sprintf(`{"sha256":"%s","bytes":%d,"media_type":"image/png"}`, id, mediaLimit+1),
		strings.Replace(body, "{", `{"tenant_id":"other",`, 1),
	} {
		requestAPI(t, h, "POST", path, "user-token", invalid, "", 400)
	}
	before := time.Now()
	w := requestAPI(t, h, "POST", path, "user-token", body, "", 201)
	var ticket struct {
		URL string `json:"url"`
		Method string `json:"method"`
		ID string `json:"attachment_id"`
		Expires time.Time `json:"expires_at"`
		Headers map[string]string `json:"headers"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &ticket); err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(ticket.URL)
	if err != nil {
		t.Fatal(err)
	}
	expectedPath := "/" + cfg.Objects.Bucket + "/" + mediaKey(owner, id)
	if u.Path != expectedPath || ticket.Method != "PUT" || ticket.ID != id ||
		ticket.Headers["Content-Type"] != "image/gif" || ticket.Headers["Content-Length"] != strconv.Itoa(len(image)) ||
		u.Query().Get("X-Amz-Expires") != "300" || ticket.Expires.Before(before.Add(5*time.Minute)) ||
		ticket.Expires.After(time.Now().Add(5*time.Minute)) || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("unexpected presigned upload instructions")
	}
	req, err := http.NewRequest(ticket.Method, ticket.URL, bytes.NewReader(image))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", ticket.Headers["Content-Type"])
	resp, err := backend.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatal(resp.StatusCode)
	}
	ctx := context.Background()
	b, a, err := s.readMedia(ctx, owner, id)
	if err != nil || !bytes.Equal(b, image) || a.MIME != "image/gif" {
		t.Fatal("uploaded attachment was unreadable", err)
	}
	if _, err := s.resolveMedia(ctx, api.Scope{TenantID: "another", UserID: owner.UserID}, a); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("cross-tenant media reference was accepted", err)
	}
	mu.Lock()
	objects[expectedPath] = []byte("mismatching contents")
	mu.Unlock()
	if _, _, err := s.readMedia(ctx, owner, id); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("digest mismatch was accepted", err)
	}
	s.objects = nil
	requestAPI(t, h, "POST", path, "user-token", body, "", 503)
}

// Set LAMP_TEST_S3_ENDPOINT, LAMP_TEST_S3_BUCKET, LAMP_TEST_S3_ACCESS_KEY and
// LAMP_TEST_S3_SECRET_KEY to exercise an existing disposable MinIO/S3 bucket.
// The object key is deterministic so repeated runs reuse the same test image.
func TestGatewayMinIOPresignedUpload(t *testing.T) {
	endpoint := os.Getenv("LAMP_TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("set LAMP_TEST_S3_ENDPOINT to run the object-store integration test")
	}
	cfg := Config{Objects: ObjectConfig{
		Endpoint: endpoint, Bucket: os.Getenv("LAMP_TEST_S3_BUCKET"), Region: os.Getenv("LAMP_TEST_S3_REGION"),
		AccessKeyEnv: "LAMP_TEST_S3_ACCESS_KEY", SecretKeyEnv: "LAMP_TEST_S3_SECRET_KEY", SessionTokenEnv: "LAMP_TEST_S3_SESSION_TOKEN",
	}}
	s3client, err := cfg.Objects.client(os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	o := api.Scope{TenantID: "lamp-presign-test", UserID: "fixture"}
	s := &service{roles: Roles{Gateway: true}, objects: s3client, config: cfg,
		access: &access{keys: []credentials{{owner: o, digest: sha256.Sum256([]byte("fixture-token"))}}}}
	h := s.handler(func() bool { return true })
	data, err := base64.StdEncoding.DecodeString("R0lGODlhAQABAIAAAAAAAP///ywAAAAAAQABAAACAUwAOw==")
	if err != nil {
		t.Fatal(err)
	}
	id := fmt.Sprintf("%x", sha256.Sum256(data))
	input := fmt.Sprintf(`{"sha256":"%s","bytes":%d,"media_type":"image/gif"}`, id, len(data))
	w := requestAPI(t, h, "POST", "/v1/me/dot/images/presign", "fixture-token", input, "", 201)
	var issued struct { URL string `json:"url"` }
	if err := json.Unmarshal(w.Body.Bytes(), &issued); err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Timeout: 10*time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	put := func(mime string, payload []byte) int {
		t.Helper()
		r, err := http.NewRequest(http.MethodPut, issued.URL, bytes.NewReader(payload))
		if err != nil {
			t.Fatal("could not construct signed upload request")
		}
		r.Header.Set("Content-Type", mime)
		resp, err := client.Do(r)
		if err != nil {
			t.Fatal("could not reach the test object store")
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	for _, status := range []int{put("image/png", data), put("image/gif", data[:len(data)-1])} {
		if status < 400 || status >= 500 {
			t.Fatalf("expected object store to reject altered signed headers, got %d", status)
		}
	}
	if status := put("image/gif", data); status != http.StatusOK {
		t.Fatalf("object store refused valid upload, HTTP %d", status)
	}
	got, ref, err := s.readMedia(context.Background(), o, id)
	if err != nil || !bytes.Equal(got, data) || ref.MIME != "image/gif" {
		t.Fatal("could not resolve uploaded image", err)
	}
}
