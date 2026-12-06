package gateway

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/s3"
	"github.com/lamp-agent/lampos/pkg/identity"
)

type erasingUploadBody struct {
	io.Reader
	erasing *atomic.Bool
}

func (b erasingUploadBody) Read(p []byte) (int, error) {
	// Model erasure between initial authentication and the final body byte.
	b.erasing.Store(true)
	return b.Reader.Read(p)
}

func TestErasureRechecksUploadsAfterBodyRead(t *testing.T) {
	t.Setenv("LAMP_ERASURE_ENABLED", "true")
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "tenant", UserID: "owner"}
	var erasing, eraseAfterFirstCheck atomic.Bool
	var checks, uploads atomic.Int32
	rt := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var q erasureQuery
		if r.URL.Path != brainPrefix+"Erasure" || json.NewDecoder(r.Body).Decode(&q) != nil || q.Actor != owner ||
			(q.Action != "check" && (q.Action != "check_upload" || len(q.ObjectFingerprint) != 64)) {
			t.Error("unexpected owner check")
			w.WriteHeader(400)
			return
		}
		checks.Add(1)
		if erasing.Load() {
			fail(w, api.ErrForbidden)
			return
		}
		if q.Action == "check" && eraseAfterFirstCheck.Load() {
			erasing.Store(true)
		}
		io.WriteString(w, "{}")
	}))
	defer rt.Close()
	brain, err := newBrainClient(rt.URL, "", keys[identity.Gateway])
	if err != nil {
		t.Fatal(err)
	}
	defer brain.client.CloseIdleConnections()
	store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		uploads.Add(1)
	}))
	defer store.Close()
	objects, err := s3.New(s3.Config{Endpoint: store.URL, Bucket: "media-test", AccessKey: "fixture", SecretKey: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	auth := &access{keys: []credentials{{owner: owner, digest: sha256.Sum256([]byte("user-token"))}}}
	dir := t.TempDir()
	s := &service{access: auth, roles: Roles{Gateway: true}, brain: brain, objects: objects, media: mediaVolume{directory: dir}}
	s.config.Objects = ObjectConfig{Endpoint: store.URL, Bucket: objects.Bucket()}
	handler := s.handler(func() bool { return true })
	var form bytes.Buffer
	mw := multipart.NewWriter(&form)
	part, err := mw.CreateFormFile("file", "image.gif")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(part, tinyUploadGIF); err != nil {
		t.Fatal(err)
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	const path = "/v1/me/dot/images"
	request := func(path, contentType string, src io.Reader, want, wantChecks int) {
		t.Helper()
		erasing.Store(false)
		checks.Store(0)
		if !eraseAfterFirstCheck.Load() {
			src = erasingUploadBody{src, &erasing}
		}
		r := httptest.NewRequest(http.MethodPost, path, src)
		r.Header.Set("Authorization", "Bearer user-token")
		r.Header.Set("Content-Type", contentType)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != want || uploads.Load() != 0 || int(checks.Load()) != wantChecks || strings.Contains(w.Body.String(), "X-Amz-") {
			t.Fatalf("path=%s status=%d uploads=%d checks=%d", path, w.Code, uploads.Load(), checks.Load())
		}
	}
	request(path, mw.FormDataContentType(), bytes.NewReader(form.Bytes()), 403, 2)
	payload := fmt.Sprintf(`{"sha256":"%064d","bytes":6,"media_type":"image/gif"}`, 1)
	// JSON provenance is checked before authenticated storage is consulted.
	// An erasure during that read is already visible to the first owner check.
	request(path+"/presign", "application/json", strings.NewReader(payload), 403, 1)
	eraseAfterFirstCheck.Store(true)
	request(path+"/presign", "application/json", strings.NewReader(payload), 403, 2)
	eraseAfterFirstCheck.Store(false)
	s.objects = nil
	request(path, mw.FormDataContentType(), bytes.NewReader(form.Bytes()), 503, 1)
	if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
		t.Fatal("erasure-enabled upload used local media fallback", err)
	}
}

func TestErasureUploadStorageBindingAcrossGatewayAndRuntime(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN")
	}
	t.Setenv("LAMP_ERASURE_ENABLED", "true")
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	var puts atomic.Int32
	objects := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "PUT" || !strings.HasPrefix(r.URL.Path, "/media-test/media/") {
			t.Error("upload went to an unexpected object store")
		}
		puts.Add(1)
	}))
	defer objects.Close()
	client := func(bucket string) *s3.Client {
		t.Helper()
		c, err := s3.New(s3.Config{Endpoint: objects.URL, Bucket: bucket, AccessKey: "fixture", SecretKey: "fixture"})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	rt := &service{db: db, roles: Roles{Harness: true}, runtimeAuthority: keys[identity.Runtime], objects: client("media-test")}
	rt.config.Storage.Driver = "postgres"
	rt.config.Objects = ObjectConfig{Endpoint: objects.URL, Bucket: rt.objects.Bucket()}
	mux := http.NewServeMux()
	rt.mountBrain(mux)
	server := httptest.NewServer(mux)
	defer server.Close()
	brain, err := newBrainClient(server.URL, "", keys[identity.Gateway])
	if err != nil {
		t.Fatal(err)
	}
	defer brain.client.CloseIdleConnections()
	owner := api.Scope{TenantID: newUUID(), UserID: newUUID()}
	auth := &access{keys: []credentials{{owner: owner, digest: sha256.Sum256([]byte("user-token"))}}}
	gw := &service{access: auth, roles: Roles{Gateway: true}, brain: brain}
	handler := gw.handler(func() bool { return true })
	const path = "/v1/me/dot/images"
	for _, tc := range []struct {
		bucket   string
		status   int
		wantPuts int32
	}{
		{"wrong-bucket", 503, 0},
		{"media-test", 201, 1},
	} {
		gw.objects = client(tc.bucket)
		gw.config.Objects = ObjectConfig{Endpoint: objects.URL + "/", Bucket: tc.bucket, Region: "us-east-1"}
		payload := fmt.Sprintf(`{"sha256":"%064d","bytes":6,"media_type":"image/gif"}`, 1)
		res := requestAPI(t, handler, "POST", path+"/presign", "user-token", payload, "", tc.status)
		if strings.Contains(res.Body.String(), "X-Amz-") != (tc.status == 201) {
			t.Fatal("unexpected presigned grant")
		}
		var form bytes.Buffer
		mw := multipart.NewWriter(&form)
		part, err := mw.CreateFormFile("file", "image.gif")
		if err != nil {
			t.Fatal(err)
		}
		if _, err = io.WriteString(part, tinyUploadGIF); err != nil {
			t.Fatal(err)
		}
		if err = mw.Close(); err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequest("POST", path, &form)
		r.Header.Set("Authorization", "Bearer user-token")
		r.Header.Set("Content-Type", mw.FormDataContentType())
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != tc.status || puts.Load() != tc.wantPuts {
			t.Fatalf("upload status=%d writes=%d", w.Code, puts.Load())
		}
	}
}
