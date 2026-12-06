package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func fixture(t *testing.T, endpoint string) *Client {
	t.Helper()
	c, err := New(Config{
		Endpoint: endpoint, Region: "us-east-1", Bucket: "examplebucket",
		AccessKey: "AKIAIOSFODNN7EXAMPLE", SecretKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
	})
	if err != nil {
		t.Fatal(err)
	}
	c.now = func() time.Time { return time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC) }
	return c
}

func TestConditionalCreateVerifiesDuplicate(t *testing.T) {
	var stored []byte
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			if r.Header.Get("If-None-Match") != "*" || !strings.Contains(r.Header.Get("Authorization"), "if-none-match") {
				t.Error("missing signed create-only condition")
			}
			if stored != nil {
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			stored, _ = io.ReadAll(r.Body)
		case http.MethodGet:
			_, _ = w.Write(stored)
		}
	}))
	defer s.Close()
	c := fixture(t, s.URL)
	for range 2 {
		if err := c.PutImmutable(t.Context(), "object", "application/octet-stream", []byte("original")); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.PutImmutable(t.Context(), "object", "application/octet-stream", []byte("modified")); err == nil {
		t.Fatal("replaced immutable object")
	}
}

// Both signatures are independent known answers from the AWS S3 SigV4 examples.
// https://docs.aws.amazon.com/AmazonS3/latest/developerguide/sig-v4-header-based-auth.html
// https://docs.aws.amazon.com/AmazonS3/latest/developerguide/sigv4-query-string-auth.html
func TestAWSSignatureVectors(t *testing.T) {
	c := fixture(t, "https://s3.amazonaws.com")
	req, err := http.NewRequest(http.MethodGet, "https://examplebucket.s3.amazonaws.com/test.txt", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Range", "bytes=0-9")
	c.authorize(req, nil)
	if got := req.Header.Get("Authorization"); !strings.HasSuffix(got, "Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41") {
		t.Fatalf("header signature differs from the AWS example: %s", got)
	}
	signed, err := c.presignURL(http.MethodGet, req.URL, 24*time.Hour, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(signed, "X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404") {
		t.Fatalf("presigned query differs from the AWS example: %s", signed)
	}
}

func TestUploadBindsSizeTypeAndKey(t *testing.T) {
	c := fixture(t, "http://localhost:9000")
	c.config.SessionToken = "temporary /+token"
	ctx := context.Background()
	sign := func(key, mime string, size int64) *url.URL {
		t.Helper()
		raw, err := c.PresignUpload(ctx, key, mime, size, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		return u
	}
	u := sign("owner/a +%中", "image/png", 400)
	q := u.Query()
	if u.EscapedPath() != "/examplebucket/owner/a%20%2B%25%E4%B8%AD" || q.Get("X-Amz-SignedHeaders") != "content-length;content-type;host" ||
		q.Get("X-Amz-Security-Token") != c.config.SessionToken {
		t.Fatal(u.EscapedPath(), q.Get("X-Amz-SignedHeaders"))
	}
	for _, changed := range []*url.URL{sign("owner/a +%中", "image/png", 401), sign("owner/a +%中", "image/jpeg", 400), sign("owner/b", "image/png", 400)} {
		if q.Get("X-Amz-Signature") == changed.Query().Get("X-Amz-Signature") {
			t.Fatal("changing an upload constraint did not invalidate its signature")
		}
	}
	for _, key := range []string{"", "../victim", "a//b", "a/../b"} {
		if _, err := c.PresignGet(ctx, key, time.Minute); err == nil {
			t.Fatalf("accepted unsafe key %q", key)
		}
	}
	for _, expiry := range []time.Duration{0, time.Second / 2, 8 * 24 * time.Hour} {
		if _, err := c.PresignGet(ctx, "key", expiry); err == nil {
			t.Fatalf("accepted invalid expiry %s", expiry)
		}
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := c.PresignGet(cancelled, "key", time.Minute); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestBoundedHTTPObjectOperations(t *testing.T) {
	object := "abcdef"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/examplebucket/content" || r.Header.Get("Authorization") == "" {
			t.Errorf("unexpected request %q", r.URL.Path)
		}
		switch {
		case r.Method == http.MethodPut:
			got, err := io.ReadAll(r.Body)
			if err != nil || string(got) != object || r.Header.Get("X-Amz-Content-Sha256") != shaHex(got) {
				t.Errorf("invalid upload %q, error %v", got, err)
			}
		case r.Header.Get("Range") == "bytes=2-3":
			w.Header().Set("Content-Range", "bytes 2-3/6")
			w.WriteHeader(http.StatusPartialContent)
			fmt.Fprint(w, "cd")
		default:
			fmt.Fprint(w, object)
		}
	}))
	defer server.Close()
	c := fixture(t, server.URL)
	ctx := context.Background()
	if err := c.Put(ctx, "content", "text/plain", []byte(object)); err != nil {
		t.Fatal(err)
	}
	if b, err := c.Get(ctx, "content", 6); err != nil || string(b) != object {
		t.Fatal(string(b), err)
	}
	if _, err := c.Get(ctx, "content", 5); err == nil {
		t.Fatal("accepted oversized object")
	}
	if _, err := c.OpenBoundedStream(ctx, "content", 5); !errors.Is(err, ErrSizeMismatch) {
		t.Fatal(err)
	}
	stream, err := c.OpenBoundedStream(ctx, "content", int64(len(object)))
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(stream)
	stream.Close()
	if err != nil || string(b) != object {
		t.Fatal(string(b), err)
	}
	if b, err := c.GetRange(ctx, "content", 2, 2); err != nil || string(b) != "cd" {
		t.Fatal(string(b), err)
	}
	if _, err := c.GetRange(ctx, "content", 1, 2); err == nil {
		t.Fatal("accepted a server ignoring Range")
	}
}
