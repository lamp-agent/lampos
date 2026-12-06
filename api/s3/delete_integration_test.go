package s3

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/rand"
	"encoding/base64"
	"encoding/xml"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"
)

// Uses a fresh temporary bucket because enabling versioning is a bucket-wide
// operation. The endpoint and signing credentials must be supplied explicitly.
func TestDeletePrefixVersionedMinIO(t *testing.T) {
	endpoint := os.Getenv("LAMP_TEST_S3_VERSIONED_ENDPOINT")
	if endpoint == "" {
		t.Skip("set LAMP_TEST_S3_VERSIONED_ENDPOINT to a test MinIO with bucket creation enabled")
	}
	c, err := New(Config{Endpoint: endpoint, Bucket: "lamp-purge-" + strings.ToLower(rand.Text()), Region: "us-east-1", AccessKey: os.Getenv("LAMP_TEST_S3_ACCESS_KEY"), SecretKey: os.Getenv("LAMP_TEST_S3_SECRET_KEY")})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	bucketURL := c.endpoint.JoinPath(c.config.Bucket)
	admin := func(method string, u *url.URL, data []byte) (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, method, u.String(), bytes.NewReader(data))
		if err != nil {
			return nil, err
		}
		if len(data) > 0 {
			md := md5.Sum(data)
			req.Header.Set("Content-MD5", base64.StdEncoding.EncodeToString(md[:]))
			req.Header.Set("Content-Type", "application/xml")
		}
		c.authorize(req, data)
		return c.http.Do(req)
	}
	expect := func(method string, u *url.URL, data []byte, status int) []byte {
		t.Helper()
		r, err := admin(method, u, data)
		if err != nil {
			t.Fatal("MinIO request", err)
		}
		defer r.Body.Close()
		if r.StatusCode != status {
			t.Fatalf("MinIO %s returned %d, expected %d", method, r.StatusCode, status)
		}
		b, err := readBounded(r.Body, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	expect(http.MethodHead, bucketURL, nil, http.StatusNotFound)
	expect(http.MethodPut, bucketURL, nil, http.StatusOK)
	target, keep := "old-disk/", "new-disk/"
	defer func() {
		for _, prefix := range []string{target, keep} {
			if err := c.DeletePrefix(ctx, prefix); err != nil {
				t.Error("temporary bucket cleanup", err)
				return
			}
		}
		r, err := admin(http.MethodDelete, bucketURL, nil)
		if err != nil {
			t.Error("cleanup", err)
			return
		}
		r.Body.Close()
		if r.StatusCode != http.StatusNoContent {
			t.Error("temporary bucket delete status", r.StatusCode)
		}
	}()
	put := func(key, value string) {
		t.Helper()
		if err := c.Put(ctx, key, "text/plain", []byte(value)); err != nil {
			t.Fatal(err)
		}
	}
	put(target+"unversioned", "discard before versioning")
	if err := c.DeletePrefix(ctx, target); err != nil {
		t.Fatal("unversioned bucket purge", err)
	}
	put(target+"profile", "pre-versioning")
	versioning := *bucketURL
	versioning.RawQuery = "versioning="
	expect(http.MethodPut, &versioning, []byte(`<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>`), http.StatusOK)
	put(target+"profile", "history 1")
	put(target+"profile", "history 2")
	put(keep+"profile", "preserve")
	object, _ := c.objectURL(target + "profile")
	expect(http.MethodDelete, object, nil, http.StatusNoContent)
	list := func() versionPage {
		t.Helper()
		u := *bucketURL
		u.RawQuery = "prefix=" + uriEncode(target, false) + "&versions="
		b := expect(http.MethodGet, &u, nil, http.StatusOK)
		var list versionPage
		if err := xml.Unmarshal(b, &list); err != nil {
			t.Fatal(err)
		}
		return list
	}
	before := list()
	nulls := 0
	for _, v := range before.Versions {
		if v.ID == "null" {
			nulls++
		}
	}
	if len(before.Versions) != 3 || len(before.Markers) != 1 || nulls != 1 {
		t.Fatalf("expected historical, null and delete marker versions, found %d/%d/%d", len(before.Versions), nulls, len(before.Markers))
	}
	if err := c.DeletePrefix(ctx, target); err != nil {
		t.Fatal(err)
	}
	after := list()
	if len(after.Versions)+len(after.Markers) != 0 {
		t.Fatal("historical objects survived purge")
	}
	b, err := c.Get(ctx, keep+"profile", 32)
	if err != nil || string(b) != "preserve" {
		t.Fatal("sibling prefix lost", err)
	}
}
