// Package s3 provides bounded, path-style S3 object operations for lamp's storage adapters.
package s3

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

type Config struct {
	Endpoint, Region, Bucket           string
	AccessKey, SecretKey, SessionToken string
	HTTPClient                         *http.Client
}

type Client struct {
	endpoint   *url.URL
	config     Config
	http       *http.Client
	streamHTTP *http.Client
	now        func() time.Time
}

var bucketName = regexp.MustCompile("^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
var regionName = regexp.MustCompile("^[a-z0-9-]+$")

func New(c Config) (*Client, error) {
	endpoint, err := url.Parse(c.Endpoint)
	if err != nil || endpoint.Hostname() == "" || (endpoint.Scheme != "http" && endpoint.Scheme != "https") ||
		endpoint.User != nil || endpoint.RawQuery != "" || endpoint.ForceQuery || endpoint.Fragment != "" {
		return nil, errors.New("invalid S3 endpoint")
	}
	if c.Region == "" {
		c.Region = "us-east-1"
	}
	if !bucketName.MatchString(c.Bucket) || !regionName.MatchString(c.Region) || c.AccessKey == "" || c.SecretKey == "" ||
		strings.ContainsAny(c.AccessKey, "/ ,\r\n\t") || strings.ContainsAny(c.SessionToken, "\r\n") {
		return nil, errors.New("invalid S3 configuration")
	}
	h := http.Client{Timeout: 30 * time.Second}
	if c.HTTPClient != nil {
		h = *c.HTTPClient
	}
	h.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	streamHTTP := h
	if c.HTTPClient == nil {
		// Workspace streams use the lifecycle operation's context deadline.
		// The small-object timeout would interrupt a healthy large transfer.
		streamHTTP.Timeout = 0
	}
	return &Client{endpoint: endpoint, config: c, http: &h, streamHTTP: &streamHTTP, now: time.Now}, nil
}

func (c *Client) objectURL(key string) (*url.URL, error) {
	if len(key) > 1024 || !utf8.ValidString(key) || strings.ContainsAny(key, "\\\r\n\x00") {
		return nil, errors.New("invalid S3 object key")
	}
	for _, part := range strings.Split(key, "/") {
		if part == "" || part == "." || part == ".." {
			return nil, errors.New("invalid S3 key segment")
		}
	}
	u := *c.endpoint
	u.Path = strings.TrimRight(u.Path, "/") + "/" + c.config.Bucket + "/" + key
	u.RawPath = uriEncode(u.Path, true)
	return &u, nil
}

type StatusError struct{ StatusCode int }

func (e *StatusError) Is(target error) bool {
	return target == fs.ErrNotExist && e.StatusCode == http.StatusNotFound
}

var ErrSizeMismatch = errors.New("S3 object length differs from receipt")

func (c *Client) Bucket() string { return c.config.Bucket }

func (e *StatusError) Error() string {
	return fmt.Sprintf("S3 object request returned HTTP %d", e.StatusCode)
}

func (c *Client) do(ctx context.Context, method, key, mime, span string, data []byte) (*http.Response, error) {
	return c.doStream(ctx, c.http, method, key, mime, span, bytes.NewReader(data), int64(len(data)), shaHex(data))
}

func (c *Client) doStream(ctx context.Context, client *http.Client, method, key, mime, span string, body io.Reader, size int64, digest string) (*http.Response, error) {
	u, err := c.objectURL(key)
	if err != nil {
		return nil, err
	}
	return c.request(ctx, client, method, u, mime, span, body, size, digest)
}

func (c *Client) request(ctx context.Context, client *http.Client, method string, u *url.URL, mime, span string, body io.Reader, size int64, digest string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, u.String(), body)
	if err != nil {
		return nil, err
	}
	if mime != "" {
		req.Header.Set("Content-Type", mime)
	}
	if span != "" {
		req.Header.Set("Range", span)
	}
	req.ContentLength = size
	return c.send(client, req, digest)
}

func (c *Client) send(client *http.Client, req *http.Request, digest string) (*http.Response, error) {
	c.authorizeHash(req, digest)
	resp, err := client.Do(req)
	if err != nil {
		if req.Context().Err() != nil {
			return nil, req.Context().Err()
		}
		// Transport errors can include the endpoint and key. Keep those out of error strings.
		return nil, errors.New("S3 object transport failed")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		resp.Body.Close()
		return nil, &StatusError{resp.StatusCode}
	}
	return resp, nil
}

// PutStream signs a precomputed SHA-256 digest without buffering the body.
// S3 validates the signed payload digest before publishing the object.
func (c *Client) PutStream(ctx context.Context, key, mime string, body io.Reader, size int64, digest string) error {
	decoded, err := hex.DecodeString(digest)
	if err != nil || len(decoded) != sha256.Size || digest != strings.ToLower(digest) || size <= 0 || body == nil {
		return errors.New("invalid streamed S3 upload")
	}
	res, err := c.doStream(ctx, c.streamHTTP, http.MethodPut, key, mime, "", body, size, digest)
	if err != nil {
		return err
	}
	return res.Body.Close()
}

// OpenStream requires the exact declared object length. Callers retain a
// read bound and verify the object digest before consuming its contents.
func (c *Client) OpenStream(ctx context.Context, key string, size int64) (io.ReadCloser, error) {
	if size <= 0 {
		return nil, errors.New("invalid streamed S3 object size")
	}
	return c.openSized(ctx, key, size, size)
}

// OpenBoundedStream opens a complete S3 object with a positive, bounded
// declared length. The caller verifies its expected content digest.
func (c *Client) OpenBoundedStream(ctx context.Context, key string, maximum int64) (io.ReadCloser, error) {
	if maximum <= 0 {
		return nil, errors.New("invalid streamed S3 object size")
	}
	return c.openSized(ctx, key, 1, maximum)
}

func (c *Client) openSized(ctx context.Context, key string, minimum, maximum int64) (io.ReadCloser, error) {
	res, err := c.doStream(ctx, c.streamHTTP, http.MethodGet, key, "", "", nil, 0, shaHex(nil))
	if err != nil {
		return nil, err
	}
	if res.StatusCode != http.StatusOK || res.ContentLength < 0 {
		res.Body.Close()
		return nil, errors.New("unexpected streamed S3 object response")
	}
	if res.ContentLength < minimum || res.ContentLength > maximum {
		res.Body.Close()
		return nil, ErrSizeMismatch
	}
	return res.Body, nil
}

func (c *Client) Put(ctx context.Context, key, mime string, data []byte) error {
	resp, err := c.do(ctx, http.MethodPut, key, mime, "", data)
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

// PutIfAbsent atomically creates a key and reports fs.ErrExist on conflict.
func (c *Client) PutIfAbsent(ctx context.Context, key, mime string, data []byte) error {
	u, err := c.objectURL(key)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, u.String(), bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("If-None-Match", "*")
	req.Header.Set("Content-Type", mime)
	resp, err := c.send(c.http, req, shaHex(data))
	if err == nil {
		return resp.Body.Close()
	}
	var status *StatusError
	if errors.As(err, &status) && status.StatusCode == http.StatusPreconditionFailed {
		return fs.ErrExist
	}
	return err
}

// PutImmutable conditionally creates a key and verifies existing bytes after
// an idempotent retry. The condition is part of the request signature.
func (c *Client) PutImmutable(ctx context.Context, key, mime string, data []byte) error {
	err := c.PutIfAbsent(ctx, key, mime, data)
	if !errors.Is(err, fs.ErrExist) {
		return err
	}
	current, err := c.Get(ctx, key, int64(len(data)))
	if err != nil {
		return err
	}
	if !bytes.Equal(current, data) {
		return errors.New("immutable object differs from proposed bytes")
	}
	return nil
}

func readBounded(r io.Reader, limit int64) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > limit {
		return nil, errors.New("S3 object exceeds requested size")
	}
	return b, nil
}

func (c *Client) Get(ctx context.Context, key string, maxBytes int64) ([]byte, error) {
	if maxBytes < 0 || maxBytes == math.MaxInt64 {
		return nil, errors.New("invalid S3 read bound")
	}
	resp, err := c.do(ctx, http.MethodGet, key, "", "", nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.ContentLength > maxBytes {
		return nil, errors.New("unexpected S3 object length or status")
	}
	return readBounded(resp.Body, maxBytes)
}

// GetRange requires the exact requested byte interval. A backend ignoring Range
// cannot turn a page request into an unbounded object download.
func (c *Client) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	if offset < 0 || length < 1 || length == math.MaxInt64 || offset > math.MaxInt64-length {
		return nil, errors.New("invalid S3 byte range")
	}
	end := offset + length - 1
	span := fmt.Sprintf("%d-%d", offset, end)
	resp, err := c.do(ctx, http.MethodGet, key, "", "bytes="+span, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	total, ok := strings.CutPrefix(resp.Header.Get("Content-Range"), "bytes "+span+"/")
	size, parseErr := strconv.ParseInt(total, 10, 64)
	if resp.StatusCode != http.StatusPartialContent || !ok || parseErr != nil || size <= end {
		return nil, errors.New("S3 did not return the requested byte range")
	}
	data, err := readBounded(resp.Body, length)
	if err == nil && int64(len(data)) != length {
		return nil, io.ErrUnexpectedEOF
	}
	return data, err
}
