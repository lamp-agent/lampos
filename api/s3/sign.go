package s3

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

const algorithm = "AWS4-HMAC-SHA256"

// S3 encodes bytes using RFC 3986 unreserved characters and uppercase hex
// escapes. Object paths preserve slashes and never undergo path normalization.
func uriEncode(value string, keepSlash bool) string {
	const digits = "0123456789ABCDEF"
	var b strings.Builder
	for i := 0; i < len(value); i++ {
		c := value[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9',
			c == '-', c == '_', c == '.', c == '~', c == '/' && keepSlash:
			b.WriteByte(c)
		default:
			b.WriteByte('%')
			b.WriteByte(digits[c>>4])
			b.WriteByte(digits[c&15])
		}
	}
	return b.String()
}

func shaHex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func mac(key []byte, value string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(value))
	return h.Sum(nil)
}

func signedHeaders(host string, fields http.Header) (block, names string) {
	values := map[string]string{"host": host}
	for k, v := range fields {
		values[strings.ToLower(k)] = strings.Join(strings.Fields(strings.Join(v, ",")), " ")
	}
	keys := make([]string, 0, len(values))
	for k := range values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(k + ":" + values[k] + "\n")
	}
	return b.String(), strings.Join(keys, ";")
}

func (c *Client) signature(method string, u *url.URL, timestamp, scope, headerBlock, headerNames, payload string) string {
	canonical := strings.Join([]string{method, uriEncode(u.Path, true), u.RawQuery, headerBlock, headerNames, payload}, "\n")
	toSign := strings.Join([]string{algorithm, timestamp, scope, shaHex([]byte(canonical))}, "\n")
	key := mac([]byte("AWS4"+c.config.SecretKey), timestamp[:8])
	key = mac(key, c.config.Region)
	key = mac(key, "s3")
	key = mac(key, "aws4_request")
	return hex.EncodeToString(mac(key, toSign))
}

func (c *Client) timestamp() (stamp, scope string) {
	stamp = c.now().UTC().Format("20060102T150405Z")
	return stamp, stamp[:8] + "/" + c.config.Region + "/s3/aws4_request"
}

func (c *Client) authorize(req *http.Request, data []byte) {
	c.authorizeHash(req, shaHex(data))
}

func (c *Client) authorizeHash(req *http.Request, payload string) {
	stamp, scope := c.timestamp()
	req.Header.Set("X-Amz-Date", stamp)
	req.Header.Set("X-Amz-Content-Sha256", payload)
	if c.config.SessionToken != "" {
		req.Header.Set("X-Amz-Security-Token", c.config.SessionToken)
	}
	block, names := signedHeaders(req.URL.Host, req.Header)
	sig := c.signature(req.Method, req.URL, stamp, scope, block, names, payload)
	req.Header.Set("Authorization", algorithm+" Credential="+c.config.AccessKey+"/"+scope+",SignedHeaders="+names+",Signature="+sig)
}

func (c *Client) presignURL(method string, u *url.URL, ttl time.Duration, headers http.Header) (string, error) {
	if ttl < time.Second || ttl > 7*24*time.Hour || ttl%time.Second != 0 {
		return "", errors.New("S3 presign duration must be whole seconds between one second and seven days")
	}
	stamp, scope := c.timestamp()
	block, names := signedHeaders(u.Host, headers)
	q := url.Values{}
	q.Set("X-Amz-Algorithm", algorithm)
	q.Set("X-Amz-Credential", c.config.AccessKey+"/"+scope)
	q.Set("X-Amz-Date", stamp)
	q.Set("X-Amz-Expires", strconv.FormatInt(int64(ttl/time.Second), 10))
	q.Set("X-Amz-SignedHeaders", names)
	if c.config.SessionToken != "" {
		q.Set("X-Amz-Security-Token", c.config.SessionToken)
	}
	u.RawQuery = strings.ReplaceAll(q.Encode(), "+", "%20")
	sig := c.signature(method, u, stamp, scope, block, names, "UNSIGNED-PAYLOAD")
	u.RawQuery += "&X-Amz-Signature=" + sig
	return u.String(), nil
}

func (c *Client) presign(ctx context.Context, method, key string, ttl time.Duration, headers http.Header) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	u, err := c.objectURL(key)
	if err != nil {
		return "", err
	}
	return c.presignURL(method, u, ttl, headers)
}

func (c *Client) PresignGet(ctx context.Context, key string, ttl time.Duration) (string, error) {
	return c.presign(ctx, http.MethodGet, key, ttl, nil)
}

func (c *Client) PresignPut(ctx context.Context, key string, ttl time.Duration) (string, error) {
	return c.presign(ctx, http.MethodPut, key, ttl, nil)
}

// PresignUpload binds the declared size and media type to the upload signature.
// Callers validate their upload policy before issuing the URL.
func (c *Client) PresignUpload(ctx context.Context, key, mime string, size int64, ttl time.Duration) (string, error) {
	if size <= 0 || strings.TrimSpace(mime) == "" || strings.ContainsAny(mime, "\r\n") {
		return "", errors.New("invalid S3 upload dimensions")
	}
	headers := http.Header{}
	headers.Set("Content-Length", strconv.FormatInt(size, 10))
	headers.Set("Content-Type", mime)
	return c.presign(ctx, http.MethodPut, key, ttl, headers)
}
