package guestd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

// Client has no caller-provided URL. The node pins the dialer to a specific
// loopback publication, unix socket or hypervisor stream.
type Client struct {
	instance, token string
	http, snapshots *http.Client
}

func NewClient(instance, token string, dial func(context.Context) (net.Conn, error)) (*Client, error) {
	if !validID.MatchString(instance) || !validSecret(token) || dial == nil {
		return nil, api.ErrInvalid
	}
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	tr := &http.Transport{Protocols: protocols, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return dial(ctx) }, IdleConnTimeout: time.Minute, ResponseHeaderTimeout: 30 * time.Second, MaxResponseHeaderBytes: 16 << 10}
	denyRedirect := func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	snapshotTransport := tr.Clone()
	snapshotTransport.ResponseHeaderTimeout = 90 * time.Second
	return &Client{instance: instance, token: token,
		http:      &http.Client{Transport: tr, CheckRedirect: denyRedirect},
		snapshots: &http.Client{Transport: snapshotTransport, CheckRedirect: denyRedirect, Timeout: 90 * time.Second},
	}, nil
}
func (c *Client) Close() {
	c.http.CloseIdleConnections()
	c.snapshots.CloseIdleConnections()
}
func (c *Client) do(ctx context.Context, method, path string, body io.Reader) (*http.Response, error) {
	return c.doSession(ctx, method, path, body, "")
}

func (c *Client) doSession(ctx context.Context, method, path string, body io.Reader, session string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, "http://guest.internal"+path, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("X-Lamp-Instance", c.instance)
	// HTTP/2 multiplexes unrelated runs over one long-lived node tunnel.
	// Carry W3C trace context per request, without exporting user baggage.
	telemetry.InjectTrace(ctx, req.Header)
	req.Header.Set("Authorization", "Bearer "+c.token)
	if session != "" {
		req.Header.Set(browserSessionHeader, session)
	}
	client := c.http
	if path == workspaceSnapshotPath {
		client = c.snapshots
	}
	res, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	if res.StatusCode >= 200 && res.StatusCode < 300 {
		return res, nil
	}
	res.Body.Close()
	var cause error
	switch res.StatusCode {
	case 400:
		cause = api.ErrInvalid
	case 403:
		cause = api.ErrForbidden
	case 404:
		cause = os.ErrNotExist
	case 409:
		cause = api.ErrConflict
	case 413:
		cause = errQuota
	case 429:
		cause = ErrJobCapacity
	default:
		cause = errors.New("guest RPC failed")
	}
	return nil, fmt.Errorf("guest HTTP %d: %w", res.StatusCode, cause)
}
func (c *Client) json(ctx context.Context, method, p string, q, v any) error {
	var body io.Reader
	if q != nil {
		b, err := json.Marshal(q)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	res, err := c.do(ctx, method, p, body)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	b, err := io.ReadAll(io.LimitReader(res.Body, (1<<20)+1))
	if err != nil {
		return err
	}
	if len(b) > 1<<20 {
		return api.ErrInvalid
	}
	return json.Unmarshal(b, v)
}
func (c *Client) AttachOrStartJob(ctx context.Context, q ExecRequest) (JobReceipt, error) {
	var out JobReceipt
	err := c.json(ctx, "POST", "/v1/jobs", q, &out)
	return out, err
}
func (c *Client) GetJob(ctx context.Context, id string) (JobReceipt, error) {
	var out JobReceipt
	err := c.json(ctx, "GET", "/v1/jobs?id="+url.QueryEscape(id), nil, &out)
	return out, err
}
func (c *Client) CancelJob(ctx context.Context, req CancelJobRequest) (JobReceipt, error) {
	var out JobReceipt
	err := c.json(ctx, "POST", "/v1/jobs/cancel", req, &out)
	return out, err
}
func (c *Client) StreamJob(ctx context.Context, id string, after int64, emit func(Event) error) error {
	if after < 0 || emit == nil {
		return api.ErrInvalid
	}
	res, err := c.do(ctx, "GET", "/v1/jobs/stream?id="+url.QueryEscape(id)+"&after="+strconv.FormatInt(after, 10), nil)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	dec := json.NewDecoder(io.LimitReader(res.Body, 16<<20))
	for {
		var event Event
		if err := dec.Decode(&event); err != nil {
			if err == io.EOF {
				if res.Trailer.Get("X-Lamp-Stream-Complete") == "1" {
					return nil
				}
				return io.ErrUnexpectedEOF
			}
			return err
		}
		if event.Seq != after+1 {
			return api.ErrConflict
		}
		after = event.Seq
		if err = emit(event); err != nil {
			return err
		}
		if event.Receipt != nil {
			return nil
		}
	}
}
func (c *Client) ExecCommand(ctx context.Context, q ExecRequest, emit func(Event) error) (JobReceipt, error) {
	job, err := c.AttachOrStartJob(ctx, q)
	if err != nil {
		return JobReceipt{}, err
	}
	err = c.StreamJob(ctx, job.ID, 0, func(e Event) error {
		if e.Receipt != nil {
			job = *e.Receipt
		}
		if emit != nil {
			return emit(e)
		}
		return nil
	})
	return job, err
}
func (c *Client) ReadFile(ctx context.Context, p string) (io.ReadCloser, error) {
	res, err := c.do(ctx, "GET", "/v1/files?path="+url.QueryEscape(p), nil)
	if err != nil {
		return nil, err
	}
	return res.Body, nil
}
func (c *Client) WriteFile(ctx context.Context, p string, src io.Reader) error {
	if src == nil {
		return api.ErrInvalid
	}
	res, err := c.do(ctx, "PUT", "/v1/files?path="+url.QueryEscape(p), src)
	if err != nil {
		return err
	}
	return res.Body.Close()
}
func (c *Client) Stat(ctx context.Context, p string) (FileInfo, error) {
	var out FileInfo
	err := c.json(ctx, "GET", "/v1/stat?path="+url.QueryEscape(p), nil, &out)
	return out, err
}
func (c *Client) Health(ctx context.Context) error {
	var out struct{ Ready bool }
	if err := c.json(ctx, "GET", "/v1/health", nil, &out); err != nil {
		return err
	}
	if !out.Ready {
		return errors.New("guest not ready")
	}
	return nil
}
func (c *Client) Activity(ctx context.Context) (Activity, error) {
	var out Activity
	err := c.json(ctx, "GET", "/v1/activity", nil, &out)
	return out, err
}
func (c *Client) Quiesce(ctx context.Context) error { return c.lifecycle(ctx, "/v1/quiesce") }
func (c *Client) Thaw(ctx context.Context) error    { return c.lifecycle(ctx, "/v1/thaw") }
func (c *Client) lifecycle(ctx context.Context, p string) error {
	res, err := c.do(ctx, "POST", p, nil)
	if err != nil {
		return err
	}
	return res.Body.Close()
}
