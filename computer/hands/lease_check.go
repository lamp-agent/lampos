package hands

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

type LeaseChecker = identity.LeaseCheck

// NewLeaseChecker calls the authoritative runtime before admitting an agent operation.
func NewLeaseChecker(origin string, authority *identity.Authority) (LeaseChecker, error) {
	u, err := url.Parse(origin)
	if authority == nil || err != nil || (u.Scheme != "http" && u.Scheme != "https") ||
		u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" ||
		(u.EscapedPath() != "" && u.EscapedPath() != "/") {
		return nil, api.ErrInvalid
	}
	endpoint := u.JoinPath("internal/lamp/runtime/v1/CheckLease").String()
	client := &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return func(ctx context.Context, owner api.Scope, actor identity.Actor) error {
		probe := identity.NewLeaseProbe(owner, actor)
		probe.ReleaseOnly = identity.IsLeaseRelease(ctx)
		probe.ControlScope = identity.ManualControlScope(ctx)
		probe.CancellationOnly = identity.IsCancellationProbe(ctx)
		body, err := json.Marshal(probe)
		if err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
		if err != nil {
			return err
		}
		token, err := authority.MintWorkload(identity.Runtime)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		telemetry.Inject(ctx, req.Header)
		res, err := client.Do(req)
		if err != nil {
			return ErrUnavailable
		}
		defer res.Body.Close()
		if probe.CancellationOnly && res.StatusCode == http.StatusGone {
			var problem struct {
				Code string `json:"code"`
			}
			data, err := io.ReadAll(io.LimitReader(res.Body, 1025))
			if err != nil || len(data) > 1024 || json.Unmarshal(data, &problem) != nil || problem.Code != "run_canceled" {
				return ErrUnavailable
			}
			return api.ErrRunCanceled
		}
		if res.StatusCode == http.StatusTooManyRequests {
			return fault.Limit(api.ParseRetryAfter(res.Header.Get("Retry-After"), time.Now()), ErrCapacity)
		}
		if res.StatusCode >= 500 {
			return fault.New(fault.TransientUpstream, ErrUnavailable)
		}
		if res.StatusCode != http.StatusOK {
			return api.ErrForbidden
		}
		data, err := io.ReadAll(io.LimitReader(res.Body, 1025))
		var acknowledgement map[string]json.RawMessage
		if err != nil || len(data) > 1024 || json.Unmarshal(data, &acknowledgement) != nil || acknowledgement == nil || len(acknowledgement) != 0 {
			return ErrUnavailable
		}
		return nil
	}, nil
}

func LoadComputerAuthority() (*identity.Authority, error) {
	identity.SetKeyRotationObserver(telemetry.AuditKeyRotation)
	return identity.LoadAuthority(identity.Computerd)
}
