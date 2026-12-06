package remote

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"golang.org/x/net/http/httpguts"
)

func safeHeaderValue(value string) bool {
	return httpguts.ValidHeaderFieldValue(value) && !strings.ContainsAny(value, "\r\n")
}

// The publication validator handles header names and references. Validate
// the resolved values again here, and reserve HTTP replay-control headers.
func (b *Bridge) headers(headers map[string]string, endpoint string) (map[string]string, error) {
	out := make(map[string]string, len(headers))
	for key, value := range headers {
		k := http.CanonicalHeaderKey(key)
		if k == "Idempotency-Key" || k == "X-Idempotency-Key" || strings.HasPrefix(k, "Proxy-") {
			return nil, api.ErrInvalid
		}
		ref, secret := strings.CutPrefix(value, "secret:")
		if secret {
			if b.config.ResolveSecret == nil {
				return nil, api.ErrForbidden
			}
			var ok bool
			value, ok = b.config.ResolveSecret(endpoint, ref)
			if !ok || value == "" {
				return nil, api.ErrForbidden
			}
		}
		if len(value) > 8192 || strings.IndexFunc(value, func(r rune) bool { return r < 32 || r > 126 }) >= 0 {
			return nil, api.ErrInvalid
		}
		out[k] = value
	}
	return out, nil
}

func (b *Bridge) httpCall(ctx context.Context, s api.RemoteToolSpec, endpoint string, args json.RawMessage, passport, key string) (json.RawMessage, health, error) {
	if b.config.ResolveSecret == nil || s.SigningSecret == "" {
		return nil, ignored, api.ErrForbidden
	}
	secret, ok := b.config.ResolveSecret(endpoint, s.SigningSecret)
	if !ok || secret == "" {
		return nil, ignored, api.ErrForbidden
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(args))
	if err != nil {
		return nil, ignored, api.ErrInvalid
	}
	headers, err := b.headers(s.Headers, endpoint)
	if err != nil {
		return nil, ignored, err
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(args)
	req.Header.Set("X-Lamp-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	req.Header.Set("X-Lamp-Idempotency-Key", key)
	req.Header.Set("X-Lamp-Agent-Passport", passport)
	req.Header.Set("Content-Type", "application/json")
	if req.Header.Get("Accept") == "" {
		req.Header.Set("Accept", "application/json")
	}
	if err := defcon.CheckExternalTool(s.SideEffectClass); err != nil {
		return nil, ignored, err
	}
	resp, err := b.client.Do(req)
	if err != nil {
		return nil, failed, fault.New(fault.TransientUpstream, nil)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		switch {
		case resp.StatusCode == http.StatusTooManyRequests:
			return nil, ignored, fault.Limit(api.ParseRetryAfter(resp.Header.Get("Retry-After"), time.Now()), nil)
		case resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode >= 500:
			return nil, failed, fault.New(fault.TransientUpstream, nil)
		case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
			return nil, healthy, fault.New(fault.PolicyViolation, nil)
		case resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusUnprocessableEntity:
			return nil, healthy, fault.New(fault.CognitiveRecoverable, nil)
		default:
			// Unknown remote outcomes must remain uncertain for external mutations.
			return nil, healthy, fault.New(fault.InternalInvariant, nil)
		}
	}
	if resp.StatusCode == http.StatusNoContent {
		return json.RawMessage("null"), healthy, nil
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxWireBytes+1))
	if err != nil {
		return nil, failed, errors.New("incomplete remote tool response")
	}
	if len(data) > maxWireBytes || !json.Valid(data) {
		return nil, healthy, errors.New("remote tool returned invalid or oversized JSON")
	}
	return data, healthy, nil
}
