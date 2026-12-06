package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"regexp"
	"runtime"
	"strings"
	"time"
	"unicode"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

const edgePrefix = "/v1/agent-api/edge"

func httpClient() *http.Client {
	return &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}
func gatewayOrigin(raw string, local bool) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Opaque != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.EscapedPath() != "" && u.EscapedPath() != "/" || strings.ContainsAny(raw, "?#\\") {
		return "", errors.New("supply a gateway origin without credentials, path, query or fragment")
	}
	host := strings.ToLower(u.Hostname())
	ip, _ := netip.ParseAddr(host)
	if u.Scheme != "https" && !(local && u.Scheme == "http" && (ip.IsLoopback() || host == "localhost")) {
		return "", errors.New("gateway requires HTTPS; local development HTTP requires --insecure-loopback")
	}
	return u.Scheme + "://" + u.Host, nil
}

func post(ctx context.Context, client *http.Client, origin, path string, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, origin+edgePrefix+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	telemetry.InjectTrace(ctx, req.Header)
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		if res.StatusCode == 401 || res.StatusCode == 403 || res.StatusCode == 410 {
			return fmt.Errorf("%w: gateway returned HTTP %d", api.ErrForbidden, res.StatusCode)
		}
		if res.StatusCode >= 300 && res.StatusCode < 500 && res.StatusCode != 408 && res.StatusCode != 425 && res.StatusCode != 429 {
			return fmt.Errorf("%w: gateway returned HTTP %d", api.ErrInvalid, res.StatusCode)
		}
		return fmt.Errorf("gateway returned HTTP %d", res.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, 65537))
	if err != nil {
		return err
	}
	if len(data) > 65536 || json.Unmarshal(data, out) != nil {
		return fmt.Errorf("%w: invalid gateway response", api.ErrInvalid)
	}
	return nil
}

var userCode = regexp.MustCompile("^[A-Za-z0-9-]{4,32}$")

func login(ctx context.Context, dir, raw, name string, local bool, client *http.Client, out io.Writer) error {
	origin, err := gatewayOrigin(raw, local)
	if err != nil {
		return err
	}
	if name == "" || len(name) > 128 || name != strings.TrimSpace(name) || strings.ContainsFunc(name, unicode.IsControl) {
		return errors.New("invalid device name")
	}
	guard, err := lockState(dir)
	if err != nil {
		return err
	}
	defer guard.Close()
	var existing pairing
	if err = readPrivate(dir, credentialFile, &existing); err == nil {
		return errors.New("already paired; stop lamp-edge up and run lamp-edge logout to pair again")
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	var ticket edge.PairTicket
	if err = post(ctx, client, origin, "/pair/start", edge.PairStart{DeviceName: name, OSArch: runtime.GOOS + "/" + runtime.GOARCH, PublicKey: pub}, &ticket); err != nil {
		return err
	}
	id, decodeErr := base64.RawURLEncoding.DecodeString(ticket.PairID)
	if decodeErr != nil || len(id) != 32 || !userCode.MatchString(ticket.UserCode) || ticket.IntervalSeconds < 1 || ticket.IntervalSeconds > 30 || !ticket.ExpiresAt.After(time.Now()) {
		return errors.New("invalid or expired pairing ticket")
	}
	fmt.Fprintf(out, "Open Local devices in your signed-in workbench for %s. Compare the public key fingerprint and approve code %s.\nFingerprint (SHA-256): %x\n", origin, ticket.UserCode, sha256.Sum256(pub))
	expires := minTime(ticket.ExpiresAt, time.Now().Add(5*time.Minute))
	polling, cancel := context.WithDeadline(ctx, expires)
	defer cancel()
	poll := edge.PairPoll{PairID: ticket.PairID, Signature: ed25519.Sign(priv, edge.PairProofMessage(ticket.PairID))}
	ticker := time.NewTicker(time.Duration(ticket.IntervalSeconds) * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-polling.Done():
			return polling.Err()
		case <-ticker.C:
		}
		var result edge.PairResult
		if err = post(polling, client, origin, "/pair/poll", poll, &result); err != nil {
			if errors.Is(err, api.ErrForbidden) || errors.Is(err, api.ErrInvalid) {
				return err
			}
			if polling.Err() != nil {
				return polling.Err()
			}
			continue // Retry the same signed claim until the original ticket expires.
		}
		if result.Status == edge.Pending {
			continue
		}
		if result.Status != edge.Approved || !edge.ValidBindingID(result.DeviceID) {
			return errors.New("device pairing was declined or invalid")
		}
		p := pairing{Gateway: origin, DeviceID: result.DeviceID, TenantID: result.TenantID, UserID: result.UserID, Seed: priv.Seed(), ServerJWKS: result.ServerJWKS}
		if !p.valid() {
			return errors.New("invalid approved device")
		}
		if _, err = identity.NewEdgeVerifier(p.ServerJWKS); err != nil {
			return errors.New("invalid gateway verification keys")
		}
		if err = savePrivate(dir, credentialFile, p); err != nil {
			return err
		}
		fmt.Fprintln(out, "Device paired. Run lamp-edge up --workspace DIR to share a directory.")
		return nil
	}
}
func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}
