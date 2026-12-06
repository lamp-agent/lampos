package main

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/computer/edge/transport"
	"github.com/lamp-agent/lampos/computer/edge/workspace"
	"github.com/lamp-agent/lampos/pkg/identity"
)

var mountAlias = regexp.MustCompile("^[a-z0-9][a-z0-9_-]{0,62}$")

func containsDir(parent, child string) bool {
	rel, err := filepath.Rel(parent, child)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator))
}

func resolveRoot(dir, path string) (string, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	info, err := os.Lstat(absolute)
	if err != nil {
		return "", err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return "", errors.New("choose a real workspace directory")
	}
	root, err := filepath.EvalSymlinks(absolute)
	if err != nil {
		return "", err
	}
	state, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return "", err
	}
	if containsDir(root, state) || containsDir(state, root) {
		return "", errors.New("choose a workspace separate from the device credential directory")
	}
	return root, nil
}

func mountCapabilities(write, execute bool, ports string) (edge.Capabilities, error) {
	c := edge.Capabilities{Read: true, Write: write, Exec: execute}
	if ports != "" {
		for field := range strings.SplitSeq(ports, ",") {
			field = strings.TrimSpace(field)
			port, err := strconv.Atoi(field)
			if err != nil || !api.ValidPreviewPort(port) || strconv.Itoa(port) != field {
				return edge.Capabilities{}, errors.New("choose unprivileged preview ports from 1024 to 65535 outside the reserved control listeners")
			}
			c.PreviewPorts = append(c.PreviewPorts, port)
		}
		slices.Sort(c.PreviewPorts)
	}
	return c, c.Validate()
}

func up(ctx context.Context, dir, path, alias, policy string, caps edge.Capabilities, local bool, client *http.Client, out io.Writer) error {
	if err := caps.Validate(); err != nil {
		return err
	}
	active := caps.Write || caps.Exec || len(caps.PreviewPorts) != 0
	if policy != "" && (!strings.EqualFold(policy, edge.ReadOnly) || active) {
		return errors.New("--exec-policy accepts read_only and cannot be combined with device-local opt-ins")
	}
	guard, err := lockState(dir)
	if err != nil {
		return err
	}
	defer guard.Close()
	var p pairing
	credentialIdentity, err := readPrivateIdentity(dir, credentialFile, &p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return errors.New("pair this device with lamp-edge login first")
		}
		return err
	}
	if !p.valid() || !edge.ValidBindingID(p.DeviceID) {
		return errors.New("invalid local device pairing")
	}
	origin, err := gatewayOrigin(p.Gateway, local)
	if err != nil {
		return err
	}
	verifier, err := identity.NewEdgeVerifier(p.ServerJWKS)
	if err != nil {
		return errors.New("invalid pinned gateway verification keys")
	}
	if len(caps.PreviewPorts) > 0 && !verifier.CanVerifyPreview() {
		return errors.New("re-pair this device to pin the gateway signing key required for local previews")
	}
	root, err := resolveRoot(dir, path)
	if err != nil {
		return err
	}
	if alias == "" {
		alias = strings.ToLower(filepath.Base(root))
	}
	if !mountAlias.MatchString(alias) {
		return errors.New("choose --alias with 1 to 63 lowercase letters, numbers, hyphens or underscores, starting with a letter or number")
	}
	owner := api.Scope{TenantID: p.TenantID, UserID: p.UserID}
	mount := edge.MountID(p.DeviceID, alias)
	ws, err := workspace.Open(root, owner, p.DeviceID, mount, verifier, credentialIdentity)
	if err != nil {
		return err
	}
	defer ws.Close()
	if caps.Write {
		private := filepath.Join(dir, "shadow-"+mount)
		if err = prepareDirectory(private); err != nil {
			return err
		}
		if err = ws.EnableWrites(private); err != nil {
			return err
		}
	}
	if err = bindPath(dir, p.DeviceID, alias, root); err != nil {
		return err
	}
	spec := edge.MountSpec{Alias: alias, RootPathDisplay: alias, ExecPolicy: edge.ReadOnly, Capabilities: caps}
	if active {
		spec.ExecPolicy = edge.LocalOptIn
	}
	raw, err := json.Marshal([]edge.MountSpec{spec})
	if err != nil {
		return err
	}
	encoded := base64.RawURLEncoding.EncodeToString(raw)
	key := ed25519.NewKeyFromSeed(p.Seed)
	auth := func(ctx context.Context) (http.Header, error) {
		return connectHeaders(ctx, client, origin, p.DeviceID, encoded, key)
	}
	endpoint := "ws" + strings.TrimPrefix(origin, "http") + edgePrefix + "/connect"
	fmt.Fprintf(out, "Serving workspace %q while connected (write=%t, approved exec=%t, preview ports=%v). Press Ctrl+C to stop.\n", alias, caps.Write, caps.Exec, caps.PreviewPorts)
	if caps.Exec {
		fmt.Fprintln(out, "Commands individually approved in the workbench run with your OS user's permissions.")
	}
	device := deviceMount{workspace: ws, verifier: verifier, caps: caps, owner: owner, device: p.DeviceID, mount: mount, profile: dir, out: out}
	return transport.ConnectWithPreview(ctx, endpoint, client, auth, device.execute, device.openPreview)
}

func connectHeaders(ctx context.Context, c *http.Client, origin, id, mounts string, priv ed25519.PrivateKey) (http.Header, error) {
	var challenge edge.Challenge
	if err := post(ctx, c, origin, "/challenge", edge.ChallengeRequest{DeviceID: id}, &challenge); err != nil {
		return nil, err
	}
	raw, err := base64.RawURLEncoding.DecodeString(challenge.Nonce)
	if err != nil || len(raw) != 32 || !challenge.ExpiresAt.After(time.Now()) {
		return nil, fmt.Errorf("%w: invalid device challenge", api.ErrInvalid)
	}
	msg := edge.ConnectProofMessage(id, challenge.Nonce, mounts)
	headers := http.Header{}
	headers.Set(edge.HeaderDevice, id)
	headers.Set(edge.HeaderNonce, challenge.Nonce)
	headers.Set(edge.HeaderMounts, mounts)
	headers.Set(edge.HeaderSignature, base64.RawURLEncoding.EncodeToString(ed25519.Sign(priv, msg)))
	return headers, nil
}
