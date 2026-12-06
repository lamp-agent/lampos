// Package edgeregistry stores device consent and session workspace bindings.
package edgeregistry

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base32"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"filippo.io/edwards25519"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
)

type pairRecord struct {
	HandleHash, UserHash, PublicKey []byte
	DeviceID, DeviceName, OSArch    string
	ExpiresAt                       time.Time
}

type backend interface {
	savePair(context.Context, pairRecord) error
	pairInfo(context.Context, api.Scope, []byte) (edge.PairInfo, error)
	approvePair(context.Context, api.Scope, []byte, string) error
	pollPair(context.Context, []byte, []byte, []byte) (edge.PairResult, error)
	devices(context.Context, api.Scope) ([]edge.Device, error)
	revoke(context.Context, api.Scope, string) error
	identity(context.Context, string) (edge.Identity, error)
	mount(context.Context, api.Scope, string, edge.MountSpec) (edge.Mount, error)
	mountCapabilities(context.Context, api.Scope, edge.Target) (edge.Capabilities, error)
	revokeMount(context.Context, api.Scope, string, string) error
	bind(context.Context, api.Scope, string, edge.Target) error
	binding(context.Context, api.Scope, string) (sessionBinding, error)
	presence(context.Context, api.Scope, string, string, string, string, time.Time, string, edge.Capabilities) error
}

type registry struct{ backend backend }

type sessionBinding struct {
	target   edge.Target
	revision uint64
}

var (
	idPattern       = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
	aliasPattern    = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)
	osArchPattern   = regexp.MustCompile(`^[a-z0-9]{1,24}/[a-z0-9_]{1,24}$`)
	userCodePattern = regexp.MustCompile(`^[A-Z2-7]{12}$`)
)

func digest(s string) []byte {
	sum := sha256.Sum256([]byte(s))
	return sum[:]
}
func fingerprint(key []byte) string {
	sum := sha256.Sum256(key)
	return hex.EncodeToString(sum[:])
}
func labelOK(s string, limit int) bool {
	return s != "" && s == strings.TrimSpace(s) && len(s) <= limit && utf8.ValidString(s) && strings.IndexFunc(s, unicode.IsControl) == -1
}
func codeHash(code string) ([]byte, error) {
	code = strings.ToUpper(strings.TrimSpace(code))
	if len(code) == 14 && code[4] == '-' && code[9] == '-' {
		code = code[:4] + code[5:9] + code[10:]
	}
	if !userCodePattern.MatchString(code) {
		return nil, api.ErrInvalid
	}
	return digest(code), nil
}
func (r *registry) Start(ctx context.Context, q edge.PairStart) (edge.PairTicket, error) {
	if !labelOK(q.DeviceName, 128) || !osArchPattern.MatchString(q.OSArch) || len(q.PublicKey) != ed25519.PublicKeySize {
		return edge.PairTicket{}, api.ErrInvalid
	}
	point, err := new(edwards25519.Point).SetBytes(q.PublicKey)
	if err != nil || !bytes.Equal(point.Bytes(), q.PublicKey) || new(edwards25519.Point).MultByCofactor(point).Equal(edwards25519.NewIdentityPoint()) == 1 {
		return edge.PairTicket{}, api.ErrInvalid
	}
	var entropy [56]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return edge.PairTicket{}, err
	}
	handle := base64.RawURLEncoding.EncodeToString(entropy[:32])
	code := base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(entropy[32:40])[:12]
	id := entropy[40:]
	id[6] = (id[6] & 0x0f) | 0x40
	id[8] = (id[8] & 0x3f) | 0x80
	expires := time.Now().UTC().Add(5 * time.Minute)
	p := pairRecord{DeviceID: fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:]), HandleHash: digest(handle), UserHash: digest(code), PublicKey: q.PublicKey, DeviceName: q.DeviceName, OSArch: q.OSArch, ExpiresAt: expires}
	if err := r.backend.savePair(ctx, p); err != nil {
		return edge.PairTicket{}, err
	}
	return edge.PairTicket{PairID: handle, UserCode: code[:4] + "-" + code[4:8] + "-" + code[8:], ExpiresAt: expires, IntervalSeconds: 2}, nil
}
func (r *registry) PairInfo(ctx context.Context, o api.Scope, code string) (edge.PairInfo, error) {
	if err := o.Validate(); err != nil {
		return edge.PairInfo{}, err
	}
	h, err := codeHash(code)
	if err != nil {
		return edge.PairInfo{}, err
	}
	return r.backend.pairInfo(ctx, o, h)
}
func (r *registry) Approve(ctx context.Context, o api.Scope, code, fp string) error {
	if err := o.Validate(); err != nil {
		return err
	}
	h, err := codeHash(code)
	if err != nil {
		return err
	}
	v, err := hex.DecodeString(fp)
	if err != nil || len(v) != 32 || fp != hex.EncodeToString(v) {
		return api.ErrInvalid
	}
	return r.backend.approvePair(ctx, o, h, fp)
}
func (r *registry) Poll(ctx context.Context, q edge.PairPoll) (edge.PairResult, error) {
	b, err := base64.RawURLEncoding.Strict().DecodeString(q.PairID)
	if err != nil || len(b) != 32 || len(q.Signature) != ed25519.SignatureSize {
		return edge.PairResult{}, api.ErrForbidden
	}
	return r.backend.pollPair(ctx, digest(q.PairID), edge.PairProofMessage(q.PairID), q.Signature)
}
func (r *registry) Devices(ctx context.Context, o api.Scope) ([]edge.Device, error) {
	if err := o.Validate(); err != nil {
		return nil, err
	}
	return r.backend.devices(ctx, o)
}
func (r *registry) Revoke(ctx context.Context, o api.Scope, id string) error {
	if o.Validate() != nil || !idPattern.MatchString(id) {
		return api.ErrInvalid
	}
	return r.backend.revoke(ctx, o, id)
}
func (r *registry) DeviceIdentity(ctx context.Context, id string) (edge.Identity, error) {
	if !idPattern.MatchString(id) {
		return edge.Identity{}, api.ErrForbidden
	}
	return r.backend.identity(ctx, id)
}
func (r *registry) RegisterMount(ctx context.Context, o api.Scope, id string, m edge.MountSpec) (edge.Mount, error) {
	if m.ExecPolicy == "" {
		m.ExecPolicy = edge.ReadOnly
	}
	if o.Validate() != nil || !idPattern.MatchString(id) || !aliasPattern.MatchString(m.Alias) || m.RootPathDisplay != m.Alias ||
		m.ValidateCapabilities() != nil {
		return edge.Mount{}, api.ErrInvalid
	}
	m.Capabilities = copyCapabilities(m.Capabilities)
	m.Capabilities.Read = true // Legacy read-only registrations omit capabilities.
	return r.backend.mount(ctx, o, id, m)
}

func copyCapabilities(c edge.Capabilities) edge.Capabilities {
	c.PreviewPorts = slices.Clone(c.PreviewPorts)
	return c
}

func sameCapabilities(a, b edge.Capabilities) bool {
	return a.Read == b.Read && a.Write == b.Write && a.Exec == b.Exec && slices.Equal(a.PreviewPorts, b.PreviewPorts)
}

func (r *registry) MountCapabilities(ctx context.Context, o api.Scope, target edge.Target) (edge.Capabilities, error) {
	if o.Validate() != nil || !idPattern.MatchString(target.DeviceID) || !idPattern.MatchString(target.MountID) {
		return edge.Capabilities{}, api.ErrForbidden
	}
	return r.backend.mountCapabilities(ctx, o, target)
}
func (r *registry) RevokeMount(ctx context.Context, o api.Scope, id, mount string) error {
	if o.Validate() != nil || !idPattern.MatchString(id) || !idPattern.MatchString(mount) {
		return api.ErrInvalid
	}
	return r.backend.revokeMount(ctx, o, id, mount)
}
func (r *registry) Bind(ctx context.Context, o api.Scope, session string, t edge.Target) error {
	if strings.HasPrefix(o.TenantID, "app.") {
		return api.ErrForbidden
	}
	if o.Validate() != nil || !idPattern.MatchString(session) || (t != (edge.Target{}) && (!idPattern.MatchString(t.DeviceID) || !idPattern.MatchString(t.MountID))) {
		return api.ErrInvalid
	}
	return r.backend.bind(ctx, o, session, t)
}
func (r *registry) Binding(ctx context.Context, o api.Scope, session string) (edge.Target, error) {
	b, err := r.sessionBinding(ctx, o, session)
	return b.target, err
}

func (r *registry) BindingRevision(ctx context.Context, o api.Scope, session string, target edge.Target) (uint64, error) {
	b, err := r.sessionBinding(ctx, o, session)
	if err != nil {
		return 0, err
	}
	if target == (edge.Target{}) || b.target != target || b.revision == 0 {
		return 0, api.ErrForbidden
	}
	return b.revision, nil
}
func (r *registry) sessionBinding(ctx context.Context, o api.Scope, session string) (sessionBinding, error) {
	if strings.HasPrefix(o.TenantID, "app.") {
		return sessionBinding{}, api.ErrForbidden
	}
	if o.Validate() != nil || !idPattern.MatchString(session) {
		return sessionBinding{}, api.ErrInvalid
	}
	return r.backend.binding(ctx, o, session)
}
func (r *registry) Presence(ctx context.Context, o api.Scope, id, gateway, conn, mount string, expires time.Time, action string, caps ...edge.Capabilities) error {
	if o.Validate() != nil || !idPattern.MatchString(id) || !idPattern.MatchString(mount) || !labelOK(gateway, 128) || !labelOK(conn, 128) {
		return api.ErrInvalid
	}
	if action != "connect" && action != "refresh" && action != "disconnect" {
		return api.ErrInvalid
	}
	if action != "disconnect" && (!expires.After(time.Now()) || time.Until(expires) > 2*time.Minute) {
		return api.ErrInvalid
	}
	c := edge.Capabilities{Read: true}
	if len(caps) > 0 {
		if action != "connect" || len(caps) != 1 || caps[0].Validate() != nil {
			return api.ErrInvalid
		}
		c = caps[0]
	}
	return r.backend.presence(ctx, o, id, gateway, conn, mount, expires, action, c)
}
