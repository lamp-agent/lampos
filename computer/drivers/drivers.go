// Package drivers defines the host-local execution contract for personal sandboxes.
package drivers

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/security"
)

type Spec struct {
	Owner        api.Scope                    `json:"owner"`
	SandboxID    string                       `json:"sandbox_id"`
	NodeID       string                       `json:"node_id"`
	Generation   uint64                       `json:"generation"`
	Fence        uint64                       `json:"fence"`
	ArchiveEpoch uint64                       `json:"archive_epoch,omitempty"`
	Security     security.SandboxSecuritySpec `json:"security"`
}

// ArchiveID names one lifetime of a personal disk. Zero preserves pre-reset
// object keys. A delayed delete can never address an archive of the new disk.
func (s Spec) ArchiveID() string {
	if s.ArchiveEpoch == 0 {
		return s.SandboxID
	}
	return fmt.Sprintf("%s/reset/%d", s.SandboxID, s.ArchiveEpoch)
}

func (s Spec) Validate() error {
	if err := s.Owner.Validate(); err != nil {
		return err
	}
	for _, id := range []string{s.SandboxID, s.NodeID} {
		if id == "" || len(id) > 128 || !utf8.ValidString(id) || strings.TrimSpace(id) != id || strings.IndexFunc(id, unicode.IsControl) >= 0 || strings.ContainsAny(id, "/\\") || id == "." || id == ".." {
			return api.ErrInvalid
		}
	}
	if s.Generation == 0 || s.Fence == 0 {
		return api.ErrInvalid
	}
	return s.Security.Validate()
}

// InstanceID stays the same across pause/resume and changes on relocation.
func (s Spec) InstanceID() string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d:%s%d:%s%d:%s%d:%s:%d", len(s.Owner.TenantID), s.Owner.TenantID, len(s.Owner.UserID), s.Owner.UserID, len(s.SandboxID), s.SandboxID, len(s.NodeID), s.NodeID, s.Generation)))
	return hex.EncodeToString(sum[:])
}

// DiskID binds the persistent guest journal to its logical owner and sandbox.
// It survives a generation change or relocation to another node.
func (s Spec) DiskID() string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("lamp:disk:v1:%d:%s%d:%s%d:%s", len(s.Owner.TenantID), s.Owner.TenantID, len(s.Owner.UserID), s.Owner.UserID, len(s.SandboxID), s.SandboxID)))
	return hex.EncodeToString(sum[:])
}

// GuestToken is derived only on the node, which provisions the secret into
// the guest's private channel. It is never part of scheduling metadata.
func GuestToken(key []byte, s Spec) (string, error) {
	if len(key) < 32 {
		return "", fmt.Errorf("%w: guest node key requires 32 bytes", api.ErrInvalid)
	}
	if err := s.Validate(); err != nil {
		return "", err
	}
	m := hmac.New(sha256.New, key)
	m.Write([]byte("lamp:guest:v1:" + s.InstanceID()))
	return base64.RawURLEncoding.EncodeToString(m.Sum(nil)), nil
}

type Activity struct {
	Active       bool      `json:"active"`
	LastActivity time.Time `json:"last_activity"`
}

// Boot accepts nil for an empty workspace. A restore archive contains the
// portable persistent state, including private guest job receipts. The driver
// stages it completely before exposing the instance. All mutations must be
// safe to repeat for the same immutable instance and fence.
type HypervisorDriver interface {
	Boot(context.Context, Spec, io.Reader) error
	Pause(context.Context, Spec) error
	Resume(context.Context, Spec) error
	ExportWorkspace(context.Context, Spec, io.Writer) error
	Destroy(context.Context, Spec) error
	DialGuest(context.Context, Spec) (net.Conn, error)
}
