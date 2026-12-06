// Package edge defines device registration and owner-scoped workspace metadata.
package edge

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/lamp-agent/lampos/api"
)

const (
	Active     = "ACTIVE"
	Revoked    = "REVOKED"
	Pending    = "PENDING"
	Approved   = "APPROVED"
	ReadOnly   = "READ_ONLY"
	LocalOptIn = "LOCAL_OPT_IN"
)

type PairStart struct {
	DeviceName string `json:"device_name"`
	OSArch     string `json:"os_arch"`
	PublicKey  []byte `json:"ed25519_public_key"`
}

type PairTicket struct {
	PairID          string    `json:"pair_id"`
	UserCode        string    `json:"user_code"`
	ExpiresAt       time.Time `json:"expires_at"`
	IntervalSeconds int       `json:"interval_seconds"`
}

type PairPoll struct {
	PairID    string `json:"pair_id"`
	Signature []byte `json:"signature"`
}

type PairResult struct {
	Status     string          `json:"status"`
	DeviceID   string          `json:"device_id,omitempty"`
	TenantID   string          `json:"tenant_id,omitempty"`
	UserID     string          `json:"user_id,omitempty"`
	ServerJWKS json.RawMessage `json:"server_jwks,omitempty"`
}

type PairInfo struct {
	DeviceName  string    `json:"device_name"`
	OSArch      string    `json:"os_arch"`
	Fingerprint string    `json:"key_fingerprint"`
	ExpiresAt   time.Time `json:"expires_at"`
}

func PairProofMessage(pairID string) []byte { return []byte("lamp:edge:pair:v1\n" + pairID) }

// MountID binds a local alias to its paired device without exposing the local root.
func MountID(deviceID, alias string) string {
	h := sha256.Sum256([]byte("lamp:edge:mount:v1\n" + deviceID + "\n" + alias))
	h[6] = (h[6] & 0x0f) | 0x80
	h[8] = (h[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", h[:4], h[4:6], h[6:8], h[8:10], h[10:16])
}

type MountSpec struct {
	Alias string `json:"alias"`
	// RootPathDisplay repeats Alias. The local filesystem path stays on the device.
	RootPathDisplay string       `json:"root_path_display"`
	ExecPolicy      string       `json:"exec_policy"`
	Capabilities    Capabilities `json:"capabilities,omitzero"`
}

// Capabilities is the device-signed grant for the current connection. Older
// paired clients advertise only READ_ONLY and have an implicit read capability.
type Capabilities struct {
	Read         bool  `json:"read"`
	Write        bool  `json:"write"`
	Exec         bool  `json:"exec"`
	PreviewPorts []int `json:"preview_ports,omitempty"`
}

func (c Capabilities) Validate() error {
	if len(c.PreviewPorts) > 64 || (!c.Read && (c.Write || c.Exec || len(c.PreviewPorts) != 0)) {
		return api.ErrInvalid
	}
	for i, port := range c.PreviewPorts {
		if !api.ValidPreviewPort(port) || slices.Contains(c.PreviewPorts[:i], port) {
			return api.ErrInvalid
		}
	}
	return nil
}

func (m MountSpec) ValidateCapabilities() error {
	if err := m.Capabilities.Validate(); err != nil {
		return err
	}
	extra := m.Capabilities.Write || m.Capabilities.Exec || len(m.Capabilities.PreviewPorts) != 0
	if (m.ExecPolicy == ReadOnly && !extra) || (m.ExecPolicy == LocalOptIn && extra) {
		return nil
	}
	return api.ErrInvalid
}

func (c Capabilities) Allows(operation string, port int) bool {
	if c.Validate() != nil || (operation != Preview && port != 0) {
		return false
	}
	switch operation {
	case List, Read:
		return true // Every registered mount supports reads, including legacy registrations.
	case Write, Delete:
		return c.Write
	case Exec:
		return c.Exec
	case Preview:
		return slices.Contains(c.PreviewPorts, port)
	}
	return false
}

type Mount struct {
	MountSpec
	MountID  string `json:"mount_id"`
	DeviceID string `json:"device_id"`
	Status   string `json:"status"`
	Online   bool   `json:"online"`
}

type Device struct {
	DeviceID   string     `json:"device_id"`
	DeviceName string     `json:"device_name"`
	OSArch     string     `json:"os_arch"`
	Status     string     `json:"status"`
	LastSeenAt *time.Time `json:"last_seen_at,omitempty"`
	Online     bool       `json:"online"`
	Mounts     []Mount    `json:"mounts"`
}

type Target struct {
	DeviceID string `json:"target_edge_device_id,omitempty"`
	MountID  string `json:"target_mount_id,omitempty"`
}

// Identity is an internal authentication result, never a public directory entry.
type Identity struct {
	Owner        api.Scope    `json:"-"`
	PublicKey    []byte       `json:"-"`
	GatewayID    string       `json:"-"`
	ConnectionID string       `json:"-"`
	MountID      string       `json:"-"`
	Capabilities Capabilities `json:"-"`
}

type Registry interface {
	Start(ctx context.Context, request PairStart) (PairTicket, error)
	PairInfo(ctx context.Context, owner api.Scope, userCode string) (PairInfo, error)
	Approve(ctx context.Context, owner api.Scope, userCode, expectedFingerprint string) error
	// Poll enrolls the key once. Until the original ticket expires, the device
	// can prove possession again to recover a response lost after commit.
	Poll(ctx context.Context, request PairPoll) (PairResult, error)
	Devices(ctx context.Context, owner api.Scope) ([]Device, error)
	Revoke(ctx context.Context, owner api.Scope, deviceID string) error
	DeviceIdentity(ctx context.Context, deviceID string) (Identity, error)
	RegisterMount(ctx context.Context, owner api.Scope, deviceID string, spec MountSpec) (Mount, error)
	RevokeMount(ctx context.Context, owner api.Scope, deviceID, mountID string) error
	Bind(ctx context.Context, owner api.Scope, sessionID string, target Target) error
	Binding(ctx context.Context, owner api.Scope, sessionID string) (Target, error)
	// BindingRevision returns the current positive revision only while this
	// owner and session remain bound to the specified active target.
	BindingRevision(ctx context.Context, owner api.Scope, sessionID string, target Target) (uint64, error)
	MountCapabilities(ctx context.Context, owner api.Scope, target Target) (Capabilities, error)
	Presence(ctx context.Context, owner api.Scope, deviceID, gatewayID, connectionID, mountID string, expiresAt time.Time, action string, capabilities ...Capabilities) error
}
