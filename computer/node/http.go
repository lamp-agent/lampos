package node

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"strings"

	"github.com/coder/websocket"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/lifecycle"
	"github.com/lamp-agent/lampos/computer/scheduler"
	"github.com/lamp-agent/lampos/computer/security"
	"github.com/lamp-agent/lampos/computer/snapshot"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

type managedNode interface {
	NodeID() string
	lifecycle.Nodes
	scheduler.WarmWorkers
	WorkerSpec(string) (drivers.Spec, error)
	Token(context.Context, drivers.Spec) (string, error)
	DialGuest(context.Context, drivers.Spec) (net.Conn, error)
	EnsureSkillBundle(context.Context, drivers.Spec, string) error
}

type request struct {
	BundleDigest   string                        `json:"bundle_digest,omitempty"`
	ArchiveOwner   *api.Scope                    `json:"archive_owner,omitempty"`
	ArchiveEpoch   uint64                        `json:"archive_epoch,omitempty"`
	Spec           *drivers.Spec                 `json:"spec,omitempty"`
	Restore        *snapshot.Ref                 `json:"restore,omitempty"`
	NodeID         string                        `json:"node_id,omitempty"`
	Worker         string                        `json:"worker,omitempty"`
	WorkerSecurity *security.SandboxSecuritySpec `json:"worker_security,omitempty"`
}

type guestAccess struct {
	Spec  drivers.Spec `json:"spec"`
	Token string       `json:"token"`
}

const nodePrefix = "/v1/node/"
const specHeader = "X-Lamp-Guest-Spec"

func VerifiedPeerURI(t *tls.ConnectionState, expected string) bool {
	if t == nil || len(t.PeerCertificates) == 0 {
		return false
	}
	leaf := t.PeerCertificates[0]
	trusted := false
	for _, chain := range t.VerifiedChains {
		if len(chain) > 0 && leaf.Equal(chain[0]) {
			trusted = true
			break
		}
	}
	if !trusted {
		return false
	}
	for _, u := range leaf.URIs {
		if u.String() == expected {
			return true
		}
	}
	return false
}

func localPeer(s string) bool {
	host, _, err := net.SplitHostPort(s)
	return err == nil && net.ParseIP(host).IsLoopback()
}

// Handler serves an authenticated node. A bearer selects loopback-only
// development. Production requires a CA-verified controller client certificate.
func Handler(a *Agent, bearer string) http.Handler { return handler(a, bearer) }
func handler(a managedNode, bearer string) http.Handler {
	expected := sha256.Sum256([]byte(bearer))
	return telemetry.Middleware("node.rpc", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authorized := VerifiedPeerURI(r.TLS, "lamp://cluster/controller")
		if bearer != "" {
			v, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
			got := sha256.Sum256([]byte(v))
			authorized = r.TLS == nil && localPeer(r.RemoteAddr) && ok && subtle.ConstantTimeCompare(got[:], expected[:]) == 1
		}
		w.Header().Set("Cache-Control", "no-store")
		if !authorized {
			w.WriteHeader(403)
			return
		}
		if r.URL.RawQuery != "" || r.Header.Get("Origin") != "" {
			w.WriteHeader(400)
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == nodePrefix+"guest/tunnel" {
			tunnel(w, r, a)
			return
		}
		action, ok := strings.CutPrefix(r.URL.Path, nodePrefix)
		if !ok || r.Method != http.MethodPost {
			w.WriteHeader(404)
			return
		}
		var q request
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<10))
		d.DisallowUnknownFields()
		if d.Decode(&q) != nil || d.Decode(&struct{}{}) != io.EOF {
			w.WriteHeader(400)
			return
		}
		var value any = struct{}{}
		var err error
		install := action == "ensure-skill" || action == "ensure-worker-skill"
		if install && !skillbundle.ValidDigest(q.BundleDigest) || !install && q.BundleDigest != "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if action == "purge-archive" {
			if q.ArchiveOwner == nil || q.ArchiveOwner.Validate() != nil || q.NodeID != a.NodeID() || q.Spec != nil || q.Worker != "" || q.Restore != nil || q.WorkerSecurity != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			eraser, ok := a.(lifecycle.ArchiveEraser)
			if !ok {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			err = eraser.PurgeArchive(r.Context(), *q.ArchiveOwner, q.ArchiveEpoch)
		} else if q.ArchiveOwner != nil || q.ArchiveEpoch != 0 {
			w.WriteHeader(http.StatusBadRequest)
			return
		} else if action == "worker-guest" || action == "prepare-worker" || action == "destroy-worker" || action == "ensure-worker-skill" {
			if q.Spec != nil || q.Restore != nil || q.NodeID != a.NodeID() || !validSegment(q.Worker) || action == "destroy-worker" && q.WorkerSecurity != nil {
				w.WriteHeader(400)
				return
			}
			var spec drivers.Spec
			if action != "destroy-worker" {
				spec, err = a.WorkerSpec(q.Worker)
				if err != nil || q.WorkerSecurity == nil || q.WorkerSecurity.Validate() != nil || *q.WorkerSecurity != spec.Security {
					w.WriteHeader(http.StatusConflict)
					return
				}
			}
			switch action {
			case "prepare-worker":
				err = a.PrepareWorker(r.Context(), q.NodeID, q.Worker)
			case "destroy-worker":
				err = a.DestroyWorker(r.Context(), q.NodeID, q.Worker)
			case "ensure-worker-skill":
				err = a.EnsureSkillBundle(r.Context(), spec, q.BundleDigest)
			default:
				value, err = access(r.Context(), a, spec)
			}
		} else {
			if q.Spec == nil || q.Spec.NodeID != a.NodeID() || q.Spec.Validate() != nil || q.Worker != "" || q.NodeID != "" || q.WorkerSecurity != nil || q.Restore != nil && action != "boot" {
				w.WriteHeader(400)
				return
			}
			spec := *q.Spec
			switch action {
			case "boot":
				err = a.Boot(r.Context(), spec, q.Restore)
			case "pause":
				err = a.Pause(r.Context(), spec)
			case "resume":
				err = a.Resume(r.Context(), spec)
			case "destroy":
				err = a.Destroy(r.Context(), spec)
			case "backup":
				value, err = a.Backup(r.Context(), spec)
			case "activity":
				value, err = a.Activity(r.Context(), spec)
			case "guest":
				value, err = access(r.Context(), a, spec)
			case "ensure-skill":
				if spec.Owner == (api.Scope{TenantID: "lamp-internal-pool", UserID: a.NodeID()}) && strings.HasPrefix(spec.SandboxID, "worker-") {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				err = a.EnsureSkillBundle(r.Context(), spec, q.BundleDigest)
			default:
				w.WriteHeader(404)
				return
			}
		}
		if err != nil {
			nodeError(w, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(value)
	}))
}

func access(ctx context.Context, a managedNode, spec drivers.Spec) (guestAccess, error) {
	if spec.NodeID != a.NodeID() || spec.Validate() != nil {
		return guestAccess{}, api.ErrForbidden
	}
	s, err := a.Token(ctx, spec)
	if err != nil {
		return guestAccess{}, err
	}
	return guestAccess{spec, s}, nil
}

func tunnel(w http.ResponseWriter, r *http.Request, a managedNode) {
	raw := r.Header.Get(specHeader)
	if len(raw) > 16<<10 {
		w.WriteHeader(400)
		return
	}
	b, err := base64.RawURLEncoding.DecodeString(raw)
	var spec drivers.Spec
	if err != nil || json.Unmarshal(b, &spec) != nil || spec.Validate() != nil || spec.NodeID != a.NodeID() {
		w.WriteHeader(400)
		return
	}
	if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
		w.WriteHeader(http.StatusUpgradeRequired)
		return
	}
	// Fence and resolve the immutable guest with the node before committing
	// a successful handshake. No target hostname, port or path is accepted.
	up, err := a.DialGuest(r.Context(), spec)
	if err != nil {
		nodeError(w, err)
		return
	}
	defer up.Close()
	ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{CompressionMode: websocket.CompressionDisabled})
	if err != nil {
		return
	}
	defer ws.CloseNow()
	down := websocket.NetConn(r.Context(), ws, websocket.MessageBinary)
	done := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(up, down); done <- struct{}{} }()
	go func() { _, _ = io.Copy(down, up); done <- struct{}{} }()
	select {
	case <-done:
	case <-r.Context().Done():
	}
	up.Close()
	ws.CloseNow()
}
func nodeError(w http.ResponseWriter, err error) {
	f := fault.Classify(fault.Transport(err))
	switch {
	case errors.Is(err, lifecycle.ErrBusy):
		f = fault.HTTP(http.StatusConflict, "busy", err)
	case errors.Is(err, lifecycle.ErrNotFound), errors.Is(err, os.ErrNotExist), errors.Is(err, scheduler.ErrNotFound):
		f = fault.HTTP(http.StatusNotFound, "not_found", err)
	case f.Category() == fault.TransientUpstream && errors.Is(err, context.DeadlineExceeded):
		f = fault.HTTP(http.StatusGatewayTimeout, "upstream_timeout", err)
	}
	fault.WriteHTTP(w, f)
}
