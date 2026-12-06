package gateway

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"net/http"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/computer/edge/routing"
	"github.com/lamp-agent/lampos/computer/edge/transport"
	"github.com/lamp-agent/lampos/pkg/admission"
)

func edgeHeader(h http.Header, k string) string {
	v := h.Values(k)
	if len(v) != 1 || len(v[0]) > 4096 {
		return ""
	}
	return v[0]
}

func (s *service) proveEdge(r *http.Request) (edge.Identity, string, edge.MountSpec, error) {
	var id edge.Identity
	var spec edge.MountSpec
	device := edgeHeader(r.Header, edge.HeaderDevice)
	nonce := edgeHeader(r.Header, edge.HeaderNonce)
	mounts := edgeHeader(r.Header, edge.HeaderMounts)
	signature := edgeHeader(r.Header, edge.HeaderSignature)
	if r.URL.RawQuery != "" || r.URL.ForceQuery || len(r.Header.Values("Origin")) != 0 || !edge.ValidBindingID(device) || mounts == "" {
		return id, "", spec, api.ErrForbidden
	}
	enc := base64.RawURLEncoding.Strict()
	n, err := enc.DecodeString(nonce)
	if err != nil || len(n) != 32 {
		return id, "", spec, api.ErrForbidden
	}
	sig, err := enc.DecodeString(signature)
	if err != nil || len(sig) != ed25519.SignatureSize {
		return id, "", spec, api.ErrForbidden
	}
	raw, err := enc.DecodeString(mounts)
	var specs []edge.MountSpec
	if err != nil || decodeCallJSON(bytes.NewReader(raw), &specs) != nil || len(specs) != 1 || specs[0].ValidateCapabilities() != nil {
		return id, "", spec, api.ErrForbidden
	}
	id, err = s.edgeRegistry.DeviceIdentity(r.Context(), device)
	if err != nil {
		return edge.Identity{}, "", spec, err
	}
	if len(id.PublicKey) != ed25519.PublicKeySize || !ed25519.Verify(id.PublicKey, edge.ConnectProofMessage(device, nonce, mounts), sig) {
		return edge.Identity{}, "", spec, api.ErrForbidden
	}
	if err = s.edgeAccess.consume(r.Context(), device, nonce); err != nil {
		return edge.Identity{}, "", spec, err
	}
	return id, device, specs[0], nil
}

func (s *service) edgeConnect(w http.ResponseWriter, r *http.Request) {
	if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
		fail(w, api.ErrInvalid)
		return
	}
	id, device, spec, err := s.proveEdge(r)
	if err != nil {
		fail(w, err)
		return
	}
	if err := s.guardOrgRole(r.Context(), id.Owner, "member"); err != nil {
		fail(w, err)
		return
	}
	if !allowEdgeAllocation(w) {
		return
	}
	reservation := s.streams.AdmitHTTP(w, id.Owner, admission.DesktopStream)
	if reservation == nil {
		return
	}
	defer reservation.Release()
	mount, err := s.edgeRegistry.RegisterMount(r.Context(), id.Owner, device, spec)
	if err != nil {
		fail(w, err)
		return
	}
	generation := newUUID()
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	if !s.edgeAccess.track(generation, edgeConnection{device: device, mount: mount.MountID, cancel: cancel}) {
		fail(w, api.ErrConflict)
		return
	}
	defer s.edgeAccess.untrack(generation)
	// The registry validates device and mount revocation in the same transaction
	// that publishes the active generation. Dispatch also checks this generation.
	w.Header().Set(transport.GenerationHeader, generation)
	ch, err := transport.Accept(w, r.WithContext(ctx))
	if err != nil {
		return
	}
	defer ch.Close()
	gateway := s.edgeRouter.ID()
	presence := func(c context.Context, action string) error {
		if action != "disconnect" {
			if err := s.guardOrgRole(c, id.Owner, "member"); err != nil {
				return err
			}
		}
		return s.edgeRegistry.Presence(c, id.Owner, device, gateway, generation, mount.MountID, time.Now().Add(routing.RouteTTL), action)
	}
	if err = s.edgeRegistry.Presence(ctx, id.Owner, device, gateway, generation, mount.MountID, time.Now().Add(routing.RouteTTL), "connect", mount.Capabilities); err != nil {
		return
	}
	// Closing the previous generation also closes any multiplexed streams
	// admitted under its device-local flags. A delayed invalidation names
	// the previous generation so it cannot close this connection.
	if id.ConnectionID != "" {
		s.edgeAccess.publishRevocation(ctx, edgeRevocation{Device: device, Generation: id.ConnectionID})
	}
	defer func() {
		c, done := context.WithTimeout(context.Background(), 2*time.Second)
		defer done()
		_ = presence(c, "disconnect")
	}()
	lease, err := s.attachEdge(ctx, id.Owner, device, mount.MountID, generation, ch)
	if err != nil {
		return
	}
	defer func() {
		c, done := context.WithTimeout(context.Background(), 2*time.Second)
		defer done()
		_ = lease.Disconnect(c)
	}()
	ticker := time.NewTicker(routing.Heartbeat)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ch.Done():
			return
		case <-ticker.C:
			c, done := context.WithTimeout(ctx, 4*time.Second)
			err = presence(c, "refresh")
			if err == nil {
				err = lease.Refresh(c)
			}
			done()
			if err != nil {
				return
			}
		}
	}
}
