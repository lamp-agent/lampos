package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/edge/routing"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/pkg/identity"
)

const edgePreviewRPCPath = "/internal/edge/v1/preview"
const edgePreviewProtocol = "lamp.edge.preview.v1"

func (s *service) edgePreviewContext(ctx context.Context, c identity.Claims) (context.Context, error) {
	if s.edgeAccess == nil || s.edgeRegistry == nil || s.edgeRouter == nil || c.PreviewSandbox != "" ||
		!hands.ValidPreviewPort(c.PreviewPort) || !edge.ValidBindingID(c.EdgeDevice) || !edge.ValidBindingID(c.EdgeMount) ||
		strings.HasPrefix(c.TenantID, "app.") {
		return nil, api.ErrForbidden
	}
	target := edge.Target{DeviceID: c.EdgeDevice, MountID: c.EdgeMount}
	rev, err := s.edgeRegistry.BindingRevision(ctx, c.Owner(), c.SessionID, target)
	if err != nil || rev == 0 || rev != c.EdgeBindingRevision {
		return nil, api.ErrForbidden
	}
	caps, err := s.edgeRegistry.MountCapabilities(ctx, c.Owner(), target)
	if err != nil || !caps.Allows(edge.Preview, c.PreviewPort) {
		return nil, api.ErrForbidden
	}
	device, err := s.edgeRegistry.DeviceIdentity(ctx, c.EdgeDevice)
	if err != nil || device.Owner != c.Owner() || device.MountID != c.EdgeMount || device.ConnectionID == "" || device.ConnectionID != c.EdgeGeneration {
		return nil, api.ErrForbidden
	}
	q := controlRequest{Owner: c.Owner(), ID: c.SessionID, ControlScope: edge.ScopeFor(edge.Preview)}
	var session harness.Session
	if s.brain != nil && !s.roles.Harness {
		var out controlReply
		out, err = s.brain.control(ctx, "ComputerSession", q)
		session = out.Session
	} else {
		session, err = s.computerControlSession(ctx, q)
	}
	if err != nil || session.Owner != c.Owner() || session.ID != c.SessionID || session.AgentID != c.AgentID || session.AgentVersion != c.AgentVersion {
		return nil, api.ErrForbidden
	}
	return harness.WithToolSession(ctx, session), nil
}

type edgePreviewEnvelope struct {
	Route   routing.Route      `json:"route"`
	Request edge.PreviewStream `json:"request"`
}

func (s *service) dialEdgePreview(ctx context.Context, c identity.Claims) (net.Conn, error) {
	if _, err := s.edgePreviewContext(ctx, c); err != nil {
		return nil, err
	}
	q := edge.PreviewStream{Owner: c.Owner(), DeviceID: c.EdgeDevice, MountID: c.EdgeMount, Generation: c.EdgeGeneration, BindingRevision: c.EdgeBindingRevision, SessionID: c.SessionID, RunID: c.PreviewRunID, AgentID: c.AgentID, AgentVersion: c.AgentVersion, Port: c.PreviewPort}
	until := c.VerifiedDeadline()
	if until.IsZero() {
		return nil, api.ErrForbidden
	}
	passport, err := s.access.userAuthority.MintEdgePreview(q, until)
	if err != nil {
		return nil, err
	}
	q.Passport = passport
	device, err := s.edgeRegistry.DeviceIdentity(ctx, q.DeviceID)
	if err != nil || device.Owner != q.Owner || device.MountID != q.MountID || device.ConnectionID != q.Generation {
		return nil, api.ErrForbidden
	}
	at := routing.Route{Gateway: device.GatewayID, Generation: device.ConnectionID}
	return s.openEdgePreview(ctx, at, q, at.Gateway != s.edgeRouter.ID())
}

// Register before the last authority check. A revocation racing the handshake
// cancels the pending dial and every active stream for its owner/session.
func (s *service) openEdgePreview(parent context.Context, at routing.Route, q edge.PreviewStream, remote bool) (_ net.Conn, err error) {
	c, err := s.edgeVerifier.VerifyEdgePreview(q)
	if err != nil {
		return nil, api.ErrForbidden
	}
	ctx, cancel := context.WithDeadline(parent, c.VerifiedDeadline())
	id := newUUID()
	if !s.edgeAccess.track(id, edgeConnection{device: q.DeviceID, mount: q.MountID, owner: q.Owner, session: q.SessionID, bindingRevision: q.BindingRevision, cancel: cancel}) {
		cancel()
		return nil, api.ErrConflict
	}
	release := func() { cancel(); s.edgeAccess.untrack(id) }
	defer func() {
		if err != nil {
			release()
		}
	}()
	check := func(ctx context.Context, _ edge.PreviewStream) error {
		_, err := s.edgePreviewContext(ctx, c)
		return err
	}
	var conn net.Conn
	if remote {
		if err = check(ctx, q); err == nil {
			conn, err = s.dialPeerPreview(ctx, edgePreviewEnvelope{Route: at, Request: q})
		}
	} else {
		conn, err = s.edgeRouter.LocalPreview(ctx, at, q, check)
	}
	if err != nil {
		return nil, err
	}
	closeStream := sync.OnceValue(func() error {
		err := conn.Close()
		release()
		return err
	})
	stop := context.AfterFunc(ctx, func() { closeStream() })
	return &edgePreviewConn{Conn: conn, close: func() error { stop(); return closeStream() }}, nil
}

type edgePreviewConn struct {
	net.Conn
	close func() error
}

func (c *edgePreviewConn) Close() error { return c.close() }

func (s *service) dialPeerPreview(ctx context.Context, in edgePreviewEnvelope) (net.Conn, error) {
	origin, err := s.edgeGatewayURL(ctx, in.Route.Gateway)
	if err != nil {
		return nil, err
	}
	raw, err := s.access.userAuthority.MintWorkload(identity.Gateway)
	if err != nil {
		return nil, err
	}
	client := *s.edgePeerHTTP
	client.Timeout = 0
	endpoint := "ws" + strings.TrimPrefix(strings.TrimRight(origin, "/"), "http") + edgePreviewRPCPath
	handshake, done := context.WithTimeout(ctx, 10*time.Second)
	defer done()
	ws, resp, err := websocket.Dial(handshake, endpoint, &websocket.DialOptions{HTTPClient: &client, HTTPHeader: http.Header{"Authorization": {"Bearer " + raw}}, Subprotocols: []string{edgePreviewProtocol}})
	if err != nil {
		if resp != nil && resp.Body != nil {
			resp.Body.Close()
		}
		return nil, routing.ErrDisconnected
	}
	ws.SetReadLimit(1024)
	wire, err := json.Marshal(in)
	if err == nil && ws.Subprotocol() == edgePreviewProtocol {
		err = ws.Write(handshake, websocket.MessageText, wire)
		if err == nil {
			kind, ack, err := ws.Read(handshake)
			if err == nil && kind == websocket.MessageText && string(ack) == "ready" {
				return websocket.NetConn(ctx, ws, websocket.MessageBinary), nil
			}
		}
	}
	ws.CloseNow()
	return nil, api.ErrForbidden
}

func (s *service) receiveEdgePreview(w http.ResponseWriter, r *http.Request) {
	raw, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || s.edgeAccess == nil || s.edgeVerifier == nil || r.Header.Get("Origin") != "" || r.Header.Get("Sec-WebSocket-Protocol") != edgePreviewProtocol {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	if _, err := s.access.userAuthority.VerifyWorkload(raw, identity.Gateway); err != nil {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{edgePreviewProtocol}})
	if err != nil {
		return
	}
	defer ws.CloseNow()
	ws.SetReadLimit(32 << 10)
	handshake, done := context.WithTimeout(r.Context(), 10*time.Second)
	kind, data, err := ws.Read(handshake)
	done()
	var in edgePreviewEnvelope
	if err != nil || kind != websocket.MessageText || decodeEdgePeerMessage(bytes.NewReader(data), &in, 32<<10) != nil {
		return
	}
	conn, err := s.openEdgePreview(r.Context(), in.Route, in.Request, false)
	if err != nil {
		return
	}
	defer conn.Close()
	handshake, done = context.WithTimeout(r.Context(), 5*time.Second)
	err = ws.Write(handshake, websocket.MessageText, []byte("ready"))
	done()
	if err != nil {
		return
	}
	peer := websocket.NetConn(r.Context(), ws, websocket.MessageBinary)
	finished := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(conn, peer); finished <- struct{}{} }()
	go func() { _, _ = io.Copy(peer, conn); finished <- struct{}{} }()
	<-finished
	ws.CloseNow()
	conn.Close()
	<-finished
}
