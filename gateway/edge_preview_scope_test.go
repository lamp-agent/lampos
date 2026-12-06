package gateway

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/computer/edge/routing"
)

func testPeerPreviewScope(t *testing.T, front *service, device edge.Identity, valid edge.PreviewStream, dials *atomic.Int32) {
	t.Helper()
	route := routing.Route{Gateway: device.GatewayID, Generation: device.ConnectionID}
	for _, tc := range []struct {
		name  string
		alter func(*edge.PreviewStream)
	}{
		{"different tenant", func(q *edge.PreviewStream) { q.Owner.TenantID = "other-tenant" }},
		{"different user", func(q *edge.PreviewStream) { q.Owner.UserID = "other-user" }},
		{"different mount", func(q *edge.PreviewStream) { q.MountID = edge.MountID(q.DeviceID, "other") }},
		{"different session", func(q *edge.PreviewStream) { q.SessionID = newUUID() }},
		{"different route generation", func(q *edge.PreviewStream) { q.Generation = newUUID() }},
		{"different binding revision", func(q *edge.PreviewStream) { q.BindingRevision++ }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := valid
			tc.alter(&q)
			var err error
			q.Passport, err = front.access.userAuthority.MintEdgePreview(q, time.Now().Add(time.Minute))
			if err != nil {
				t.Fatal(err)
			}
			before := dials.Load()
			conn, err := front.dialPeerPreview(t.Context(), edgePreviewEnvelope{Route: route, Request: q})
			if conn != nil {
				conn.Close()
			}
			if !errors.Is(err, api.ErrForbidden) || before != dials.Load() {
				t.Fatalf("scope check returned %v and dial count changed from %d to %d", err, before, dials.Load())
			}
		})
	}
}
