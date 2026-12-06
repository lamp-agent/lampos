package gateway

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/api/sse"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/admission"
)

func missionQuery(r *http.Request, owner api.Scope) store.MissionQuery {
	q := store.MissionQuery{Owner: owner, Room: r.URL.Query().Get("external_session_key"), Page: r.URL.Query().Get("page")}
	if p, ok := appCaller(r.Context()); ok {
		q.App = p.Policy.ID
		q.Actor = p.Actor
		q.ActorType = p.ActorType
	}
	return q
}

func (s *service) localMission(ctx context.Context, q store.MissionQuery) (store.MissionSnapshot, error) {
	db, ok := s.runs.(store.MissionReader)
	if !ok {
		return store.MissionSnapshot{}, errWorkbenchUnavailable
	}
	q.Allowed = nil
	q.MaxRunTokens = s.config.Quota.MaxRunTokens
	if id, ok := strings.CutPrefix(q.Owner.TenantID, "app."); ok {
		if id != q.App || !api.ValidExternalID(q.Actor) {
			return store.MissionSnapshot{}, api.ErrForbidden
		}
		policy, err := s.localAppPolicy(ctx, appLookup{ID: id})
		if err != nil {
			return store.MissionSnapshot{}, err
		}
		q.Allowed = policy.Allowed
	}
	out, err := db.Mission(ctx, q)
	if err != nil {
		return out, err
	}
	if _, memory := s.runs.(*store.Memory); !memory || s.edgeRegistry == nil || q.App != "" {
		return out, nil
	}
	// In the local fixture, registration lives in a separate in-process store.
	// Fetch presence once for a page only when it contains a device-bound run.
	var targets []*store.MissionHands
	for _, list := range [][]store.MissionRun{out.Active, out.Recent} {
		for i := range list {
			if list[i].Hands.Target == "EDGE" {
				targets = append(targets, &list[i].Hands)
			}
		}
	}
	if len(targets) == 0 {
		return out, nil
	}
	devices, err := s.edgeRegistry.Devices(ctx, q.Owner)
	if err != nil {
		return out, err
	}
	for _, hands := range targets {
		hands.State = "OFFLINE"
		for _, d := range devices {
			if d.DeviceID != hands.Device || d.Status != edge.Active {
				continue
			}
			hands.Name = d.DeviceName
			for _, m := range d.Mounts {
				if m.MountID == hands.Mount && m.Online && m.Status == edge.Active {
					hands.State = "ONLINE"
					break
				}
			}
			break
		}
	}
	out.SetCursor(q.Owner, q.Actor, q.Room, q.Page)
	return out, nil
}
func (s *service) mission(ctx context.Context, q store.MissionQuery) (store.MissionSnapshot, error) {
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	if s.brain == nil || s.roles.Harness {
		return s.localMission(ctx, q)
	}
	var out store.MissionSnapshot
	body, err := s.brain.post(ctx, "MissionControl", q)
	if err != nil {
		return out, err
	}
	defer body.Close()
	err = json.NewDecoder(io.LimitReader(body, 8<<20)).Decode(&out)
	return out, err
}
func (s *service) rpcMission(w http.ResponseWriter, r *http.Request) {
	var q store.MissionQuery
	if decodeCallJSON(http.MaxBytesReader(w, r.Body, 4096), &q) != nil {
		fail(w, api.ErrInvalid)
		return
	}
	out, err := s.localMission(r.Context(), q)
	if err != nil {
		workbenchError(w, err)
		return
	}
	writeJSON(w, 200, out)
}
func (s *service) missionControl(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	out, err := s.mission(r.Context(), missionQuery(r, owner))
	if err != nil {
		workbenchError(w, err)
		return
	}
	w.Header().Set("Cache-Control", "private, no-store")
	writeJSON(w, 200, out)
}
func (s *service) missionStream(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	q := missionQuery(r, owner)
	cursor := r.Header.Get("Last-Event-ID")
	if cursor == "" {
		cursor = r.URL.Query().Get("after_cursor")
	}
	if cursor != "" {
		if len(cursor) != 64 || strings.ToLower(cursor) != cursor {
			fail(w, api.ErrInvalid)
			return
		}
		if _, err := hex.DecodeString(cursor); err != nil {
			fail(w, api.ErrInvalid)
			return
		}
	}
	lease := s.streams.AdmitHTTP(w, owner, admission.MissionStream)
	if lease == nil {
		return
	}
	defer lease.Release()

	life := sse.NewLifetime(r.Context(), authorizationDeadline(r.Context()))
	defer life.Close()
	r = r.WithContext(life.Context())
	out, err := s.mission(r.Context(), q)
	if err != nil {
		workbenchError(w, err)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	controller := http.NewResponseController(w)
	reauthorize := func() bool {
		if q.App != "" {
			p, e := s.authenticatedApp(r)
			if e != nil || p.Owner != owner || p.Policy.ID != q.App || p.Actor != q.Actor || p.ActorType != q.ActorType {
				return false
			}
			life.Tighten(p.Deadline)
		} else {
			who, d, ok := s.access.authenticateDeadline(r)
			if !ok || who != owner || s.guardOrgRole(r.Context(), owner, "viewer") != nil {
				return false
			}
			life.Tighten(d)
		}
		return life.Active()
	}
	if !reauthorize() {
		callProblem(w, http.StatusUnauthorized, "authorization_expired")
		return
	}
	if !setAuthorizationTTL(w, life.Deadline()) {
		return
	}
	if err = controller.SetWriteDeadline(life.WriteDeadline(8 * time.Second)); err != nil {
		callProblem(w, http.StatusServiceUnavailable, "stream_deadline_unavailable")
		return
	}
	write := func(event string) bool {
		if !life.Active() {
			return false
		}
		if controller.SetWriteDeadline(life.WriteDeadline(8*time.Second)) != nil {
			return false
		}
		if event == "" {
			_, err = io.WriteString(w, ": keepalive\n\n")
		} else {
			var data []byte
			data, err = json.Marshal(out)
			if err == nil && life.Active() {
				_, err = fmt.Fprintf(w, "id: %s\nevent: %s\ndata: %s\n\n", out.Cursor, event, data)
			}
		}
		if err != nil || !life.Active() || controller.Flush() != nil {
			return false
		}
		_ = controller.SetWriteDeadline(time.Time{})
		return true
	}
	event := "mission.snapshot"
	if cursor != "" {
		event = "mission.reset"
	}
	if out.Cursor == cursor {
		event = ""
	}
	if !write(event) {
		return
	}
	cursor = out.Cursor
	last := time.Now()
	poll := time.NewTicker(time.Second)
	defer poll.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-poll.C:
			out, err = s.mission(r.Context(), q)
			if err != nil || !reauthorize() {
				return
			}
			if out.Cursor != cursor {
				if !write("mission.snapshot") {
					return
				}
				cursor = out.Cursor
				last = time.Now()
			} else if time.Since(last) >= 10*time.Second {
				if !write("") {
					return
				}
				last = time.Now()
			}
		}
	}
}
