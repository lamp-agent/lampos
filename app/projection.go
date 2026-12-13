package app

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/sse"
	"github.com/lamp-agent/lampos/app/enrichers"
	"github.com/lamp-agent/lampos/app/stream"
	"github.com/lamp-agent/lampos/pkg/admission"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	delivery "github.com/lamp-agent/lampos/pkg/stream"
)

type principal struct {
	viewer        api.SessionViewer
	session, auth string
	agent         string
	expires       time.Time
	im            imTimeline
	activePrimary bool
}

// streamOutput applies the same authorization and network write deadlines to
// the projected view and the transparent Mission Control relay.
type streamOutput struct {
	http.ResponseWriter
	controller *http.ResponseController
	life       *sse.Lifetime
}

func newStreamOutput(w http.ResponseWriter) *streamOutput {
	return &streamOutput{ResponseWriter: w, controller: http.NewResponseController(w)}
}

func (w *streamOutput) bind(life *sse.Lifetime) error {
	if !life.Active() {
		return context.DeadlineExceeded
	}
	if err := w.controller.SetWriteDeadline(life.WriteDeadline(10 * time.Second)); err != nil {
		return err
	}
	w.life = life
	return nil
}

func (w *streamOutput) prepare() error {
	if w.life == nil {
		return nil
	} // Gateway error responses retain ordinary HTTP behavior.
	if !w.life.Active() {
		return context.DeadlineExceeded
	}
	if err := w.controller.SetWriteDeadline(w.life.WriteDeadline(10 * time.Second)); err != nil {
		return err
	}
	if !w.life.Active() {
		return context.DeadlineExceeded
	}
	return nil
}

func (w *streamOutput) Write(data []byte) (int, error) {
	if err := w.prepare(); err != nil {
		return 0, err
	}
	return w.ResponseWriter.Write(data)
}

func (w *streamOutput) FlushError() error {
	if err := w.prepare(); err != nil {
		return err
	}
	if err := w.controller.Flush(); err != nil {
		return err
	}
	if w.life != nil {
		// All buffered bytes were flushed. Disarm the per-write timeout while
		// idle; the next write sets its deadline before touching the socket.
		return w.controller.SetWriteDeadline(time.Time{})
	}
	return nil
}

func (o principal) key() string {
	v := o.viewer
	if v.AppID != "" {
		return scopeKey(v.TenantID, v.UserID, o.session, v.AppID, v.ActorID, v.ActorType)
	}
	return scopeKey(v.TenantID, v.UserID, o.session)
}

type neutralEvent struct {
	Seq     uint64          `json:"seq_no"`
	Type    string          `json:"type"`
	Session string          `json:"session_id"`
	Run     string          `json:"run_id"`
	Data    json.RawMessage `json:"data"`
}

func fallbackSlotEvent() string {
	if defcon.Current() >= defcon.CoreSurvival {
		return "ui.slot.degraded"
	}
	return "ui.slot.ready"
}

func cardData(id string, step int, card *enrichers.UICardPayload) map[string]any {
	return map[string]any{"slot_id": id, "step": step, "component_type": card.ComponentType, "props": card.Props}
}
func uiEvent(sid, run, typ string, data any) UIEvent {
	b, _ := json.Marshal(data)
	return UIEvent{Session: sid, Run: run, Type: typ, Data: b}
}
func project(e neutralEvent, s *checkpoint) ([]UIEvent, bool, error) {
	if e.Seq <= s.Source {
		return nil, false, nil
	}
	if e.Seq != s.Source+1 {
		return nil, false, errors.New("gap in gateway event stream")
	}
	var d map[string]json.RawMessage
	if len(e.Data) > 0 && json.Unmarshal(e.Data, &d) != nil {
		return nil, false, errors.New("invalid gateway data")
	}
	if d == nil {
		d = map[string]json.RawMessage{}
	}
	var step int
	var text string
	if raw := d["step"]; raw != nil {
		if err := json.Unmarshal(raw, &step); err != nil {
			return nil, false, err
		}
	}
	if raw := d["text"]; raw != nil {
		if err := json.Unmarshal(raw, &text); err != nil {
			return nil, false, err
		}
	}
	s.Source = e.Seq
	out := []UIEvent{}
	emit := func(typ string, data any) { out = append(out, uiEvent(e.Session, e.Run, typ, data)) }
	emitLifecycle := func() { emit("ui."+strings.TrimPrefix(e.Type, "agent."), displayFields(e.Type, d)) }
	consume := func(tokens []stream.Token) {
		render := func(typ string, data any) { out = append(out, uiEvent(e.Session, s.Run, typ, data)) }
		for _, t := range tokens {
			switch t.Type {
			case stream.TextDelta:
				render(t.Type, map[string]any{"text": t.Text, "step": s.Step})
			case stream.SlotSkeleton:
				render(t.Type, map[string]any{"slot_id": t.SlotID, "kind": t.Kind, "step": s.Step})
			case stream.TagReady:
				if len(s.Pending) >= 128 {
					render(fallbackSlotEvent(), cardData(t.SlotID, s.Step, enrichers.Fallback(*t.Tag)))
					continue
				}
				if s.Pending == nil {
					s.Pending = map[string]pendingSlot{}
				}
				s.Pending[t.SlotID] = pendingSlot{Run: s.Run, Step: s.Step, Tag: *t.Tag}
			case stream.TagInvalid:
				render(fallbackSlotEvent(), cardData(t.SlotID, s.Step, enrichers.Fallback(stream.ParsedTag{Kind: t.Kind})))
			}
		}
	}
	finishLexer := func() error {
		if len(s.Lexer) == 0 {
			return nil
		}
		var l stream.Lexer
		if err := l.UnmarshalBinary(s.Lexer); err != nil {
			return err
		}
		consume(l.Finish())
		s.Lexer = nil
		return nil
	}
	endDraft := func() error {
		if s.Run == e.Run {
			if err := finishLexer(); err != nil {
				return err
			}
			s.HasText = false
		}
		for _, id := range slices.Sorted(maps.Keys(s.Pending)) {
			p := s.Pending[id]
			if p.Run == e.Run {
				emit(fallbackSlotEvent(), cardData(id, p.Step, enrichers.Fallback(p.Tag)))
				delete(s.Pending, id)
			}
		}
		return nil
	}
	newLexer := func() *stream.Lexer {
		return stream.NewLexer(fmt.Sprintf("%s/%s/%d/%d", e.Session, e.Run, step, e.Seq))
	}
	loadLexer := func() (*stream.Lexer, error) {
		if s.Run != e.Run || (step != 0 && s.Step != step) {
			if err := finishLexer(); err != nil {
				return nil, err
			}
			s.Run, s.Step, s.HasText = e.Run, step, false
		}
		if len(s.Lexer) == 0 {
			return newLexer(), nil
		}
		var l stream.Lexer
		err := l.UnmarshalBinary(s.Lexer)
		return &l, err
	}
	switch e.Type {
	case "agent.model.started":
		if err := finishLexer(); err != nil {
			return nil, false, err
		}
		s.Run, s.Step, s.HasText = e.Run, step, false
		s.Lexer, _ = newLexer().MarshalBinary()
		emitLifecycle()
	case "agent.message.delta", "agent.run.completed":
		// Scheduled answers are committed in one event. Never feed their
		// untrusted content to the component lexer or a remote enricher.
		if e.Type == "agent.run.completed" && string(d["personal_pulse"]) == "true" {
			emitLifecycle()
			break
		}
		l, err := loadLexer()
		if err != nil {
			return nil, false, err
		}
		if e.Type == "agent.message.delta" || !s.HasText {
			consume(l.Feed([]byte(text)))
			s.HasText = s.HasText || text != ""
		}
		if e.Type == "agent.run.completed" {
			consume(l.Finish())
			s.Lexer = nil
			emitLifecycle()
		} else {
			s.Lexer, err = l.MarshalBinary()
			if err != nil {
				return nil, false, err
			}
		}
	case "agent.tool.proposed":
		if s.Run == e.Run {
			if err := finishLexer(); err != nil {
				return nil, false, err
			}
		}
		emitLifecycle()
	case "agent.run.resuming":
		// Ready references in an earlier committed tool step can still hydrate.
		// End only the unfinished lexer from the interrupted generation.
		if s.Run == e.Run {
			if err := finishLexer(); err != nil {
				return nil, false, err
			}
			s.HasText = false
		}
		emitLifecycle()
	case "agent.run.failed", "agent.run.quarantined", "agent.run.canceled":
		if err := endDraft(); err != nil {
			return nil, false, err
		}
		emitLifecycle()
	case "agent.run.status":
		var status string
		_ = json.Unmarshal(d["status"], &status)
		switch status {
		case "CANCELED", "FAILED", "QUARANTINED_POISON_PILL":
			if err := endDraft(); err != nil {
				return nil, false, err
			}
		}
		emitLifecycle()
	case "agent.thinking.delta", "agent.model.usage", "agent.run.started",
		"agent.canvas.created", "agent.canvas.patched", "agent.canvas.user_updated",
		"agent.plan.updated", "agent.swarm.updated", "agent.preview.ready", "agent.workspace.checkpoint",
		"agent.tool.started", "agent.tool.completed", "agent.session.call_turn",
		"agent.interaction.ask_user", "agent.interaction.hitl_required", "agent.interaction.resolved", "agent.steer.applied", "agent.steer.expired", "agent.queue.updated":
		emitLifecycle()
	}
	return out, true, nil
}

func (a *Server) hydrate(life *sse.Lifetime, o principal, pending map[string]pendingSlot) {
	if len(pending) == 0 || !life.Active() {
		return
	}
	ctx := life.Context()
	key := o.key()
	var claimed []string
	for id := range pending {
		if _, busy := a.working.LoadOrStore(key+"/"+id, true); !busy {
			claimed = append(claimed, id)
		}
	}
	if len(claimed) == 0 {
		return
	}
	// A previous worker may have committed and released a slot since the
	// caller read pending. Recheck the whole batch after reserving it, before
	// issuing any RPC. A failed read leaves the slots available for retry.
	_, latest, err := a.store.read(ctx, key, 0, 0)
	for _, id := range claimed {
		job := key + "/" + id
		p, ok := latest.Pending[id]
		if err != nil || !life.Active() || !ok || p != pending[id] {
			a.working.Delete(job)
			continue
		}
		v := o.viewer
		s := enrichers.SessionContext{TenantID: v.TenantID, UserID: v.UserID, SessionID: o.session, RunID: p.Run, Authorization: o.auth, AppID: v.AppID, ActorID: v.ActorID, ActorType: v.ActorType, AgentID: o.agent}
		done := func(card *enrichers.UICardPayload) {
			defer a.working.Delete(job)
			if !life.Active() {
				return
			}
			_, err := a.store.update(ctx, key, func(cp *checkpoint) ([]UIEvent, bool, error) {
				if !life.Active() {
					return nil, false, context.Canceled
				}
				if current, ok := cp.Pending[id]; !ok || current != p {
					return nil, false, nil
				}
				delete(cp.Pending, id)
				event := "ui.slot.ready"
				if card.ComponentType == "fallback" {
					event = fallbackSlotEvent()
				}
				return []UIEvent{uiEvent(o.session, p.Run, event, cardData(id, p.Step, card))}, true, nil
			})
			if err == nil {
				a.notify(key)
			}
		}
		if !a.cards.TrySubmit(ctx, p.Tag, s, done) {
			done(enrichers.Fallback(p.Tag))
		}
	}
}

// A slow consumer cannot block data ingestion. Delivery always pages the
// committed UI journal; subscriptions only shorten the polling interval.
func (a *Server) signal(key string) <-chan struct{} {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.watches[key].changed
}
func (a *Server) notify(key string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if w := a.watches[key]; w != nil {
		close(w.changed)
		w.changed = make(chan struct{})
	}
}

type watch struct {
	users   int
	changed chan struct{}
	feeds   map[projectionGrant]*projectionFeed
}

func (a *Server) watch(key string) func() {
	a.mu.Lock()
	w := a.watches[key]
	if w == nil {
		w = &watch{changed: make(chan struct{})}
		a.watches[key] = w
	}
	w.users++
	a.mu.Unlock()
	return func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		w.users--
		if w.users == 0 {
			delete(a.watches, key)
		}
	}
}

// Each replica can consume the upstream. Duplicate source sequence numbers
// are discarded inside the transaction before the lexer or RPC is invoked.
func (a *Server) ingest(life *sse.Lifetime, o principal, body io.Reader) error {
	ctx := life.Context()
	wakeIM, stopIM := a.imFeed(ctx, o)
	defer stopIM()
	sc := bufio.NewScanner(body)
	sc.Buffer(make([]byte, 4096), 4<<20)
	var data []byte
	var wireID string
	for sc.Scan() {
		if !life.Active() {
			return context.Canceled
		}
		line := sc.Text()
		switch {
		case line == "":
			if len(data) == 0 {
				wireID = ""
				continue
			}
			var e neutralEvent
			if err := json.Unmarshal(data, &e); err != nil || e.Session != o.session || e.Seq == 0 || wireID != strconv.FormatUint(e.Seq, 10) {
				return errors.New("invalid gateway SSE envelope")
			}
			cp, err := a.store.update(ctx, o.key(), func(s *checkpoint) ([]UIEvent, bool, error) {
				if !life.Active() {
					return nil, false, context.Canceled
				}
				return project(e, s)
			})
			if err != nil {
				return err
			}
			a.notify(o.key())
			a.hydrate(life, o, cp.Pending)
			switch e.Type {
			case "agent.run.started", "agent.run.completed", "agent.run.failed", "agent.run.canceled",
				"agent.session.call_turn", "agent.steer.applied":
				select {
				case wakeIM <- struct{}{}:
				default: // A pending pass already covers the latest committed head.
				}
			}
			data = nil
			wireID = ""
		case strings.HasPrefix(line, "id:"):
			wireID = strings.TrimSpace(line[3:])
		case strings.HasPrefix(line, "data:"):
			if len(data) > 0 {
				data = append(data, '\n')
			}
			data = append(data, strings.TrimPrefix(line[5:], " ")...)
			if len(data) > 4<<20 {
				return errors.New("gateway SSE event too large")
			}
		}
	}
	return sc.Err()
}

func (a *Server) view(w http.ResponseWriter, r *http.Request) {
	o, ok := a.authorize(w, r)
	if !ok {
		return
	}
	after, limit, ok := parseCursor(w, r)
	if !ok {
		return
	}
	compact := strings.HasSuffix(r.URL.Path, "/snapshot")
	life := sse.NewLifetime(r.Context(), o.expires)
	defer life.Close()
	p, cp, err := a.store.readPage(life.Context(), o.key(), after, limit, compact)
	if !life.Active() {
		problem(w, http.StatusUnauthorized, "session_unavailable")
		return
	}
	if err != nil {
		problem(w, 503, "view_store_unavailable")
		return
	}
	if after > cp.Head {
		problem(w, 409, "invalid_view_cursor")
		return
	}
	var result any = p
	if compact {
		result = struct {
			After uint64 `json:"after_seq"`
			page
		}{after, p}
	}
	data, err := json.Marshal(result)
	if err != nil {
		problem(w, http.StatusInternalServerError, "invalid_view")
		return
	}
	if !life.Active() {
		problem(w, http.StatusUnauthorized, "session_unavailable")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = http.NewResponseController(w).SetWriteDeadline(life.WriteDeadline(10 * time.Second))
	_, _ = w.Write(data)
}

func parseCursor(w http.ResponseWriter, r *http.Request) (uint64, int, bool) {
	raw := r.Header.Get("Last-Event-ID")
	if raw == "" {
		raw = r.URL.Query().Get("after_seq")
	}
	var after uint64
	var err error
	if raw != "" {
		after, err = strconv.ParseUint(raw, 10, 63)
	}
	limit := 200
	if val := r.URL.Query().Get("limit"); err == nil && val != "" {
		limit, err = strconv.Atoi(val)
	}
	if err != nil || limit < 1 || limit > 500 {
		problem(w, 400, "invalid_view_cursor")
		return 0, 0, false
	}
	return after, limit, true
}
func (a *Server) stream(w http.ResponseWriter, r *http.Request) {
	o, ok := a.authorize(w, r)
	if !ok {
		return
	}
	after, limit, ok := parseCursor(w, r)
	if !ok {
		return
	}
	lease := a.streams.AdmitHTTP(w, api.Scope{TenantID: o.viewer.TenantID, UserID: o.viewer.UserID}, admission.EventStream)
	if lease == nil {
		return
	}
	defer lease.Release()
	life := sse.NewLifetime(r.Context(), o.expires)
	defer life.Close()
	ctx := life.Context()
	key := o.key()
	release := a.watch(key)
	defer release()
	p, cp, err := a.store.read(ctx, key, after, limit)
	if !life.Active() {
		problem(w, http.StatusUnauthorized, "session_unavailable")
		return
	}
	if err != nil {
		problem(w, 503, "view_store_unavailable")
		return
	}
	if after > cp.Head {
		problem(w, 409, "invalid_view_cursor")
		return
	}
	feed, leave := a.joinProjection(life, o, cp.Source)
	defer leave()
	select {
	case <-ctx.Done():
		problem(w, http.StatusUnauthorized, "session_unavailable")
		return
	case <-feed.ready:
	}
	if feed.status != http.StatusOK {
		problem(w, feed.status, feed.code)
		return
	}
	life.Tighten(feed.life.Deadline())
	out := newStreamOutput(w)
	if !life.Active() {
		problem(w, http.StatusUnauthorized, "session_unavailable")
		return
	}
	if err = out.bind(life); err != nil {
		problem(w, http.StatusServiceUnavailable, "stream_transport_unavailable")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	comment := func(value string) bool {
		_, err := io.WriteString(out, value)
		return err == nil && out.FlushError() == nil
	}
	if !comment(": connected\n\n") {
		return
	}
	feed.startOnce.Do(func() {
		a.hydrate(feed.life, o, cp.Pending)
		close(feed.start)
	})

	batch := delivery.NewBatch(lease.QueueBytes)
	var finished <-chan struct{} = feed.done
	var drainUntil time.Time
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	lastAuth := time.Now()
	lastWrite := time.Now()
	recheck := func() bool {
		current, status := a.principal(ctx, o.session, o.auth)
		if status != http.StatusOK || current.viewer != o.viewer || current.agent != o.agent {
			if status == http.StatusOK || status == http.StatusForbidden || status == http.StatusUnauthorized || status == http.StatusNotFound {
				a.tightenProjection(feed, time.Now())
			}
			return false
		}
		a.tightenProjection(feed, current.expires)
		lastAuth = time.Now()
		return life.Active()
	}
	for {
		if !life.Active() {
			return
		}
		if o.viewer.AppID != "" && len(p.Events) > 0 || time.Since(lastAuth) >= 10*time.Second {
			if !recheck() {
				return
			}
		}
		if len(p.Events) > 0 {
			for _, ev := range p.Events {
				b, err := json.Marshal(ev)
				if err != nil || batch.Event(out, ev.Seq, ev.Type, b, ev.Type == stream.TextDelta || ev.Type == "ui.thinking.delta") != nil {
					return
				}
				after = ev.Seq
			}
			if batch.Drain(out) != nil || out.FlushError() != nil {
				return
			}
			lastWrite = time.Now()
		} else if time.Since(lastWrite) > 10*time.Second {
			if !comment(": keepalive\n\n") {
				return
			}
			lastWrite = time.Now()
		}
		ch := a.signal(key)
		p, cp, err = a.store.read(ctx, key, after, limit)
		if err != nil {
			return
		}
		if len(p.Events) > 0 {
			continue
		}
		if finished == nil && (len(cp.Pending) == 0 || time.Now().After(drainUntil)) {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-finished:
			if !recheck() {
				return
			}
			finished = nil
			drainUntil = time.Now().Add(5 * time.Second)
		case <-ch:
		case <-ticker.C:
			a.hydrate(feed.life, o, cp.Pending)
		}
	}
}
