package app

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/lamp-agent/lampos/api/sse"
)

const (
	imWindow    = 200
	imPageBytes = 8 << 20
)

type imTimeline struct {
	dot            string
	head, revision uint64
}

type imPage struct {
	Session  string      `json:"session_id"`
	Revision uint64      `json:"lineage_revision"`
	Cursor   uint64      `json:"cursor"`
	More     bool        `json:"more"`
	Messages []imMessage `json:"messages"`
}

// This is a separate journal from the streamed UI elements. Keep the owner
// digest prefix so that the same deletion fence covers old timeline revisions.
func (o principal) imKey() string {
	v := o.viewer
	return scopeKey(v.TenantID, v.UserID, "lumi.im.v1", v.AppID, v.ActorID, v.ActorType, o.im.dot, o.agent, o.session,
		strconv.FormatUint(o.im.revision, 10))
}

func (o principal) sameIMViewer(other principal) bool {
	return o.viewer == other.viewer && o.agent == other.agent && o.session == other.session &&
		o.im.dot != "" && o.im.dot == other.im.dot
}

func (a *Server) recheckIM(ctx context.Context, life *sse.Lifetime, o principal) (principal, int) {
	current, status := a.principal(ctx, o.session, o.auth)
	if until := life.Deadline(); !until.IsZero() && !time.Now().Before(until) {
		return principal{}, http.StatusUnauthorized
	}
	if status != http.StatusOK {
		return principal{}, status
	}
	life.Tighten(current.expires)
	if !life.Active() {
		return principal{}, http.StatusUnauthorized
	}
	if !o.sameIMViewer(current) {
		return principal{}, http.StatusForbidden
	}
	return current, http.StatusOK
}

func (o principal) resetIM() imPage {
	return imPage{Session: o.session, Revision: o.im.revision, Messages: []imMessage{}, More: o.im.head != 0}
}

type imBatch struct {
	source, through uint64
	messages        []imMessage
}

// One bounded worker per shared projection feed. Lifecycle notifications
// only accelerate the projection. Disconnects cancel and join all work.
// A later authorized IM read repairs any unprojected tail after a crash.
func (a *Server) imFeed(parent context.Context, viewer principal) (chan<- struct{}, func()) {
	if viewer.im.dot == "" {
		return nil, func() {}
	}
	ctx, cancel := context.WithCancel(parent)
	wake := make(chan struct{}, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case <-wake:
				a.projectIM(ctx, viewer)
			}
		}
	}()
	return wake, func() { cancel(); <-done }
}

func (a *Server) projectIM(parent context.Context, viewer principal) {
	ctx, cancel := context.WithTimeout(parent, 12*time.Second)
	defer cancel()
	o, status := a.principal(ctx, viewer.session, viewer.auth)
	if status != http.StatusOK || !viewer.sameIMViewer(o) {
		return
	}
	life := sse.NewLifetime(ctx, o.expires)
	defer life.Close()
	// A single coalesced notification can cover multiple pages after a
	// restart. Work only toward the newly authorized head. Bound both the
	// time and number of source pages so a busy room cannot monopolize I/O.
	const maxPasses = 4
	for range maxPasses {
		_, cp, err := a.store.read(life.Context(), o.imKey(), 0, 0)
		if err != nil || cp.Source >= o.im.head || !life.Active() {
			return
		}
		if a.catchUpIM(life.Context(), life, o, cp.Source) != http.StatusOK {
			return
		}
	}
}

func (a *Server) catchUpIM(ctx context.Context, life *sse.Lifetime, o principal, source uint64) int {
	b, status := a.imTail(ctx, o, source)
	if status != http.StatusOK {
		return status
	}
	current, status := a.recheckIM(ctx, life, o)
	if status != http.StatusOK {
		return status
	}
	if current.im.revision != o.im.revision || b.through > current.im.head {
		return http.StatusConflict
	}
	if a.appendIM(ctx, o, b) != nil {
		return http.StatusServiceUnavailable
	}
	return http.StatusOK
}

// Read only the missing committed tail, with the viewer's own short-lived
// bearer. Never hold a database transaction across the gateway request.
func (a *Server) imTail(ctx context.Context, o principal, source uint64) (imBatch, int) {
	b := imBatch{source: source, through: source}
	path := "/v1/agent-api/sessions/" + url.PathEscape(o.session) + "/events?after_seq=" + strconv.FormatUint(source, 10) + "&limit=" + strconv.Itoa(imWindow)
	res, err := a.get(ctx, path, o.auth)
	if err != nil {
		return b, http.StatusBadGateway
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		switch res.StatusCode {
		case 401, 403, 404, 409, 429, 503:
			return b, res.StatusCode
		default:
			return b, http.StatusBadGateway
		}
	}
	rev := res.Header.Values("X-Lineage-Revision")
	if len(rev) != 1 || rev[0] != strconv.FormatUint(o.im.revision, 10) {
		return b, http.StatusConflict
	}
	// Consume whole records only. Bound a large tool-heavy page without
	// repeatedly downloading the same oversized response on every reconnect.
	dec := json.NewDecoder(io.LimitReader(res.Body, 32<<20))
	if token, err := dec.Token(); err != nil || token != json.Delim('[') {
		return b, http.StatusBadGateway
	}
	seen := make(map[string]bool)
	for dec.More() {
		if ctx.Err() != nil {
			return b, http.StatusUnauthorized
		}
		var event fields
		if len(seen) >= imWindow || dec.Decode(&event) != nil {
			return b, http.StatusBadGateway
		}
		m, show, err := toIM(o, event)
		if err != nil || m.Seq <= b.through || seen[m.ID] {
			return b, http.StatusBadGateway
		}
		if m.Seq > o.im.head && b.through == source {
			return b, http.StatusBadGateway
		}
		// A concurrent append or a byte-limited tail remains at the gateway.
		// Never advance the checkpoint past the last complete record here.
		if m.Seq > o.im.head {
			return b, http.StatusOK
		}
		seen[m.ID] = true
		b.through = m.Seq
		if show {
			b.messages = append(b.messages, m)
		}
		if dec.InputOffset() >= imPageBytes {
			return b, http.StatusOK
		}
	}
	if token, err := dec.Token(); err != nil || token != json.Delim(']') || b.through == source {
		return b, http.StatusBadGateway
	}
	if _, err := dec.Token(); err != io.EOF {
		return b, http.StatusBadGateway
	}
	return b, http.StatusOK
}

func (a *Server) appendIM(ctx context.Context, o principal, b imBatch) error {
	_, err := a.store.commit(ctx, o.imKey(), false, func(cp *checkpoint) ([]UIEvent, bool, error) {
		if cp.Source != b.source {
			// Another replica committed this prefix, possibly with a newer
			// authorized head. The caller rereads the winner from the ledger.
			return nil, false, nil
		}
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		out := make([]UIEvent, 0, len(b.messages))
		for _, m := range b.messages {
			m.Position = cp.Head + uint64(len(out)) + 1
			out = append(out, uiEvent(o.session, m.Run, "im.message", m))
		}
		// An entire source page may consist of internal summaries. Advance
		// the IM cursor once without persisting the omitted content or IDs.
		if len(out) == 0 {
			out = append(out, uiEvent(o.session, "", "im.advance", struct{}{}))
		}
		cp.Source = b.through
		return out, true, nil
	})
	return err
}

func imQuery(r *http.Request) (after uint64, limit int, revision *uint64, ok bool) {
	params, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(r.Header.Values("Last-Event-ID")) != 0 {
		return
	}
	limit = imWindow
	for name, values := range params {
		if len(values) != 1 {
			return
		}
		value, err := strconv.ParseUint(values[0], 10, 63)
		if err != nil {
			return
		}
		switch name {
		case "after_seq":
			after = value
		case "limit":
			if value == 0 || value > imWindow {
				return
			}
			limit = int(value)
		case "lineage_revision":
			revision = &value
		default:
			return
		}
	}
	ok = true
	return
}

func imResult(o principal, after uint64, p page, cp checkpoint) (imPage, error) {
	result := imPage{Session: o.session, Revision: o.im.revision, Cursor: after, Messages: []imMessage{}}
	if cp.Source > o.im.head || after > cp.Head || (p.More && len(p.Events) == 0) {
		return result, errors.New("invalid IM position")
	}
	for _, row := range p.Events {
		if row.Session != o.session || row.Seq != result.Cursor+1 {
			return result, errors.New("invalid IM order")
		}
		result.Cursor = row.Seq
		if row.Type == "im.advance" {
			continue
		}
		var m imMessage
		if row.Type != "im.message" || json.Unmarshal(row.Data, &m) != nil || m.Session != o.session || m.Seq > cp.Source ||
			m.Position != row.Seq || m.MessageID == "" {
			return result, errors.New("invalid IM record")
		}
		result.Messages = append(result.Messages, m)
	}
	result.More = p.More || (result.Cursor > after && cp.Source < o.im.head)
	return result, nil
}

func (a *Server) imHistory(w http.ResponseWriter, r *http.Request) {
	after, limit, rev, ok := imQuery(r)
	if !ok {
		problem(w, 400, "invalid_im_cursor")
		return
	}
	o, ok := a.authorize(w, r)
	if !ok {
		return
	}
	if o.im.dot == "" || !imID(o.session) {
		problem(w, 502, "missing_im_timeline")
		return
	}
	life := sse.NewLifetime(r.Context(), o.expires)
	defer life.Close()
	ctx, cancel := context.WithTimeout(life.Context(), 15*time.Second)
	defer cancel()
	reset := rev != nil && *rev != o.im.revision
	var p page
	var cp checkpoint
	var err error
	status := http.StatusOK
	if !reset {
		p, cp, err = a.store.readWindow(ctx, o.imKey(), after, limit, false, imPageBytes)
		if err != nil {
			if !life.Active() {
				problem(w, http.StatusUnauthorized, "session_unavailable")
				return
			}
			problem(w, 503, "im_store_unavailable")
			return
		}
	}
	// Check cached pages again before release. A commit may land between
	// the first authorization and an empty ledger read. In that one case
	// use the newer authorized head and fill the tail before reporting EOF.
	current := o
	for range 2 {
		syncTail := !reset && after == cp.Head && cp.Source < current.im.head
		if syncTail {
			status = a.catchUpIM(ctx, life, current, cp.Source)
			if status == http.StatusOK {
				p, cp, err = a.store.readWindow(ctx, o.imKey(), after, limit, false, imPageBytes)
			}
		}
		var authStatus int
		current, authStatus = a.recheckIM(ctx, life, o)
		if authStatus != http.StatusOK {
			problem(w, authStatus, "session_unavailable")
			return
		}
		if syncTail || reset || current.im.revision != o.im.revision || after != cp.Head || cp.Source >= current.im.head {
			break
		}
	}
	var result imPage
	switch {
	case reset || current.im.revision != o.im.revision:
		result = current.resetIM()
	case status != http.StatusOK:
		problem(w, status, "im_sync_unavailable")
		return
	case after > cp.Head:
		problem(w, 409, "invalid_im_cursor")
		return
	default:
		if err == nil {
			result, err = imResult(current, after, p, cp)
		}
		if err != nil {
			problem(w, 503, "im_store_unavailable")
			return
		}
	}
	data, err := json.Marshal(result)
	if err != nil || !life.Active() || ctx.Err() != nil {
		problem(w, 401, "session_unavailable")
		return
	}
	w.Header().Set("X-Lineage-Revision", strconv.FormatUint(result.Revision, 10))
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("Content-Type", "application/json")
	_ = http.NewResponseController(w).SetWriteDeadline(life.WriteDeadline(10 * time.Second))
	_, _ = w.Write(data)
}
