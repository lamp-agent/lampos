package app

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/sse"
	"github.com/lamp-agent/lampos/app/enrichers"
	"github.com/lamp-agent/lampos/app/stream"
)

// Serve each cut through HTTP. The first replica stops with an open tag and a
// committed skeleton. The second replica continues from the gateway cursor,
// while the browser resumes from its independent presentation cursor.
func TestConsumerStreamRestartAndOutOfOrderHydration(t *testing.T) {
	const owner = "Bearer owner"
	const otherTenant = "Bearer other"
	const sessionPath = "/v1/agent-api/sessions/session"
	const openTag = "<lamp-card"
	const resumeAt = 1 + len(openTag)
	var streams, metadata, lookups atomic.Int32
	releaseRPC := make(chan struct{})
	defer func() {
		select {
		case <-releaseRPC:
		default:
			close(releaseRPC)
		}
	}()
	business := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lookups.Add(1)
		var q enrichers.BusinessQuery
		if err := json.NewDecoder(r.Body).Decode(&q); err != nil || q.TenantID != "tenant" || q.UserID != "user" || q.SessionID != "session" || q.RunID != "run" || q.Ref != "case-1" || q.Type != "entity-detail" || r.Header.Get("Authorization") != "" {
			t.Errorf("business scope or user credential forwarding: %+v, %v", q, err)
		}
		select {
		case <-time.After(150 * time.Millisecond):
		case <-r.Context().Done():
			return
		}
		// No wall-clock upper bound is needed to prove independent delivery:
		// the test opens this gate only after receiving the text and PDF.
		select {
		case <-releaseRPC:
			writeJSON(w, enrichers.BusinessCard{Title: "Customer case"})
		case <-r.Context().Done():
		}
	}))
	defer business.Close()
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		if auth != owner && auth != otherTenant {
			http.Error(w, "unauthorized", 401)
			return
		}
		switch r.URL.Path {
		case sessionPath:
			w.Header().Set("X-Lamp-Authorization-TTL-Ms", "unbounded")
			tenant := "tenant"
			if auth == otherTenant {
				tenant = "other-tenant"
			}
			// Intentionally reuse the same session and user IDs across tenants.
			writeJSON(w, map[string]any{"id": "session", "viewer": map[string]string{"user_id": "user", "tenant_id": tenant}})
		case sessionPath + "/artifacts/report":
			if auth != owner {
				t.Error("wrong bearer on artifact lookup")
			}
			metadata.Add(1)
			writeJSON(w, map[string]any{"artifact_id": "report", "mime_type": "application/pdf", "size_bytes": 42})
		case sessionPath + "/stream":
			w.Header().Set("X-Lamp-Authorization-TTL-Ms", "unbounded")
			w.Header().Set("Content-Type", "text/event-stream")
			ctrl := http.NewResponseController(w)
			send := func(seq int, typ, content string) {
				b, _ := json.Marshal(map[string]any{"seq_no": seq, "type": typ, "session_id": "session", "run_id": "run", "data": map[string]any{"step": 1, "text": content}})
				_, _ = fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", seq, typ, b)
				_ = ctrl.Flush()
			}
			after := r.URL.Query().Get("after_seq")
			switch n := streams.Add(1); n {
			case 1:
				if after != "0" {
					t.Errorf("initial gateway cursor %q", after)
				}
				send(1, "agent.message.delta", "开头")
				for i := 0; i < len(openTag); i++ {
					send(i+2, "agent.message.delta", openTag[i:i+1])
				}
			case 2:
				if after != strconv.Itoa(resumeAt) {
					t.Errorf("restored gateway cursor %q, want %d", after, resumeAt)
				}
				const tail = " type=\"entity-detail\" ref=\"case-1\" />中间<lamp-file id=\"report\" format=\"pdf\" />结尾"
				seq := resumeAt
				// Each ASCII markup byte has its own neutral JSON envelope.
				// Multibyte runes are complete JSON strings on the public API.
				for _, r := range tail {
					seq++
					send(seq, "agent.message.delta", string(r))
				}
				send(seq+1, "agent.run.completed", "开头"+openTag+tail)
			default:
				t.Errorf("unexpected gateway subscription %d", n)
				return
			}
			<-r.Context().Done()
		default:
			t.Errorf("unexpected gateway URL %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer gateway.Close()

	cfg := Config{GatewayURL: gateway.URL, ViewDir: t.TempDir(), BusinessRPCURL: business.URL}
	start := func() (string, func()) {
		t.Helper()
		bff, err := Open(context.Background(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		host := httptest.NewServer(bff)
		return host.URL + "/bff/v1/sessions/session", func() {
			host.Close()
			if err := bff.Close(); err != nil {
				t.Error(err)
			}
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	request := func(endpoint, auth string, cursor uint64) *http.Response {
		t.Helper()
		r, err := http.NewRequestWithContext(ctx, "GET", endpoint, nil)
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Authorization", auth)
		if cursor != 0 {
			r.Header.Set("Last-Event-ID", strconv.FormatUint(cursor, 10))
		}
		resp, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != 200 {
			resp.Body.Close()
			t.Fatal(endpoint, resp.Status)
		}
		return resp
	}
	var seen []UIEvent
	var businessSlot, pdfSlot string
	func() {
		base, stop := start()
		defer stop()
		resp := request(base+"/stream", owner, 0)
		defer resp.Body.Close()
		sc := bufio.NewScanner(resp.Body)
		e := nextPresentationEvent(t, sc, 1)
		if e.Type != "ui.text.delta" || streamEventData(t, e).Text != "开头" {
			t.Fatal("first text", e)
		}
		seen = append(seen, e)
		e = nextPresentationEvent(t, sc, 2)
		d := streamEventData(t, e)
		if e.Type != "ui.slot.skeleton" || d.Kind != "card" || d.Slot == "" {
			t.Fatal("early card skeleton", e)
		}
		seen = append(seen, e)
		businessSlot = d.Slot
	}()

	func() {
		base, stop := start()
		defer stop()
		resp := request(base+"/stream", owner, 2)
		defer resp.Body.Close()
		sc := bufio.NewScanner(resp.Body)
		var text strings.Builder
		var gotPDF, gotBusiness, completed, released bool
		for !gotBusiness || !completed {
			e := nextPresentationEvent(t, sc, uint64(len(seen)+1))
			seen = append(seen, e)
			d := streamEventData(t, e)
			switch e.Type {
			case "ui.text.delta":
				text.WriteString(d.Text)
			case "ui.slot.skeleton":
				if d.Kind != "file" || d.Slot == businessSlot || d.Slot == "" || pdfSlot != "" {
					t.Fatal("duplicate or unexpected skeleton", e)
				}
				pdfSlot = d.Slot
			case "ui.slot.ready":
				switch {
				case d.Slot == pdfSlot && d.Component == "pdf" && !gotPDF:
					gotPDF = true
				case d.Slot == businessSlot && d.Component == "business" && released && !gotBusiness:
					gotBusiness = true
				default:
					t.Fatal("hydrate did not resolve the corresponding placeholder", e)
				}
			case "ui.run.completed":
				completed = true
			default:
				t.Fatal("unexpected UI event", e)
			}
			if !released && gotPDF && text.String() == "中间结尾" {
				released = true
				close(releaseRPC)
			}
		}
		if text.String() != "中间结尾" {
			t.Fatalf("duplicate or malformed restored text %q", text.String())
		}
	}()

	base, stop := start()
	defer stop()
	readView := func(auth string) page {
		t.Helper()
		resp := request(base+"/view", auth, 0)
		defer resp.Body.Close()
		var p page
		if err := json.NewDecoder(resp.Body).Decode(&p); err != nil {
			t.Fatal(err)
		}
		return p
	}
	if p := readView(owner); p.Cursor != uint64(len(seen)) || p.More || !reflect.DeepEqual(p.Events, seen) {
		t.Fatalf("persisted view differs from rendered stream: %+v", p)
	}
	if p := readView(otherTenant); p.Cursor != 0 || len(p.Events) != 0 {
		t.Fatalf("another tenant saw the persisted view: %+v", p)
	}
	if streams.Load() != 2 || lookups.Load() != 1 || metadata.Load() != 1 {
		t.Fatalf("unexpected replay: streams %d, RPCs %d, metadata %d", streams.Load(), lookups.Load(), metadata.Load())
	}
}

func TestHydrationSkipsCompletedSlotInStaleCheckpoint(t *testing.T) {
	var lookups atomic.Int32
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/agent-api/sessions/session/artifacts/report" {
			t.Errorf("unexpected lookup %s", r.URL.Path)
		}
		lookups.Add(1)
		writeJSON(w, map[string]any{"artifact_id": "report", "mime_type": "application/pdf", "size_bytes": 42})
	}))
	defer gw.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	a, err := Open(ctx, Config{GatewayURL: gw.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	life := sse.NewLifetime(ctx, time.Time{})
	defer life.Close()
	o := principal{viewer: api.SessionViewer{TenantID: "tenant", UserID: "user"}, session: "session", auth: "Bearer owner"}
	const id = "pdf-slot"
	old, err := a.store.update(ctx, o.key(), func(cp *checkpoint) ([]UIEvent, bool, error) {
		cp.Pending = map[string]pendingSlot{id: {Run: "run", Step: 1, Tag: stream.ParsedTag{Kind: "file", Format: "pdf", ID: "report"}}}
		return nil, true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// A reader can hold the same snapshot until after another worker has
	// committed the ready event and released the in-process reservation.
	for range 2 {
		a.hydrate(life, o, old.Pending)
		for {
			if _, busy := a.working.Load(o.key() + "/" + id); !busy {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatal("slot reservation did not drain")
			case <-time.After(time.Millisecond):
			}
		}
	}
	p, cp, err := a.store.read(ctx, o.key(), 0, 2)
	if err != nil || len(cp.Pending) != 0 || len(p.Events) != 1 || streamEventData(t, p.Events[0]).Component != "pdf" || lookups.Load() != 1 {
		t.Fatalf("metadata lookups=%d, ready events=%d, pending=%d, err=%v", lookups.Load(), len(p.Events), len(cp.Pending), err)
	}
}

func nextPresentationEvent(t *testing.T, sc *bufio.Scanner, seq uint64) UIEvent {
	t.Helper()
	var id, typ string
	for sc.Scan() {
		value := sc.Text()
		switch {
		case strings.HasPrefix(value, "id: "):
			id = strings.TrimPrefix(value, "id: ")
		case strings.HasPrefix(value, "event: "):
			typ = strings.TrimPrefix(value, "event: ")
		case strings.HasPrefix(value, "data: "):
			var e UIEvent
			if err := json.Unmarshal([]byte(strings.TrimPrefix(value, "data: ")), &e); err != nil || e.Seq != seq || id != strconv.FormatUint(seq, 10) || typ != e.Type || e.Session != "session" || e.Run != "run" {
				t.Fatalf("invalid presentation event at %d: %q %q %+v %v", seq, id, typ, e, err)
			}
			return e
		}
	}
	t.Fatalf("stream ended at event %d: %v", seq, sc.Err())
	return UIEvent{}
}

func streamEventData(t *testing.T, e UIEvent) (d struct {
	Slot       string `json:"slot_id"`
	Component  string `json:"component_type"`
	Kind, Text string
}) {
	t.Helper()
	if err := json.Unmarshal(e.Data, &d); err != nil {
		t.Fatal(err)
	}
	return d
}
