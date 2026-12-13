package app

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
)

const imRoute = "/bff/v1/sessions/room/im"
const imUpstream = "/v1/agent-api/sessions/room"

func imGet(bff http.Handler, bearer, query string) *httptest.ResponseRecorder {
	r := httptest.NewRequest("GET", imRoute+query, nil)
	if bearer != "" {
		r.Header.Set("Authorization", "Bearer "+bearer)
	}
	rec := httptest.NewRecorder()
	bff.ServeHTTP(rec, r)
	return rec
}

func imRead(t *testing.T, bff http.Handler, bearer, query string) imPage {
	t.Helper()
	rec := imGet(bff, bearer, query)
	var page imPage
	if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &page) != nil || page.Session != "room" || page.Messages == nil ||
		rec.Header().Get("X-Lineage-Revision") != strconv.FormatUint(page.Revision, 10) || !strings.Contains(rec.Header().Get("Cache-Control"), "no-store") {
		t.Fatalf("unexpected IM response: %d %s", rec.Code, rec.Body.String())
	}
	if bytes.Contains(rec.Body.Bytes(), []byte("DO_NOT_KEEP")) {
		t.Fatal("private metadata in IM response")
	}
	return page
}

func imServer(t *testing.T, c Config) *Server {
	t.Helper()
	bff, err := Open(t.Context(), c)
	if err != nil {
		t.Fatal(err)
	}
	return bff
}

func imSession(w http.ResponseWriter, v api.SessionViewer, head, rev uint64) {
	w.Header().Set(api.AuthorizationTTLHeader, "unbounded")
	writeJSON(w, map[string]any{
		"id": "room", "agent_id": "lumi", "dot_id": "dot", "app_id": v.AppID,
		"viewer": v, "active_head_seq_no": head, "lineage_revision": rev,
	})
}

func TestLumiIMReplayIsolationAndErasure(t *testing.T) {
	for _, driver := range []string{"bolt", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			var dsn string
			if driver == "postgres" {
				dsn = os.Getenv("LAMP_TEST_POSTGRES_DSN")
				if dsn == "" {
					t.Skip("set LAMP_TEST_POSTGRES_DSN")
				}
			}
			owner := api.Scope{TenantID: "app.acme", UserID: rand.Text()}
			user := api.SessionViewer{TenantID: owner.TenantID, UserID: owner.UserID, AppID: "acme", ActorID: "reader", ActorType: "HUMAN"}
			var reads, after atomic.Int64
			var rev, head atomic.Uint64
			head.Store(7)
			var revoke, historyDown atomic.Bool
			gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				v := user
				switch r.Header.Get("Authorization") {
				case "Bearer owner":
					if revoke.Load() {
						w.WriteHeader(403)
						return
					}
				case "Bearer bot":
					v.ActorType = "AGENT"
				case "Bearer other":
					v.ActorID = "second"
				case "Bearer stranger":
					v.UserID = "other-" + owner.UserID
				case "Bearer tenant":
					v.TenantID = "app.other"
					v.AppID = "other"
				default:
					w.WriteHeader(401)
					return
				}
				if r.URL.Path == imUpstream {
					imSession(w, v, head.Load(), rev.Load())
					return
				}
				if r.URL.Path != imUpstream+"/events" {
					http.NotFound(w, r)
					return
				}
				reads.Add(1)
				if historyDown.Load() {
					w.WriteHeader(503)
					return
				}
				cursor, _ := strconv.ParseInt(r.URL.Query().Get("after_seq"), 10, 64)
				after.Store(cursor)
				w.Header().Set("X-Lineage-Revision", strconv.FormatUint(rev.Load(), 10))
				if v != user {
					fmt.Fprint(w, `[{"id":"alt","session_id":"room","seq_no":7,"role":"user","modality":"TEXT","text":"other viewer"}]`)
				} else if rev.Load() > 0 {
					fmt.Fprint(w, `[{"id":"question","session_id":"room","seq_no":1,"role":"user","modality":"TEXT","text":"hello"}]`)
				} else if cursor == 7 {
					fmt.Fprint(w, `[{"id":"later","session_id":"room","seq_no":8,"role":"assistant","modality":"TEXT","personal_pulse":true,"text":"Briefing"}]`)
				} else {
					fmt.Fprint(w, `[
						{"id":"question","session_id":"room","seq_no":1,"role":"user","modality":"TEXT","text":"hello Bearer DO_NOT_KEEP","private":"DO_NOT_KEEP"},
						{"id":"summary","session_id":"room","seq_no":2,"role":"system","modality":"COMPACTION_SUMMARY","text":"DO_NOT_KEEP"},
						{"id":"tool","session_id":"room","seq_no":3,"role":"assistant","modality":"TOOL","text":"DO_NOT_KEEP","tool":{"ToolCalls":[{"ID":"tool-1","Name":"fetch","Arguments":"DO_NOT_KEEP"}],"Parts":[{"Text":"DO_NOT_KEEP"}]}},
						{"id":"answer","session_id":"room","seq_no":4,"role":"assistant","modality":"TEXT","text":"Saved <lamp-item-card id=\"DO_NOT_KEEP\" /> draft","run_id":"run"},
						{"id":"voice","session_id":"room","seq_no":5,"role":"assistant","modality":"AUDIO_CALL","call":{"call_id":"call","turn_id":"turn","ttfa_ms":22,"recording":"DO_NOT_KEEP"},"text":"voice https://example.test?ticket=DO_NOT_KEEP","media":[{"uri":"s3://bucket/clip","mime":"audio/ogg"},{"uri":"s3://bucket/clip?ticket=DO_NOT_KEEP","mime":"audio/ogg"}]},
						{"id":"branch","session_id":"room","source_session_id":"origin","seq_no":7,"role":"assistant","modality":"TEXT","text":"Earlier answer"}
					]`)
				}
			}))
			defer gw.Close()
			cfg := Config{GatewayURL: gw.URL, ViewDir: t.TempDir(), PostgresDSN: dsn}
			bff := imServer(t, cfg)
			second := bff
			if dsn != "" {
				second = imServer(t, cfg)
			}
			var wg sync.WaitGroup
			for i := range 8 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					rec := imGet([]*Server{bff, second}[i%2], "owner", "?limit=2")
					if rec.Code != 200 {
						t.Errorf("concurrent read status %d", rec.Code)
					}
				}()
			}
			wg.Wait()
			o := principal{viewer: user, session: "room", agent: "lumi", im: imTimeline{dot: "dot"}}
			bounded, state, err := bff.store.readWindow(t.Context(), o.imKey(), 0, 20, false, 1)
			if err != nil || !bounded.More || bounded.Cursor != 1 || len(bounded.Events) != 1 || state.Head != 5 {
				t.Fatalf("byte-limited replay must return a whole record and advance: %v", err)
			}
			page := imRead(t, bff, "owner", "?limit=2")
			if len(page.Messages) != 2 || !page.More || page.Cursor != 2 || page.Messages[0].ID != "question" || page.Messages[0].MessageID == "" ||
				page.Messages[1].Display != "activity" || page.Messages[1].Seq != 3 || page.Messages[1].Position != 2 || page.Messages[1].Tool.ToolCalls[0].ID != "tool-1" {
				t.Fatalf("invalid projection %+v", page)
			}
			rest := imRead(t, bff, "owner", "?after_seq=2")
			if len(rest.Messages) != 3 || rest.Cursor != 5 || rest.More || rest.Messages[0].Text != "Saved  draft" || rest.Messages[0].Run != "run" ||
				rest.Messages[1].Display != "voice" || len(rest.Messages[1].Media) != 1 || rest.Messages[2].SourceSession != "origin" {
				t.Fatalf("invalid tail %+v", rest)
			}
			if bff != second {
				second.Close()
			}
			if err := bff.Close(); err != nil {
				t.Fatal(err)
			}
			historyDown.Store(true)
			n := reads.Load()
			bff = imServer(t, cfg)
			defer bff.Close()
			if db := bff.store.pg; db != nil {
				for _, alternate := range []api.Scope{
					{TenantID: owner.TenantID, UserID: "other-" + owner.UserID},
					{TenantID: "app.other", UserID: owner.UserID},
				} {
					defer db.ExecContext(t.Context(), "DELETE FROM lamp_app.views WHERE left(scope_key,64)=$1", ownerkeys.Digest(alternate))
				}
			}
			replay := imRead(t, bff, "owner", "")
			if reads.Load() != n || len(replay.Messages) != 5 || replay.Messages[0].MessageID != page.Messages[0].MessageID {
				t.Fatal("replay refetched history, duplicated a row or changed identity")
			}
			if got := imGet(bff, "owner", "?after_seq=6"); got.Code != 409 {
				t.Errorf("future cursor accepted: %d", got.Code)
			}
			revoke.Store(true)
			if got := imGet(bff, "owner", ""); got.Code != 403 {
				t.Fatal("revoked owner read cached messages")
			}
			revoke.Store(false)
			historyDown.Store(false)
			for _, actor := range []string{"bot", "other", "tenant", "stranger"} {
				other := imRead(t, bff, actor, "")
				if len(other.Messages) != 1 || other.Messages[0].Text != "other viewer" {
					t.Fatal("viewer shared the owner's IM rows")
				}
			}
			head.Store(8)
			pulse := imRead(t, bff, "owner", "?after_seq=5")
			if after.Load() != 7 || len(pulse.Messages) != 1 || pulse.Messages[0].Display != "pulse" || pulse.Cursor != 6 {
				t.Fatal("failed incremental projection")
			}
			rev.Store(1)
			head.Store(1)
			reset := imRead(t, bff, "owner", "?after_seq=6&lineage_revision=0")
			if reset.Revision != 1 || reset.Cursor != 0 || !reset.More || len(reset.Messages) != 0 {
				t.Fatal("lineage not reset")
			}
			fresh := imRead(t, bff, "owner", "?lineage_revision=1")
			if len(fresh.Messages) != 1 || fresh.Messages[0].MessageID != page.Messages[0].MessageID {
				t.Fatal("old timeline leaked or changed message identity")
			}
			if db := bff.store.pg; db != nil {
				digest := ownerkeys.Digest(owner)
				defer db.ExecContext(t.Context(), "DELETE FROM lamp_app.erased_owners WHERE owner_hash=$1", digest)
				var clean bool
				if err := db.QueryRowContext(t.Context(), "SELECT NOT EXISTS (SELECT 1 FROM lamp_app.events WHERE left(scope_key,64)=$1 AND event::text LIKE '%DO_NOT_KEEP%')", digest).Scan(&clean); err != nil || !clean {
					t.Fatalf("stored sensitive event: %v", err)
				}
				if err := db.QueryRowContext(t.Context(), "SELECT lamp_app.erase_owner($1)", digest).Scan(&clean); err != nil || !clean {
					t.Fatalf("erase: %v", err)
				}
				if got := imGet(bff, "owner", ""); got.Code != 503 {
					t.Fatal("stale writer restored an erased IM ledger")
				}
				if err := db.QueryRowContext(t.Context(), "SELECT NOT EXISTS (SELECT 1 FROM lamp_app.events WHERE left(scope_key,64)=$1)", digest).Scan(&clean); err != nil || !clean {
					t.Fatalf("erasure left IM messages: %v", err)
				}
			}
		})
	}
}

func TestLumiIMRejectsStaleAndMalformedInput(t *testing.T) {
	var checks atomic.Int32
	var source atomic.Value
	v := api.SessionViewer{TenantID: "example", UserID: "owner"}
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == imUpstream {
			if checks.Add(1) == 2 {
				w.WriteHeader(403)
				return
			}
			imSession(w, v, 2, 0)
			return
		}
		w.Header().Set("X-Lineage-Revision", "0")
		io.WriteString(w, source.Load().(string))
	}))
	defer gw.Close()
	bff := imServer(t, Config{GatewayURL: gw.URL, ViewDir: t.TempDir()})
	defer bff.Close()
	for _, q := range []string{"?after_seq=-1", "?after_seq=0&after_seq=0", "?user_id=someone", "?limit=201", "?limit=0", "?lineage_revision=no"} {
		if rec := imGet(bff, "owner", q); rec.Code != 400 {
			t.Errorf("accepted %s", q)
		}
	}
	source.Store(`[{"id":"first","session_id":"room","seq_no":1,"role":"user","modality":"TEXT","text":"not authorized yet"}]`)
	if rec := imGet(bff, "owner", ""); rec.Code != 403 {
		t.Fatal("no reauthorization before publication")
	}
	for _, malformed := range []string{
		`[{"id":"first","session_id":"other","seq_no":1,"role":"user","modality":"TEXT"}]`,
		`[{"id":"same","session_id":"room","seq_no":1},{"id":"same","session_id":"room","seq_no":2}]`,
		`[{"id":"first","session_id":"room","seq_no":1},{"id":"second","session_id":"room","seq_no":1}]`,
		`[]`,
		`[{"id":"bad","session_id":"room","seq_no":2,"role":"assistant","modality":"TEXT"}]{}`,
	} {
		source.Store(malformed)
		if rec := imGet(bff, "owner", ""); rec.Code != 502 {
			t.Fatalf("accepted invalid source: %d", rec.Code)
		}
	}
	source.Store(`[{"id":"latest","session_id":"room","seq_no":2,"role":"system","modality":"SYSTEM","text":"DO_NOT_KEEP"}]`)
	p := imRead(t, bff, "owner", "")
	if len(p.Messages) != 0 || p.More || p.Cursor != 1 {
		t.Fatal("hidden content not skipped or invalid page was committed")
	}
}

func TestLumiIMLongConversation(t *testing.T) {
	const head = 2*imWindow + 40
	v := api.SessionViewer{TenantID: "example", UserID: "owner"}
	var reads atomic.Int32
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == imUpstream {
			imSession(w, v, head, 2)
			return
		}
		after, err := strconv.Atoi(r.URL.Query().Get("after_seq"))
		if err != nil || after != int(reads.Add(1)-1)*imWindow || r.URL.Query().Get("limit") != strconv.Itoa(imWindow) {
			t.Error("repeated or out-of-order source page")
			w.WriteHeader(400)
			return
		}
		w.Header().Set("X-Lineage-Revision", "2")
		events := make([]map[string]any, 0, imWindow)
		for i := after + 1; i <= min(after+imWindow, head); i++ {
			item := map[string]any{"session_id": "room", "id": fmt.Sprint(i), "seq_no": i, "text": "  example\n", "role": "user", "modality": "TEXT"}
			if after == 0 {
				item["role"], item["modality"], item["text"] = "system", "COMPACTION_SUMMARY", "DO_NOT_KEEP"
			}
			events = append(events, item)
		}
		writeJSON(w, events)
	}))
	defer gw.Close()
	bff := imServer(t, Config{GatewayURL: gw.URL, ViewDir: t.TempDir()})
	defer bff.Close()
	var cursor uint64
	expected := uint64(imWindow + 1)
	for {
		p := imRead(t, bff, "owner", fmt.Sprintf("?limit=17&lineage_revision=2&after_seq=%d", cursor))
		if p.Cursor <= cursor || p.Revision != 2 || len(p.Messages) > 17 || cursor == 0 && (p.Cursor != 1 || len(p.Messages) != 0 || !p.More) {
			t.Fatal("bad page boundary or hidden page")
		}
		for _, m := range p.Messages {
			if m.Seq != expected || m.Position != expected-imWindow+1 || m.Text != "  example\n" {
				t.Fatal("duplicate, skipped or altered message")
			}
			expected++
		}
		cursor = p.Cursor
		if !p.More {
			break
		}
	}
	if expected != head+1 || reads.Load() != 3 {
		t.Fatal("did not finish the conversation incrementally")
	}
}

func TestLumiIMCommitDuringEmptyRead(t *testing.T) {
	var checks, histories atomic.Int32
	v := api.SessionViewer{TenantID: "example", UserID: "owner"}
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == imUpstream {
			// The session acquires its first message between the initial
			// authorization and the final check of an empty cached page.
			if checks.Add(1) == 1 {
				imSession(w, v, 0, 0)
			} else {
				imSession(w, v, 1, 0)
			}
			return
		}
		histories.Add(1)
		w.Header().Set("X-Lineage-Revision", "0")
		io.WriteString(w, `[{"id":"first","session_id":"room","seq_no":1,"role":"assistant","modality":"TEXT","text":"just committed"}]`)
	}))
	defer gw.Close()
	bff := imServer(t, Config{GatewayURL: gw.URL, ViewDir: t.TempDir()})
	defer bff.Close()
	p := imRead(t, bff, "owner", "?after_seq=0")
	if p.Cursor != 1 || p.More || len(p.Messages) != 1 || p.Messages[0].Text != "just committed" {
		t.Fatal("reported an empty, current page while the final authorization saw a committed message")
	}
	replay := imRead(t, bff, "renewed", "?after_seq=0")
	if len(replay.Messages) != 1 || replay.Messages[0].MessageID != p.Messages[0].MessageID || histories.Load() != 1 {
		t.Fatal("a rotated bearer changed identity or re-fetched the materialized page")
	}
}

func TestLumiIMExpiryDuringTailRead(t *testing.T) {
	v := api.SessionViewer{TenantID: "example", UserID: "owner"}
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == imUpstream {
			if r.Header.Get("Authorization") == "Bearer expiring" {
				w.Header().Set(api.AuthorizationTTLHeader, "75")
				writeJSON(w, map[string]any{"id": "room", "agent_id": "lumi", "dot_id": "dot", "viewer": v, "active_head_seq_no": 1, "lineage_revision": 0})
				return
			}
			imSession(w, v, 1, 0)
			return
		}
		if r.Header.Get("Authorization") == "Bearer expiring" {
			select {
			case <-r.Context().Done():
			case <-time.After(time.Second):
				t.Error("the old authorization did not bound the source read")
			}
			return
		}
		w.Header().Set("X-Lineage-Revision", "0")
		io.WriteString(w, `[{"id":"first","session_id":"room","seq_no":1,"role":"assistant","modality":"TEXT","text":"authorized reply"}]`)
	}))
	defer gw.Close()
	bff := imServer(t, Config{GatewayURL: gw.URL, ViewDir: t.TempDir()})
	defer bff.Close()
	rec := imGet(bff, "expiring", "")
	if rec.Code != http.StatusUnauthorized || strings.Contains(rec.Body.String(), "authorized reply") {
		t.Fatalf("expected a renewable login failure, got %d", rec.Code)
	}
	refreshed := imRead(t, bff, "renewed", "")
	if refreshed.Cursor != 1 || len(refreshed.Messages) != 1 || refreshed.Messages[0].Text != "authorized reply" {
		t.Fatal("lost content after a fresh login")
	}
}

func TestLumiIMRecheckAfterCommit(t *testing.T) {
	var checks atomic.Int32
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == imUpstream {
			v := api.SessionViewer{TenantID: "example", UserID: "owner"}
			if checks.Add(1) == 3 {
				v.UserID = "reassigned"
			}
			imSession(w, v, 1, 0)
			return
		}
		w.Header().Set("X-Lineage-Revision", "0")
		io.WriteString(w, `[{"id":"first","session_id":"room","seq_no":1,"role":"user","modality":"TEXT","text":"private message"}]`)
	}))
	defer gw.Close()
	bff := imServer(t, Config{GatewayURL: gw.URL, ViewDir: t.TempDir()})
	defer bff.Close()
	rec := imGet(bff, "owner", "")
	if rec.Code != http.StatusForbidden || strings.Contains(rec.Body.String(), "private message") {
		t.Fatal("released an IM page under changed authority")
	}
}

func TestLumiIMStreamProjectsBeforeRead(t *testing.T) {
	v := api.SessionViewer{TenantID: "example", UserID: "owner"}
	var reads atomic.Int32
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case imUpstream:
			imSession(w, v, 2, 0)
		case imUpstream + "/events":
			reads.Add(1)
			w.Header().Set("X-Lineage-Revision", "0")
			if r.URL.Query().Get("after_seq") == "0" {
				io.WriteString(w, `[{"id":"question","session_id":"room","seq_no":1,"role":"user","modality":"TEXT","text":"save this"}]`)
			} else {
				io.WriteString(w, `[{"id":"first","session_id":"room","seq_no":2,"role":"assistant","modality":"TEXT","text":"saved before open"}]`)
			}
		case imUpstream + "/stream":
			w.Header().Set(api.AuthorizationTTLHeader, "unbounded")
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "id: 1\ndata: "+`{"seq_no":1,"type":"agent.run.completed","session_id":"room","run_id":"r","data":{"event_id":"first","text":"saved before open"}}`+"\n\n")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		default:
			http.NotFound(w, r)
		}
	}))
	defer gw.Close()
	bff := imServer(t, Config{GatewayURL: gw.URL, ViewDir: t.TempDir()})
	defer bff.Close()
	srv := httptest.NewServer(bff)
	defer srv.Close()
	req, err := http.NewRequestWithContext(t.Context(), "GET", srv.URL+"/bff/v1/sessions/room/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer owner")
	req.Header.Set("Accept", "text/event-stream")
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("open stream: %d", resp.StatusCode)
	}
	o := principal{viewer: v, session: "room", agent: "lumi", im: imTimeline{dot: "dot", head: 2}}
	for deadline := time.Now().Add(3 * time.Second); ; {
		_, cp, err := bff.store.read(t.Context(), o.imKey(), 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		if cp.Head == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("stream did not create an IM message")
		}
		time.Sleep(5 * time.Millisecond)
	}
	result := imRead(t, bff, "owner", "")
	if len(result.Messages) != 2 || reads.Load() != 2 || result.Messages[1].Text != "saved before open" {
		t.Fatal("failed to replay streamed message")
	}
}
