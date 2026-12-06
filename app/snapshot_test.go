package app

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strconv"
	"testing"
	"time"
)

func TestLongSnapshotReloadWithConcurrentHydration(t *testing.T) {
	for _, driver := range []string{"embedded", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			cfg := Config{ViewDir: t.TempDir()}
			if driver == "postgres" {
				cfg.PostgresDSN = os.Getenv("LAMP_TEST_POSTGRES_DSN")
				if cfg.PostgresDSN == "" {
					t.Skip("set LAMP_TEST_POSTGRES_DSN")
				}
			}
			sid := fmt.Sprintf("long-%d", time.Now().UnixNano())
			key := scopeKey("t", "u", sid)
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/agent-api/sessions/" + sid:
					w.Header().Set("X-Lamp-Authorization-TTL-Ms", "unbounded")
					writeJSON(w, map[string]any{"id": sid, "viewer": map[string]string{"tenant_id": "t", "user_id": "u"}})
				default:
					http.NotFound(w, r)
				}
			}))
			defer origin.Close()
			cfg.GatewayURL = origin.URL
			a, err := Open(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			var source []UIEvent
			appendEvent := func(typ string, data any) {
				e := uiEvent(sid, "r", typ, data)
				e.Seq = uint64(len(source) + 1)
				source = append(source, e)
			}
			for i := range 10*snapshotWindow + 42 {
				step := 1
				if i > 812 {
					step = 2
				}
				if i == 190 {
					appendEvent("ui.slot.skeleton", map[string]any{"step": step, "slot_id": "s", "kind": "file"})
				} else {
					appendEvent("ui.text.delta", textSegment{Step: step, Text: strconv.Itoa(i) + " "})
				}
			}
			if _, err = a.store.update(ctx, key, func(_ *checkpoint) ([]UIEvent, bool, error) { return source, true, nil }); err != nil {
				t.Fatal(err)
			}
			if err = a.Close(); err != nil {
				t.Fatal(err)
			}
			a, err = Open(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer a.Close()
			if a.store.pg != nil {
				defer a.store.pg.ExecContext(context.Background(), "DELETE FROM lamp_app.views WHERE scope_key=$1", key)
			}
			read := func(after uint64, limit int) page {
				t.Helper()
				r := httptest.NewRequest("GET", fmt.Sprintf("/bff/v1/sessions/%s/snapshot?limit=%d&after_seq=%d", sid, limit, after), nil)
				r.Header.Set("Authorization", "Bearer owner")
				w := httptest.NewRecorder()
				a.ServeHTTP(w, r)
				var p struct {
					After uint64 `json:"after_seq"`
					page
				}
				if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &p) != nil || p.After != after {
					t.Fatal("snapshot request", w.Code, w.Body.String())
				}
				return p.page
			}
			first := read(0, 2)
			if len(first.Events) != 2 || !first.More || first.Cursor <= 128 {
				t.Fatal("long text was not materialized", first.Cursor, first.More)
			}
			committed := len(source)
			appendEvent("ui.slot.ready", map[string]any{"slot_id": "s", "component_type": "pdf"})
			appendEvent("ui.run.completed", map[string]any{"event_id": "finish", "step": 2})
			if _, err := a.store.update(ctx, key, func(_ *checkpoint) ([]UIEvent, bool, error) { return source[committed:], true, nil }); err != nil {
				t.Fatal(err)
			}
			all := append([]UIEvent{}, first.Events...)
			second := read(first.Cursor, 200)
			all = append(all, second.Events...)
			if second.More || second.Cursor != uint64(len(source)) || len(all) > 20 {
				t.Fatal("snapshot size or watermark", len(all), second.Cursor)
			}
			equal := func(events, want []UIEvent) {
				t.Helper()
				// JSONB normalizes key order; compare semantic payloads.
				normalize := func(rows []UIEvent) any {
					raw, _ := json.Marshal(compactEvents(rows))
					var value any
					_ = json.Unmarshal(raw, &value)
					return value
				}
				if !reflect.DeepEqual(normalize(events), normalize(want)) {
					t.Fatal("snapshot lost ordering or content")
				}
			}
			equal(all, source)
			const middle = 71
			equal(read(middle, 200).Events, source[middle:])
			p, _, err := a.store.read(ctx, key, first.Cursor, 10)
			if err != nil || p.Events[0].Seq != first.Cursor+1 {
				t.Fatal("unable to resume exact stream at compact cursor", err)
			}
		})
	}
}
