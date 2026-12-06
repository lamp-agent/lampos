package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/app"
	"github.com/lamp-agent/lampos/providers"
)

func testAPI(t *testing.T, roles Roles) http.Handler {
	t.Helper()
	return testAPIWithChat(t, roles, providers.Endpoint{})
}

func testAPIWithChat(t *testing.T, roles Roles, chat providers.Endpoint) http.Handler {
	t.Helper()
	t.Setenv("LAMP_TEST_ALICE_TOKEN", "alice-secret")
	t.Setenv("LAMP_TEST_BOB_TOKEN", "bob-secret")
	t.Setenv("LAMP_CALL_SIGNING_KEY", strings.Repeat("s", 32))
	routes := map[providers.Role][]string{}
	for _, role := range []providers.Role{providers.DotChat, providers.Compactor, providers.Worker, providers.DotRealtime, providers.MemoryEmbedding, providers.Judge} {
		routes[role] = []string{"mock"}
	}
	cfg := Config{
		Storage: StorageConfig{Driver: "memory"}, MediaDir: t.TempDir(), CacheTTL: time.Hour,
		Principals: []Principal{{"tenant-a", "alice", "LAMP_TEST_ALICE_TOKEN"}, {"tenant-b", "alice", "LAMP_TEST_BOB_TOKEN"}},
		Providers:  providers.Config{Routes: routes, Endpoints: map[string]providers.Endpoint{"mock": {Protocol: "loopback", Model: "echo", Timeout: time.Second, MaxConcurrency: 4}}},
	}
	if chat.Protocol != "" {
		cfg.Providers.Endpoints["test-chat"] = chat
		cfg.Providers.Routes[providers.DotChat] = []string{"test-chat"}
	}
	s, err := newService(context.Background(), cfg, roles, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.close)
	return s.handler(func() bool {
		return true
	})
}

func requestAPI(t *testing.T, h http.Handler, method, path, token, input, accept string, want int) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(input))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if accept != "" {
		req.Header.Set("Accept", accept)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != want {
		t.Fatalf("%s %s: HTTP %d, expected %d. Body %s", method, path, rec.Code, want, rec.Body.String())
	}
	return rec
}

func TestPersonalAgentHTTP(t *testing.T) {
	h := testAPI(t, Roles{true, true, true})
	const alice = "alice-secret"
	requestAPI(t, h, "POST", "/v1/me/bootstrap", "", "", "", 401)
	var bootstrap struct {
		Primary sessionInfo `json:"primary_session"`
	}
	for i := 0; i < 2; i++ {
		got := requestAPI(t, h, "POST", "/v1/me/bootstrap", alice, "", "", 200)
		previous := bootstrap.Primary.ID
		if err := json.Unmarshal(got.Body.Bytes(), &bootstrap); err != nil || bootstrap.Primary.ID == "" || (i > 0 && previous != bootstrap.Primary.ID) {
			t.Fatalf("unstable bootstrap: %s", got.Body)
		}
	}
	id := bootstrap.Primary.ID
	requestAPI(t, h, "DELETE", "/v1/me/subsessions/"+id, alice, "", "", 403)
	sse := requestAPI(t, h, "POST", "/v1/me/dot/messages", alice, `{"text":"remember lavender"}`, "text/event-stream", 200)
	for _, want := range []string{"turn.started", "text.delta", "remember lavender", "turn.completed"} {
		if !strings.Contains(sse.Body.String(), want) {
			t.Fatalf("missing %s: %s", want, sse.Body)
		}
	}
	read := requestAPI(t, h, "GET", "/v1/sessions/"+id+"/history?after_seq=1&limit=1", alice, "", "", 200)
	var history []eventInfo
	if err := json.Unmarshal(read.Body.Bytes(), &history); err != nil || len(history) != 1 || history[0].Seq != 2 || history[0].Text != "remember lavender" {
		t.Fatalf("history: %s", read.Body)
	}
	requestAPI(t, h, "POST", "/v1/sessions/"+id+"/turns", "bob-secret", `{"text":"hello"}`, "text/event-stream", 404)
	requestAPI(t, h, "GET", "/v1/sessions/"+id+"/history", "bob-secret", "", "", 404)
	requestAPI(t, h, "POST", "/v1/me/dot/messages", alice, `{"text":"test","overrides":{"max_recent_turns":100}}`, "text/event-stream", 403)
	requestAPI(t, h, "POST", "/v1/me/dot/messages", alice, `{"text":"test","tenant_id":"spoof"}`, "", 400)
	task := requestAPI(t, h, "POST", "/v1/me/subsessions", alice, `{"title":"Budget"}`, "", 201)
	requestAPI(t, h, "POST", "/v1/me/subsessions", alice, `{"title":"bad\u0000title"}`, "", 400)
	var metadata sessionInfo
	if err := json.Unmarshal(task.Body.Bytes(), &metadata); err != nil || metadata.Title != "Budget" {
		t.Fatalf("create: %s", task.Body)
	}
	path := "/v1/me/subsessions/" + metadata.ID
	requestAPI(t, h, "PATCH", path, alice, `{"title":"Travel budget"}`, "", 200)
	list := requestAPI(t, h, "GET", "/v1/me/subsessions?limit=1", alice, "", "", 200)
	if !strings.Contains(list.Body.String(), "Travel budget") {
		t.Fatal(list.Body)
	}
	response := requestAPI(t, h, "POST", path+"/messages", alice, `{"text":"ten days"}`, "", 200)
	if !strings.Contains(response.Body.String(), "ten days") {
		t.Fatal(response.Body)
	}
	requestAPI(t, h, "DELETE", path, alice, "", "", 204)
	requestAPI(t, h, "GET", path, alice, "", "", 404)
}

const tinyUploadGIF = "GIF89a\x01\x00\x01\x00\x80\x00\x00\xff\xff\xff\x00\x00\x00,\x00\x00\x00\x00\x01\x00\x01\x00\x00\x02\x02D\x01\x00;"

func TestImageUploadUsesContentAndCapsPixels(t *testing.T) {
	gateway := httptest.NewServer(testAPI(t, Roles{Gateway: true, Harness: true}))
	t.Cleanup(gateway.Close)
	handler, err := app.Open(t.Context(), app.Config{GatewayURL: gateway.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer handler.Close()
	oversized := []byte(tinyUploadGIF)
	copy(oversized[6:10], []byte{0xff, 0xff, 0xff, 0xff})
	for _, tc := range []struct {
		name, body string
		status     int
	}{
		{"genuine GIF with another name", tinyUploadGIF, http.StatusCreated},
		{"incomplete header", tinyUploadGIF[:6], http.StatusBadRequest},
		{"pixel limit", string(oversized), http.StatusBadRequest},
		{"plain text", "an ordinary note", http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var body bytes.Buffer
			form := multipart.NewWriter(&body)
			part, err := form.CreateFormFile("file", "capture.png")
			if err != nil {
				t.Fatal(err)
			}
			if _, err = io.WriteString(part, tc.body); err != nil {
				t.Fatal(err)
			}
			if err = form.Close(); err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequest(http.MethodPost, "/bff/v1/media/upload", &body)
			r.Header.Set("Authorization", "Bearer alice-secret")
			r.Header.Set("Content-Type", form.FormDataContentType())
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			if w.Code != tc.status || w.Code == http.StatusCreated && !strings.Contains(w.Body.String(), "image/gif") {
				t.Fatal(w.Code, w.Body)
			}
		})
	}
}

func TestImagesAndRoleAdmission(t *testing.T) {
	h := testAPI(t, Roles{Gateway: true, Harness: true})
	var data bytes.Buffer
	form := multipart.NewWriter(&data)
	part, err := form.CreateFormFile("file", "tiny.gif")
	if err != nil {
		t.Fatal(err)
	}
	_, err = part.Write([]byte(tinyUploadGIF))
	if err != nil {
		t.Fatal(err)
	}
	if err = form.Close(); err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("POST", "/v1/me/dot/images", &data)
	r.Header.Set("Authorization", "Bearer alice-secret")
	r.Header.Set("Content-Type", form.FormDataContentType())
	out := httptest.NewRecorder()
	h.ServeHTTP(out, r)
	var upload struct {
		ID string `json:"attachment_id"`
	}
	if out.Code != 201 || json.Unmarshal(out.Body.Bytes(), &upload) != nil || len(upload.ID) != 64 {
		t.Fatal(out.Body)
	}
	body := `{"text":"describe","attachment_ids":["` + upload.ID + `"]}`
	requestAPI(t, h, "POST", "/v1/me/dot/messages", "alice-secret", body, "", 200)
	requestAPI(t, h, "POST", "/v1/me/dot/messages", "bob-secret", body, "", 404)
	requestAPI(t, h, "GET", "/v1/realtime/calls/missing", "", "", "", 404)
	media := testAPI(t, Roles{Realtime: true})
	requestAPI(t, media, "POST", "/v1/me/bootstrap", "alice-secret", "", "", 404)
	requestAPI(t, media, "GET", "/v1/realtime/calls/missing", "", "", "", 401)
}
