package app

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestPersonalCallHandoffProxy(t *testing.T) {
	const preview = "/call-handoffs/preview"
	const confirm = "/call-handoffs/confirm"
	const read = "/runs/12345678-1234-1234-1234-123456789abc/call-handoff"
	const draft = `{"source_event_id":"event","source_seq_no":5,"session_id":"target","text":"Prepare notes"}`
	const decision = `{"source_event_id":"event","source_seq_no":5,"session_id":"target","text":"Prepare notes","expected_action_hash":"checked"}`
	const review = `{"source_transcript":"My call","text":"Prepare notes","action_hash":"checked"}`
	const receipt = `{"source_transcript":"My call","run_id":"12345678-1234-1234-1234-123456789abc","status":"COMPLETED","result_seq_no":8}`
	var calls atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Cache-Control", "private, no-store")
		w.Header().Set("Content-Type", "application/json")
		status, request, response := http.StatusOK, "", receipt
		switch r.Method + " " + r.URL.RequestURI() {
		case "POST /v1/agent-api" + preview:
			request, response = draft, review
		case "POST /v1/agent-api" + confirm:
			request, status = decision, http.StatusAccepted
		case "GET /v1/agent-api" + read:
		default:
			t.Error("unexpected handoff route")
		}
		if b, err := io.ReadAll(r.Body); err != nil || string(b) != request {
			t.Error("changed handoff payload")
		}
		switch r.Header.Get("Authorization") {
		case "Bearer personal":
		case "Bearer revoked":
			status = http.StatusForbidden
		case "Bearer stale":
			status = http.StatusConflict
		default:
			t.Error("unexpected credential at gateway")
		}
		if status >= 400 {
			response = `{"code":"rejected","detail":"private detail"}`
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, response)
	}))
	defer up.Close()
	server, err := Open(t.Context(), Config{GatewayURL: up.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	for _, tc := range []struct {
		method, path, input, auth string
		status                    int
		body                      string
	}{
		{"POST", preview, draft, "personal", 200, review},
		{"POST", confirm, decision, "personal", 202, receipt},
		{"GET", read, "", "personal", 200, receipt},
		{"GET", read, "", "revoked", 403, ""},
		{"POST", confirm, decision, "stale", 409, ""},
		{"POST", confirm, decision, "", 401, ""},
		{"GET", preview, "", "personal", 405, ""},
		{"POST", read, "", "personal", 405, ""},
		{"POST", preview, `{"text":"` + strings.Repeat("a", 32<<10) + `"}`, "personal", 413, ""},
	} {
		req := httptest.NewRequest(tc.method, "/bff/v1"+tc.path, strings.NewReader(tc.input))
		if tc.auth != "" {
			req.Header.Set("Authorization", "Bearer "+tc.auth)
		}
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		server.ServeHTTP(rec, req)
		if rec.Code != tc.status || strings.Contains(rec.Body.String(), "private detail") {
			t.Fatalf("%s %s: expected %d with sanitized errors, got %d", tc.method, tc.path, tc.status, rec.Code)
		}
		if tc.body != "" && (rec.Body.String() != tc.body || !strings.Contains(rec.Header().Get("Cache-Control"), "no-store")) {
			t.Fatalf("%s: changed receipt or cache policy", tc.path)
		}
	}
	for _, header := range appCredentialHeaders {
		for _, auth := range []string{"", "Bearer personal"} {
			req := httptest.NewRequest("GET", "/bff/v1"+read, nil)
			req.Header.Set(header, "app")
			if auth != "" {
				req.Header.Set("Authorization", auth)
			}
			rec := httptest.NewRecorder()
			server.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("accepted %s with status %d", header, rec.Code)
			}
		}
	}
	if calls.Load() != 5 {
		t.Fatalf("unexpected gateway calls %d", calls.Load())
	}
}
