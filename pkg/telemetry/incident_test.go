package telemetry

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestServiceMiddlewareLinksOpaqueFaultToStack(t *testing.T) {
	old := slog.Default()
	var logs bytes.Buffer
	slog.SetDefault(slog.New(NewLogHandler(&logs, nil)))
	defer slog.SetDefault(old)
	h := Middleware("guestd.rpc", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { panic("private request payload") }))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
	var e struct {
		TraceID string `json:"trace_id"`
	}
	var record struct {
		TraceID string                    `json:"trace_id"`
		Stack   map[string]map[string]any `json:"stack"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &e); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(logs.Bytes(), &record); err != nil {
		t.Fatal(err)
	}
	if w.Code != 500 || len(e.TraceID) != 32 || record.TraceID != e.TraceID || len(record.Stack) < 3 || strings.Contains(w.Body.String()+logs.String(), "private request payload") {
		t.Fatal("missing correlation, stack or privacy")
	}
}

func TestAccessAuditAcknowledgesPersistenceAndCountsUnavailableSink(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LAMP_AUDIT_DIR", dir)
	before := AuditStatus()
	closeAudit, err := StartAudit("lamp-gateway")
	if err != nil {
		t.Fatal(err)
	}
	defer closeAudit()
	h := Middleware("gateway.request", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(403) }))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/", nil))
	after := AuditStatus()
	files, err := os.ReadDir(dir)
	if err != nil || !after.Active || after.Persisted != before.Persisted+1 || after.Failed != before.Failed || len(files) != 1 {
		t.Fatal(before, after, err)
	}
	b, err := os.ReadFile(filepath.Join(dir, files[0].Name()))
	var record auditLine
	if err != nil || json.Unmarshal(b, &record) != nil || record.Event != "policy_violation" || VerifyAuditSegment(bytes.NewReader(b), record.Digest) != nil {
		t.Fatal("missing valid audit record")
	}
	closeAudit()
	AuditAccessDenied(context.Background(), "")
	if last := AuditStatus(); last.Active || last.Failed != after.Failed+1 || last.Persisted != after.Persisted {
		t.Fatal(last)
	}
}
