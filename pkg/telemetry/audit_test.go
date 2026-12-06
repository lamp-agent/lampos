package telemetry

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func TestAuditSeparateAppendOnlyChainWithoutExporter(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "security")
	t.Setenv("LAMP_AUDIT_DIR", dir)
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "none")
	stop, err := StartService(t.Context(), "lamp-runtime", Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	var op bytes.Buffer
	previousLog := slog.Default()
	slog.SetDefault(slog.New(NewLogHandler(&op, nil)))
	defer slog.SetDefault(previousLog)
	ctx := WithCorrelation(t.Context(), Correlation{UserID: "sensitive-user"})
	RecordIFCBlock(ctx, api.IFCEgressReason)
	RecordIFCBlock(ctx, "sensitive-reason")
	AuditEdgeReceipt(ctx, "sensitive-digest")
	AuditKeyRotation("sensitive-old", "sensitive-new")
	AuditErasure(ctx, "sensitive-job")
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() { defer wg.Done(); AuditSSRFBlock(ctx, "sensitive-destination") }()
	}
	wg.Wait()
	stop()
	if op.Len() != 0 {
		t.Fatal("security event reached operational output")
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("segments = %d, %v", len(entries), err)
	}
	info, err := entries[0].Info()
	if err != nil || runtime.GOOS != "windows" && info.Mode().Perm() != 0400 {
		t.Fatalf("unprotected segment %v %v", info, err)
	}
	path := filepath.Join(dir, entries[0].Name())
	raw, err := os.ReadFile(path)
	if err != nil || bytes.Contains(raw, []byte("sensitive")) {
		t.Fatalf("unsafe segment %v", err)
	}
	rows := bytes.Split(bytes.TrimSpace(raw), []byte("\n"))
	if len(rows) != 21 {
		t.Fatalf("got %d records", len(rows))
	}
	prev := ""
	for i, b := range rows {
		var line auditLine
		if err := json.Unmarshal(b, &line); err != nil {
			t.Fatal(err)
		}
		want := "ssrf_block"
		if i < 5 {
			want = []string{"ifc_block", "ifc_block", "edge_hitl_receipt", "kid_rotation", "erasure_completed"}[i]
		}
		payload, _ := json.Marshal(line.auditEvent)
		if line.Event != want || line.Sequence != uint64(i+1) || line.Previous != prev || digest(payload) != line.Digest {
			t.Fatalf("invalid chain at %d", i)
		}
		if i == 0 && line.Reason != api.IFCEgressReason || i == 1 && line.Reason != "unknown" {
			t.Fatal("IFC reason allowlist bypassed")
		}
		prev = line.Digest
	}
	if err := VerifyAuditSegment(bytes.NewReader(raw), prev); err != nil {
		t.Fatal(err)
	}
	reordered := bytes.Clone(raw)
	first, second := rows[0], rows[1]
	offset := copy(reordered, second)
	reordered[offset] = '\n'
	copy(reordered[offset+1:], first)
	for name, corrupt := range map[string][]byte{
		"reordered":       reordered,
		"modified":        bytes.Replace(raw, []byte("ifc_block"), []byte("ssrf_block"), 1),
		"truncated":       raw[:len(raw)-len(rows[len(rows)-1])-1],
		"missing newline": raw[:len(raw)-1],
		"prepended":       append(append(bytes.Clone(rows[0]), '\n'), raw...),
		"duplicate field": bytes.Replace(raw, []byte("{"), []byte("{\"sequence\":1,"), 1),
	} {
		if VerifyAuditSegment(bytes.NewReader(corrupt), prev) == nil {
			t.Fatalf("accepted %s audit segment", name)
		}
	}
	closeNext, err := StartAudit("lamp-runtime")
	if err != nil {
		t.Fatal(err)
	}
	AuditSSRFBlock(ctx, "web_tool")
	closeNext()
	entries, err = os.ReadDir(dir)
	again, readErr := os.ReadFile(path)
	if err != nil || readErr != nil || len(entries) != 2 || !bytes.Equal(raw, again) {
		t.Fatal("restart modified a prior segment")
	}
}

func TestUnsafeAuditPathReleasesProvider(t *testing.T) {
	t.Setenv("LAMP_AUDIT_DIR", "../insecure")
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	if stop, err := StartService(t.Context(), "lamp-gateway", Config{}); err == nil {
		stop()
		t.Fatal("accepted relative audit path")
	}
	if Enabled() || currentAudit.Load() != nil {
		t.Fatal("failed startup leaked a provider")
	}
}

func TestAuditResumesWithNewSegmentAfterWriteFailure(t *testing.T) {
	s := &auditStream{service: "lamp-runtime", dir: filepath.Join(t.TempDir(), "private")}
	defer s.close()
	e := auditEvent{Event: "ifc_block", Reason: api.IFCEgressReason}
	if err := s.append(e); err != nil {
		t.Fatal(err)
	}
	path := s.file.Name()
	if err := s.file.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.append(e); err == nil {
		t.Fatal("closed sink reported success")
	}
	if err := s.append(e); err != nil {
		t.Fatal(err)
	}
	if s.file.Name() == path || s.seq != 1 {
		t.Fatal("continued a possibly damaged segment")
	}
}
