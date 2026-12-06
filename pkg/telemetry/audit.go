package telemetry

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/trace"
)

// Each process owns a new JSONL segment. No code path reopens, truncates,
// replaces or removes a segment. A collector can seal the chain tip in WORM
// storage to detect deletion or rewriting by a privileged filesystem owner.
type auditStream struct {
	mu           sync.Mutex
	service, dir string
	file         *os.File
	seq          uint64
	previous     string
	closed       bool
}

var currentAudit atomic.Pointer[auditStream]
var startAuditMu sync.Mutex
var auditFailures atomic.Uint64
var auditRecords atomic.Uint64

type AuditHealth struct {
	Active    bool
	Persisted uint64
	Failed    uint64
}

// AuditStatus reports process-local persistence outcomes independently of trace sampling.
func AuditStatus() AuditHealth {
	return AuditHealth{Active: currentAudit.Load() != nil, Persisted: auditRecords.Load(), Failed: auditFailures.Load()}
}

// StartAudit is independent of span sampling and exporter configuration.
// An explicitly configured sink must be writable before accepting traffic.
func StartAudit(service string) (func(), error) {
	if !safeIdentifier(service) || strings.ContainsAny(service, "/:") {
		return nil, errors.New("invalid audit service")
	}
	startAuditMu.Lock()
	defer startAuditMu.Unlock()
	if currentAudit.Load() != nil {
		return nil, errors.New("security audit already initialized")
	}
	s := &auditStream{service: service, dir: os.Getenv("LAMP_AUDIT_DIR")}
	if s.dir != "" && !filepath.IsAbs(s.dir) {
		return nil, errors.New("absolute audit directory required")
	}
	if err := s.open(); err != nil {
		return nil, errors.New("security audit directory unavailable or unsafe")
	}
	currentAudit.Store(s)
	return sync.OnceFunc(func() { currentAudit.CompareAndSwap(s, nil); s.close() }), nil
}

func (s *auditStream) open() error {
	if s.dir == "" {
		base, err := os.UserConfigDir()
		if err != nil {
			return err
		}
		s.dir = filepath.Join(base, "lamp", "audit")
	}
	if err := os.MkdirAll(s.dir, 0700); err != nil {
		return err
	}
	info, err := os.Lstat(s.dir)
	if err != nil || !info.IsDir() || runtime.GOOS != "windows" && info.Mode().Perm()&0077 != 0 {
		return errors.New("private audit directory required")
	}
	p := filepath.Join(s.dir, s.service+"-"+rand.Text()+".jsonl")
	f, err := os.OpenFile(p, os.O_WRONLY|os.O_APPEND|os.O_CREATE|os.O_EXCL, 0400)
	if err != nil {
		return err
	}
	s.file, s.seq, s.previous = f, 0, ""
	return nil
}

func (s *auditStream) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	if s.file != nil && s.file.Close() != nil {
		slog.Error("security audit close failed")
	}
}

type auditEvent struct {
	Defcon    *auditDefconState `json:"defcon,omitempty"`
	Sequence  uint64            `json:"sequence"`
	Previous  string            `json:"previous_sha256"`
	Time      time.Time         `json:"time"`
	Service   string            `json:"service"`
	Event     string            `json:"event"`
	TraceID   string            `json:"trace_id,omitempty"`
	Reason    string            `json:"reason,omitempty"`
	Reference string            `json:"reference_sha256,omitempty"`
}

type auditLine struct {
	auditEvent
	Digest string `json:"sha256"`
}

func (s *auditStream) append(event auditEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return os.ErrClosed
	}
	if s.file == nil {
		if err := s.open(); err != nil {
			return err
		}
	}
	event.Time, event.Service, event.Sequence, event.Previous = time.Now().UTC(), s.service, s.seq+1, s.previous
	b, err := json.Marshal(event)
	if err != nil {
		return err
	}
	line := auditLine{event, digest(b)}
	data, err := json.Marshal(line)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	n, err := s.file.Write(data)
	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}
	if err == nil {
		err = s.file.Sync()
	}
	if err != nil {
		// Never append after a potentially partial record. The next event
		// starts a new segment once storage is available again.
		_ = s.file.Close()
		s.file = nil
		return err
	}
	s.seq, s.previous = event.Sequence, line.Digest
	return nil
}

func digest(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// VerifyAuditSegment validates a nonempty JSONL segment against the last
// record digest held by an independent collector. Requiring that external
// anchor also detects removal of a complete suffix or an entire rewrite.
func VerifyAuditSegment(r io.Reader, sealedTip string) error {
	invalid := errors.New("invalid or incomplete security audit segment")
	if len(sealedTip) != sha256.Size*2 {
		return invalid
	}
	reader := bufio.NewReaderSize(r, 4096)
	var previous string
	for seq := uint64(1); ; seq++ {
		line, err := reader.ReadSlice('\n')
		if err == io.EOF && len(line) == 0 && previous == sealedTip {
			return nil
		}
		if err != nil {
			return invalid
		}
		var event auditLine
		if json.Unmarshal(line, &event) != nil || event.Sequence != seq || event.Previous != previous {
			return invalid
		}
		// Match the entire encoded record, including key order and whitespace.
		// Duplicate keys or unknown fields cannot hide unverified information.
		canonical, err := json.Marshal(event)
		if err != nil || !bytes.Equal(line[:len(line)-1], canonical) {
			return invalid
		}
		payload, err := json.Marshal(event.auditEvent)
		if err != nil || event.Digest != digest(payload) {
			return invalid
		}
		previous = event.Digest
	}
}

// The public entry points deliberately accept no free-form log fields, raw
// URLs, prompts, key bytes, user identities or signed receipt payloads.
func audit(ctx context.Context, event auditEvent) {
	if private := privateDrillAudit(ctx); private != nil {
		// The local lab verifies its own segment. Its events and counters
		// must never be published to a deployment's audit sink.
		event.TraceID = ""
		if err := private.stream.append(event); err != nil {
			private.failed.Store(true)
		}
		return
	}
	if privateTelemetry(ctx) {
		return
	}
	s := currentAudit.Load()
	if s == nil {
		recordAuditFailure(ctx, "uninitialized")
		return
	}
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		event.TraceID = sc.TraceID().String()
	}
	if err := s.append(event); err != nil {
		recordAuditFailure(ctx, "write_failed")
		return
	}
	auditRecords.Add(1)
}

func recordAuditFailure(ctx context.Context, reason string) {
	n := auditFailures.Add(1)
	// Report the first incident and progressively less frequently during a
	// prolonged outage. The exact failed count remains available via AuditStatus.
	if n&(n-1) == 0 {
		slog.ErrorContext(ctx, "security audit unavailable", "reason", reason, "failed_records", n)
	}
}

func AuditSSRFBlock(ctx context.Context, surface string) {
	switch surface {
	case "web_tool", "push", "egress":
	default:
		surface = "unknown"
	}
	audit(ctx, auditEvent{Event: "ssrf_block", Reason: surface})
}

// AuditPolicyBlock records a host authorization decision on the sealed audit stream.
func AuditPolicyBlock(ctx context.Context) {
	audit(ctx, auditEvent{Event: "policy_violation", Reason: "tool_dispatch"})
}

func AuditEdgeReceipt(ctx context.Context, commandHash string) {
	audit(ctx, auditEvent{Event: "edge_hitl_receipt", Reference: digest([]byte(commandHash))})
}

func AuditKeyRotation(previous, next string) {
	audit(context.Background(), auditEvent{Event: "kid_rotation", Reference: digest([]byte(previous + "\x00" + next))})
}

func AuditErasure(ctx context.Context, jobID string) {
	// Keep the tombstone unlinkable to any user or conversation trace.
	audit(detachTrace(ctx), auditEvent{Event: "erasure_completed", Reference: digest([]byte(jobID))})
}

// AuditAccessDenied records a rejected HTTP admission without retaining the
// route, caller input, identity or credentials.
func AuditAccessDenied(ctx context.Context, id string) {
	tid, err := trace.TraceIDFromHex(id)
	if err != nil {
		id = ""
	} else {
		id = tid.String()
	}
	audit(ctx, auditEvent{Event: "policy_violation", Reason: "http_access", TraceID: id})
}
