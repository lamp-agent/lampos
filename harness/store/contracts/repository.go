// Package contracts defines the shared session and run model and repository invariants.
package contracts

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
)

var ErrNotFound = errors.New("session not found")

const MaxPageSize = 200

// SessionChecks binds optional authorization checks to the underlying store.
// The facade accepts only callbacks supplied by a repository implementation.
type SessionChecks struct {
	Participant func(context.Context, harness.Session, api.Participant) (bool, error)
	CanvasHead  func(context.Context, harness.Session) (harness.Session, error)
}

type Repository interface {
	SystemDelegationSourceVisible(context.Context, api.Scope, string, string) (bool, error)
	MutationStore
	MemoryGenerationReader
	// CheckComputerControl checks pending timeline fences before opening the shared personal computer.
	CheckComputerControl(context.Context, api.Scope, string) error
	// GetArchivedTask reads an owner's archived task for history and explicit workspace cleanup.
	GetArchivedTask(context.Context, api.Scope, string) (harness.Session, error)
	OpenAgentSession(context.Context, api.Scope, string, string, ...string) (harness.Session, error)
	harness.SessionStore
	harness.AgentMemoryStore
	AppendEvent(context.Context, harness.SessionEvent, uint64) (harness.SessionEvent, error)
	// History returns events in ascending sequence, strictly after the cursor, including summaries.
	History(context.Context, api.Scope, string, uint64, int) ([]harness.SessionEvent, error)
	ListTasks(context.Context, api.Scope, string, int) ([]harness.Session, error)
	RenameTask(context.Context, api.Scope, string, string) error
}

func RequestedSessionID(ids []string) (string, error) {
	if len(ids) == 0 {
		return "", nil
	}
	if len(ids) != 1 || !ValidID(ids[0]) {
		return "", api.ErrInvalid
	}
	return ids[0], nil
}

func ValidateTitle(title string, allowEmpty bool) error {
	if (!allowEmpty || title != "") && strings.TrimSpace(title) == "" {
		return fmt.Errorf("%w: task title cannot be blank", api.ErrInvalid)
	}
	if !utf8.ValidString(title) || utf8.RuneCountInString(title) > 255 || strings.ContainsRune(title, 0) {
		return fmt.Errorf("%w: task title must be UTF-8, at most 255 characters and free of NUL", api.ErrInvalid)
	}
	return nil
}

func NewID() string {
	b := newIDBytes()
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}

func newIDBytes() []byte {
	var b [16]byte
	_, _ = rand.Read(b[:]) // Go 1.24 guarantees Read fills the buffer or terminates.
	b[6] = b[6]&15 | 64
	b[8] = b[8]&63 | 128
	return b[:]
}

func ValidPage(limit int) error {
	if limit < 1 || limit > MaxPageSize {
		return fmt.Errorf("%w: page size must be 1..%d", api.ErrInvalid, MaxPageSize)
	}
	return nil
}

func CloneEvent(e harness.SessionEvent) harness.SessionEvent {
	if e.Participant != nil {
		p := *e.Participant
		e.Participant = &p
	}
	e.Media = append([]api.Attachment(nil), e.Media...)
	e.Tool = bytes.Clone(e.Tool)
	e.Call = e.Call.Clone()
	return e
}

func CanonicalJSON(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return nil
	}
	var v any
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if err := d.Decode(&v); err != nil {
		return raw
	}
	if d.Decode(new(json.RawMessage)) != io.EOF {
		return raw
	}
	out, _ := json.Marshal(v)
	return out
}

// Retries use a stable event ID. A changed payload is a conflict even after the head advances.
func SamePayload(a, b harness.SessionEvent) bool {
	a.ExpectedLineageRevision, b.ExpectedLineageRevision = nil, nil
	a.Seq, b.Seq = 0, 0
	a.Tool, b.Tool = CanonicalJSON(a.Tool), CanonicalJSON(b.Tool)
	if len(a.Media) == 0 {
		a.Media = nil
	}
	if len(b.Media) == 0 {
		b.Media = nil
	}
	return reflect.DeepEqual(a, b)
}

func PrepareEvent(s harness.Session, e harness.SessionEvent, expected, previousCoverage uint64) (harness.SessionEvent, error) {
	if e.SourceSessionID != "" {
		return e, api.ErrInvalid
	}
	if e.ExpectedLineageRevision != nil && *e.ExpectedLineageRevision != s.LineageRevision {
		return e, api.ErrConflict
	}
	e.ExpectedLineageRevision = nil
	if s.LastSeq != expected {
		return e, fmt.Errorf("%w: expected %d, current %d", api.ErrConflict, expected, s.LastSeq)
	}
	e.Seq = s.LastSeq + 1
	if err := e.ValidateNext(s); err != nil {
		return e, err
	}
	if e.Modality == api.Summary {
		if e.CoveredThrough <= previousCoverage || e.CoveredThrough > s.ActiveHead() {
			return e, fmt.Errorf("%w: invalid compaction coverage", api.ErrInvalid)
		}
	} else if e.CoveredThrough != 0 {
		return e, fmt.Errorf("%w: coverage belongs to summary events", api.ErrInvalid)
	}
	return e, nil
}

func ValidID(s string) bool {
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return false
	}
	raw := strings.ReplaceAll(s, "-", "")
	_, err := hex.DecodeString(raw)
	return len(raw) == 32 && err == nil && strings.ToLower(s) == s
}

func ValidateTaskPage(owner api.Scope, afterID string, limit int) error {
	if err := owner.Validate(); err != nil {
		return err
	}
	if afterID != "" && !ValidID(afterID) {
		return fmt.Errorf("%w: malformed session cursor", api.ErrInvalid)
	}
	return ValidPage(limit)
}

func TenantDigest(external string) []byte {
	digest := sha256.Sum256([]byte(external))
	return digest[:]
}
