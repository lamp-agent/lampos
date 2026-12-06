package fault

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/faultwire"
)

func TestGuardContainsPanicAndKeepsOnlySymbolizedFrames(t *testing.T) {
	const id = "11111111111111111111111111111111"
	var captured bool
	var traceID string
	guard := Guard(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "https://private.invalid/token")
		panic("private payload and SQL")
	}), func(context.Context) string { return id }, func(_ context.Context, id string, frames []runtime.Frame) {
		traceID = id
		for _, frame := range frames {
			if strings.Contains(frame.Function, "TestGuardContainsPanic") {
				captured = true
			}
		}
	}, nil)
	w := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/", nil)
	req.Header.Set(faultwire.TraceHeader, "attacker supplied")
	guard.ServeHTTP(w, req)
	var env Envelope
	if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil {
		t.Fatal(err)
	}
	if w.Code != 500 || env.Category != InternalInvariant || env.TraceID != id || traceID != id || !captured || w.Header().Get("Location") != "" || strings.Contains(w.Body.String(), "private") {
		t.Fatal(w.Code, env, traceID, captured)
	}
}

func TestGuardAbortsCommittedStream(t *testing.T) {
	guard := Guard(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Fatal(err)
		}
		panic("private")
	}), nil, nil, nil)
	w := httptest.NewRecorder()
	defer func() {
		if recover() != http.ErrAbortHandler || w.Body.Len() != 0 || w.Code != 200 {
			t.Fatal("expected an interrupted stream without a second status or fault body")
		}
	}()
	guard.ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
}

func TestGuardAuditsPolicyDecisionOnce(t *testing.T) {
	calls := 0
	guard := Guard(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { WriteHTTP(w, Classify(api.ErrForbidden)) }), nil, nil, func(_ context.Context, id string) {
		if faultwire.CleanTraceID(id) == "" {
			t.Fatal("missing trace")
		}
		calls++
	})
	w := httptest.NewRecorder()
	guard.ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
	if w.Code != 403 || calls != 1 {
		t.Fatal(w.Code, calls)
	}
}

func TestFaultMetadataAndRecover(t *testing.T) {
	f := Limit(1200*time.Millisecond, api.ErrQuotaExceeded)
	w := httptest.NewRecorder()
	WriteHTTP(w, f)
	if !errors.Is(f, api.ErrQuotaExceeded) || f.Recovery() != StopCapacity || w.Header().Get("Retry-After") != "2" || !strings.Contains(w.Body.String(), `"retryable":false`) {
		t.Fatal(f, w.Body)
	}
	g := func() (err error) { defer Recover(t.Context(), "", nil, &err); panic("private") }
	if e := g(); Classify(e).Category() != InternalInvariant || strings.Contains(e.Error(), "private") {
		t.Fatal(e)
	}
	if f := New(Category("unknown"), errors.New("private")); f.Category() != InternalInvariant || f.HTTPStatus() != 500 {
		t.Fatal(f)
	}
}

func TestLinkedIncidentsDoNotMutateReusableErrors(t *testing.T) {
	base := New(InternalInvariant, errors.New("private"))
	var reported int
	report := func(context.Context, string, []runtime.Frame) { reported++ }
	for _, id := range []string{strings.Repeat("1", 32), strings.Repeat("2", 32)} {
		err := ReportInvariant(t.Context(), base, id, report)
		err = ReportInvariant(t.Context(), err, id, report)
		if err.Envelope("").TraceID != id || base.Envelope("").TraceID != "" {
			t.Fatal("incident correlation escaped its request")
		}
	}
	if reported != 2 {
		t.Fatal(reported)
	}
}
