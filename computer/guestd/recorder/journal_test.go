package recorder

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/lamp-agent/lampos/api"
	flow "github.com/lamp-agent/lampos/api/browserflow"
)

func TestJournalConcurrentAppendRestartAndScope(t *testing.T) {
	d := t.TempDir()
	j, err := Open(d, MaxRunBytes)
	if err != nil {
		t.Fatal(err)
	}
	s := Scope{SessionID: "task", AgentID: "personal", AgentVersion: 1, RunID: "run"}
	ctx := t.Context()
	trace := func(op string) *flow.BrowserActionTrace {
		return &flow.BrowserActionTrace{
			RunID: s.RunID, SessionID: s.SessionID, OperationID: op, TraceID: s.TraceID(op),
			TargetDomain: "portal.example", Action: "click", Selector: flow.SelectorBundle{ID: "submit"},
			PostCondition: flow.PostCondition{URLPattern: "https://portal.example/ok"}, Success: true,
		}
	}
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			row := trace(fmt.Sprintf("op-%d", i))
			if err := j.Append(ctx, s, row); err != nil {
				t.Error(err)
				return
			}
			if err := j.Append(ctx, s, row); err != nil {
				t.Error("retry", err)
			}
		}()
	}
	wg.Wait()
	j, err = Open(d, MaxRunBytes)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := j.Read(ctx, s)
	if err != nil || len(rows) != 12 {
		t.Fatalf("after restart got %d: %v", len(rows), err)
	}
	for i, r := range rows {
		if r.Step != i+1 {
			t.Fatal("lost order")
		}
	}
	altered := trace("op-4")
	altered.Selector.ID = "changed"
	if !errors.Is(j.Append(ctx, s, altered), api.ErrConflict) {
		t.Fatal("operation overwrite")
	}
	other := s
	other.AgentVersion++
	if _, err := j.Read(ctx, other); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("read under another agent revision", err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := j.Append(canceled, s, trace("late")); !errors.Is(err, context.Canceled) {
		t.Fatal("ignored cancellation")
	}
	if err = os.WriteFile(filepath.Join(d, "run.jsonl"), []byte("torn"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := j.Append(ctx, s, trace("next")); !errors.Is(err, api.ErrConflict) {
		t.Fatal("appended after corrupt record")
	}
}

func TestProjectionDropsSensitiveAndUnrelatedData(t *testing.T) {
	for _, raw := range []string{"https://user:pass@portal.example/x", "http://portal.example/x", "file:///tmp/local", "https://portal.example/a/../b", "https://portal.example/a//b"} {
		if _, s := URLTemplate(raw); s != "" {
			t.Errorf("unsafe template %q", s)
		}
	}
	if _, got := URLTemplate("https://portal.example/v2/report/abcdef-9021?private=x#y"); got != "https://portal.example/v2/report/:id" {
		t.Fatal(got)
	}
	b := Selector(flow.SelectorBundle{ID: "auth-token", Text: "private", Name: "hello Alice", FieldName: "password", CSS: "#raw"}, "extract", "Alice")
	if b != (flow.SelectorBundle{}) {
		t.Fatal(b)
	}
	w := Window{}
	w.Observe([]byte(`{"method":"Network.responseReceived","params":{"requestId":"prior","type":"Fetch","response":{"url":"https://portal.example/api","status":200}}}`))
	w.Observe([]byte(`{"method":"Network.requestWillBeSent","params":{"requestId":"a","type":"XHR","request":{"url":"https://other.example/api","method":"GET"}}}`))
	w.Observe([]byte(`{"method":"Network.responseReceived","params":{"requestId":"a","type":"XHR","response":{"url":"https://other.example/api","status":200,"mimeType":"text/secret123"}}}`))
	if len(w.Calls("portal.example")) != 0 {
		t.Fatal("recorded out-of-scope traffic")
	}
	if got := w.Calls("other.example"); len(got) != 1 || got[0].ContentType != "" {
		t.Fatal(got)
	}
}
