package a2a

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/interop"
)

type streamFrame struct {
	ID       string    `json:"id"`
	Status   status    `json:"status"`
	Artifact *artifact `json:"artifact"`
	Final    bool      `json:"final"`
	cursor   string
}

type deadlineRecorder struct {
	*httptest.ResponseRecorder
	deadlines []time.Time
}

func (r *deadlineRecorder) SetWriteDeadline(d time.Time) error {
	r.deadlines = append(r.deadlines, d)
	return nil
}

func TestA2ARestoresCredentialDeadlineBetweenWrites(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	expires, _ := ctx.Deadline()
	w := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
	r := httptest.NewRequestWithContext(ctx, "POST", "/a2a/v1/agents/agent", strings.NewReader(rpc("tasks/sendSubscribe", prompt)))
	r.Header.Set("Content-Type", "application/json")
	s := New(backendFunc(func(context.Context, interop.Caller, interop.Request) (interop.Reply, error) {
		return interop.Reply{Task: completedTask()}, nil
	}))
	s.Serve(w, r, testCaller())
	if len(w.deadlines) < 4 || len(w.deadlines)%2 != 0 {
		t.Fatal("missing per-frame write guard")
	}
	for i := 0; i < len(w.deadlines); i += 2 {
		if !w.deadlines[i].Before(expires) || !w.deadlines[i+1].Equal(expires) {
			t.Fatal("idle stream deadline differs from credential lifetime")
		}
	}
}

func parseStream(t *testing.T, w *httptest.ResponseRecorder) []streamFrame {
	t.Helper()
	if !w.Flushed || w.Code != 200 || w.Header().Get("Content-Type") != "text/event-stream" || w.Header().Get("X-Accel-Buffering") != "no" {
		t.Fatalf("not SSE %s", w.Body)
	}
	var frames []streamFrame
	for _, block := range strings.Split(w.Body.String(), "\n\n") {
		if block == "" || strings.HasPrefix(block, ":") {
			continue
		}
		var f streamFrame
		for _, line := range strings.Split(block, "\n") {
			if id, ok := strings.CutPrefix(line, "id: "); ok {
				f.cursor = id
				continue
			}
			var e envelope
			data, ok := strings.CutPrefix(line, "data: ")
			if !ok || json.Unmarshal([]byte(data), &e) != nil || e.JSONRPC != "2.0" || string(e.ID) != "9007199254740993" || e.Error != nil || json.Unmarshal(e.Result, &f) != nil || f.ID != "peer-task" {
				t.Fatalf("malformed event %s", line)
			}
		}
		frames = append(frames, f)
	}
	return frames
}
func TestA2AStreamQuestionAndResumeOnAnotherServer(t *testing.T) {
	active := sampleTask("WAITING_USER_INPUT")
	active.Interaction = json.RawMessage(question)
	active.AfterSeq = 17
	current := active
	calls := 0
	service := backendFunc(func(ctx context.Context, c interop.Caller, q interop.Request) (interop.Reply, error) {
		if c.Key() != testCaller().Key() {
			t.Fatal("scope lost")
		}
		switch q.Action {
		case interop.Check:
			return interop.Reply{}, nil
		case interop.Submit:
			return interop.Reply{Task: sampleTask("QUEUED")}, nil
		case interop.Get:
			return interop.Reply{Task: current}, nil
		case interop.Respond:
			if q.Decision.Freeform != "blue" || q.Decision.CallID != "call" || q.Decision.InteractionID != "challenge" {
				t.Fatal(q)
			}
			current = completedTask()
			current.AfterSeq = 50
			return interop.Reply{Task: current}, nil
		case interop.Events:
			calls++
			switch q.After {
			case 0:
				return interop.Reply{Task: active, More: true, Events: []interop.Event{{Seq: 2, Status: "QUEUED"}, {Seq: 8, Status: "RUNNING", Text: "Model step 1"}}}, nil
			case 8:
				return interop.Reply{Task: active, Events: []interop.Event{{Seq: 11, Type: "agent.plan.updated", Text: "Plan revision 1"}, {Seq: 17, Status: "WAITING_USER_INPUT"}}}, nil
			case 17:
				return interop.Reply{Task: current, Events: []interop.Event{{Seq: 17, Status: "WAITING_USER_INPUT"}, {Seq: 20, Status: "RUNNING"}, {Seq: 50, Status: "COMPLETED"}}}, nil
			default:
				t.Fatalf("wrong cursor %d", q.After)
			}
		}
		t.Fatalf("unexpected action %s", q.Action)
		return interop.Reply{}, nil
	})
	w := post(t.Context(), New(service), rpc("tasks/sendSubscribe", prompt), "")
	frames := parseStream(t, w)
	if len(frames) != 4 || frames[0].Status.State != "submitted" || frames[1].Status.State != "working" || frames[2].Status.Message.Parts[0].Text != "Plan revision 1" || frames[3].Status.State != "input-required" || !frames[3].Final || frames[3].cursor != "17" {
		t.Fatal(w.Body)
	}
	data := frames[3].Status.Message.Parts[0]
	if data.Type != "data" || !strings.Contains(string(data.Data), `"call_id":"call"`) || !strings.Contains(string(data.Data), `"options"`) || strings.Contains(w.Body.String(), "do-not-send") {
		t.Fatal("invalid challenge")
	}
	// Get returned seq 17. Respond finished the task before polling could
	// begin. Start at that saved boundary, never at the new terminal sequence.
	w = post(t.Context(), New(service), rpc("tasks/sendSubscribe", answer), "")
	verify := func(w *httptest.ResponseRecorder) {
		t.Helper()
		frames := parseStream(t, w)
		if len(frames) != 5 || frames[0].cursor != "20" || frames[0].Status.State != "working" || !frames[4].Final || frames[4].Status.State != "completed" || frames[4].cursor != "50" {
			t.Fatal(w.Body)
		}
		for i, f := range frames[1:4] {
			if f.cursor != "" || f.Artifact == nil || !f.Artifact.LastChunk || f.Artifact.Append || f.Artifact.Index != i {
				t.Fatal("unrecoverable artifact cut")
			}
		}
		if frames[1].Artifact.Parts[0].File.MIME != "text/markdown" || frames[2].Artifact.Parts[0].File.MIME != "application/pdf" || frames[3].Artifact.Parts[0].Text != "done" {
			t.Fatal("typed output missing")
		}
	}
	verify(w)
	verify(post(t.Context(), New(service), rpc("tasks/resubscribe", `{"id":"peer-task"}`), "17"))
	verify(post(t.Context(), New(service), rpc("tasks/resubscribe", `{"id":"peer-task","after_seq":17}`), ""))
	readResponse(t, post(t.Context(), New(service), rpc("tasks/resubscribe", `{"id":"peer-task"}`), "60"), -32009)
	if calls != 5 {
		t.Fatal("unexpected journal replay", calls)
	}
}

func TestA2AStreamCredentialExpiryAndRevocation(t *testing.T) {
	t.Run("revoked before artifact publication", func(t *testing.T) {
		s := New(backendFunc(func(ctx context.Context, c interop.Caller, q interop.Request) (interop.Reply, error) {
			if q.Action == interop.Check {
				return interop.Reply{}, api.ErrForbidden
			}
			return interop.Reply{Task: completedTask()}, nil
		}))
		w := post(t.Context(), s, rpc("tasks/sendSubscribe", prompt), "")
		if strings.Contains(w.Body.String(), "lamp://") || strings.Contains(w.Body.String(), "done") || !strings.Contains(w.Body.String(), `"code":-32008`) {
			t.Fatalf("bad revocation boundary %s", w.Body)
		}
	})
	t.Run("expiry during pending read", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 80*time.Millisecond)
		defer cancel()
		expires, _ := ctx.Deadline()
		var readErr error
		s := New(backendFunc(func(readCtx context.Context, c interop.Caller, q interop.Request) (interop.Reply, error) {
			if q.Action == interop.Events {
				deadline, ok := readCtx.Deadline()
				if !ok || !deadline.Equal(expires) {
					t.Fatal("event read did not receive the verified request deadline")
				}
				if readCtx.Err() != nil || !time.Now().Before(expires) {
					t.Fatal("event read did not start before expiry")
				}
				<-readCtx.Done()
				readErr = readCtx.Err()
			}
			return interop.Reply{Task: completedTask()}, nil
		}))
		w := post(ctx, s, rpc("tasks/sendSubscribe", prompt), "")
		// The stream and request share a deadline. Their timers can notify in
		// either order, so observe the context that actually blocked the read.
		if readErr != context.DeadlineExceeded {
			t.Fatalf("pending event read ended with %v", readErr)
		}
		if w.Body.Len() != 0 {
			t.Fatalf("stream wrote %d body bytes after expiry", w.Body.Len())
		}
	})
}
