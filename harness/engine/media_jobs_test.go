package engine

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/tools/media"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/mediagen"
)

type countingVideo struct {
	mediagen.Mock
	route              string
	keys               map[string]bool
	submissions, polls int
}

func (v *countingVideo) Resolve(mode string) (string, mediagen.MediaGenProvider, error) {
	if mode != "video" {
		return "", nil, api.ErrInvalid
	}
	return v.route, v, nil
}
func (v *countingVideo) Video(route string) (mediagen.MediaGenProvider, error) {
	if route != "original" {
		return nil, api.ErrForbidden
	}
	return v, nil
}
func (v *countingVideo) SubmitVideoJob(ctx context.Context, q mediagen.Request) (string, error) {
	v.submissions++
	v.keys[q.OperationID] = true
	return v.Mock.SubmitVideoJob(ctx, q)
}
func (v *countingVideo) GetVideoJobStatus(ctx context.Context, id string) (mediagen.VideoStatus, error) {
	v.polls++
	return v.Mock.GetVideoJobStatus(ctx, id)
}

type crashAfterVideoSubmit struct {
	*store.Memory
	lost bool
}

func (d *crashAfterVideoSubmit) CommitRunStep(ctx context.Context, r store.Run, s store.RunStep) (store.Run, error) {
	if s.PendingMediaJob != nil && !d.lost {
		d.lost = true
		return store.Run{}, errors.New("worker died after provider accepted job")
	}
	return d.Memory.CommitRunStep(ctx, r, s)
}
func TestVideoCrashResumesPinnedProviderAndCachedToolResult(t *testing.T) {
	ctx := t.Context()
	recorder := runtimeRecorder(t)
	v := &countingVideo{route: "original", keys: map[string]bool{}}
	p := DefaultPrimaryProfile()
	p.ToolNames = []string{"generate_media"}
	modelCalls := 0
	model := scriptModel{next: func(_ context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		modelCalls++
		last := r.Messages[len(r.Messages)-1]
		if last.Role == api.Tool {
			var result struct {
				ArtifactID string `json:"artifact_id"`
				Mime       string `json:"mime_type"`
			}
			if err := json.Unmarshal([]byte(last.Parts[0].Text), &result); err != nil || result.ArtifactID == "" || result.Mime != "video/mp4" {
				t.Fatalf("video tool result %s: %v", last.Parts[0].Text, err)
			}
			return finish(emit)
		}
		return batch(emit, call("vid", "generate_media", `{"modality":"video","prompt":"test clip","duration_sec":2}`))
	}}
	h, s := setup(t, Config{Primary: p, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }})
	d := &crashAfterVideoSubmit{Memory: h.cfg.Store.(*store.Memory)}
	h.cfg.Durable = d
	h.cfg.Media = &media.Service{Router: v, Store: artifacts.NewMemoryWithSessions(d)}
	admitted, root := telemetry.Start(ctx, "admit")
	created, err := d.CreateRun(admitted, store.Run{Owner: s.Owner, SessionID: s.ID, Input: json.RawMessage(`{"Text":"make video"}`)})
	root.End()
	if err != nil {
		t.Fatal(err)
	}
	claim := func() store.Run {
		r, e := d.ClaimRun(ctx, uuid(), time.Minute)
		if e != nil || r == nil || r.ID != created.ID {
			t.Fatalf("claim %+v %v", r, e)
		}
		return *r
	}
	r := claim()
	for !d.lost && r.Status == store.RunRunning {
		r, err = h.ExecuteRunStep(ctx, r)
	}
	if !d.lost || !errors.Is(err, errCheckpointIO) || modelCalls != 1 || v.submissions != 1 {
		t.Fatalf("did not hit post-submit crash: lost=%v %v models=%d posts=%d status=%s last=%s", d.lost, err, modelCalls, v.submissions, r.Status, r.LastError)
	}
	if err = d.ReleaseRunLease(ctx, r); err != nil {
		t.Fatal(err)
	}
	v.route = "replacement"
	r = claim()
	for r.Status == store.RunRunning {
		r, err = h.ExecuteRunStep(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
	}
	if r.Status != store.RunWaitingRemoteJob || r.LeaseOwner != "" || v.submissions != 2 || len(v.keys) != 1 || v.polls != 0 || modelCalls != 1 {
		t.Fatalf("did not park: %s submissions=%d keys=%d polls=%d models=%d last=%s", r.Status, v.submissions, len(v.keys), v.polls, modelCalls, r.LastError)
	}
	if p, err := d.ClaimRun(ctx, uuid(), time.Minute); p != nil || err != nil {
		t.Fatal("parked run held runtime work", p, err)
	}
	if ok, e := h.PollMedia(ctx); e != nil || !ok {
		t.Fatalf("scheduler did not poll %v %v", ok, e)
	}
	r = claim()
	for r.Status == store.RunRunning {
		r, err = h.ExecuteRunStep(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
	}
	if r.Status != store.RunCompleted || v.submissions != 2 || v.polls != 1 || modelCalls != 2 {
		t.Fatalf("status %s %s calls=%d posts=%d polls=%d", r.Status, r.LastError, modelCalls, v.submissions, v.polls)
	}
	polls := 0
	for _, span := range recorder.Ended() {
		if span.SpanContext().TraceID() != root.SpanContext().TraceID() {
			t.Fatalf("detached video job span %s", span.Name())
		}
		if span.Name() == "lamp.media.poll" {
			polls++
		}
	}
	if polls != v.polls {
		t.Fatalf("recorded %d poll spans for %d provider polls", polls, v.polls)
	}
}
