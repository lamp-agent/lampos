package engine

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/providers"
)

type editingStream struct {
	*testStream
	edits   []providers.ToolOutputEdit
	editErr error
}

func (s *editingStream) ReplaceToolOutputs(_ context.Context, edits []providers.ToolOutputEdit) error {
	s.edits = append(s.edits, edits...)
	return s.editErr
}

func TestCallsMaskSeedAndLiveOutputs(t *testing.T) {
	for _, tc := range []struct {
		name string
		sync bool
		mode providers.CallMode
	}{
		{"seeded video", true, providers.Video},
		{"private voice", false, providers.Voice},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			reg, err := skills.NewMemory(map[string]map[string]string{"guide": {"SKILL.md": "---\nname: guide\ndescription: guide\n---\nOnly while this skill is active."}}, nil)
			if err != nil {
				t.Fatal(err)
			}
			up := &editingStream{testStream: &testStream{events: make(chan providers.RealtimeEvent, 5)}}
			rp := &realtimeFixture{stream: up}
			load := call("docs", "load_skills", `{"skills":[{"skill_name":"guide"}]}`)
			inspect := call("inspect-result", "inspect", "{}")
			model := scriptModel{next: func(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				if len(req.Messages) > 0 && req.Messages[len(req.Messages)-1].Role == api.User && req.Messages[len(req.Messages)-1].Parts[0].Text == "load" {
					return batch(emit, load)
				}
				return finish(emit)
			}}
			profile := DefaultPrimaryProfile()
			profile.MaxRecentTurns = 1
			profile.SkillNames = []string{"guide"}
			profile.ToolNames = []string{"load_skills", "unload_skills", "inspect"}
			h, s := setup(t, Config{Primary: profile, Skills: reg, Tools: &fixtures{}, KeepFullToolTurns: 1, LeaseTTLTurns: 3,
				Chat:     func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil },
				Realtime: func(context.Context, providers.Role) (providers.RealtimeProvider, error) { return rp, nil },
			})
			if tc.sync {
				// Trimming the first turn reintroduces the leased guidance with a
				// synthetic call ID. The live edit targets that seed item's index.
				for _, text := range []string{"load", "keep going"} {
					if err := h.RunTurn(ctx, s.Owner, s.ID, TurnInput{Text: text}, nil); err != nil {
						t.Fatal(err)
					}
				}
			} else {
				up.events <- providers.RealtimeEvent{Kind: providers.ToolCallReady, ToolCall: &load}
			}
			up.events <- providers.RealtimeEvent{Kind: providers.ToolCallReady, ToolCall: &inspect}
			transcript := providers.RealtimeEvent{Kind: providers.TranscriptFinal, Role: api.User, TurnID: "one", Text: "continue"}
			up.events <- transcript
			up.events <- transcript
			unload := call("unload", "unload_skills", `{"skills":["guide"]}`)
			up.events <- providers.RealtimeEvent{Kind: providers.ToolCallReady, ToolCall: &unload}
			close(up.events)
			req := CallRequest{Owner: s.Owner, SessionID: s.ID, CallID: uuid(), Mode: tc.mode, SyncCallContext: tc.sync}
			if err := (StreamDriver{h}).Run(ctx, req, &testStream{}); err != nil {
				t.Fatal(err)
			}
			if len(up.edits) != 2 {
				t.Fatalf("edits: %+v", up.edits)
			}
			observation, guidance := up.edits[0], up.edits[1]
			if observation.CallID != inspect.ID || observation.SeedIndex != 0 || !strings.Contains(observation.Text, "COMPACTED") || strings.Contains(observation.Text, `"ok"`) {
				t.Fatalf("observation: %+v", observation)
			}
			if guidance.Text != unloadMarker("guide") {
				t.Fatalf("guidance: %+v", guidance)
			}
			if tc.sync {
				if guidance.SeedIndex <= 0 || guidance.SeedIndex > len(rp.options.Context) {
					t.Fatal(guidance)
				}
				original := rp.options.Context[guidance.SeedIndex-1]
				if original.ToolCallID != guidance.CallID || !strings.HasPrefix(guidance.CallID, "lamp_lease_") || !strings.Contains(original.Parts[0].Text, "Only while this skill is active.") {
					t.Fatal(guidance, original)
				}
				canonical, err := h.cfg.Store.Recall(ctx, s.Owner, s.ID)
				raw, _ := json.Marshal(canonical)
				if err != nil || !strings.Contains(string(raw), "Only while this skill is active.") {
					t.Fatal("original receipt lost", err)
				}
			} else {
				if guidance.SeedIndex != 0 || guidance.CallID != load.ID || len(rp.options.Context) != 0 {
					t.Fatal(guidance, rp.options.Context)
				}
				canonical, err := h.cfg.Store.Recall(ctx, s.Owner, s.ID)
				if err != nil || len(canonical.Events) != 0 {
					t.Fatalf("private call wrote to primary: %v, %v", canonical, err)
				}
			}
		})
	}
}

func TestCallStopsOnExpiredGuidanceEditFailure(t *testing.T) {
	ctx := context.Background()
	unavailable := errors.New("history update failed")
	up := &editingStream{testStream: &testStream{events: make(chan providers.RealtimeEvent, 3)}, editErr: unavailable}
	p := DefaultPrimaryProfile()
	p.ToolNames = []string{"load_skills"}
	p.SkillNames = []string{"guide"}
	h, s := setup(t, Config{Primary: p, LeaseTTLTurns: 1, Skills: skillFixture{&fixtures{}},
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
			return providers.Loopback{}, nil
		},
		Realtime: func(context.Context, providers.Role) (providers.RealtimeProvider, error) {
			return &realtimeFixture{stream: up}, nil
		},
	})
	load := call("docs", "load_skills", `{"skills":[{"skill_name":"guide"}]}`)
	up.events <- providers.RealtimeEvent{Kind: providers.ToolCallReady, ToolCall: &load}
	up.events <- providers.RealtimeEvent{Kind: providers.TranscriptFinal, Role: api.User, TurnID: "next", Text: "next"}
	close(up.events)
	err := (StreamDriver{h}).Run(ctx, CallRequest{Owner: s.Owner, SessionID: s.ID, CallID: uuid(), Mode: providers.Voice}, &testStream{})
	if !errors.Is(err, unavailable) || len(up.edits) != 1 || up.edits[0].Text != unloadMarker("guide") {
		t.Fatal(err, up.edits)
	}
}
