package engine

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/providers"
)

const screenshotFixture = `{"mime_type":"image/png","data":"iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNwSOgHAAITATAtHdvvAAAAAElFTkSuQmCC","accessibility":{"window_title":"Fixture"}}`

func TestComputerScreenshotProjectionUsesOnlyRecentScopedArtifact(t *testing.T) {
	const tool = "computer_desktop_snapshot"
	p := DefaultPrimaryProfile()
	p.ComputerAccess, p.ToolNames, p.SandboxPolicy = true, []string{tool}, api.AgentSandboxPersonal
	repo := artifacts.NewMemory()
	h, session := setup(t, Config{Primary: p, Artifacts: repo, Chat: loopbackScreenshotChat})
	short, err := h.inline(t.Context(), session, tool, json.RawMessage(screenshotFixture))
	if err != nil {
		t.Fatal(err)
	}
	uri := screenshotReference(tool, string(short))
	if uri == "" || strings.Contains(string(short), "iVBOR") || !strings.Contains(string(short), "Fixture") {
		t.Fatal("missing bounded screenshot receipt")
	}
	if _, err := h.inline(t.Context(), session, tool, short); err == nil {
		t.Fatal("accepted an externally claimed screenshot artifact")
	}
	state := newView()
	state.nextTurn()
	history := []providers.Message{
		{Role: api.User, Parts: []providers.Part{{Text: "inspect the desktop"}}},
		{Role: api.Assistant, ToolCalls: []providers.ToolCall{call("screen", tool, "{}"), call("other", "inspect", "{}")}},
		{Role: api.Tool, ToolCallID: "screen", Parts: []providers.Part{{Text: string(short)}}},
		{Role: api.Tool, ToolCallID: "other", Parts: []providers.Part{{Text: "{}"}}},
	}
	ctx := projectionTracker(t)
	out, err := h.modelInput(ctx, session, history, state, p, nil)
	if err != nil {
		t.Fatal(err)
	}
	screen, other, image := out[len(out)-3], out[len(out)-2], out[len(out)-1]
	if screen.ToolCallID != "screen" || other.ToolCallID != "other" || len(image.Parts) != 2 || image.StartsUserTurn() ||
		image.TrustLevel != api.UntrustedExternal || image.UntrustedSource != tool || !strings.HasPrefix(image.Parts[1].ImageURL, screenshotDataPrefix) {
		t.Fatal("screenshot did not follow the complete tool batch as an untrusted image")
	}
	if !strings.Contains(unwrappedIFC(t, ctx, screen, tool), uri) {
		t.Fatal("tool receipt omitted its artifact URI")
	}
	for _, tc := range []string{"different_session", "revoked_tool", "previous_turn"} {
		t.Run(tc, func(t *testing.T) {
			profile, current, messages := p, session, history
			view := newView()
			view.nextTurn()
			switch tc {
			case "different_session":
				current.ID = "other"
			case "revoked_tool":
				profile.ComputerAccess = false
			case "previous_turn":
				view.nextTurn()
				messages = append(messages, providers.Message{Role: api.User, Parts: []providers.Part{{Text: "new task"}}})
			}
			out, err := h.modelInput(projectionTracker(t), current, messages, view, profile, nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, m := range out {
				for _, part := range m.Parts {
					if part.ImageURL != "" {
						t.Fatal("unexpected screenshot image outside its active scope")
					}
				}
			}
		})
	}
}

func loopbackScreenshotChat(context.Context, providers.Role) (providers.ChatProvider, error) {
	return providers.Loopback{}, nil
}
