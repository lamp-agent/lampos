package providers

import (
	"encoding/json"
	"reflect"
	"regexp"
	"strings"

	"github.com/lamp-agent/lampos/api"
)

// launchDemo proposes four built-in calls. Each worker reconstructs the next
// proposal from committed messages for this turn. The harness authorizes,
// executes and journals every operation.
func launchDemo(req ChatRequest) (ChatDelta, bool) {
	msgs := req.Messages
	if len(msgs) == 0 {
		return ChatDelta{}, false
	}
	// An active plan is projected after history, under system provenance.
	// A user's pasted copy, steer or selection must never continue an old run.
	last := msgs[len(msgs)-1]
	if last.Role == api.User && last.TrustLevel == api.TrustedSystem && last.UntrustedSource == "" &&
		len(last.Parts) == 1 && strings.HasPrefix(last.Parts[0].Text, "<active_plan revision=") {
		if len(msgs) < 2 || msgs[len(msgs)-2].Role != api.Tool {
			return ChatDelta{}, false
		}
		msgs = msgs[:len(msgs)-1]
	}
	start := len(msgs) - 1
	for start >= 0 && msgs[start].Role != api.User {
		start--
	}
	if start < 0 {
		return ChatDelta{}, false
	}
	owner := msgs[start]
	if !owner.StartsUserTurn() || owner.TrustLevel != api.TrustedOwner || owner.UntrustedSource != "" ||
		len(owner.Parts) != 1 || owner.Parts[0] != (Part{Text: "/demo launch"}) {
		return ChatDelta{}, false
	}
	history := msgs[start+1:]
	if len(history) > 8 || len(history)%2 != 0 {
		return ChatDelta{}, false
	}
	// An unrelated answer or a previously completed run is ordinary chat.
	for i := 0; i < len(history); i += 2 {
		if history[i].Role != api.Assistant || len(history[i].ToolCalls) != 1 || history[i+1].Role != api.Tool {
			return ChatDelta{}, false
		}
	}
	if !launchToolsAvailable(req) {
		if len(history) == 0 {
			return ChatDelta{}, false
		}
		return ChatDelta{Text: "The demo stopped because a required tool is no longer available."}, true
	}

	var choice, tag string
	for step := 0; step < 4; step++ {
		call := launchProposal(step, choice)
		i := step * 2
		if i == len(history) {
			return ChatDelta{ToolCalls: []ToolCall{call}}, true
		}
		assistant, result := history[i], history[i+1]
		if !sameLaunchProposal(assistant.ToolCalls[0], call) || assistant.TrustLevel != api.TrustedSystem || assistant.UntrustedSource != "" || result.ToolCallID != call.ID ||
			result.TrustLevel != api.TrustedSystem || result.UntrustedSource != "" || len(result.Parts) != 1 || result.Parts[0].ImageURL != "" {
			return stoppedDemo()
		}
		raw := result.Parts[0].Text
		switch step {
		case 0, 3:
			var plan struct{ Revision int }
			if !launchReceipt(raw, &plan) || (step == 0 && plan.Revision != 1) || (step == 3 && plan.Revision != 2) {
				return stoppedDemo()
			}
		case 1:
			var answer struct {
				Status, Freeform string
				IDs              []string `json:"option_ids"`
			}
			if !launchReceipt(raw, &answer) || answer.Status != "ANSWERED" || answer.Freeform != "" || len(answer.IDs) != 1 ||
				(answer.IDs[0] != "community" && answer.IDs[0] != "team") {
				return stoppedDemo()
			}
			choice = answer.IDs[0]
		case 2:
			var doc struct {
				ID       string `json:"canvas_id"`
				Revision int    `json:"current_revision"`
				Tag      string `json:"markdown_tag"`
			}
			if !launchReceipt(raw, &doc) || doc.Revision != 1 || !launchCanvasID.MatchString(doc.ID) ||
				doc.Tag != `<lamp-canvas id="`+doc.ID+`" revision="1" />` {
				return stoppedDemo()
			}
			tag = doc.Tag
		}
	}
	return ChatDelta{Text: "Your draft is ready to edit. Nothing was sent or published.\n\n" + tag}, true
}

func launchReceipt(raw string, v any) bool {
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.DisallowUnknownFields()
	return json.Valid([]byte(raw)) && decoder.Decode(v) == nil
}

// The runtime normalizes JSON against the tool schema before it commits the
// proposal. Object key order changes, but names, IDs and values must agree.
func sameLaunchProposal(actual, expected ToolCall) bool {
	var a, b any
	return actual.ID == expected.ID && actual.Name == expected.Name &&
		json.Unmarshal([]byte(actual.Arguments), &a) == nil && json.Unmarshal([]byte(expected.Arguments), &b) == nil && reflect.DeepEqual(a, b)
}

var launchCanvasID = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func stoppedDemo() (ChatDelta, bool) {
	return ChatDelta{Text: "I couldn’t verify a tool result, so I stopped the demo. Check the run before trying again."}, true
}

func launchToolsAvailable(req ChatRequest) bool {
	if req.ToolChoice != nil && req.ToolChoice.Mode != "auto" {
		return false
	}
	// All four are built-ins. A deferred catalog summary or remote tool
	// with a matching name is insufficient.
	required := map[string]bool{"plan_write": false, "plan_update": false, "ask_user": false, "canvas_create": false}
	available := 0
	for _, d := range req.Tools {
		seen, needed := required[d.Name]
		if !needed {
			continue
		}
		if seen || d.RemoteHTTP || d.UntrustedOutput {
			return false
		}
		required[d.Name] = true
		available++
	}
	return available == len(required)
}

func launchProposal(step int, choice string) ToolCall {
	switch step {
	case 0:
		return ToolCall{ID: "launch-plan", Name: "plan_write", Arguments: `{"expected_revision":0,"goal":"Draft a launch note for Orbit","items":[{"item_id":"audience","title":"Choose who to invite","status":"in_progress"},{"item_id":"draft","title":"Create an editable launch note"}]}`}
	case 1:
		return ToolCall{ID: "launch-question", Name: "ask_user", Arguments: `{"question":"Who should get the first look at Orbit, our sample project?","options":[{"id":"community","label":"Community launch","description":"Invite early adopters to try the public preview."},{"id":"team","label":"Team pilot","description":"Ask teammates to test one workflow before launch."}],"allow_multiple":false,"allow_freeform":false}`}
	case 2:
		title, content := "Orbit · Community launch", communityNote
		if choice == "team" {
			title, content = "Orbit · Team pilot", teamNote
		}
		args, _ := json.Marshal(map[string]string{"title": title, "kind": "markdown", "content": content})
		return ToolCall{ID: "launch-draft", Name: "canvas_create", Arguments: string(args)}
	default:
		return ToolCall{ID: "launch-complete", Name: "plan_update", Arguments: `{"expected_revision":1,"changes":[{"item_id":"audience","status":"completed"},{"item_id":"draft","status":"completed"}]}`}
	}
}

const communityNote = `# Meet Orbit

**Public preview** · [Launch date]

When a great idea gets buried in a busy thread, Orbit turns the conversation into a short checklist. Try it with a project you’ve been meaning to start.

1. Open [preview link].
2. Paste a few notes from a project.
3. Pick one task to finish today.

What would make that first task easier? Send us one suggestion at [feedback address].`

const teamNote = `# Orbit team pilot

**Before [review date]** · 10 minutes per teammate

Let’s test whether Orbit can turn our planning notes into tasks someone can actually pick up.

- [ ] Open [pilot link] and try the sample meeting notes.
- [ ] Compare the first three tasks with what the team agreed.
- [ ] Flag a missing owner, ambiguous deadline or invented action.

Add one example to [feedback document]. We’ll use it to decide what needs fixing before the public preview.`
