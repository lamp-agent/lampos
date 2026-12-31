package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestArtifactProgressScope(t *testing.T) {
	const id = "01234567-89ab-8def-8123-0123456789ab"
	uri := artifacts.URI(id)
	owner := api.Scope{TenantID: "tenant", UserID: "reader"}
	defs := []providers.ToolDefinition{artifacts.Definition()}
	query := artifacts.ReadRequest{URI: uri, Limit: 4}
	page := artifacts.Page{Reference: artifacts.Reference{URI: uri, ID: id, Size: 8}, NextOffset: 4, More: true, Content: "same", Encoding: "utf-8"}
	args, _ := json.Marshal(query)
	output, _ := json.Marshal(page)
	mk := func(step int, scenario string) (*runStep, []harness.SessionEvent) {
		s := &runStep{
			h:       &DynamicHarness{cfg: Config{Artifacts: artifacts.NewMemory()}, interactive: true},
			profile: DefaultPrimaryProfile(),
			session: harness.Session{Owner: owner, ID: "s", DotID: "d", Kind: harness.Primary, AgentID: api.DefaultAgentID},
			run:     store.Run{ID: "run", Origin: store.OriginUserTurn, Owner: owner, SessionID: "s", DotID: "d"},
			c:       runCheckpoint{ModelStep: step, OriginSeq: 1},
		}
		var events []harness.SessionEvent
		for n := 1; n < step; n++ {
			batch := dispatchID("tool-batch", s.run.ID, fmt.Sprint(n))
			c := call(fmt.Sprintf("read%d", n), "read_artifact", string(args))
			result := string(output)
			var parts []providers.Part
			if n == 2 {
				switch scenario {
				case "changed args":
					c.Arguments = fmt.Sprintf(`{"uri":%q,"offset":2,"limit":4}`, uri)
				case "changed content":
					p := page
					p.Content = "diff"
					b, _ := json.Marshal(p)
					result = string(b)
				case "failure":
					result = `{"status":"ERROR","error":"failed"}`
				case "text":
					parts = []providers.Part{{Text: "progress"}}
				case "other tool":
					c.Name = "get_task_status"
				}
			}
			if scenario == "head" || scenario == "grep" || scenario == "tail" {
				c.Arguments = fmt.Sprintf(`{"uri":%q,"mode":%q,"limit":4}`, uri, scenario)
			}
			if scenario == "complete" {
				p := page
				p.More = false
				b, _ := json.Marshal(p)
				result = string(b)
			}
			calls := []providers.ToolCall{c}
			if scenario == "mixed" && n == 2 {
				calls = append(calls, call("other", "inspect", "{}"))
			}
			a, _ := runToolEvent(providers.Message{Role: api.Assistant, ToolCalls: calls, Parts: parts}, activity{}, batch)
			if scenario == "wrong batch" && n == 2 {
				batch = "previous"
			}
			if scenario == "wrong id" && n == 2 {
				c.ID = "another"
			}
			r, _ := runToolEvent(providers.Message{Role: api.Tool, ToolCallID: c.ID, Parts: []providers.Part{{Text: result}}}, activity{}, batch)
			events = append(events, a, r)
			if scenario == "steer" && n == 2 {
				events = append(events, harness.SessionEvent{Role: api.User, Modality: api.Text, Subtype: "STEER"})
			}
		}
		for i := range events {
			e := &events[i]
			e.Seq = uint64(i + 2)
			e.SessionID = "s"
			e.Owner = owner
			e.DotID = "d"
		}
		switch scenario {
		case "revoked":
			s.profile.ToolNames = nil
		case "ordinary approval":
			s.h.cfg.ApprovalTools = []string{"read_artifact"}
		case "background":
			s.run.Origin = store.OriginProactiveCron
		case "delegation":
			s.run.ParentRunID = "parent"
		case "cross session":
			events[2].SessionID = "another"
		case "ancestor":
			events[2].SourceSessionID = "ancestor"
		case "other owner":
			events[2].Owner.UserID = "other"
		case "unattended":
			s.h.interactive = false
		case "outside turn":
			s.c.OriginSeq = 4
		}
		return s, events
	}
	for _, name := range []string{
		"changed args", "changed content", "failure", "text", "other tool", "head", "tail", "grep", "complete",
		"mixed", "wrong batch", "wrong id", "steer", "revoked", "ordinary approval", "background", "delegation",
		"cross session", "ancestor", "other owner", "unattended", "outside turn",
	} {
		t.Run(name, func(t *testing.T) {
			s, events := mk(4, name)
			if got := s.repeatedPage(events, defs); got != nil {
				t.Fatal("intercepted unrelated work")
			}
		})
	}
	s, events := mk(3, "")
	if s.repeatedPage(events, defs) != nil {
		t.Fatal("two reads are not a loop")
	}
	s, events = mk(4, "")
	if s.repeatedPage(events, nil) != nil {
		t.Fatal("tool was not offered")
	}
	progress := s.repeatedPage(events, defs)
	if progress == nil || !progress.remind {
		t.Fatal("missing first reminder")
	}
	ctx := context.WithValue(t.Context(), pageProgressKey{}, progress)
	if !repeatsPage(ctx, call("same", "read_artifact", fmt.Sprintf(`{"limit":4,"offset":0,"mode":"page","uri":%q}`, uri))) ||
		repeatsPage(ctx, call("other", "read_artifact", fmt.Sprintf(`{"limit":4,"offset":4,"uri":%q}`, uri))) || repeatsPage(ctx, call("write", "file_write", string(args))) {
		t.Fatal("matched a different operation")
	}
	s, events = mk(5, "")
	if p := s.repeatedPage(events, defs); p == nil || p.remind {
		t.Fatal("already reminded")
	}
}
