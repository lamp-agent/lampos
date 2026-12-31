package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/providers"
)

const repeatedPageReason = "repeated_artifact_page"
const pageReminder = "Three consecutive reads returned the same immutable artifact page. Continue with next_offset, change the search, or answer from available evidence. Another identical read needs the owner's approval."

type pageProgressKey struct{}
type pageProgress struct {
	request artifacts.ReadRequest
	remind  bool
}

// Only ordinary forward pagination of an immutable object qualifies. Polling,
// grep, head/tail inspection and reads of a complete object remain unrestricted.
func forwardPage(c providers.ToolCall) (artifacts.ReadRequest, bool) {
	var q artifacts.ReadRequest
	if c.Name != "read_artifact" || len(c.Arguments) > 1024 || json.Unmarshal([]byte(c.Arguments), &q) != nil ||
		q.GrepPattern != "" || q.Mode != "" && q.Mode != "page" || q.Offset < 0 {
		return q, false
	}
	if _, ok := api.ParseArtifactURI(q.URI); !ok {
		return q, false
	}
	q.Mode = "page"
	return q, true
}

func (s *runStep) readEvent(e harness.SessionEvent, role api.Role, batch string) (eventPayload, bool) {
	var v eventPayload
	if e.Seq <= s.c.OriginSeq || e.Modality != api.ToolUse || e.Role != role || e.Owner != s.run.Owner ||
		e.SessionID != s.run.SessionID || e.DotID != s.run.DotID || e.SourceSessionID != "" || len(e.Tool) > 32<<10 {
		return v, false
	}
	if err := json.Unmarshal(e.Tool, &v); err != nil || v.Version != 1 || v.BatchID != batch || v.Role != role {
		return v, false
	}
	return v, true
}

func (s *runStep) pageProposal(e harness.SessionEvent, batch string) (providers.ToolCall, bool) {
	v, ok := s.readEvent(e, api.Assistant, batch)
	if !ok || len(v.ToolCalls) != 1 || v.ToolCalls[0].ID == "" {
		return providers.ToolCall{}, false
	}
	for _, part := range v.Parts {
		if part.Text != "" || part.ImageURL != "" {
			return providers.ToolCall{}, false
		}
	}
	return v.ToolCalls[0], true
}

// Reconstruct the decision from the pinned canonical tail already in memory.
// At most four pairs plus the pending proposal are inspected. The extra pair
// suppresses a second reminder after an explicit approval. No page content is
// stored in a checkpoint, surfaced in a reminder, or copied across sessions.
func (s *runStep) repeatedPage(events []harness.SessionEvent, defs []providers.ToolDefinition) *pageProgress {
	if s.c.ModelStep < 4 || !s.h.interactive || !s.directPersonalRun() || !s.profile.grants("read_artifact") ||
		s.h.cfg.Artifacts == nil || s.h.approvalReason("read_artifact", api.ReadOnly) != "" {
		return nil
	}
	if len(s.c.Calls) > 0 {
		if len(s.c.Calls) != 1 || s.c.Calls[0].Name != "read_artifact" || len(events) < 7 {
			return nil
		}
		proposal, ok := s.pageProposal(events[len(events)-1], s.batchID())
		if !ok || proposal != s.c.Calls[0] {
			return nil
		}
		events = events[:len(events)-1]
	}
	var repeated pageProgress
	var pageText string
	count := 0
	for ; count < 4 && len(events) >= 2; count++ {
		pair := events[len(events)-2:]
		events = events[:len(events)-2]
		batch := dispatchID("tool-batch", s.run.ID, fmt.Sprint(s.c.ModelStep-1-count))
		call, ok := s.pageProposal(pair[0], batch)
		if !ok {
			break
		}
		q, ok := forwardPage(call)
		if !ok || count > 0 && q != repeated.request {
			break
		}
		result, ok := s.readEvent(pair[1], api.Tool, batch)
		if !ok || result.ToolCallID != call.ID || len(result.Parts) != 1 {
			break
		}
		text := result.Parts[0].Text
		if count == 0 {
			var page artifacts.Page
			if json.Unmarshal([]byte(text), &page) != nil || !page.More || page.Offset != q.Offset ||
				page.NextOffset <= page.Offset || page.NextOffset >= page.Size || page.URI != q.URI || artifacts.URI(page.ID) != q.URI {
				break
			}
			repeated.request, pageText = q, text
		} else if text != pageText {
			break
		}
	}
	if count < 3 || !slices.ContainsFunc(defs, func(d providers.ToolDefinition) bool {
		return d.Name == "read_artifact" && !d.RemoteHTTP
	}) {
		return nil
	}
	repeated.remind = count == 3
	return &repeated
}

func repeatsPage(ctx context.Context, c providers.ToolCall) bool {
	if c.Name != "read_artifact" {
		return false
	}
	p, _ := ctx.Value(pageProgressKey{}).(*pageProgress)
	if p == nil {
		return false
	}
	q, ok := forwardPage(c)
	return ok && q == p.request
}
