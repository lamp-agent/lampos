// Package compaction bounds active-turn working memory for model requests.
package compaction

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/providers"
)

// Offloader stores a full tool result and returns the URI for its excerpt.
type Offloader func(ctx context.Context, raw string) (string, error)

type turnUnit struct {
	isBatch       bool
	messages      []providers.Message
	untrustedSrcs []string
}

// CompactActiveTurn folds older completed tool-call batches inside the active
// user turn into a bounded working-memory checkpoint while keeping the latest K
// tool batches, all user steer messages, and all IFC taint provenance intact.
func CompactActiveTurn(ctx context.Context, turn []providers.Message, budget int, offload Offloader) ([]providers.Message, bool) {
	return CompactActiveTurnWithReferences(ctx, turn, budget, offload, nil)
}

// CompactActiveTurnWithReferences may retain a small set of receipts selected
// from the authorized projection. Without a grant check it uses recency alone.
func CompactActiveTurnWithReferences(ctx context.Context, turn []providers.Message, budget int, offload Offloader, granted func(string) bool) ([]providers.Message, bool) {
	if len(turn) == 0 || budget <= 0 {
		return nil, false
	}
	head := turn[0]
	units := splitTurnUnits(turn[1:])
	refs := ownerReferences(head, granted)
	if refs.granted != nil && len(refs.identifiers) == 0 {
		refs.selected = requestedReceipts(ctx, head, units)
	}

	var batchIndices []int
	for i, u := range units {
		if u.isBatch {
			batchIndices = append(batchIndices, i)
		}
	}
	if len(batchIndices) == 0 {
		return nil, false
	}

	// Step down the number of verbatim trailing tool batches until the active
	// turn fits inside remaining context budget.
	for _, keepBatches := range []int{3, 2, 1, 0} {
		cutoffUnit := len(units)
		if keepBatches > 0 && len(batchIndices) >= keepBatches {
			cutoffUnit = batchIndices[len(batchIndices)-keepBatches]
		} else if keepBatches >= len(batchIndices) {
			// Cannot drop fewer than all batches when keepBatches >= total; try smaller K.
			continue
		}

		candidate := buildCompactedTurn(ctx, head, units[:cutoffUnit], units[cutoffUnit:], budget, offload, refs)
		if EstimateMessages(candidate) <= budget {
			return candidate, true
		}
		if keepBatches == 1 {
			trimmed := trimLatestBatchOutputs(ctx, candidate, budget, offload)
			if EstimateMessages(trimmed) <= budget {
				return trimmed, true
			}
		}
	}
	return nil, false
}

func splitTurnUnits(rest []providers.Message) []turnUnit {
	var units []turnUnit
	for i := 0; i < len(rest); {
		m := rest[i]
		if m.Role == api.Assistant && len(m.ToolCalls) > 0 {
			end := i + 1
			for end < len(rest) && rest[end].Role == api.Tool {
				end++
			}
			group := rest[i:end]
			units = append(units, turnUnit{
				isBatch:       true,
				messages:      group,
				untrustedSrcs: collectUnitSources(group),
			})
			i = end
			continue
		}
		units = append(units, turnUnit{
			isBatch:       false,
			messages:      []providers.Message{m},
			untrustedSrcs: collectUnitSources([]providers.Message{m}),
		})
		i++
	}
	return units
}

func collectUnitSources(msgs []providers.Message) []string {
	var srcs []string
	seen := make(map[string]bool)
	for _, m := range msgs {
		src := m.UntrustedSource
		if src == "" && m.TrustLevel == api.UntrustedExternal {
			src = "external"
		}
		if src != "" && !seen[src] {
			seen[src] = true
			srcs = append(srcs, src)
		}
	}
	return srcs
}

func buildCompactedTurn(ctx context.Context, head providers.Message, older, recent []turnUnit, budget int, offload Offloader, refs ownerRefs) []providers.Message {
	out := []providers.Message{head}
	var preservedSteers []providers.Message
	var lines []string
	var retained receiptSet
	var taintSources []string
	taintSeen := make(map[string]bool)
	recordTaint := func(srcs []string) {
		for _, s := range srcs {
			if s != "" && !taintSeen[s] {
				taintSeen[s] = true
				taintSources = append(taintSources, s)
			}
		}
	}

	stepNum := 0
	for _, u := range older {
		if !u.isBatch {
			// Preserve user steer / HITL messages verbatim.
			if len(u.messages) > 0 && u.messages[0].Role == api.User {
				preservedSteers = append(preservedSteers, u.messages[0])
				continue
			}
			recordTaint(u.untrustedSrcs)
			for _, m := range u.messages {
				text := JoinMessageText(m)
				if text != "" {
					stepNum++
					lines = append(lines, fmt.Sprintf("- note %d (%s): %s", stepNum, m.Role, compactExcerpt(text, 120)))
				}
			}
			continue
		}
		recordTaint(u.untrustedSrcs)
		stepNum++
		assistant := u.messages[0]
		resultsByID := make(map[string]string, len(u.messages)-1)
		for _, tm := range u.messages[1:] {
			resultsByID[tm.ToolCallID] = JoinMessageText(tm)
		}
		for _, call := range assistant.ToolCalls {
			rawResult := resultsByID[call.ID]
			status := "OK"
			if !IsToolReceiptSuccess(rawResult) {
				status = "ERROR"
			}
			sum := sha256.Sum256([]byte(call.Arguments))
			argsDigest := hex.EncodeToString(sum[:4])
			uriNote := ""
			if offload != nil && len(rawResult) > 512 {
				if uri, err := offload(ctx, rawResult); err == nil && uri != "" {
					uriNote = " artifact=" + uri
				}
			}
			label := fmt.Sprintf("- step %d | %s (%s args#%s) | status=%s | ", stepNum, call.Name, call.ID, argsDigest, status)
			retained.record(refs, len(lines), call.Name, label, rawResult, uriNote, status == "OK")
			lines = append(lines, label+compactExcerpt(rawResult, 140)+uriNote)
		}
	}

	if len(lines) > 0 {
		allLines := lines
		maxLedgerChars := max(600, min(4800, budget))
		header := fmt.Sprintf("[Working-Memory Checkpoint — %d earlier tool steps compacted]", stepNum)
		if len(lines) > 20 {
			omitted := len(lines) - 20
			header = fmt.Sprintf("[Working-Memory Checkpoint — %d earlier steps compacted (%d earliest omitted, latest 20 shown)]", stepNum, omitted)
			lines = lines[omitted:]
		}
		ledgerText := header + "\n" + strings.Join(lines, "\n")
		if len(ledgerText) > maxLedgerChars {
			ledgerText = compactExcerpt(ledgerText, maxLedgerChars)
		}
		// Reallocate only the original checkpoint's space. This cannot
		// displace the latest batches, steers, tool schemas or IFC wrapper.
		original := ledgerText
		if len(retained) > 0 {
			ledgerText = retained.render(ledgerText, allLines, stepNum, recent)
		}
		primaryTaint := ""
		trust := api.TrustedSystem
		if len(taintSources) > 0 {
			primaryTaint = strings.Join(taintSources, ",")
			trust = api.UntrustedExternal
			// Nested IFC markers shrink when the outer boundary is applied.
			// Compare the two actual projections, including this replacement.
			if original != ledgerText {
				wrapped := ifc.Wrap(ctx, primaryTaint, original)
				ledgerText = ifc.Wrap(ctx, primaryTaint, ledgerText)
				if utf8.RuneCountInString(ledgerText) > utf8.RuneCountInString(wrapped) {
					ledgerText = wrapped
				}
			} else {
				ledgerText = ifc.Wrap(ctx, primaryTaint, ledgerText)
			}
		}
		out = append(out, providers.Message{
			Role:            api.User,
			ContinuesTurn:   true,
			TrustLevel:      trust,
			UntrustedSource: primaryTaint,
			Parts:           []providers.Part{{Text: ledgerText}},
		})
	}
	out = append(out, preservedSteers...)
	for _, u := range recent {
		out = append(out, u.messages...)
	}
	return out
}

func trimLatestBatchOutputs(ctx context.Context, msgs []providers.Message, budget int, offload Offloader) []providers.Message {
	excess := EstimateMessages(msgs) - budget
	if excess <= 0 {
		return msgs
	}
	out := append([]providers.Message(nil), msgs...)
	for i := range out {
		if out[i].Role != api.Tool || len(out[i].Parts) == 0 {
			continue
		}
		out[i].Parts = append([]providers.Part(nil), out[i].Parts...)
		for j := range out[i].Parts {
			txt := out[i].Parts[j].Text
			if len(txt) <= 512 {
				continue
			}
			uriNote := ""
			if offload != nil {
				if uri, err := offload(ctx, txt); err == nil && uri != "" {
					uriNote = " (full output offloaded to " + uri + ")"
				}
			}
			trimmed := compactExcerpt(txt, 384) + uriNote
			if out[i].UntrustedSource != "" {
				trimmed = ifc.Wrap(ctx, out[i].UntrustedSource, trimmed)
			}
			out[i].Parts[j].Text = trimmed
		}
		if EstimateMessages(out) <= budget {
			return out
		}
	}
	return out
}

// JoinMessageText joins the text parts used by checkpoints and plan receipts.
func JoinMessageText(m providers.Message) string {
	if len(m.Parts) == 0 {
		return ""
	}
	if len(m.Parts) == 1 {
		return m.Parts[0].Text
	}
	var b strings.Builder
	for i, p := range m.Parts {
		if p.Text == "" {
			continue
		}
		if i > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(p.Text)
	}
	return b.String()
}

func compactExcerpt(s string, maxRunes int) string {
	s = strings.Join(strings.Fields(s), " ")
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	runes := []rune(s)
	return string(runes[:maxRunes]) + "..."
}

// IsToolReceiptSuccess reports whether a result lacks a tool error envelope.
func IsToolReceiptSuccess(raw string) bool {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || !strings.HasPrefix(trimmed, "{") {
		return true
	}
	var env struct {
		Status string `json:"status"`
		Error  string `json:"error"`
	}
	if json.Unmarshal([]byte(trimmed), &env) == nil && env.Status == "ERROR" && env.Error != "" {
		return false
	}
	return true
}

// EstimateMessages charges image inputs by modality instead of counting
// the transport URL (possibly a large base64 data URI) as text tokens.
func EstimateMessages(messages []providers.Message) int {
	total := 0
	for _, m := range messages {
		total += 4
		for _, part := range m.Parts {
			total += providers.EstimateTextTokens(part.Text)
			if part.ImageURL != "" {
				total += 256
			}
		}
		for _, c := range m.ToolCalls {
			total += 4 + (len(c.Name)+len(c.Arguments)+2)/3
		}
	}
	return total
}
