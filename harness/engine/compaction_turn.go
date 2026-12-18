package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/providers"
)

type turnArtifactOffloader func(ctx context.Context, raw string) (string, error)

func (h *DynamicHarness) turnOffloader(session harness.Session) turnArtifactOffloader {
	if h == nil || h.cfg.Artifacts == nil {
		return nil
	}
	return func(ctx context.Context, raw string) (string, error) {
		ref, err := h.cfg.Artifacts.Put(ctx, session.Owner, session.ID, "text/plain", []byte(raw))
		if err != nil {
			return "", err
		}
		return ref.URI, nil
	}
}

type turnUnit struct {
	isBatch       bool
	messages      []providers.Message
	untrustedSrcs []string
}

// compactActiveTurn folds older completed tool-call batches inside the active
// user turn into a bounded working-memory checkpoint while keeping the latest K
// tool batches, all user steer messages, and all IFC taint provenance intact.
func compactActiveTurn(ctx context.Context, turn []providers.Message, budget int, offload turnArtifactOffloader) ([]providers.Message, bool) {
	if len(turn) == 0 || budget <= 0 {
		return nil, false
	}
	head := turn[0]
	units := splitTurnUnits(turn[1:])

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

		candidate := buildCompactedTurn(ctx, head, units[:cutoffUnit], units[cutoffUnit:], budget, offload)
		if estimateMessages(candidate) <= budget {
			return candidate, true
		}
		if keepBatches == 1 {
			trimmed := trimLatestBatchOutputs(ctx, candidate, budget, offload)
			if estimateMessages(trimmed) <= budget {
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

func buildCompactedTurn(ctx context.Context, head providers.Message, older, recent []turnUnit, budget int, offload turnArtifactOffloader) []providers.Message {
	out := []providers.Message{head}
	var preservedSteers []providers.Message
	var lines []string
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
				text := joinMessageText(m)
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
			resultsByID[tm.ToolCallID] = joinMessageText(tm)
		}
		for _, call := range assistant.ToolCalls {
			rawResult := resultsByID[call.ID]
			status := "OK"
			if !isToolReceiptSuccess(rawResult) {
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
			lines = append(lines, fmt.Sprintf(
				"- step %d | %s (%s args#%s) | status=%s | %s%s",
				stepNum, call.Name, call.ID, argsDigest, status, compactExcerpt(rawResult, 140), uriNote,
			))
		}
	}

	if len(lines) > 0 {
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
		primaryTaint := ""
		trust := api.TrustedSystem
		if len(taintSources) > 0 {
			primaryTaint = strings.Join(taintSources, ",")
			trust = api.UntrustedExternal
			ledgerText = ifc.Wrap(ctx, primaryTaint, ledgerText)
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

func trimLatestBatchOutputs(ctx context.Context, msgs []providers.Message, budget int, offload turnArtifactOffloader) []providers.Message {
	excess := estimateMessages(msgs) - budget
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
		if estimateMessages(out) <= budget {
			return out
		}
	}
	return out
}

func joinMessageText(m providers.Message) string {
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

func isToolReceiptSuccess(raw string) bool {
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
