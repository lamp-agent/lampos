package compaction

import (
	"context"
	"encoding/json"
	"regexp"
	"strconv"
	"strings"
	"unicode"

	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/providers"
)

// A short list of numeric positions is scoped to its field. A quoted entity
// can match a complete string value under any field. Naked numbers, incidental
// words, field names and strings embedded in tool arguments are not evidence.
type receiptLocator struct {
	field, value string
}

var quotedEntity = regexp.MustCompile(`“([^”\r\n]{3,64})”|「([^」\r\n]{3,64})」|"([^"\r\n]{3,64})"`)
var listField = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_]{1,31}$`)

func requestedLocators(head providers.Message) map[receiptLocator]bool {
	targets := map[receiptLocator]bool{}
	phrases := func(text string) {
		for _, m := range quotedEntity.FindAllStringSubmatch(text, 9) {
			term := m[1] + m[2] + m[3]
			if strings.IndexFunc(term, unicode.IsLetter) >= 0 {
				targets[receiptLocator{value: term}] = true
			}
		}
	}
	left := 8192
	for _, p := range head.Parts {
		left -= len(p.Text)
		if left < 0 {
			return nil
		}
		text := strings.TrimSpace(p.Text)
		if !strings.HasPrefix(text, "{") && !strings.HasPrefix(text, "[") {
			phrases(text)
			continue
		}
		var object map[string]json.RawMessage
		if json.Unmarshal([]byte(text), &object) != nil {
			return nil
		}
		for k, v := range object {
			if v[0] == '"' {
				var instruction string
				if json.Unmarshal(v, &instruction) == nil {
					phrases(instruction)
				}
				continue
			}
			if v[0] != '[' || !listField.MatchString(k) {
				continue
			}
			var values []json.RawMessage
			if json.Unmarshal(v, &values) != nil || len(values) > 8 {
				continue
			}
			for _, n := range values {
				if _, err := strconv.ParseUint(string(n), 10, 32); err == nil {
					targets[receiptLocator{strings.TrimSuffix(k, "s"), string(n)}] = true
				}
			}
		}
	}
	if len(targets) > 8 {
		return nil
	}
	return targets
}

// The projected envelope is inspected only to find a match. Never return its
// contents in place of the original wrapped tool message.
func projectedReceipt(ctx context.Context, m providers.Message, raw string) string {
	if m.UntrustedSource == "" {
		return raw
	}
	_, rest, found := strings.Cut(raw, "\n")
	end := strings.LastIndexByte(rest, '\n')
	if !found || end < 0 || ifc.Wrap(ctx, m.UntrustedSource, rest[:end]) != raw {
		return ""
	}
	return rest[:end]
}

func matchReceipt(v any, field string, depth int, targets, hits map[receiptLocator]bool) {
	if depth > 4 {
		return
	}
	switch x := v.(type) {
	case map[string]any:
		for k, item := range x {
			matchReceipt(item, k, depth+1, targets, hits)
		}
	case []any:
		for _, item := range x {
			matchReceipt(item, "", depth+1, targets, hits)
		}
	case json.Number:
		k := receiptLocator{field, string(x)}
		if field != "" && targets[k] {
			hits[k] = true
		}
	case string:
		k := receiptLocator{value: x}
		if targets[k] {
			hits[k] = true
		}
	}
}

// Resolve before trying different tail lengths. A position or name appearing
// in two receipts (including the recent tail) is ambiguous. Decline selection
// if the search cannot inspect the whole projected turn within its work cap.
func requestedReceipts(ctx context.Context, head providers.Message, units []turnUnit) map[string]bool {
	targets := requestedLocators(head)
	if len(targets) == 0 {
		return nil
	}
	found := map[receiptLocator]string{}
	left, remaining := 256<<10, 512
	for _, u := range units {
		if !u.isBatch {
			continue
		}
		for _, m := range u.messages[1:] {
			raw := JoinMessageText(m)
			left -= len(raw)
			remaining--
			if left < 0 || remaining < 0 || len(raw) > 8192 {
				return nil
			}
			payload := projectedReceipt(ctx, m, raw)
			if !json.Valid([]byte(payload)) {
				continue
			}
			decoder := json.NewDecoder(strings.NewReader(payload))
			decoder.UseNumber()
			var v any
			if decoder.Decode(&v) != nil {
				continue
			}
			hits := map[receiptLocator]bool{}
			matchReceipt(v, "", 0, targets, hits)
			if len(hits) == 0 || !IsToolReceiptSuccess(payload) {
				continue
			}
			for k := range hits {
				if _, seen := found[k]; seen || len(raw) > 768 {
					found[k] = ""
				} else {
					found[k] = raw
				}
			}
		}
	}
	selected := map[string]bool{}
	for _, raw := range found {
		if raw != "" {
			selected[raw] = true
		}
	}
	return selected
}
