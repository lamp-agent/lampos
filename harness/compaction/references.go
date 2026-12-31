package compaction

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

// References must be present in the authenticated opening instruction. Tool
// output, recalled memories, assistant proposals and group messages from other
// speakers cannot nominate new identifiers. Compare whole, case-sensitive JSON
// strings so similarly named records never match by prefix.
type ownerRefs struct {
	identifiers []string
	granted     func(string) bool
	selected    map[string]bool
}

var identifierWord = regexp.MustCompile(`[A-Za-z0-9_.-]+`)

func ownerReferences(head providers.Message, granted func(string) bool) ownerRefs {
	var refs ownerRefs
	if granted == nil || !head.StartsUserTurn() || head.TrustLevel != api.TrustedOwner || head.UntrustedSource != "" {
		return refs
	}
	refs.granted = granted
	for _, part := range head.Parts {
		for _, word := range identifierWord.FindAllString(part.Text, 256) {
			word = strings.Trim(word, ".")
			if len(word) < 3 || len(word) > 64 || !strings.ContainsAny(word, "0123456789") || !strings.ContainsAny(word, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ") {
				continue
			}
			key := `"` + word + `"`
			if !slices.Contains(refs.identifiers, key) {
				refs.identifiers = append(refs.identifiers, key)
			}
			if len(refs.identifiers) == 8 {
				return refs
			}
		}
	}
	return refs
}

type receiptExcerpt struct {
	line int
	text string
}
type receiptSet map[string]receiptExcerpt

// Require a quoted value, not a field name or an IFC wrapper attribute.
// Results can be surrounded by the host's external-content boundary.
func containsIdentifier(raw, quoted string) bool {
	for {
		before, after, found := strings.Cut(raw, quoted)
		if !found {
			return false
		}
		left := strings.TrimRight(before, " \t\n\r")
		right := strings.TrimLeft(after, " \t\n\r")
		if (left == "" || strings.IndexByte(":[,", left[len(left)-1]) >= 0) && (right == "" || strings.IndexByte("]},", right[0]) >= 0) {
			return true
		}
		raw = after
	}
}

// Never access history, offloaded bytes, private reasoning or raw arguments.
// Each input is already masked, and the combined ledger inherits every
// contributing source and goes through the usual IFC boundary below.
func (s *receiptSet) record(refs ownerRefs, line int, name, label, raw, uriNote string, ok bool) {
	if refs.selected[raw] && ok && refs.granted(name) {
		if *s == nil {
			*s = make(receiptSet)
		}
		(*s)[raw] = receiptExcerpt{line: line, text: label + raw}
	}
	for _, key := range refs.identifiers {
		if !containsIdentifier(raw, key) {
			continue
		}
		delete(*s, key)
		if !ok || !refs.granted(name) {
			continue
		}
		// Preserve short results exactly. For large outputs keep just a reference
		// supplied by the authorized offloader, never an in-band URI from the tool.
		body := raw
		if len(raw) > 768 {
			if uriNote == "" {
				continue
			}
			body = key + uriNote
		}
		if *s == nil {
			*s = make(receiptSet)
		}
		(*s)[key] = receiptExcerpt{line: line, text: label + body}
	}
}

func (s receiptSet) render(previous string, lines []string, steps int, recent []turnUnit) string {
	for _, u := range recent {
		if !u.isBatch {
			continue
		}
		for _, msg := range u.messages[1:] {
			raw := JoinMessageText(msg)
			for key := range s {
				if containsIdentifier(raw, key) {
					delete(s, key)
				}
			}
		}
	}
	// Prefer the latest occurrence per identifier, deduplicated by receipt,
	// then restore the newest ordinary lines that fit. Never split a receipt.
	byLine := make(map[int]string, len(s))
	for _, r := range s {
		if old, ok := byLine[r.line]; !ok || r.text < old {
			byLine[r.line] = r.text
		}
	}
	limit := utf8.RuneCountInString(previous)
	allowance := min(2048, limit*3/5)
	var selected []string
	used := make(map[int]bool)
	for i := len(lines) - 1; i >= 0 && len(selected) < 3; i-- {
		entry, ok := byLine[i]
		if !ok {
			continue
		}
		size := utf8.RuneCountInString(entry) + 1
		if size <= allowance {
			selected = append(selected, entry)
			used[i] = true
			allowance -= size
		}
	}
	if len(selected) == 0 {
		return previous
	}
	head := fmt.Sprintf("[Working-Memory Checkpoint — %d earlier steps compacted]\nReferenced receipts (newest first):\n%s", steps, strings.Join(selected, "\n"))
	if utf8.RuneCountInString(head) > limit {
		return previous
	}
	const marker = "\nRecent activity:"
	left := limit - utf8.RuneCountInString(head) - len(marker)
	var tail []string
	for i := len(lines) - 1; i >= 0 && len(tail) < 20; i-- {
		if used[i] {
			continue
		}
		size := utf8.RuneCountInString(lines[i]) + 1
		if size > left {
			break
		}
		left -= size
		tail = append(tail, lines[i])
	}
	if len(tail) == 0 {
		return head
	}
	slices.Reverse(tail)
	return head + marker + "\n" + strings.Join(tail, "\n")
}
