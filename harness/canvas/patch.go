// Package canvas applies bounded, line-aware patches to an immutable document revision.
package canvas

import (
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/canvas"
)

func Content(s string) (string, error) {
	if len(s) > wire.MaxContent || !utf8.ValidString(s) || strings.ContainsRune(s, 0) {
		return "", api.ErrInvalid
	}
	s = strings.ReplaceAll(s, "\r\n", "\n")
	if strings.ContainsRune(s, '\r') || strings.Count(s, "\n") >= wire.MaxLines {
		return "", api.ErrInvalid
	}
	return s, nil
}

func excerpt(line string, limit int) string {
	if len(line) <= limit {
		return line
	}
	for !utf8.RuneStart(line[limit]) {
		limit--
	}
	return line[:limit] + "…"
}

func conflict(doc wire.Document, at int) error {
	lines := strings.Split(doc.Content, "\n")
	at = max(0, min(at, len(lines)-1))
	start, end := max(0, at-2), min(len(lines), at+4)
	around := make([]string, 0, end-start)
	for _, line := range lines[start:end] {
		around = append(around, excerpt(line, 512))
	}
	return &wire.Conflict{Code: "CONFLICT", CurrentRevision: doc.CurrentRevision, StartLine: start + 1, EndLine: end, Lines: around}
}

func Conflict(doc wire.Document) error { return conflict(doc, 0) }

// SavedHunks records the changed line range of a human full-text save. An
// insertion includes one unchanged neighboring line to give it an exact base
// range. Keeping an empty line is distinct from deleting a complete line.
func SavedHunks(before, after string) []wire.Operation {
	if before == after {
		return nil
	}
	a, b := strings.Split(before, "\n"), strings.Split(after, "\n")
	first, oldEnd, newEnd := 0, len(a), len(b)
	for first < oldEnd && first < newEnd && a[first] == b[first] {
		first++
	}
	for oldEnd > first && newEnd > first && a[oldEnd-1] == b[newEnd-1] {
		oldEnd--
		newEnd--
	}
	emptyLine := newEnd == first+1 && b[first] == ""
	if oldEnd == first || emptyLine {
		switch {
		case first > 0:
			first--
		case oldEnd < len(a) && newEnd < len(b):
			oldEnd++
			newEnd++
		}
	}
	replacement := strings.Join(b[first:newEnd], "\n")
	return []wire.Operation{{Type: "line_range", StartLine: first + 1, EndLine: oldEnd, Replacement: &replacement}}
}

// Only lines present at the same, unique location in every optimal alignment
// may be edited. Repeated equal lines around an insertion can otherwise cause
// a plausible-looking diff to modify an unrelated occurrence.
func lineMap(base, current []string) []int {
	m, n := len(base), len(current)
	mapping := make([]int, m)
	for i := range mapping {
		mapping[i] = -1
	}
	if slices.Equal(base, current) {
		for i := range mapping {
			mapping[i] = i
		}
		return mapping
	}
	stride := n + 1
	suffix := make([]uint16, (m+1)*stride)
	for i := m - 1; i >= 0; i-- {
		for j := n - 1; j >= 0; j-- {
			k := i*stride + j
			if base[i] == current[j] {
				suffix[k] = 1 + suffix[k+stride+1]
			} else {
				suffix[k] = max(suffix[k+1], suffix[k+stride])
			}
		}
	}
	total := suffix[0]
	prev, next := make([]uint16, stride), make([]uint16, stride)
	for i, a := range base {
		row := (i + 1) * stride
		candidate := -1
		ambiguous := false
		// prev[j] is the LCS of base[:i] and current[:j].
		for j := 0; j <= n; j++ {
			if prev[j]+suffix[row+j] == total {
				ambiguous = true
			}
			if j == n {
				break
			}
			if a == current[j] {
				if prev[j]+1+suffix[row+j+1] == total {
					if candidate >= 0 {
						ambiguous = true
					}
					candidate = j
				}
				next[j+1] = prev[j] + 1
			} else {
				next[j+1] = max(prev[j+1], next[j])
			}
		}
		if !ambiguous {
			mapping[i] = candidate
		}
		prev, next = next, prev
	}
	return mapping
}

type span struct {
	start, end, first, last int
	value                   string
}

func offsets(lines []string) []int {
	out := make([]int, len(lines))
	for i := 1; i < len(lines); i++ {
		out[i] = out[i-1] + len(lines[i-1]) + 1
	}
	return out
}

func resolve(op wire.Operation, base string, lines []string, starts []int) (span, error) {
	var s span
	switch {
	case op.OldStr != nil && op.NewStr != nil && op.Replacement == nil && op.StartLine == 0 && op.EndLine == 0 && (op.Type == "" || op.Type == "search_replace"):
		old, err := Content(*op.OldStr)
		if err != nil || old == "" {
			return s, api.ErrInvalid
		}
		s.value, err = Content(*op.NewStr)
		if err != nil {
			return s, err
		}
		p := strings.Index(base, old)
		if p < 0 || strings.Contains(base[p+1:], old) {
			return s, api.ErrConflict
		}
		s.start, s.end = p, p+len(old)
		s.first = strings.Count(base[:s.start], "\n")
		// A terminating LF belongs to the preceding line. An unrelated
		// edit to the next line can still be merged.
		s.last = strings.Count(base[:s.end-1], "\n")
	case op.Replacement != nil && op.OldStr == nil && op.NewStr == nil && op.StartLine >= 1 && op.EndLine >= op.StartLine && op.EndLine <= len(lines) && (op.Type == "" || op.Type == "line_range"):
		var err error
		s.value, err = Content(*op.Replacement)
		if err != nil {
			return s, err
		}
		s.first, s.last = op.StartLine-1, op.EndLine-1
		s.start, s.end = starts[s.first], starts[s.last]+len(lines[s.last])
	default:
		return s, api.ErrInvalid
	}
	return s, nil
}

// Patch interprets all hunk coordinates against the same base snapshot. It
// validates the whole batch before constructing the replacement revision.
func Patch(base, current wire.Document, ops []wire.Operation) (string, error) {
	if len(ops) == 0 || len(ops) > wire.MaxOperations {
		return "", api.ErrInvalid
	}
	var err error
	if base.Content, err = Content(base.Content); err != nil {
		return "", err
	}
	if current.Content, err = Content(current.Content); err != nil {
		return "", err
	}
	a, b := strings.Split(base.Content, "\n"), strings.Split(current.Content, "\n")
	from, to := offsets(a), offsets(b)
	mapping := lineMap(a, b)
	var out strings.Builder
	cursor, baseCursor := 0, 0
	for _, op := range ops {
		h, err := resolve(op, base.Content, a, from)
		if err == api.ErrConflict {
			return "", conflict(current, op.StartLine-1)
		}
		if err != nil {
			return "", err
		}
		if h.start < baseCursor {
			return "", fmt.Errorf("%w: overlapping or unordered operations", api.ErrInvalid)
		}
		baseCursor = h.end
		first := mapping[h.first]
		for i := h.first; i <= h.last; i++ {
			if first < 0 || mapping[i] != first+i-h.first {
				// Anchor the excerpt at the nearest preceding or following retained line.
				near := min(h.first, len(b)-1)
				for j := i - 1; j >= 0; j-- {
					if mapping[j] >= 0 {
						near = mapping[j] + 1
						break
					}
				}
				return "", conflict(current, near)
			}
		}
		begin, end := to[first]+h.start-from[h.first], to[mapping[h.last]]+h.end-from[h.last]
		if begin < 0 || end < begin || end > len(current.Content) || current.Content[begin:end] != base.Content[h.start:h.end] {
			return "", conflict(current, first)
		}
		if op.Replacement != nil && h.value == "" {
			// Replacing complete lines with zero lines removes one adjacent
			// delimiter. Preserve separators belonging to neighboring edits.
			if end < len(current.Content) {
				end++
			} else if begin > cursor && current.Content[begin-1] == '\n' {
				begin--
			}
		}
		if begin < cursor || end < begin {
			return "", api.ErrInvalid
		}
		out.WriteString(current.Content[cursor:begin])
		out.WriteString(h.value)
		cursor = end
		if out.Len() > wire.MaxContent {
			return "", api.ErrInvalid
		}
	}
	out.WriteString(current.Content[cursor:])
	return Content(out.String())
}

func SelectionContext(doc wire.Document, s wire.Selection) (string, error) {
	if s.CanvasID != doc.ID || s.BaseRevision != doc.CurrentRevision || s.StartLine < 1 || s.EndLine < s.StartLine || s.EndLine-s.StartLine >= 100 || len(s.SelectedText) > 8192 {
		return "", api.ErrInvalid
	}
	lines := strings.Split(doc.Content, "\n")
	if s.EndLine > len(lines) || strings.Join(lines[s.StartLine-1:s.EndLine], "\n") != s.SelectedText {
		return "", api.ErrInvalid
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Canvas %s revision %d (%s). Selected lines %d-%d. Document text follows.\n", doc.ID, doc.CurrentRevision, doc.Kind, s.StartLine, s.EndLine)
	for i := max(0, s.StartLine-3); i < min(len(lines), s.EndLine+2); i++ {
		text := lines[i]
		if i+1 < s.StartLine || i+1 > s.EndLine {
			text = excerpt(text, 512)
		}
		fmt.Fprintf(&b, "%d | %s\n", i+1, text)
	}
	return b.String(), nil
}
