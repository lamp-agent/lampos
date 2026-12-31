package memory

import (
	"cmp"
	"context"
	"math"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/lamp-agent/lampos/harness"
)

// Reranker returns one relevance score in [0, 1] per document, in input order.
// Only the query and authorized fact text are sent to the model.
type Reranker interface {
	Rerank(ctx context.Context, query string, documents []string) ([]float64, error)
}

// Weight exact spans against the number of distinct query terms. CJK
// phrases have no word boundaries, while Latin words must match whole tokens.
func spanCoverage(terms []string, text string) float64 {
	if len(terms) == 0 {
		return 0
	}
	text = strings.ToLower(text)
	words := strings.FieldsFunc(text, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) })
	hits := 0
	for _, term := range terms {
		if strings.ContainsFunc(term, cjk) {
			if strings.Contains(text, term) {
				hits++
			}
		} else if slices.Contains(words, term) {
			hits++
		}
	}
	return float64(hits) / float64(len(terms))
}

// The SQL branches enforce the time axis before selecting candidates. Among
// overlapping versions, prefer those valid for more of the requested window.
func windowAlignment(m harness.Memory, window *harness.MemoryRange) float64 {
	if window == nil {
		return 0
	}
	switch window.Axis {
	case "recorded":
		if m.IngestedAt != nil && !m.IngestedAt.Before(window.From) && m.IngestedAt.Before(window.Until) {
			return 1
		}
	case "valid":
		from, until := window.From, window.Until
		if m.ValidFrom.After(from) {
			from = m.ValidFrom
		}
		for _, end := range []*time.Time{m.ValidTo, m.SupersededAt} {
			if end != nil && end.Before(until) {
				until = *end
			}
		}
		return max(0, float64(until.Sub(from))/float64(window.Until.Sub(window.From)))
	}
	// Evidence time belongs to the source events. The fact's timestamp
	// cannot refine the SQL evidence match.
	return 0
}

func rankOrder(a, b rankedMemory) int {
	return cmp.Or(cmp.Compare(b.score, a.score), b.ValidFrom.Compare(a.ValidFrom), strings.Compare(a.ID, b.ID))
}

// A project name is a useful expansion seed, but it is weak evidence for
// a particular attribute. Avoid spending both lexical and graph rank on
// unrelated matches when one assertion contains the whole multi-word topic.
// Keep graph-only paths, procedures and explicit version chains. Semantic
// and learned rerankers need to see their full candidate pool.
func focusMatches(facts []rankedMemory, q Query) []rankedMemory {
	if len(facts) < 2 || q.IncludeSupersededHistory && q.Range == nil || len(q.Embedding) > 0 || q.Reranker != nil || q.GraphText != "" {
		return facts
	}
	terms := focusTerms(q.Text)
	if len(terms) < 2 || len(terms) > 32 || strings.ContainsAny(q.Text, ",，、;/；") {
		return facts
	}
	// Overlapping CJK n-grams from a single name are one clue.
	words := strings.FieldsFunc(q.Text, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) })
	if len(words) < 2 {
		return facts
	}
	hits := make([]float64, len(facts))
	best := 0.0
	for i, f := range facts {
		text := f.Fact
		if f.aliases != "" {
			text += " " + f.aliases
		}
		hits[i] = spanCoverage(terms, text)
		best = max(best, hits[i])
	}
	if best == 0 {
		return facts
	}
	selected := facts[:0]
	for i, f := range facts {
		if hits[i] > 0 && hits[i] < best && f.Kind != harness.MemoryProcedural && f.Kind != harness.MemoryGraph && f.SupersededAt == nil {
			if best == 1 {
				continue
			}
			// With partial coverage, keep the evidence but avoid double
			// counting an entity match via graph fusion and PageRank.
			if f.ppr > 0 {
				f.rrf = min(f.rrf, reciprocalRank(1))
				f.ppr = 0
			}
		}
		selected = append(selected, f)
	}
	return selected
}

func rerank(ctx context.Context, facts []rankedMemory, q Query) {
	terms := boundedTerms(q.Text)
	for i := range facts {
		f := &facts[i]
		// Each first-place RRF branch contributes 0.15. Preserve the
		// salience boost, then refine with the underlying signal strengths.
		base := f.rrf / reciprocalRank(1) * (1 + 0.0125*f.salience)
		f.score = 0.15*base + 0.2*f.ppr + 0.1*windowAlignment(f.Memory, q.Range)
		// Keep the original fusion weights when cached IDs lack query spans.
		if q.Text != "" || q.LexicalIDs == nil {
			f.score += 0.3*f.vector + 0.3*spanCoverage(terms, f.Fact)
		}
	}
	slices.SortFunc(facts, rankOrder)
	if q.Reranker == nil || q.SkipAccessTracking || strings.TrimSpace(q.Text) == "" || len(facts) < 2 {
		return
	}
	// Bound the optional second pass, keeping the deterministic order if
	// the model is unavailable or returns an incomplete batch.
	top := facts[:min(32, len(facts))]
	docs := make([]string, len(top))
	for i := range top {
		docs[i] = top[i].Fact
	}
	scores, err := q.Reranker.Rerank(ctx, q.Text, docs)
	if err != nil || len(scores) != len(top) {
		return
	}
	for _, score := range scores {
		if math.IsNaN(score) || score < 0 || score > 1 {
			return
		}
	}
	for i, score := range scores {
		top[i].score += score
	}
	slices.SortFunc(top, rankOrder)
}
