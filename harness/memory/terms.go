package memory

import (
	"strings"
	"unicode"
)

func cjk(r rune) bool {
	return unicode.In(r, unicode.Han, unicode.Hiragana, unicode.Katakana, unicode.Hangul)
}

// LexicalTerms supplies the searchable representation for every fact writer.
func LexicalTerms(text string) []string {
	return lexicalSpans(strings.ToLower(text), false)
}

// QueryTerms keeps literal spelling for case-sensitive stores. The Latin
// word budget is independent of all CJK spans, including mixed names.
func QueryTerms(text string) []string {
	return lexicalSpans(text, true)
}

func lexicalSpans(text string, query bool) []string {
	seen := make(map[string]bool)
	var terms []string
	latin := 0
	add := func(word string, entity bool) {
		if len(word) > 512 || query && !entity && latin >= 16 {
			return
		}
		key := strings.ToLower(word)
		if seen[key] {
			return
		}
		seen[key] = true
		terms = append(terms, word)
		if !entity {
			latin++
		}
	}
	for _, word := range strings.FieldsFunc(text, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) }) {
		if !strings.ContainsFunc(word, cjk) {
			if !query || len(word) > 1 {
				add(word, false)
			}
			continue
		}
		add(word, true)
		runes := []rune(word)
		for start := 0; start < len(runes); {
			isCJK := cjk(runes[start])
			end := start + 1
			for end < len(runes) && cjk(runes[end]) == isCJK {
				end++
			}
			add(string(runes[start:end]), isCJK)
			if isCJK {
				for i := start; i+1 < end; i++ {
					if i+3 <= end {
						add(string(runes[i:i+3]), true)
					}
					add(string(runes[i:i+2]), true)
				}
			} else if end < len(runes) {
				// Preserve mixed names such as PG分片 in an unspaced sentence.
				for j := end; j < min(len(runes), end+3) && cjk(runes[j]); j++ {
					add(string(runes[start:j+1]), true)
				}
			}
			start = end
		}
	}
	return terms
}

// Normalize question phrasing for precision after recall. The index still
// gets the literal CJK terms, including names that end in a particle.
func focusTerms(text string) []string {
	text = strings.TrimSpace(text)
	if strings.HasSuffix(text, "?") || strings.HasSuffix(text, "？") {
		// CJK n-grams would otherwise attach a question tail to a topic
		// (e.g. 仓库在哪里), denying a complete match even for the exact name.
		body := strings.TrimRight(text, "?？")
		for _, suffix := range []string{"在哪里", "在哪", "是什么", "是谁", "是哪个", "多少", "吗", "呢"} {
			if topic, found := strings.CutSuffix(body, suffix); found && strings.TrimSpace(topic) != "" {
				body = topic
				break
			}
		}
		fields := strings.Fields(body)
		for i, word := range fields {
			if i+1 < len(fields) && word != "的" {
				word = strings.TrimSuffix(word, "的")
			}
			if i > 0 && word != "的" {
				word = strings.TrimPrefix(word, "的")
			}
			fields[i] = word
		}
		text = strings.Join(fields, " ") + "?"
	}
	return boundedTerms(text)
}

func boundedTerms(text string) []string {
	text = strings.TrimSpace(text)
	question := strings.HasSuffix(text, "?") || strings.HasSuffix(text, "？")
	terms := LimitQueryTerms(QueryTerms(strings.ToLower(text)), 1024)
	// A question like "Where is the guide?" must not recall every fact
	// containing "is" or "the". Preserve literal phrase and name lookups.
	if question {
		var topic []string
		for _, word := range terms {
			switch word {
			case "what", "where", "who", "which", "when", "how", "did", "do", "does",
				"is", "was", "were", "are", "the", "an", "in", "at", "for", "of", "we", "our", "的":
				continue
			}
			topic = append(topic, word)
		}
		if len(topic) > 0 {
			return topic
		}
	}
	return terms
}

// LimitQueryTerms bounds the number of lookups for large pasted documents.
// Sample across the entire text, retaining Latin words independently.
func LimitQueryTerms(terms []string, maxTerms int) []string {
	if len(terms) <= maxTerms {
		return terms
	}
	var words, spans []string
	for _, term := range terms {
		if strings.ContainsFunc(term, cjk) {
			spans = append(spans, term)
		} else {
			words = append(words, term)
		}
	}
	n := maxTerms - len(words)
	if n <= 0 {
		return words[:max(0, maxTerms)]
	}
	if n == 1 {
		return append(words, spans[len(spans)/2])
	}
	for i := 0; i < n; i++ {
		words = append(words, spans[i*(len(spans)-1)/(n-1)])
	}
	return words
}
