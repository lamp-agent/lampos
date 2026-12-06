package model

import (
	"strings"
	"time"
)

// SpokenSentence anchors a caption to its first generated PCM sample.
type SpokenSentence struct {
	Start time.Duration
	Text  string
}

// SentencePrefix keeps whole delivered sentences and estimates only the
// audible fraction of the sentence containing the playout cursor.
func SentencePrefix(sentences []SpokenSentence, generated, played time.Duration) string {
	played = min(played, generated)
	var b strings.Builder
	for i, s := range sentences {
		if played <= s.Start {
			break
		}
		end := generated
		if i+1 < len(sentences) {
			end = min(end, sentences[i+1].Start)
		}
		if end <= s.Start {
			continue
		}
		if played >= end {
			b.WriteString(s.Text)
			continue
		}
		runes := []rune(s.Text)
		n := int(float64(len(runes)) * float64(played-s.Start) / float64(end-s.Start))
		b.WriteString(string(runes[:min(n, len(runes))]))
		break
	}
	return b.String()
}
