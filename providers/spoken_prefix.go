package providers

import (
	"time"

	"github.com/lamp-agent/lampos/providers/internal/model"
)

type SpokenSentence = model.SpokenSentence

func SentencePrefix(sentences []SpokenSentence, generated, played time.Duration) string {
	return model.SentencePrefix(sentences, generated, played)
}
