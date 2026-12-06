package realtime

import (
	"net/http"

	"github.com/lamp-agent/lampos/providers/internal/model"
	"github.com/lamp-agent/lampos/providers/openai"
)

// NewOpenAI opens native WebSocket sessions using the same provider-neutral
// interface as NewComposed. The OpenAI package owns the wire protocol.
func NewOpenAI(endpoint model.Endpoint, client *http.Client, lookup func(string) string) (*openai.RealtimeClient, error) {
	return openai.NewRealtime(endpoint, client, lookup)
}
