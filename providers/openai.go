package providers

import (
	"net/http"

	"github.com/lamp-agent/lampos/providers/openai"
)

// OpenAIHTTP is the transport for Chat Completions and Embeddings endpoints.
type OpenAIHTTP = openai.Client
type ProviderHTTPError = openai.HTTPError

func NewOpenAIHTTP(e Endpoint, client *http.Client, lookup func(string) string) (*OpenAIHTTP, error) {
	return openai.New(e, client, lookup)
}

var _ ChatProvider = (*OpenAIHTTP)(nil)
var _ EmbeddingProvider = (*OpenAIHTTP)(nil)

var _ RealtimeProvider = (*openai.RealtimeClient)(nil)
