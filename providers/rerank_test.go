package providers

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/pkg/plugin"
)

func TestRerankRouteHTTP(t *testing.T) {
	const text = "上周二和老王讨论的PG分片方案"
	docs := []string{"one", "two"}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/proxy/v1/rerank" || r.Header.Get("Authorization") != "Bearer fixture" {
			t.Error("unexpected rerank route or authorization")
		}
		var req struct {
			Query, Model string
			Documents    []string
			TopN         int `json:"top_n"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Model != "encoder" || req.TopN != 2 || !slices.Equal(req.Documents, docs) {
			t.Error("invalid rerank payload")
		}
		switch req.Query {
		case text:
			io.WriteString(w, `{"results":[{"index":1,"relevance_score":0.9},{"index":0,"relevance_score":0.1}],"usage":{"total_tokens":13}}`)
		case "duplicate":
			io.WriteString(w, `{"results":[{"index":1,"relevance_score":0.5},{"index":1,"relevance_score":0.1}]}`)
		default:
			t.Error("query was changed")
		}
	}))
	defer srv.Close()
	cfg := config()
	cfg.Endpoints["encoder"] = Endpoint{Protocol: "rerank", Model: "encoder", BaseURL: srv.URL + "/proxy", Timeout: time.Second, MaxConcurrency: 1, APIKeyEnv: "TEST_KEY"}
	cfg.Routes[MemoryRerank] = []string{"encoder"}
	host := plugin.NewRegistry()
	models, err := RegisterModels(host, cfg, srv.Client(), func(string) string { return "fixture" })
	if err != nil {
		t.Fatal(err)
	}
	if err := host.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer host.Close(context.Background())
	ranker, err := models.Registry.RerankFor(models.Rerank)
	if err != nil {
		t.Fatal(err)
	}
	scores, usage, err := ranker.Rerank(t.Context(), text, docs)
	if err != nil || !slices.Equal(scores, []float64{0.1, 0.9}) || usage.InputTokens != 13 {
		t.Fatal(scores, usage, err)
	}
	if _, _, err := ranker.Rerank(t.Context(), "duplicate", docs); err == nil {
		t.Fatal("duplicate result indices accepted")
	}
}
