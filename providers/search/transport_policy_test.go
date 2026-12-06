package search

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestCredentialedSearchRequiresSecureTransport(t *testing.T) {
	ep := Endpoint{Protocol: "brave", APIKeyEnv: "LAMP_TEST_SEARCH_TOKEN"}
	for _, tc := range []struct {
		url string
		ok  bool
	}{
		{"https://search.example.org", true},
		{"http://127.0.0.1:9000", true},
		{"http://[::1]:9000", true},
		{"http://search.example.org", false},
	} {
		ep.URL = tc.url
		if (ep.Validate() == nil) != tc.ok {
			t.Errorf("validation of %s, want accepted=%t", tc.url, tc.ok)
		}
	}
}

func TestSelfHostedSearchWorksWithoutManagedKeys(t *testing.T) {
	selfHosted := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"results":[{"title":"Self-hosted","url":"https://example.org/result"}]}`)
	}))
	defer selfHosted.Close()
	managed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("sent query to managed service despite self-hosted success")
	}))
	defer managed.Close()
	c, err := NewChain([]Endpoint{
		{Protocol: "searxng", URL: selfHosted.URL},
		{Protocol: "tavily", URL: managed.URL, APIKeyEnv: "TAVILY"},
		{Protocol: "brave", URL: managed.URL, APIKeyEnv: "BRAVE"},
	}, selfHosted.Client(), func(string) string { return "" }, nil)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := c.Search(t.Context(), Request{Query: "local"})
	if err != nil || len(rows) != 1 || rows[0].Title != "Self-hosted" {
		t.Fatal(rows, err)
	}
}
