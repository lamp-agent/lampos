package ifc

import (
	"encoding/json"
	"slices"
	"testing"
)

func urlArgument(t *testing.T, raw string) string {
	t.Helper()
	b, err := json.Marshal(map[string]string{"url": raw})
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestExactOwnerHostAndStructuredSearchException(t *testing.T) {
	s := freshState(t)
	s.Seed([]string{"Read (https://DOCS.example.org/page). user@example.net https://member@other.example.org private.example.org:8443"}, nil)
	if !slices.Equal(s.TrustedDomains, []string{"docs.example.org"}) {
		t.Fatalf("unexpected seed set: %v", s.TrustedDomains)
	}
	if s.RiskyEgress("web_fetch", `{"url":"https://unknown.invalid/"}`) {
		t.Fatal("clean run requires ordinary policy only")
	}
	s.Taint(1, "web_search")
	const direct = "https://result.example.org/a?q=one&lang=en"
	const response = `{"results":[{"title":"https://title.example.org/","url":"https://result.example.org/a?q=one\u0026lang=en","snippet":"https://snippet.example.org/","domain":"result.example.org","score":0.9}]}`
	s.RememberSearch(response)
	s.RememberSearch(response)
	s.RememberSearch(`{"url":"https://not-a-search.example.org/"}`)
	s.RememberSearch(`{"results":[{"URL":"https://wrong-key.example.org/"}]}`)
	s.RememberSearch(`{"results":[{"url":"https://first.example.org/","url":"https://second.example.org/"}]}`)
	s.RememberSearch(`{"results":[{"url":"https://not-canonical.example.org/","payload":{}}]}`)
	if len(s.SearchURLHashes) != 1 {
		t.Fatalf("expected one canonical search result, got %d", len(s.SearchURLHashes))
	}
	for _, tool := range []string{"web_fetch", "browser_navigate", "computer_browser_navigate"} {
		for _, raw := range []string{"https://docs.example.org/new?q=1", "https://DOCS.example.org:443/report", direct} {
			if s.RiskyEgress(tool, urlArgument(t, raw)) {
				t.Errorf("%s rejected a trusted host or exact search result", tool)
			}
		}
		for _, raw := range []string{
			direct + "&x=2", direct + "#section", "https://result.example.org/a?lang=en&q=one",
			"https://result.example.org/a?q=one&lang=EN", "https://snippet.example.org/",
			"https://docs.example.org.other.invalid/", "https://other.invalid@docs.example.org/",
			"https://docs.example.org:8443/", "https://docs.example.org./", "//docs.example.org/",
			"https://docs.example.org\\path", "https://docs.example.org/a\nb", "file:///tmp/example",
		} {
			if !s.RiskyEgress(tool, urlArgument(t, raw)) {
				t.Errorf("%s accepted an unauthorized or altered destination %q", tool, raw)
			}
		}
		for _, raw := range []string{`{}`, `{"url":null}`, `{"url":"https://docs.example.org/","url":"https://docs.example.org/"}`, `{"url":"https://docs.example.org/"}{}`} {
			if !s.RiskyEgress(tool, raw) {
				t.Errorf("%s accepted ambiguous parameters", tool)
			}
		}
	}
}

func TestTaintedRemoteAndCommandDestinations(t *testing.T) {
	s := freshState(t)
	s.Seed(nil, []string{"docs.example.org"})
	s.Taint(1, "web_fetch")
	for _, args := range []string{`{"amount":125,"currency":"USD"}`, `{"options":[{"callback_url":"https://docs.example.org/reply"}]}`} {
		if s.RiskyRemoteEgress(args) {
			t.Errorf("ordinary business data or trusted endpoint blocked: %s", args)
		}
	}
	for _, args := range []string{
		`{"options":[{"callback_url":"https://unapproved.invalid/reply"}]}`,
		`{"targets":[{"destination":"unapproved.invalid"}]}`,
		`{"urls":["https://docs.example.org/","https://unapproved.invalid/"]}`,
		`{"url":"https://docs.example.org/","url":"https://docs.example.org/"}`,
		`{"endpoint":null}`, `{"details":{"path":"https://unapproved.invalid/"}}`,
	} {
		if !s.RiskyRemoteEgress(args) {
			t.Errorf("unknown dynamic target accepted: %s", args)
		}
	}
	if s.RiskyEgress("computer_terminal", `{"command":"pwd"}`) ||
		!s.RiskyEgress("computer_exec", `{"command":"curl","args":["https://unapproved.invalid/"]}`) ||
		!s.RiskyEgress("computer_exec", `{"command":"sh","args":["-c","unknown"]}`) ||
		!s.RiskyEgress("edge_exec_command", `{"argv":["formatter","README.md"],"cwd":"."}`) {
		t.Fatal("command destination classification incorrect")
	}
}
