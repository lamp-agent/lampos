package harvester

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

type traceSource Trace

func (s traceSource) LoadEvalTrace(context.Context, api.Scope, string) (Trace, error) {
	return Trace(s), nil
}

func TestRedactSecretsAndPII(t *testing.T) {
	for _, sample := range []string{
		"Person+tag@EXAMPLE.org", "+1 (415) 555-0123", "+86 13800138000", "518-76-1234",
		"BearER Opaque.token-999", "Basic YW5ueTpzZWNyZXQ=", "api_key=not-public",
		`"client_secret": "secret including whitespace"`, "sk-proj-demo-x1234567890",
		"eyJhbGciOiJIUzI1NiJ9.eyJ0eXAiOiJKV1QifQ.dG9rZW4", "Cookie: sid=abc; csrftoken=def",
		"https://server.invalid/?X-Amz-Signature=demo", "s3://owner/example", "data:image/png;base64,QUJD",
		"-----BEGIN RSA PRIVATE KEY-----\nsecret-lines\n-----END RSA PRIVATE KEY-----",
		"密码：不应导出", "152f1624-7412-4ec2-a8e4-e0219261d514",
	} {
		if got := RedactSecretsAndPII(sample); got != "[redacted]" {
			t.Errorf("%q: got %q", sample, got)
		}
	}
	if got := RedactSecretsAndPII("会议在 2026-11-29 ，有 17 个样本。"); !strings.Contains(got, "2026-11-29") || !strings.Contains(got, "17 个") {
		t.Fatal(got)
	}
}

func TestHarvestRedactsEveryExportedFieldAndBindsSource(t *testing.T) {
	o := api.Scope{TenantID: "tenant-private", UserID: "user-private"}
	s := traceSource{Owner: o, SessionID: "session-private", Prompt: "联系 user-private person@example.org",
		Answer: "Known answer: account-239493", History: []Message{{api.User, "api_key=not-public"}, {api.Assistant, "history session-private"}},
		Tools: []string{"z", "search_memory", "z", "sk-abcdef1234567890"}, Skills: []string{"notes"},
		Memories: []string{"hint account-239493", "hint account-239493"}, Overrides: Overrides{Model: "person@example.org", ToolNames: []string{"search_memory", "Bearer abcdef"}, SkillNames: []string{}},
	}
	opts := Options{Owner: o, Source: s, AdditionalRedactions: []*regexp.Regexp{regexp.MustCompile(`account-[0-9]+`)}}
	first, err := HarvestSessionToCase(context.Background(), s.SessionID, opts)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(first)
	for _, leak := range []string{"tenant-private", "user-private", "session-private", "person@example.org", "account-239493", "not-public", "sk-abcdef", "Bearer abcdef"} {
		if strings.Contains(string(b), leak) {
			t.Errorf("private value in case: %s", leak)
		}
	}
	if strings.Contains(string(first.Input), "Known answer") || !strings.Contains(string(first.Expected), "Known answer") || !strings.Contains(string(first.Input), `"tools":["search_memory","z"]`) || !strings.Contains(string(first.Input), `"skill_names":[]`) {
		t.Fatal(string(b))
	}
	second, err := HarvestSessionToCase(context.Background(), s.SessionID, opts)
	if err != nil || first.ID != second.ID {
		t.Fatal(second.ID, err)
	}
	opts.Owner.TenantID = "another-tenant"
	if _, err := HarvestSessionToCase(context.Background(), s.SessionID, opts); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	opts.Owner = o
	if _, err := HarvestSessionToCase(context.Background(), "other-session", opts); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	s.History[0].Role = api.System
	opts.Source = s
	if _, err := HarvestSessionToCase(context.Background(), s.SessionID, opts); !errors.Is(err, api.ErrInvalid) {
		t.Fatal(err)
	}
}

func TestHarvestRejectsUnreplayableLines(t *testing.T) {
	o := api.Scope{TenantID: "test", UserID: "owner"}
	for _, bad := range []string{"ok\x00bad", strings.Repeat("a", (128<<10)+1)} {
		src := traceSource{Owner: o, SessionID: "session", Prompt: bad, Answer: "answer"}
		if _, err := HarvestSessionToCase(context.Background(), src.SessionID, Options{Owner: o, Source: src}); !errors.Is(err, api.ErrInvalid) {
			t.Fatal(err)
		}
	}
}

func TestSpeakerAliasesAreCaseInsensitiveAndDoNotRewriteEachOther(t *testing.T) {
	o := api.Scope{TenantID: "tenant", UserID: "owner"}
	s := traceSource{
		Owner: o, SessionID: "room", History: []Message{{api.User, "ALEXANDRA mentioned Speaker"}},
		Participants:  []*api.Participant{{ActorType: "HUMAN", ActorID: "a1", DisplayName: "Alexandra"}, {ActorType: "HUMAN", ActorID: "b2", DisplayName: "Speaker"}},
		OtherSpeakers: []*api.Participant{{ActorType: "HUMAN", ActorID: "c3", DisplayName: "Cookie"}},
		Prompt:        "Cookie: private-session-value", Answer: "alexandra replied to SPEAKER",
	}
	c, err := HarvestSessionToCase(t.Context(), s.SessionID, Options{Owner: o, Source: s})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(c.Input), "speaker-1 mentioned speaker-2") || strings.Contains(string(c.Input), "private-session-value") || string(c.Expected) != `{"answer":"speaker-1 replied to speaker-2"}` {
		t.Fatal(string(c.Input), string(c.Expected))
	}
}

func TestHarvestRedactsShortAccountIdentifiers(t *testing.T) {
	o := api.Scope{TenantID: "uk", UserID: "bob"}
	s := traceSource{Owner: o, SessionID: "session", Prompt: "BOB in uk saw a bobcat", Answer: "bob/uk", Memories: []string{"bob, uk"}, Tools: []string{"bob", "list_files"}}
	c, err := HarvestSessionToCase(context.Background(), s.SessionID, Options{Owner: o, Source: s})
	if err != nil {
		t.Fatal(err)
	}
	var in struct {
		Prompt   string
		Tools    []string
		Memories []struct{ Text string } `json:"initial_memories"`
	}
	if err := json.Unmarshal(c.Input, &in); err != nil {
		t.Fatal(err)
	}
	if in.Prompt != "[redacted] in [redacted] saw a bobcat" || len(in.Tools) != 1 || in.Tools[0] != "list_files" || len(in.Memories) != 1 || in.Memories[0].Text != "[redacted], [redacted]" || string(c.Expected) != `{"answer":"[redacted]/[redacted]"}` {
		t.Fatal("unexpected short identity redaction", string(c.Input), string(c.Expected))
	}
}

type forbiddenDrillTrace struct{ t *testing.T }

func (s forbiddenDrillTrace) LoadEvalTrace(context.Context, api.Scope, string) (Trace, error) {
	s.t.Fatal("drill source reached production harvester")
	return Trace{}, nil
}
func TestHarvestRefusesDrillBeforeReadingTrace(t *testing.T) {
	o := api.Scope{TenantID: "drill_eval", UserID: "drill_user"}
	_, err := HarvestSessionToCase(t.Context(), "session", Options{Owner: o, Source: forbiddenDrillTrace{t}})
	if !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
}
