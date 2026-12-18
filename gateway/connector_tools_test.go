package gateway

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/mail"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/harness/tools/vault"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
)

const connectorFixtureToken = "fixture-opaque-access-value"
const connectorFixtureSecret = "fixture-private-client-value"
const connectorFixtureID = "41eeaca2-513f-4724-9988-bbca02af1336"

type connectorFixtureStore struct {
	owner   api.Scope
	rows    []connectorMetadata
	last    vault.Request
	opened  []byte
	reads   int
	allowed bool
}

func (s *connectorFixtureStore) list(_ context.Context, owner api.Scope) ([]connectorMetadata, error) {
	if owner != s.owner {
		return nil, api.ErrForbidden
	}
	return s.rows, nil
}
func (s *connectorFixtureStore) policy(_ context.Context, r vault.Request) ([]string, error) {
	if s.allowed && r.Owner == s.owner && r.SessionID == "test-session" && r.AgentID == "test-agent" && r.AgentVersion == 2 {
		for _, row := range s.rows {
			if row.Provider == r.Provider && row.ID == r.ConnectionID && row.Status == "ACTIVE" {
				return row.Scopes, nil
			}
		}
	}
	return nil, api.ErrForbidden
}
func (s *connectorFixtureStore) Current(ctx context.Context, r vault.Request) (vault.Connection, error) {
	scopes, err := s.policy(ctx, r)
	return vault.Connection{Scopes: scopes, Revision: []byte("current")}, err
}
func (*connectorFixtureStore) Refresh(context.Context, vault.Request, time.Time) error {
	return errors.New("unexpected fixture refresh")
}
func (s *connectorFixtureStore) Open(ctx context.Context, r vault.Request, rev []byte) ([]byte, error) {
	if _, err := s.policy(ctx, r); err != nil || string(rev) != "current" {
		return nil, api.ErrForbidden
	}
	s.last, s.opened = r, []byte(connectorFixtureToken)
	s.reads++
	return s.opened, nil
}

func connectorFixture(t *testing.T, handler http.HandlerFunc, grantedTools ...string) (operationalTools, *connectorFixtureStore, context.Context) {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	st := &connectorFixtureStore{owner: api.Scope{TenantID: "tenant", UserID: "owner"}, allowed: true}
	var config []ConnectorOAuthConfig
	for _, provider := range []string{"google", "github", "linear", "notion"} {
		var scopes []string
		for _, tool := range connectorCatalog {
			if tool.provider == provider && !slices.Contains(scopes, tool.scopes[0]) {
				scopes = append(scopes, tool.scopes[0])
			}
		}
		st.rows = append(st.rows, connectorMetadata{ID: provider + "-fixture", Provider: provider, Status: "ACTIVE", Scopes: scopes})
		config = append(config, ConnectorOAuthConfig{Provider: provider, ClientID: "test-client", ClientSecretEnv: "FIXTURE_SECRET", AuthorizeURL: server.URL + "/authorize", TokenURL: server.URL + "/token", BaseURL: server.URL + "/" + provider, RedirectURL: server.URL + connectorPath + "/" + provider + "/callback", Scopes: scopes})
	}
	provs, err := connectorProviders(config, Roles{Harness: true}, func(string) string { return connectorFixtureSecret })
	if err != nil {
		t.Fatal(err)
	}
	opts := operationalTools{connectors: &connectorTools{providers: provs, connections: st.list, leases: vault.NewResolver(st, st.policy), client: server.Client()}}
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	if grantedTools == nil {
		grantedTools = opts.connectors.names()
	}
	var scopes []string
	for _, name := range grantedTools {
		scopes = append(scopes, "tool:"+name)
	}
	parent, err := identity.AgentRootGrant(st.owner, "dot", "test-session", "test-agent", 2, scopes, 1)
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop, err := keys[identity.Runtime].BindAgentPassport(t.Context(), parent, identity.DelegationSpec{AgentID: "test-agent", AgentVersion: 2, DotID: "dot", SessionID: "test-session", RunID: "test-run", LeaseEpoch: 1, Scopes: scopes}, func(context.Context, api.Scope, identity.Actor) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stop)
	return opts, st, ctx
}

func TestInboxConnectorApprovalBindsAccountAndProduct(t *testing.T) {
	opts, st, ctx := connectorFixture(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"id":"sent"}`)
	})
	work := st.rows[0]
	work.AccountLabel, work.ID = "work", connectorFixtureID
	st.rows[0].ID = "e0775784-9300-4c35-bde3-6bcb26b894d4"
	st.rows = append(st.rows, work)
	ctx = context.WithValue(ctx, inboxConnectorKey{}, inboxConnector{"gmail", "work"})
	for _, call := range []providers.ToolCall{
		{Name: "gcal_list_events", Arguments: `{}`},
		{Name: "notion_search", Arguments: `{"query":"notes"}`},
		{Name: "gmail_list_messages", Arguments: `{"account_label":""}`},
		{Name: "gmail_list_messages", Arguments: `{"connection_id":"` + st.rows[0].ID + `"}`},
	} {
		if _, err := opts.Invoke(ctx, st.owner, call); !errors.Is(err, api.ErrForbidden) || st.reads != 0 {
			t.Fatalf("out-of-scope %s: %v, credential reads %d", call.Name, err, st.reads)
		}
	}
	call := providers.ToolCall{Name: "gmail_send_message", Arguments: `{"to":"owner@example.org","subject":"Review","body":"Draft"}`}
	if _, err := opts.Invoke(ctx, st.owner, call); err != nil || st.last.ConnectionID != work.ID {
		t.Fatalf("approved account: %v, selected %q", err, st.last.ConnectionID)
	}
}

func TestConnectorSaaSToolDispatch(t *testing.T) {
	type request struct {
		method, path string
		query        url.Values
		header       http.Header
		body         []byte
	}
	requests := make(chan request, 1)
	opts, st, ctx := connectorFixture(t, func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		requests <- request{r.Method, r.URL.Path, r.URL.Query(), r.Header.Clone(), data}
		if r.URL.Path == "/linear/graphql" {
			if bytes.Contains(data, []byte("issueCreate")) {
				_, _ = io.WriteString(w, `{"data":{"issueCreate":{"success":true,"issue":{"id":"upstream-result"}}}}`)
			} else {
				_, _ = io.WriteString(w, `{"data":{"issues":{"nodes":[{"id":"upstream-result","title":"Authorization"}]}}}`)
			}
			return
		}
		_, _ = io.WriteString(w, `{"id":"upstream-result"}`)
	})
	defs, err := opts.List(ctx, st.owner)
	if err != nil || len(defs) != 15 {
		t.Fatal(len(defs), err)
	}
	catalog, err := opts.Catalog(ctx, st.owner)
	if err != nil || len(catalog) != 14 {
		t.Fatal(len(catalog), err)
	}
	table := []struct {
		name, provider, args, method, path, query, body string
		class                                           api.SideEffectClass
	}{
		{"gmail_list_messages", "google", `{"query":"a & b","max_results":7}`, "GET", "/gmail/v1/users/me/messages", "maxResults=7&q=a+%26+b", "", api.ReadOnly},
		{"gmail_get_message", "google", `{"message_id":"123abc"}`, "GET", "/gmail/v1/users/me/messages/123abc", "", "", api.ReadOnly},
		{"gmail_send_message", "google", `{"to":"reader@example.org","subject":"Subject","body":"text\nhere","thread_id":"abc"}`, "POST", "/gmail/v1/users/me/messages/send", "", "", api.ExternalMutation},
		{"gcal_list_events", "google", `{"time_min":"2026-06-02T00:00:00Z","time_max":"2026-07-02T00:00:00Z","max_results":8}`, "GET", "/calendar/v3/calendars/primary/events", "maxResults=8&timeMax=2026-07-02T00%3A00%3A00Z&timeMin=2026-06-02T00%3A00%3A00Z", "", api.ReadOnly},
		{"gcal_create_event", "google", `{"summary":"Sync","start":"2026-05-01","end":"2026-05-02","description":"Weekly","attendees":["user@example.org"]}`, "POST", "/calendar/v3/calendars/primary/events", "", `{"summary":"Sync","start":{"date":"2026-05-01"},"end":{"date":"2026-05-02"},"description":"Weekly","attendees":[{"email":"user@example.org"}]}`, api.ExternalMutation},
		{"github_list_issues", "github", `{"owner":"octo","repo":".github","state":"all"}`, "GET", "/repos/octo/.github/issues", "state=all", "", api.ReadOnly},
		{"github_get_pr", "github", `{"owner":"octo","repo":"tools","pull_number":52}`, "GET", "/repos/octo/tools/pulls/52", "", "", api.ReadOnly},
		{"github_create_issue", "github", `{"owner":"octo","repo":"tools","title":"Report","body":"detail","labels":["bug"]}`, "POST", "/repos/octo/tools/issues", "", `{"title":"Report","body":"detail","labels":["bug"]}`, api.ExternalMutation},
		{"github_comment_pr", "github", `{"owner":"octo","repo":"tools","issue_number":7,"body":"comment"}`, "POST", "/repos/octo/tools/issues/7/comments", "", `{"body":"comment"}`, api.ExternalMutation},
		{"notion_search", "notion", `{"query":"notes"}`, "POST", "/v1/search", "", `{"query":"notes"}`, api.ReadOnly},
		{"notion_get_page", "notion", `{"page_id":"` + connectorFixtureID + `"}`, "GET", "/v1/pages/" + connectorFixtureID, "", "", api.ReadOnly},
		{"notion_append_block", "notion", `{"block_id":"` + connectorFixtureID + `","text":"hello"}`, "PATCH", "/v1/blocks/" + connectorFixtureID + "/children", "", `{"children":[{"object":"block","type":"paragraph","paragraph":{"rich_text":[{"type":"text","text":{"content":"hello"}}]}}]}`, api.ExternalMutation},
		{"linear_list_issues", "linear", `{"team_key":"TEAM","limit":5}`, "POST", "/graphql", "", `{"filter":{"team":{"key":{"eq":"TEAM"}}},"first":5}`, api.ReadOnly},
		{"linear_create_issue", "linear", `{"team_id":"` + connectorFixtureID + `","title":"Fixed","description":"description","priority":0}`, "POST", "/graphql", "", `{"input":{"teamId":"` + connectorFixtureID + `","title":"Fixed","description":"description","priority":0}}`, api.ExternalMutation},
	}
	for _, tc := range table {
		t.Run(tc.name, func(t *testing.T) {
			i := slices.IndexFunc(defs, func(d providers.ToolDefinition) bool { return d.Name == tc.name })
			class, err := opts.SideEffect(ctx, st.owner, tc.name)
			if err != nil || class != tc.class || i < 0 || !defs[i].UntrustedOutput || !defs[i].RemoteHTTP {
				t.Fatal("invalid tool metadata", class, err)
			}
			cat := slices.IndexFunc(catalog, func(d tools.Descriptor) bool { return d.Name == tc.name })
			if cat < 0 || catalog[cat].SideEffectClass != class {
				t.Fatal("invalid discovery metadata")
			}
			raw, err := opts.Invoke(ctx, st.owner, providers.ToolCall{Name: tc.name, Arguments: tc.args})
			if err != nil || !bytes.Contains(raw, []byte(`"id":"upstream-result"`)) {
				t.Fatal("invoke", err)
			}
			r := <-requests
			if r.method != tc.method || r.path != "/"+tc.provider+tc.path || r.query.Encode() != tc.query ||
				r.header.Get("Authorization") != "Bearer "+connectorFixtureToken || r.header.Get("Accept") != "application/json" {
				t.Fatal("provider request mismatch", r.method, r.path, r.query.Encode())
			}
			if tc.provider == "notion" && r.header.Get("Notion-Version") == "" || tc.method != "GET" && r.header.Get("Content-Type") != "application/json" {
				t.Fatal("missing provider headers")
			}
			if st.last.Provider != tc.provider || st.last.ConnectionID != tc.provider+"-fixture" || len(st.last.Scopes) != 1 || !bytes.Equal(st.opened, make([]byte, len(connectorFixtureToken))) {
				t.Fatal("invalid lease")
			}
			if tc.name == "gmail_send_message" {
				var payload struct {
					Raw      string
					ThreadID string
				}
				if json.Unmarshal(r.body, &payload) != nil || payload.ThreadID != "abc" {
					t.Fatal("invalid Gmail envelope")
				}
				msg, err := base64.RawURLEncoding.DecodeString(payload.Raw)
				if err != nil {
					t.Fatal(err)
				}
				email, err := mail.ReadMessage(bytes.NewReader(msg))
				if err != nil || email.Header.Get("Subject") != "Subject" || !strings.Contains(email.Header.Get("To"), "reader@example.org") {
					t.Fatal("invalid email")
				}
				body, err := io.ReadAll(email.Body)
				if err != nil || string(body) != "text\r\nhere" {
					t.Fatal("incorrect email content")
				}
				return
			}
			if tc.provider == "linear" {
				var body struct {
					Query     string
					Variables json.RawMessage
				}
				if json.Unmarshal(r.body, &body) != nil || !strings.Contains(body.Query, "$") || strings.Contains(body.Query, "TEAM") {
					t.Fatal("invalid GraphQL request")
				}
				r.body = body.Variables
			}
			if tc.body == "" {
				if len(r.body) != 0 {
					t.Fatal("unexpected request body")
				}
				return
			}
			var got, want any
			if json.Unmarshal(r.body, &got) != nil || json.Unmarshal([]byte(tc.body), &want) != nil || !reflect.DeepEqual(got, want) {
				t.Fatal("request payload mismatch", string(r.body))
			}
		})
	}
}

func TestConnectorSaaSRejectsInvalidArgumentsBeforeLease(t *testing.T) {
	opts, st, ctx := connectorFixture(t, func(http.ResponseWriter, *http.Request) { t.Error("invalid request reached provider") })
	for _, tc := range []struct{ name, args string }{
		{"gmail_list_messages", `{"account_label":" work "}`},
		{"gmail_list_messages", `{"account_label":null}`},
		{"gmail_list_messages", `{"connection_id":"wrong"}`},
		{"gmail_list_messages", `{"connection_id":""}`},
		{"github_get_pr", `{"owner":"../octo","repo":"repo","pull_number":1}`},
		{"github_list_issues", `{"owner":"octo","repo":".."}`},
		{"github_list_issues", `{"owner":"octo","repo":"%252f%252e%252e"}`},
		{"github_create_issue", `{"owner":"octo","repo":"r\n","title":"abc"}`},
		{"github_comment_pr", `{"owner":"octo","repo":"r","issue_number":0,"body":"text"}`},
		{"gmail_get_message", `{"message_id":"//attacker.invalid"}`},
		{"gmail_get_message", `{"message_id":"safe","message_id":"other"}`},
		{"gmail_list_messages", `{"max_results":501}`},
		{"gmail_send_message", `{"to":"a@example.org","subject":"x\r\nBcc: elsewhere","body":"hello"}`},
		{"gmail_send_message", `{"to":"broken","subject":"s","body":"b"}`},
		{"gmail_send_message", `{"to":"a@example.org","subject":"hello","body":"b","thread_id":"id?evil"}`},
		{"gcal_list_events", `{"time_min":"today"}`},
		{"gcal_create_event", `{"summary":"e","start":"2025-05-04","end":"2025-05-05","attendees":["invalid"]}`},
		{"gcal_create_event", `{"summary":"e","start":"2025-05-04","end":"2025-05-03"}`},
		{"notion_get_page", `{"page_id":"..\\s"}`},
		{"notion_append_block", `{"block_id":"bad/url","text":"x"}`},
		{"linear_create_issue", `{"team_id":"id#more","title":"test"}`},
		{"linear_list_issues", `{"team_key":"TEAM","limit":2,"query":"arbitrary mutation"}`},
	} {
		if _, err := opts.Invoke(ctx, st.owner, providers.ToolCall{Name: tc.name, Arguments: tc.args}); !errors.Is(err, api.ErrInvalid) {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
	if st.reads != 0 {
		t.Fatal("opened credentials for invalid input")
	}
}

func TestConnectorSaaSSelectsAnExactAccount(t *testing.T) {
	opts, st, ctx := connectorFixture(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(r.URL.RawQuery, "account") || strings.Contains(r.URL.RawQuery, "connection") ||
			bytes.Contains(body, []byte("account_label")) || bytes.Contains(body, []byte("connection_id")) {
			t.Error("selector leaked to provider")
		}
		_, _ = io.WriteString(w, `{}`)
	})
	work := connectorMetadata{Provider: "google", ID: newUUID(), AccountLabel: "Work", Status: "ACTIVE",
		Scopes: []string{googleScope + "gmail.readonly", googleScope + "gmail.send"}}
	personal := work
	personal.ID, personal.AccountLabel = newUUID(), ""
	st.rows = []connectorMetadata{personal, work}
	for _, tc := range []struct{ args, want string }{
		{`{"account_label":"Work"}`, work.ID},
		{`{"connection_id":"` + work.ID + `"}`, work.ID},
		{`{"connection_id":"` + work.ID + `","account_label":"Work"}`, work.ID},
		{`{"account_label":""}`, personal.ID},
		{`{}`, personal.ID},
		{`{"account_label":"work"}`, ""},
		{`{"connection_id":"` + work.ID + `","account_label":""}`, ""},
		{`{"connection_id":"` + newUUID() + `"}`, ""},
	} {
		before := st.reads
		_, err := opts.Invoke(ctx, st.owner, providers.ToolCall{Name: "gmail_list_messages", Arguments: tc.args})
		if tc.want == "" {
			if !errors.Is(err, api.ErrForbidden) || !errors.Is(err, api.ErrToolNotDispatched) || st.reads != before {
				t.Fatalf("unexpected fallback for %s: %v", tc.args, err)
			}
		} else if err != nil || st.reads != before+1 || st.last.ConnectionID != tc.want {
			t.Fatalf("wrong account for %s: %v", tc.args, err)
		}
	}
	before := st.reads
	send := providers.ToolCall{Name: "gmail_send_message", Arguments: `{"to":"test@example.org","subject":"report","body":"summary"}`}
	if _, err := opts.Invoke(ctx, st.owner, send); !errors.Is(err, api.ErrConflict) || st.reads != before {
		t.Fatalf("implicit write with multiple accounts: %v", err)
	}
	send.Arguments = `{"account_label":"Work","to":"test@example.org","subject":"report","body":"summary"}`
	if _, err := opts.Invoke(ctx, st.owner, send); err != nil || st.last.ConnectionID != work.ID {
		t.Fatalf("explicit write was not correctly routed: %v", err)
	}
	st.rows[1].Status = "REVOKED"
	if _, err := opts.Invoke(ctx, st.owner, send); !errors.Is(err, api.ErrForbidden) || st.reads != before+1 {
		t.Fatalf("revoked label fell back to a second account: %v", err)
	}
}

func TestConnectorSaaSLeaseAndScope(t *testing.T) {
	opts, st, ctx := connectorFixture(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "{}") }, "gmail_list_messages")
	send := providers.ToolCall{Name: "gmail_send_message", Arguments: `{"to":"reader@example.org","subject":"review","body":"details"}`}
	if _, err := opts.Invoke(ctx, st.owner, send); !errors.Is(err, api.ErrForbidden) || !errors.Is(err, api.ErrToolNotDispatched) {
		t.Fatal("passport allows read only", err)
	}
	call := providers.ToolCall{Name: "gmail_list_messages", Arguments: "{}"}
	for _, r := range []struct {
		ctx   context.Context
		owner api.Scope
	}{{t.Context(), st.owner}, {ctx, api.Scope{TenantID: "other", UserID: st.owner.UserID}}} {
		if _, err := opts.Invoke(r.ctx, r.owner, call); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("unbound identity", err)
		}
	}
	st.allowed = false
	if _, err := opts.Invoke(ctx, st.owner, call); !errors.Is(err, api.ErrForbidden) || !errors.Is(err, api.ErrToolNotDispatched) {
		t.Fatal("lease policy bypass", err)
	}
	st.allowed = true
	first := connectorMetadata{Provider: "google", ID: "a", Status: "ACTIVE", AccountLabel: "personal", Scopes: mailReadScopes[:1]}
	second := first
	second.ID, second.AccountLabel = "b", "work"
	st.rows = []connectorMetadata{first, second}
	if _, err := opts.Invoke(ctx, st.owner, call); !errors.Is(err, api.ErrConflict) || !errors.Is(err, api.ErrToolNotDispatched) {
		t.Fatal("ambiguous account selected", err)
	}
	st.rows[0].Status = "REVOKED"
	st.rows[1].Scopes = []string{"read:user"}
	if _, err := opts.Invoke(ctx, st.owner, call); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("inactive/insufficient grant accepted", err)
	}
	if st.reads != 0 {
		t.Fatal("credential opened on failed authorization")
	}
	second.AccountLabel = ""
	st.rows = []connectorMetadata{first, second}
	if _, err := opts.Invoke(ctx, st.owner, call); err != nil || st.last.ConnectionID != second.ID || st.reads != 1 {
		t.Fatal("failed to select default", err)
	}
	delete(opts.connectors.providers, "google")
	if _, err := opts.SideEffect(ctx, st.owner, call.Name); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("disabled tool classified", err)
	}
	if _, err := opts.Invoke(ctx, st.owner, call); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("disabled tool invoked", err)
	}
}

func TestConnectorSaaSBoundedSecretFreeResponses(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"status", 403, `{"error":"Bearer ` + connectorFixtureToken + `"}`},
		{"escaped echoed token", 200, `{"value":"\u0066ixture-opaque-access-value"}`},
		{"credential fields", 200, `{"nested":{"refresh_token":"some-value"}}`},
		{"client secret", 200, `{"value":"` + connectorFixtureSecret + `"}`},
		{"too large", 200, `{"text":"` + strings.Repeat("a", connectorResponseLimit) + `"}`},
		{"malformed", 200, `{"value":`},
		{"GraphQL operation failure", 200, `{"data":null,"errors":[{"message":"upstream private detail"}]}`},
		{"unsuccessful GraphQL mutation", 200, `{"data":{"issueCreate":{"success":false}}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts, st, ctx := connectorFixture(t, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			})
			call := providers.ToolCall{Name: "linear_create_issue", Arguments: `{"team_id":"` + connectorFixtureID + `","title":"Review"}`}
			result, err := opts.Invoke(ctx, st.owner, call)
			if err == nil || errors.Is(err, api.ErrToolNotDispatched) || len(result) != 0 || strings.Contains(err.Error(), connectorFixtureToken) || strings.Contains(err.Error(), connectorFixtureSecret) || strings.Contains(err.Error(), "upstream private detail") {
				t.Fatal("unsafe response")
			}
		})
	}
}
