package connectors

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/mail"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/authn"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/harness/tools/vault"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
)

const connectorResponseLimit = 256 << 10

var connectorBaseURLs = map[string]string{
	"google": "https://www.googleapis.com",
	"github": "https://api.github.com",
	"notion": "https://api.notion.com",
	"linear": "https://api.linear.app",
}

type Tools struct {
	providers   map[string]connectorProvider
	connections func(context.Context, api.Scope) ([]Metadata, error)
	leases      *vault.Resolver
	client      *http.Client
	schemas     tools.SchemaCache
}

func NewTools(v *Vault) *Tools {
	if v == nil || v.storage == nil || v.leases == nil {
		return nil
	}
	return &Tools{providers: v.providers, connections: v.storage.list, leases: v.leases, client: v.Client}
}

type connectorTool struct {
	definition providers.ToolDefinition
	provider   string
	effect     api.SideEffectClass
	// Alternative OAuth scopes, in order of increasing authority.
	scopes []string
}

// A proposal can name a provider, a Google product, or a single operation.
func (op connectorTool) matchesTarget(target string) bool {
	return target == op.provider || target == op.definition.Name ||
		op.provider == "google" && (target == "gmail" || target == "gcal") &&
			strings.HasPrefix(op.definition.Name, target+"_")
}

type inboxConnectorKey struct{}
type inboxConnector struct{ target, account string }

func connectorSchema(required, optional string) json.RawMessage {
	id := map[string]any{"type": "string", "pattern": "^[A-Za-z0-9_-]+$", "maxLength": 128}
	uuid := map[string]any{"type": "string", "pattern": "^([0-9a-fA-F]{32}|[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})$"}
	text := func(max int) map[string]any {
		return map[string]any{"type": "string", "minLength": 1, "maxLength": max}
	}
	number := func(min, max int) map[string]any {
		return map[string]any{"type": "integer", "minimum": min, "maximum": max}
	}
	list := map[string]any{"type": "array", "maxItems": 100, "items": text(320)}
	fields := map[string]any{
		"owner":    map[string]any{"type": "string", "pattern": "^[A-Za-z0-9][A-Za-z0-9-]*$", "maxLength": 39},
		"repo":     map[string]any{"type": "string", "pattern": "^[A-Za-z0-9_.-]+$", "maxLength": 100},
		"state":    map[string]any{"enum": []string{"open", "closed", "all"}},
		"team_key": id, "message_id": id, "thread_id": id, "page_id": uuid, "block_id": uuid, "team_id": uuid,
		"query": text(2048), "max_results": number(1, 500), "limit": number(1, 250), "priority": number(0, 4),
		"issue_number": number(1, 2147483647), "pull_number": number(1, 2147483647),
		"time_min": text(64), "time_max": text(64), "start": text(64), "end": text(64),
		"subject": text(998), "to": text(2048), "body": text(64 << 10), "title": text(512),
		"summary": text(1024), "description": text(32 << 10), "attendees": list, "labels": list, "text": text(2000),
	}
	properties := map[string]any{
		"account_label": map[string]any{
			"type": "string", "maxLength": 160,
			"description": "Exact account label chosen by the user. An empty label selects the default account only.",
		},
		"connection_id": map[string]any{
			"type": "string", "pattern": connectorID.String(),
			"description": "Exact OAuth connection UUID. If a label is also specified, both must match.",
		},
	}
	for _, name := range strings.Fields(required + " " + optional) {
		properties[name] = fields[name]
	}
	schema, err := json.Marshal(map[string]any{"type": "object", "properties": properties, "required": strings.Fields(required), "additionalProperties": false})
	if err != nil {
		panic(err)
	}
	return schema
}

func personalTool(name, provider string, effect api.SideEffectClass, scopes []string, description, required, optional string) connectorTool {
	return connectorTool{definition: providers.ToolDefinition{
		Name: name, Description: description, Parameters: connectorSchema(required, optional),
		UntrustedOutput: true, RemoteHTTP: true,
	}, provider: provider, effect: effect, scopes: scopes}
}

const GoogleScope = "https://www.googleapis.com/auth/"

var (
	mailReadScopes   = []string{GoogleScope + "gmail.readonly", GoogleScope + "gmail.modify", "https://mail.google.com/"}
	githubRepoScopes = []string{"public_repo", "repo"}
	connectorCatalog = []connectorTool{
		personalTool("gmail_list_messages", "google", api.ReadOnly, mailReadScopes, "List messages in your connected Gmail account.", "", "query max_results"),
		personalTool("gmail_get_message", "google", api.ReadOnly, mailReadScopes, "Get a message from your connected Gmail account.", "message_id", ""),
		personalTool("gmail_send_message", "google", api.ExternalMutation, []string{GoogleScope + "gmail.send", GoogleScope + "gmail.compose", GoogleScope + "gmail.modify", "https://mail.google.com/"}, "Send a plain-text email from your connected Gmail account.", "to subject body", "thread_id"),
		personalTool("gcal_list_events", "google", api.ReadOnly, []string{GoogleScope + "calendar.events.readonly", GoogleScope + "calendar.readonly", GoogleScope + "calendar.events", GoogleScope + "calendar"}, "List events on your primary Google calendar. Use RFC 3339 time bounds.", "", "time_min time_max max_results"),
		personalTool("gcal_create_event", "google", api.ExternalMutation, []string{GoogleScope + "calendar.events.owned", GoogleScope + "calendar.events", GoogleScope + "calendar"}, "Create an event on your primary calendar. Supply RFC 3339 times or all-day dates and attendee email addresses.", "summary start end", "description attendees"),
		personalTool("github_list_issues", "github", api.ReadOnly, githubRepoScopes, "List issues in a GitHub repository.", "owner repo", "state"),
		personalTool("github_get_pr", "github", api.ReadOnly, githubRepoScopes, "Get a GitHub pull request.", "owner repo pull_number", ""),
		personalTool("github_create_issue", "github", api.ExternalMutation, githubRepoScopes, "Create an issue in a GitHub repository.", "owner repo title", "body labels"),
		personalTool("github_comment_pr", "github", api.ExternalMutation, githubRepoScopes, "Comment on a GitHub pull request.", "owner repo issue_number body", ""),
		personalTool("notion_search", "notion", api.ReadOnly, []string{"read_content"}, "Search your connected Notion workspace.", "query", ""),
		personalTool("notion_get_page", "notion", api.ReadOnly, []string{"read_content"}, "Get a Notion page by ID.", "page_id", ""),
		personalTool("notion_append_block", "notion", api.ExternalMutation, []string{"insert_content"}, "Append one paragraph to a Notion block.", "block_id text", ""),
		personalTool("linear_list_issues", "linear", api.ReadOnly, []string{"read"}, "List Linear issues, optionally filtering by team key.", "", "team_key limit"),
		personalTool("linear_create_issue", "linear", api.ExternalMutation, []string{"issues:create", "write"}, "Create a Linear issue in the specified team.", "team_id title", "description priority"),
	}
)

func (c *Tools) enabled() []connectorTool {
	if c == nil {
		return nil
	}
	var out []connectorTool
	for _, op := range connectorCatalog {
		if _, ok := c.providers[op.provider]; ok {
			out = append(out, op)
		}
	}
	return out
}

func (c *Tools) Names() []string {
	var names []string
	for _, op := range c.enabled() {
		names = append(names, op.definition.Name)
	}
	return names
}

func (c *Tools) lookup(name string) (connectorTool, bool) {
	if c != nil {
		for _, op := range connectorCatalog {
			if op.definition.Name == name {
				_, ok := c.providers[op.provider]
				return op, ok
			}
		}
	}
	return connectorTool{}, false
}

// A selector never falls back to another account. Preserve the default read
// path, but writes with multiple accounts need an explicit choice at approval.
func (c *Tools) leaseRequest(ctx context.Context, owner api.Scope, op connectorTool, args connectorArguments) (vault.Request, error) {
	bound, actor, err := identity.BoundPersonalRun(ctx, "tool:"+op.definition.Name)
	if err != nil || bound != owner {
		return vault.Request{}, api.ErrForbidden
	}
	// Reapply the approved account on every dispatch, including after a
	// checkpoint or an edited tool call. A connection ID must match it too.
	if approved, ok := ctx.Value(inboxConnectorKey{}).(inboxConnector); ok {
		if !op.matchesTarget(approved.target) || args.AccountLabel != nil && *args.AccountLabel != approved.account {
			return vault.Request{}, api.ErrForbidden
		}
		args.AccountLabel = &approved.account
	}
	connections, err := c.connections(ctx, owner)
	if err != nil {
		return vault.Request{}, err
	}
	var selected vault.Request
	matches, active := 0, 0
	var defaultAccount vault.Request
	for _, conn := range connections {
		if conn.Provider != op.provider || conn.Status != "ACTIVE" {
			continue
		}
		active++
		if args.ConnectionID != "" && args.ConnectionID != conn.ID ||
			args.AccountLabel != nil && *args.AccountLabel != conn.AccountLabel {
			continue
		}
		i := slices.IndexFunc(op.scopes, func(scope string) bool { return slices.Contains(conn.Scopes, scope) })
		if i < 0 {
			continue
		}
		selected = vault.Request{Owner: owner, SessionID: actor.SessionID, AgentID: actor.AgentID, AgentVersion: actor.AgentVersion,
			ConnectionID: conn.ID, Provider: op.provider, Scopes: []string{op.scopes[i]}}
		matches++
		if conn.AccountLabel == "" {
			defaultAccount = selected
		}
	}
	if matches == 0 {
		return vault.Request{}, api.ErrForbidden
	}
	if op.effect == api.ExternalMutation && active > 1 && args.ConnectionID == "" && args.AccountLabel == nil {
		return vault.Request{}, fmt.Errorf("%w: specify an account_label or connection_id for this action", api.ErrConflict)
	}
	if defaultAccount.ConnectionID != "" {
		return defaultAccount, nil
	}
	if matches > 1 {
		return vault.Request{}, fmt.Errorf("%w: multiple eligible connector accounts", api.ErrConflict)
	}
	return selected, nil
}

type connectorArguments struct {
	AccountLabel *string  `json:"account_label"`
	ConnectionID string   `json:"connection_id"`
	Query        string   `json:"query"`
	MaxResults   int      `json:"max_results"`
	MessageID    string   `json:"message_id"`
	To           string   `json:"to"`
	Subject      string   `json:"subject"`
	Body         string   `json:"body"`
	ThreadID     string   `json:"thread_id"`
	TimeMin      string   `json:"time_min"`
	TimeMax      string   `json:"time_max"`
	Summary      string   `json:"summary"`
	Start        string   `json:"start"`
	End          string   `json:"end"`
	Description  string   `json:"description"`
	Attendees    []string `json:"attendees"`
	Owner        string   `json:"owner"`
	Repo         string   `json:"repo"`
	State        string   `json:"state"`
	PullNumber   int      `json:"pull_number"`
	IssueNumber  int      `json:"issue_number"`
	Title        string   `json:"title"`
	Labels       []string `json:"labels"`
	PageID       string   `json:"page_id"`
	BlockID      string   `json:"block_id"`
	Text         string   `json:"text"`
	TeamKey      string   `json:"team_key"`
	Limit        int      `json:"limit"`
	TeamID       string   `json:"team_id"`
	Priority     *int     `json:"priority"`
}

type connectorCall struct {
	method string
	path   string
	body   any
}

func (a connectorArguments) call(name string) (connectorCall, error) {
	if a.Repo == "." || a.Repo == ".." {
		return connectorCall{}, api.ErrInvalid
	}
	q := url.Values{}
	if a.MaxResults > 0 {
		q.Set("maxResults", strconv.Itoa(a.MaxResults))
	}
	const messages = "/gmail/v1/users/me/messages"
	const events = "/calendar/v3/calendars/primary/events"
	repository := "/repos/" + a.Owner + "/" + a.Repo
	switch name {
	case "gmail_list_messages":
		if a.Query != "" {
			q.Set("q", a.Query)
		}
		return connectorGet(messages, q), nil
	case "gmail_get_message":
		return connectorGet(messages+"/"+a.MessageID, nil), nil
	case "gmail_send_message":
		if strings.IndexFunc(a.To+a.Subject, unicode.IsControl) != -1 {
			return connectorCall{}, api.ErrInvalid
		}
		addrs, err := mail.ParseAddressList(a.To)
		if err != nil || len(addrs) > 100 {
			return connectorCall{}, api.ErrInvalid
		}
		recipients := make([]string, 0, len(addrs))
		for _, addr := range addrs {
			recipients = append(recipients, addr.String())
		}
		message := "To: " + strings.Join(recipients, ", ") + "\r\nSubject: " + mime.QEncoding.Encode("utf-8", a.Subject) + "\r\nMIME-Version: 1.0\r\nContent-Type: text/plain; charset=UTF-8\r\nContent-Transfer-Encoding: 8bit\r\n\r\n" + strings.ReplaceAll(strings.ReplaceAll(a.Body, "\r\n", "\n"), "\n", "\r\n")
		body := map[string]string{"raw": base64.RawURLEncoding.EncodeToString([]byte(message))}
		if a.ThreadID != "" {
			body["threadId"] = a.ThreadID
		}
		return connectorCall{http.MethodPost, messages + "/send", body}, nil
	case "gcal_list_events":
		minTime, err1 := time.Parse(time.RFC3339, a.TimeMin)
		maxTime, err2 := time.Parse(time.RFC3339, a.TimeMax)
		if (a.TimeMin != "" && err1 != nil) || (a.TimeMax != "" && err2 != nil) || (!minTime.IsZero() && !maxTime.IsZero() && !maxTime.After(minTime)) {
			return connectorCall{}, api.ErrInvalid
		}
		if a.TimeMin != "" {
			q.Set("timeMin", a.TimeMin)
		}
		if a.TimeMax != "" {
			q.Set("timeMax", a.TimeMax)
		}
		return connectorGet(events, q), nil
	case "gcal_create_event":
		key, layout := "dateTime", time.RFC3339
		if len(a.Start) == len(time.DateOnly) {
			key, layout = "date", time.DateOnly
		}
		start, err1 := time.Parse(layout, a.Start)
		end, err2 := time.Parse(layout, a.End)
		if err1 != nil || err2 != nil || !end.After(start) {
			return connectorCall{}, api.ErrInvalid
		}
		body := map[string]any{"summary": a.Summary, "start": map[string]string{key: a.Start}, "end": map[string]string{key: a.End}}
		if a.Description != "" {
			body["description"] = a.Description
		}
		if len(a.Attendees) > 0 {
			var attendees []map[string]string
			for _, email := range a.Attendees {
				addr, err := mail.ParseAddress(email)
				if err != nil || addr.Address != email || strings.IndexFunc(email, unicode.IsControl) != -1 {
					return connectorCall{}, api.ErrInvalid
				}
				attendees = append(attendees, map[string]string{"email": email})
			}
			body["attendees"] = attendees
		}
		return connectorCall{http.MethodPost, events, body}, nil
	case "github_list_issues":
		if a.State != "" {
			q.Set("state", a.State)
		}
		return connectorGet(repository+"/issues", q), nil
	case "github_get_pr":
		return connectorGet(repository+"/pulls/"+strconv.Itoa(a.PullNumber), nil), nil
	case "github_create_issue":
		body := map[string]any{"title": a.Title}
		if a.Body != "" {
			body["body"] = a.Body
		}
		if a.Labels != nil {
			body["labels"] = a.Labels
		}
		return connectorCall{http.MethodPost, repository + "/issues", body}, nil
	case "github_comment_pr":
		return connectorCall{http.MethodPost, repository + "/issues/" + strconv.Itoa(a.IssueNumber) + "/comments", map[string]string{"body": a.Body}}, nil
	case "notion_search":
		return connectorCall{http.MethodPost, "/v1/search", map[string]string{"query": a.Query}}, nil
	case "notion_get_page":
		return connectorGet("/v1/pages/"+a.PageID, nil), nil
	case "notion_append_block":
		richText := []any{map[string]any{"type": "text", "text": map[string]string{"content": a.Text}}}
		paragraph := map[string]any{"object": "block", "type": "paragraph", "paragraph": map[string]any{"rich_text": richText}}
		return connectorCall{http.MethodPatch, "/v1/blocks/" + a.BlockID + "/children", map[string]any{"children": []any{paragraph}}}, nil
	case "linear_list_issues":
		if a.Limit == 0 {
			a.Limit = 25
		}
		vars := map[string]any{"first": a.Limit}
		if a.TeamKey != "" {
			vars["filter"] = map[string]any{"team": map[string]any{"key": map[string]string{"eq": a.TeamKey}}}
		}
		return linearCall("query($first:Int!, $filter:IssueFilter){issues(first:$first, filter:$filter){nodes{id identifier title url} pageInfo{hasNextPage endCursor}}}", vars), nil
	case "linear_create_issue":
		input := map[string]any{"teamId": a.TeamID, "title": a.Title}
		if a.Description != "" {
			input["description"] = a.Description
		}
		if a.Priority != nil {
			input["priority"] = *a.Priority
		}
		return linearCall("mutation($input:IssueCreateInput!){issueCreate(input:$input){success issue{id identifier title url}}}", map[string]any{"input": input}), nil
	default:
		return connectorCall{}, api.ErrForbidden
	}
}

func connectorGet(path string, query url.Values) connectorCall {
	if len(query) > 0 {
		path += "?" + query.Encode()
	}
	return connectorCall{method: http.MethodGet, path: path}
}
func linearCall(query string, variables map[string]any) connectorCall {
	return connectorCall{http.MethodPost, "/graphql", map[string]any{"query": query, "variables": variables}}
}

func (c *Tools) invoke(ctx context.Context, owner api.Scope, tool connectorTool, raw string) (json.RawMessage, error) {
	var a connectorArguments
	if len(raw) > 128<<10 || c.schemas.Validate(tool.definition, []byte(raw)) != nil || json.Unmarshal([]byte(raw), &a) != nil {
		return nil, api.ErrInvalid
	}
	call, err := a.call(tool.definition.Name)
	if err != nil {
		return nil, err
	}
	if a.AccountLabel != nil && *a.AccountLabel != "" && !authn.ValidLoginID(*a.AccountLabel, 160) {
		return nil, api.ErrInvalid
	}
	req, err := c.leaseRequest(ctx, owner, tool, a)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", api.ErrToolNotDispatched, err)
	}
	var result json.RawMessage
	var leasedCredential bool
	err = c.leases.WithToken(ctx, req, func(leased context.Context, token []byte) error {
		leasedCredential = true
		var err error
		result, err = c.send(leased, tool, call, token)
		return err
	})
	if err != nil && !leasedCredential {
		return nil, fmt.Errorf("%w: %w", api.ErrToolNotDispatched, err)
	}
	return result, err
}

func (c *Tools) send(ctx context.Context, tool connectorTool, call connectorCall, token []byte) (json.RawMessage, error) {
	p := c.providers[tool.provider]
	var body io.Reader
	if call.body != nil {
		data, err := json.Marshal(call.body)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", api.ErrToolNotDispatched, api.ErrInvalid)
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, call.method, strings.TrimRight(p.BaseURL, "/")+call.path, body)
	if err != nil || !validConnectorToken(string(token)) {
		return nil, fmt.Errorf("%w: invalid connector request", api.ErrToolNotDispatched)
	}
	req.Header.Set("Authorization", "Bearer "+string(token))
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if p.Provider == "notion" {
		req.Header.Set("Notion-Version", "2022-06-28")
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("%w: %w", api.ErrToolNotDispatched, err)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("connector provider unavailable")
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("connector provider returned HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, connectorResponseLimit+1))
	if err != nil || len(data) > connectorResponseLimit || !safeConnectorJSON(data, string(token), p.secret) {
		return nil, errors.New("invalid connector response")
	}
	if p.Provider == "linear" {
		var reply struct {
			Data struct {
				Issues      *struct{ Nodes []json.RawMessage }
				IssueCreate struct{ Success bool }
			} `json:"data"`
			Errors []json.RawMessage `json:"errors"`
		}
		if json.Unmarshal(data, &reply) != nil || len(reply.Errors) != 0 ||
			tool.effect == api.ExternalMutation && !reply.Data.IssueCreate.Success ||
			tool.effect == api.ReadOnly && (reply.Data.Issues == nil || reply.Data.Issues.Nodes == nil) {
			return nil, errors.New("connector provider rejected GraphQL operation")
		}
	}
	return data, nil
}

// Examine decoded strings so JSON escaping cannot disguise an echoed secret.
// Provider error bodies never leave the transport.
func safeConnectorJSON(data []byte, token, secret string) bool {
	if bytes.Contains(data, []byte(token)) || secret != "" && bytes.Contains(data, []byte(secret)) || !json.Valid(data) {
		return false
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	for {
		value, err := dec.Token()
		if err != nil {
			return err == io.EOF
		}
		s, ok := value.(string)
		if !ok {
			continue
		}
		if strings.Contains(s, token) || secret != "" && strings.Contains(s, secret) {
			return false
		}
		// In valid JSON only an object key is followed by a colon.
		remaining := bytes.TrimLeft(data[dec.InputOffset():], " \t\r\n")
		if len(remaining) == 0 || remaining[0] != ':' {
			continue
		}
		switch strings.ToLower(s) {
		case "access_token", "refresh_token", "client_secret", "channel_secret", "authorization":
			return false
		}
	}
}

// WithInboxApproval constrains every dispatch in this context to the approved
// product and account, including calls issued after a checkpoint.
func WithInboxApproval(ctx context.Context, target, account string) context.Context {
	return context.WithValue(ctx, inboxConnectorKey{}, inboxConnector{target, account})
}

func InboxTools(allowed []string, target string) []string {
	names := []string{}
	for _, tool := range connectorCatalog {
		if tool.matchesTarget(target) && slices.Contains(allowed, tool.definition.Name) {
			names = append(names, tool.definition.Name)
		}
	}
	return names
}

func (c *Tools) Definitions() []providers.ToolDefinition {
	var defs []providers.ToolDefinition
	for _, tool := range c.enabled() {
		defs = append(defs, tool.definition)
	}
	return defs
}

func (c *Tools) Descriptors() []tools.Descriptor {
	var out []tools.Descriptor
	for _, tool := range c.enabled() {
		out = append(out, tools.Descriptor{Name: tool.definition.Name, Summary: tool.definition.Description, SideEffectClass: tool.effect})
	}
	return out
}

func (c *Tools) Effect(name string) (api.SideEffectClass, error) {
	if op, ok := c.lookup(name); ok {
		return op.effect, nil
	}
	return api.ExternalMutation, api.ErrForbidden
}

func (c *Tools) Invoke(ctx context.Context, owner api.Scope, call providers.ToolCall) (json.RawMessage, error) {
	if op, ok := c.lookup(call.Name); ok {
		return c.invoke(ctx, owner, op, call.Arguments)
	}
	return nil, api.ErrForbidden
}
