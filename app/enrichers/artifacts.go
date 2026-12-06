package enrichers

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"

	"github.com/lamp-agent/lampos/app/stream"
)

var safeID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,254}$`)

func isCallRef(id string) bool {
	return strings.HasPrefix(id, "call_") || strings.HasPrefix(id, "call-")
}
func validSession(s SessionContext) bool {
	return s.TenantID != "" && s.UserID != "" && safeID.MatchString(s.SessionID) && strings.HasPrefix(s.Authorization, "Bearer ") && len(s.Authorization) > 7 && !strings.ContainsAny(s.Authorization, "\r\n")
}

type gateway struct {
	origin string
	client *http.Client
}

func fixedURL(endpoint string) (*url.URL, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" || u.Scheme != "http" && u.Scheme != "https" || u.User != nil || u.Fragment != "" || u.RawQuery != "" || u.ForceQuery {
		return nil, errors.New("invalid configured RPC URL")
	}
	return u, nil
}
func noRedirect(client *http.Client) *http.Client {
	if client == nil {
		client = http.DefaultClient
	}
	c := *client
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &c
}
func newGateway(origin string, client *http.Client) (gateway, error) {
	u, e := fixedURL(origin)
	if e != nil {
		return gateway{}, e
	}
	if u.EscapedPath() != "" && u.EscapedPath() != "/" {
		return gateway{}, errors.New("gateway URL must be an origin")
	}
	return gateway{strings.TrimRight(origin, "/"), noRedirect(client)}, nil
}
func (g gateway) get(ctx context.Context, s SessionContext, path string, v any) error {
	return g.getLimit(ctx, s, path, v, 256<<10)
}
func (g gateway) getLimit(ctx context.Context, s SessionContext, path string, v any, max int64) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, g.origin+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", s.Authorization)
	return readJSONLimit(g.client, req, v, max)
}
func readJSON(client *http.Client, req *http.Request, v any) error {
	return readJSONLimit(client, req, v, 256<<10)
}
func readJSONLimit(client *http.Client, req *http.Request, v any, max int64) error {
	resp, err := client.Do(req)
	if err != nil {
		return errors.New("card RPC unavailable")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return errors.New("card resource unavailable")
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, max+1))
	if err != nil || int64(len(data)) > max {
		return errors.New("invalid card RPC reply")
	}
	return json.Unmarshal(data, v)
}
func resourcePath(s SessionContext, kind, id string) string {
	return "/v1/agent-api/sessions/" + url.PathEscape(s.SessionID) + "/" + kind + "/" + url.PathEscape(id)
}

type ArtifactMediaEnricher struct{ gateway gateway }

func (h ArtifactMediaEnricher) Enrich(ctx context.Context, t stream.ParsedTag, s SessionContext) (*UICardPayload, error) {
	if !safeID.MatchString(t.ID) {
		return nil, errors.New("invalid artifact reference")
	}
	path := resourcePath(s, "artifacts", t.ID)
	var ref struct {
		ID         string `json:"artifact_id"`
		MIME       string `json:"mime_type"`
		Size       *int64 `json:"size_bytes"`
		Width      int    `json:"width"`
		Height     int    `json:"height"`
		DurationMS int64  `json:"duration_ms"`
	}
	if err := h.gateway.get(ctx, s, path, &ref); err != nil {
		return nil, err
	}
	if ref.ID != t.ID || ref.Size == nil || *ref.Size < 0 {
		return nil, errors.New("invalid artifact metadata")
	}
	component := t.MediaKind
	props := map[string]any{"artifact_id": ref.ID, "mime_type": ref.MIME, "size_bytes": *ref.Size, "title": safeText(t.Title), "caption": safeText(t.Caption), "access_path": "/bff" + strings.Replace(path, "/v1/agent-api/", "/v1/", 1) + "/access"}
	switch t.Kind {
	case "media":
		if !mediaTypeMatches(t.MediaKind, ref.MIME) {
			return nil, errors.New("unsupported media type")
		}
		props["kind"] = t.MediaKind
		if t.MediaKind != "audio" && ref.Width > 0 && ref.Width <= 1<<24 && ref.Height > 0 && ref.Height <= 1<<24 {
			props["width"], props["height"] = ref.Width, ref.Height
		}
		if t.MediaKind != "image" && ref.DurationMS > 0 {
			props["duration_ms"] = ref.DurationMS
		}
	case "file":
		component = "file"
		if t.Format == "pdf" {
			component = "pdf"
		}
		if !fileTypeMatches(t.Format, ref.MIME) {
			return nil, errors.New("file type mismatch")
		}
		props["format"] = t.Format
	default:
		return nil, errors.New("unknown artifact tag")
	}
	return &UICardPayload{component, props}, nil
}
func mediaTypeMatches(kind, mime string) bool {
	switch mime {
	case "image/png", "image/jpeg", "image/webp", "image/gif", "image/avif":
		return kind == "image"
	case "video/mp4", "video/webm", "video/ogg", "video/quicktime":
		return kind == "video"
	case "audio/mpeg", "audio/mp4", "audio/wav", "audio/x-wav", "audio/webm", "audio/ogg", "audio/flac", "audio/aac":
		return kind == "audio"
	}
	return false
}
func fileTypeMatches(format, mime string) bool {
	switch format {
	case "pdf":
		return mime == "application/pdf"
	case "csv":
		return mime == "text/csv"
	case "xlsx":
		return mime == "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
	case "zip":
		return mime == "application/zip" || mime == "application/x-zip-compressed"
	}
	return false
}

type ToolResultCardEnricher struct{ gateway gateway }

func (h ToolResultCardEnricher) Enrich(ctx context.Context, t stream.ParsedTag, s SessionContext) (*UICardPayload, error) {
	if !safeID.MatchString(t.Ref) || !safeID.MatchString(s.RunID) {
		return nil, errors.New("invalid tool reference")
	}
	var reply struct {
		CallID string          `json:"call_id"`
		Name   string          `json:"tool_name"`
		Result json.RawMessage `json:"result"`
	}
	if err := h.gateway.get(ctx, s, resourcePath(s, "tool-results", t.Ref)+"?run_id="+url.QueryEscape(s.RunID), &reply); err != nil {
		return nil, err
	}
	if reply.CallID != t.Ref || reply.Name == "" || len(reply.Result) == 0 {
		return nil, errors.New("invalid tool result")
	}
	var result any
	d := json.NewDecoder(strings.NewReader(string(reply.Result)))
	d.UseNumber()
	if err := d.Decode(&result); err != nil {
		return nil, err
	}
	return &UICardPayload{"tool_result", map[string]any{"title": safeText(t.Title), "call_id": reply.CallID, "tool_name": reply.Name, "result": displayValue(result, 0)}}, nil
}

// Do not copy transient credentials or signed URLs found in tool output into
// the presentation cache. Only the authorized access endpoint mints media URLs.
func displayValue(v any, depth int) any {
	if depth > 24 {
		return "[omitted]"
	}
	switch x := v.(type) {
	case map[string]any:
		for k, value := range x {
			name := strings.ToLower(k)
			if strings.Contains(name, "token") || strings.Contains(name, "password") || strings.Contains(name, "secret") || strings.Contains(name, "credential") || strings.Contains(name, "signature") || name == "authorization" || name == "api_key" || name == "cookie" {
				delete(x, k)
				continue
			}
			x[k] = displayValue(value, depth+1)
		}
	case []any:
		for i := range x {
			x[i] = displayValue(x[i], depth+1)
		}
	case string:
		return safeText(x)
	}
	return v
}
func safeText(value string) string {
	if stream.HasTransientCredential(value) {
		return "[redacted]"
	}
	return value
}
