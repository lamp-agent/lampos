package recorder

import (
	"encoding/json"
	"net/url"
	"regexp"
	"strings"
	"unicode"

	flow "github.com/lamp-agent/lampos/api/browserflow"
)

var (
	pathLiteral   = regexp.MustCompile(`^[a-zA-Z][a-zA-Z._~-]{0,39}$|^v[0-9]{1,2}$`)
	unsafeLiteral = regexp.MustCompile(`(?i)(pass(word|wd)?|secret|csrf|xsrf|token|cookie|session|bearer|authorization|api[_-]?key|signature|credential|otp|private[_-]?key|access[_-]?key|auth[_-]?code|credit[_-]?card)`)
	anchorName    = regexp.MustCompile(`^[\p{L}\p{N}][\p{L}\p{N} ._()/-]{0,79}$`)
	attrName      = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_-]{0,63}$`)
	cssPath       = regexp.MustCompile(`^[a-z]+[a-z0-9-]*:nth-of-type\([1-9][0-9]{0,3}\)( > [a-z]+[a-z0-9-]*:nth-of-type\([1-9][0-9]{0,3}\)){0,4}$`)
)

// URLTemplate discards query/fragment and replaces varying path segments.
// A scheme, host or path that cannot be represented safely is not evidence.
func URLTemplate(raw string) (domain, template string) {
	if len(raw) > 8192 {
		return "", ""
	}
	u, err := url.Parse(raw)
	if err != nil || u.User != nil || u.Opaque != "" {
		return "", ""
	}
	domain = strings.ToLower(u.Host)
	if !flow.ValidDomain(domain) || (u.Scheme != "https" && !(u.Scheme == "http" && u.Hostname() == "127.0.0.1" && u.Port() != "")) {
		return "", ""
	}
	parts := strings.Split(strings.TrimPrefix(u.EscapedPath(), "/"), "/")
	if len(parts) > 32 {
		return "", ""
	}
	redactNext := false
	for i, part := range parts {
		if part == "." || part == ".." || part == "" && i < len(parts)-1 {
			return "", ""
		}
		if part == "" {
			continue
		}
		sensitive := unsafeLiteral.MatchString(part)
		if redactNext || sensitive || !pathLiteral.MatchString(part) {
			parts[i] = ":id"
		}
		redactNext = sensitive
	}
	template = u.Scheme + "://" + domain + "/" + strings.Join(parts, "/")
	if !flow.ValidURL(template, domain) {
		return "", ""
	}
	return domain, template
}

// Selector returns a bounded allowlist projection. Do not keep caller CSS,
// extracted page contents, form values or arbitrary DOM attributes.
func Selector(in flow.SelectorBundle, action, value string) flow.SelectorBundle {
	safe := func(s string, pattern *regexp.Regexp) string {
		s = strings.Join(strings.Fields(s), " ")
		if !pattern.MatchString(s) || unsafeLiteral.MatchString(s) || value != "" && strings.Contains(strings.ToLower(s), strings.ToLower(value)) {
			return ""
		}
		return s
	}
	out := flow.SelectorBundle{Role: safe(in.Role, attrName), Name: safe(in.Name, anchorName), TestID: safe(in.TestID, attrName), QA: safe(in.QA, attrName), ID: safe(in.ID, attrName), FieldName: safe(in.FieldName, attrName), Label: safe(in.Label, anchorName), BBoxRatio: in.BBoxRatio}
	if action == "click" || action == "download" {
		out.Text = safe(in.Text, anchorName)
	}
	if cssPath.MatchString(in.CSS) && len(in.CSS) <= 192 {
		out.CSS = in.CSS
	}
	return out
}

type pendingCall struct{ method, domain, template string }

// RedactInputEchoes removes input reflected by a later button or route.
// Match whole values and word spans by their run-scoped digest. The journal
// never needs a plaintext input cache, even after restoring the workspace.
func RedactInputEchoes(t *flow.BrowserActionTrace, prior []flow.BrowserActionTrace) {
	values := map[string]bool{}
	for _, row := range prior {
		if row.ValueHash != "" {
			values[row.ValueHash] = true
		}
	}
	if t.ValueHash != "" {
		values[t.ValueHash] = true
	}
	if len(values) == 0 {
		return
	}
	echo := func(s string) bool {
		if s == "" {
			return false
		}
		if values[flow.HashValue(t.RunID, s)] {
			return true
		}
		// Anchor lengths and path components are bounded before this pass.
		if len(s) > 256 {
			return true
		}
		starts := []int{0}
		for i, r := range s {
			if unicode.IsLetter(r) || unicode.IsNumber(r) {
				continue
			}
			for _, start := range starts {
				if start < i && values[flow.HashValue(t.RunID, s[start:i])] {
					return true
				}
			}
			starts = append(starts, i+len(string(r)))
		}
		for _, start := range starts {
			if start < len(s) && values[flow.HashValue(t.RunID, s[start:])] {
				return true
			}
		}
		return false
	}
	scrub := func(b *flow.SelectorBundle) {
		for _, v := range []*string{&b.Name, &b.TestID, &b.QA, &b.ID, &b.FieldName, &b.Label, &b.Text} {
			if echo(*v) {
				*v = ""
			}
		}
	}
	scrub(&t.Selector)
	if t.PostCondition.Landmark != nil {
		landmark := *t.PostCondition.Landmark
		scrub(&landmark)
		t.PostCondition.Landmark = &landmark
	}
	route := func(raw string) string {
		parts := strings.Split(raw, "/")
		for i := 3; i < len(parts); i++ {
			if echo(parts[i]) {
				parts[i] = ":id"
			}
		}
		return strings.Join(parts, "/")
	}
	t.URL = route(t.URL)
	t.PostCondition.URLPattern = route(t.PostCondition.URLPattern)
	for i := range t.CorrelatedNetworkCalls {
		c := &t.CorrelatedNetworkCalls[i]
		c.URLTemplate = route(c.URLTemplate)
	}
}

// Window is scoped to one action and one page socket. Only the narrow fields
// below are decoded. In particular, no request/response headers, parameter
// maps, cookies or response bodies are retained or queried.
type Window struct {
	pending   map[string]pendingCall
	completed []pendingCallResult
}
type pendingCallResult struct {
	domain string
	call   flow.NetworkCall
}

func (w *Window) Observe(raw []byte) {
	if len(w.completed) >= 8 || len(raw) > 256<<10 {
		return
	}
	var event struct {
		Method string
		Params struct {
			RequestID, Type string
			Request         struct{ URL, Method string }
			Response        struct {
				URL, MimeType string
				Status        int
			}
		}
	}
	if json.Unmarshal(raw, &event) != nil {
		return
	}
	p := event.Params
	if event.Method == "Network.loadingFailed" {
		delete(w.pending, p.RequestID)
		return
	}
	if (p.Type != "Fetch" && p.Type != "XHR") || len(p.RequestID) > 128 || p.RequestID == "" {
		return
	}
	switch event.Method {
	case "Network.requestWillBeSent":
		delete(w.pending, p.RequestID)
		if len(w.pending) >= 64 {
			return
		}
		switch p.Request.Method {
		case "GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS":
		default:
			return
		}
		domain, template := URLTemplate(p.Request.URL)
		if domain == "" {
			return
		}
		if w.pending == nil {
			w.pending = make(map[string]pendingCall)
		}
		w.pending[p.RequestID] = pendingCall{p.Request.Method, domain, template}
	case "Network.responseReceived":
		req, ok := w.pending[p.RequestID]
		delete(w.pending, p.RequestID)
		if !ok || p.Response.Status < 100 || p.Response.Status > 599 {
			return
		}
		domain, template := URLTemplate(p.Response.URL)
		if domain != req.domain || template != req.template {
			return
		}
		mime, _, _ := strings.Cut(strings.ToLower(p.Response.MimeType), ";")
		mime = strings.TrimSpace(mime)
		switch mime {
		case "application/json", "application/pdf", "application/octet-stream", "application/xml", "text/html", "text/plain", "text/csv", "text/xml", "application/zip", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet":
		default:
			mime = ""
		}
		call := flow.NetworkCall{Method: req.method, URLTemplate: template, ContentType: mime, Status: p.Response.Status}
		w.completed = append(w.completed, pendingCallResult{domain, call})
	}
}

func (w *Window) Calls(domain string) []flow.NetworkCall {
	var calls []flow.NetworkCall
	for _, r := range w.completed {
		if r.domain == domain {
			calls = append(calls, r.call)
		}
	}
	return calls
}

// Pending checks only requests started within this page's action window.
func (w *Window) Pending(domain string) bool {
	for _, request := range w.pending {
		if request.domain == domain {
			return true
		}
	}
	return false
}
