package browserflow

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api/skillbundle"
)

var (
	errInvalid   = errors.New("invalid browser workflow")
	hex64        = regexp.MustCompile(`^[0-9a-f]{64}$`)
	idPattern    = regexp.MustCompile(`^[A-Za-z0-9_:.~-]{1,256}$`)
	labelPattern = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`)
	segment      = regexp.MustCompile(`^(?:[A-Za-z0-9._~-]{1,96}|:id)$`)
	mimePattern  = regexp.MustCompile(`^[a-zA-Z0-9.+_-]+/[a-zA-Z0-9.+_-]+$`)
	screenshot   = regexp.MustCompile(`^\.lamp/drift/[a-f0-9]{64}\.png$`)
	sensitive    = regexp.MustCompile(`(?i)(?:authorization|bearer[ :]|cookie|csrf|xsrf|session[_-]?id|api[_-]?key|password|passwd|access[_-]?token|refresh[_-]?token|secret|(?:^|[^a-z])(?:token|sid|auth)(?:[^a-z]|$)|eyJ[A-Za-z0-9_-]{10,}|[A-Za-z0-9_-]{40,}|[^\s]+@[^\s]+\.[^\s]+)`)
	cssPart      = regexp.MustCompile(`^(?:[a-zA-Z][a-zA-Z0-9-]*)?(?:[.#][a-zA-Z0-9_-]+|\[(?:data-testid|data-qa|id|name)=("[a-zA-Z0-9_. -]+"|'[a-zA-Z0-9_. -]+'|[a-zA-Z0-9_.-]+)\])*(?::nth-(?:of-type|child)\([1-9][0-9]{0,3}\))?$`)
	traceRef     = regexp.MustCompile(`^@e[1-9][0-9]{0,3}$`)
)

func TraceID(runID, sessionID, agentID string, version int, op string) string {
	sum := sha256.Sum256([]byte(strings.Join([]string{runID, sessionID, agentID, strconv.Itoa(version), op}, ":")))
	return hex.EncodeToString(sum[:])
}

func HashValue(runID, value string) string {
	sum := sha256.Sum256([]byte("lamp.browser.input.v1\x00" + runID + "\x00" + value))
	return hex.EncodeToString(sum[:])
}

func ValidKey(key string) bool {
	switch key {
	case "Enter", "Tab", "Escape", "Space", "ArrowUp", "ArrowDown", "ArrowLeft", "ArrowRight":
		return true
	}
	return false
}

// Only a dedicated local test portal may use a literal loopback address.
// Deployed guests also enforce the deployment's network policy at execution.
func ValidDomain(d string) bool {
	if len(d) > 253 || d == "" || sensitive.MatchString(d) {
		return false
	}
	if strings.HasPrefix(d, "127.0.0.1:") {
		port := strings.TrimPrefix(d, "127.0.0.1:")
		n, e := strconv.Atoi(port)
		return e == nil && n > 0 && n <= 65535 && strconv.Itoa(n) == port
	}
	if net.ParseIP(d) != nil || !strings.Contains(d, ".") {
		return false
	}
	labels := strings.Split(d, ".")
	for _, part := range labels {
		if !labelPattern.MatchString(part) {
			return false
		}
	}
	tld := labels[len(labels)-1]
	return tld[0] >= 'a' && tld[0] <= 'z' && tld != "localhost" && tld != "local" && tld != "internal"
}

func ValidURL(raw, domain string) bool {
	if len(raw) > 1024 || !ValidDomain(domain) || strings.ContainsAny(raw, "?#%\\") || sensitive.MatchString(raw) {
		return false
	}
	u, err := url.Parse(raw)
	if err != nil || u.Opaque != "" || u.Host != domain || u.User != nil || u.RawPath != "" {
		return false
	}
	if u.Scheme != "https" && !(u.Scheme == "http" && strings.HasPrefix(domain, "127.0.0.1:")) {
		return false
	}
	if strings.Contains(u.Path, "//") {
		return false
	}
	for _, part := range strings.Split(strings.Trim(u.Path, "/"), "/") {
		if part != "" && (part == "." || part == ".." || !segment.MatchString(part)) {
			return false
		}
	}
	return true
}

func safeText(s string, n int) bool {
	return len(s) <= n && utf8.ValidString(s) && strings.IndexFunc(s, unicode.IsControl) < 0 && !strings.ContainsAny(s, "<>") && !strings.Contains(s, "://") && !sensitive.MatchString(s)
}

func (b SelectorBundle) valid() bool {
	for _, ratio := range b.BBoxRatio {
		if math.IsNaN(ratio) || ratio < 0 || ratio > 1 {
			return false
		}
	}
	if b.BBoxRatio != [4]float64{} && (b.BBoxRatio[2] <= 0 || b.BBoxRatio[3] <= 0 || b.BBoxRatio[0]+b.BBoxRatio[2] > 1.00001 || b.BBoxRatio[1]+b.BBoxRatio[3] > 1.00001) {
		return false
	}
	for _, v := range []string{b.Role, b.Name, b.TestID, b.QA, b.ID, b.FieldName, b.Label, b.Text} {
		if !safeText(v, 256) {
			return false
		}
	}
	if b.CSS != "" {
		if len(b.CSS) > 512 || sensitive.MatchString(b.CSS) {
			return false
		}
		for _, v := range strings.Split(b.CSS, ">") {
			v = strings.TrimSpace(v)
			if v == "" || !cssPart.MatchString(v) {
				return false
			}
		}
	}
	return true
}

func (b SelectorBundle) anchored() bool {
	return b.Role != "" && b.Name != "" || b.TestID != "" || b.QA != "" || b.ID != "" || b.FieldName != "" || b.Label != "" || b.Text != "" || b.CSS != ""
}

func (p PostCondition) valid(d string) bool {
	if p.URLPattern != "" && !ValidURL(p.URLPattern, d) {
		return false
	}
	if p.Status != 0 && (p.Status < 100 || p.Status > 599) {
		return false
	}
	if p.Landmark != nil && (!p.Landmark.valid() || !p.Landmark.anchored()) {
		return false
	}
	return p.Landmark != nil || p.Status != 0 || p.URLPattern != ""
}

func validAction(action, raw, d, key string, b SelectorBundle) bool {
	if !ValidDomain(d) || !b.valid() || (raw != "" && !ValidURL(raw, d)) || action != "press" && key != "" {
		return false
	}
	switch action {
	case "navigate":
		return raw != "" && !strings.Contains(raw, "/:id")
	case "click", "fill", "select", "download", "extract":
		return b.anchored()
	case "press":
		return ValidKey(key)
	}
	return false
}

func (a BrowserActionTrace) Validate() error {
	valid := validAction(a.Action, a.URL, a.TargetDomain, a.Key, a.Selector)
	if a.Contextual || a.Action == "hover" || a.Action == "scroll" {
		valid = ValidDomain(a.TargetDomain) && a.Selector.valid() && a.URL == "" && (a.Action == "press" && ValidKey(a.Key) || a.Key == "" && slices.Contains([]string{"click", "fill", "select", "hover", "scroll"}, a.Action))
	}
	if !hex64.MatchString(a.TraceID) || !idPattern.MatchString(a.RunID) || !idPattern.MatchString(a.SessionID) || !idPattern.MatchString(a.OperationID) ||
		a.Step < 1 || a.Step > 10000 || a.DurationMS < 0 || a.DurationMS > 86400000 || len(a.CorrelatedNetworkCalls) > 32 ||
		!valid || a.Ref != "" && !traceRef.MatchString(a.Ref) || (a.Success || a.PostCondition != (PostCondition{})) && !a.PostCondition.valid(a.TargetDomain) {
		return errInvalid
	}
	if a.ValueHash != "" && (!hex64.MatchString(a.ValueHash) || (a.Action != "fill" && a.Action != "select")) {
		return errInvalid
	}
	for _, call := range a.CorrelatedNetworkCalls {
		u, err := url.Parse(call.URLTemplate)
		if err != nil || !ValidURL(call.URLTemplate, u.Host) || call.Status < 100 || call.Status > 599 || !slices.Contains([]string{"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"}, call.Method) ||
			call.ContentType != "" && (len(call.ContentType) > 128 || !mimePattern.MatchString(call.ContentType) || sensitive.MatchString(call.ContentType)) {
			return errInvalid
		}
	}
	return nil
}

func (r Receipt) Validate() error {
	if r.OperationID != "" && !idPattern.MatchString(r.OperationID) || !skillbundle.ValidDigest(r.Digest) || r.DurationMS < 0 || r.DurationMS > 86400000 || r.CompletedSteps < 0 || r.CompletedSteps > 32 ||
		!safeText(r.DOMHint, 256) || r.ScreenshotPath != "" && !screenshot.MatchString(r.ScreenshotPath) || len(r.Trace) > r.CompletedSteps {
		return errInvalid
	}
	if r.CurrentURL != "" {
		u, err := url.Parse(r.CurrentURL)
		if err != nil || !ValidURL(r.CurrentURL, u.Host) {
			return errInvalid
		}
	}
	switch r.Outcome {
	case FastSuccess:
		if r.ActionUnconfirmed || r.CompletedSteps < 4 || r.FailedStep != 0 || r.DOMHint != "" || r.ScreenshotPath != "" {
			return errInvalid
		}
	case DOMDriftFallback:
		if r.FailedStep != r.CompletedSteps+1 || r.FailedStep > 32 {
			return errInvalid
		}
	default:
		return errInvalid
	}
	for _, a := range r.Trace {
		if !a.Success || a.Validate() != nil {
			return errInvalid
		}
	}
	return nil
}

// JSON member names must be unambiguous, including escaped duplicates. A
// bounded walk also rejects a second document before any data is interpreted.
func strict(raw []byte, out any) error {
	if len(raw) == 0 || len(raw) > 256<<10 || !utf8.Valid(raw) {
		return errInvalid
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	var walk func(int) bool
	walk = func(depth int) bool {
		if depth > 14 {
			return false
		}
		token, err := d.Token()
		if err != nil {
			return false
		}
		switch token {
		case json.Delim('{'):
			seen := map[string]bool{}
			for d.More() {
				key, err := d.Token()
				name, ok := key.(string)
				if err != nil || !ok || seen[name] || !walk(depth+1) {
					return false
				}
				seen[name] = true
			}
		case json.Delim('['):
			for d.More() {
				if !walk(depth + 1) {
					return false
				}
			}
		default:
			return true
		}
		_, err = d.Token()
		return err == nil
	}
	if !walk(0) {
		return errInvalid
	}
	if _, err := d.Token(); err != io.EOF {
		return errInvalid
	}
	d = json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(out) != nil {
		return errInvalid
	}
	return nil
}

func ParseManifest(raw []byte) (Manifest, error) {
	var m Manifest
	if strict(raw, &m) != nil || m.Validate() != nil {
		return Manifest{}, errInvalid
	}
	return m, nil
}

type inputSpec struct {
	Type      string `json:"type"`
	Format    string `json:"format"`
	MaxLength int    `json:"maxLength,omitempty"`
}
type objectSchema struct {
	Type       string               `json:"type"`
	Additional *bool                `json:"additionalProperties"`
	Required   []string             `json:"required"`
	Properties map[string]inputSpec `json:"properties"`
}

var (
	slotName = regexp.MustCompile(`^[a-z][a-z0-9_]{0,47}$`)
	quarter  = regexp.MustCompile(`^[0-9]{4}-Q[1-4]$`)
	itemID   = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)
)

func (m Manifest) schema() (objectSchema, error) {
	var s objectSchema
	if len(m.InputSchema) > 16384 || strict(m.InputSchema, &s) != nil || s.Type != "object" || s.Additional == nil || *s.Additional || s.Properties == nil ||
		len(s.Required) != len(s.Properties) || len(s.Properties) > 32 {
		return s, errInvalid
	}
	for name, spec := range s.Properties {
		if !slotName.MatchString(name) || sensitive.MatchString(name) || !slices.Contains(s.Required, name) || spec.Type != "string" ||
			spec.MaxLength < 0 || spec.MaxLength > 512 || !slices.Contains([]string{"quarter", "date", "query", "id", "filter"}, spec.Format) {
			return s, errInvalid
		}
	}
	return s, nil
}

func (m Manifest) Validate() error {
	if !skillbundle.ValidName(m.Name) || sensitive.MatchString(m.Name) || m.SkillKind != Kind || len(m.TargetDomains) != 1 || !ValidDomain(m.TargetDomains[0]) ||
		!m.FallbackOnDrift || len(m.Steps) < 4 || len(m.Steps) > 32 || len(m.SourceTraceIDs) != len(m.Steps) ||
		m.SourceTokens < 0 || m.SourceTokens > 100000000 || m.SourceDurationMS < 0 || m.SourceDurationMS > 86400000 {
		return errInvalid
	}
	sch, err := m.schema()
	if err != nil {
		return err
	}
	used := map[string]bool{}
	for i, s := range m.Steps {
		if !hex64.MatchString(m.SourceTraceIDs[i]) || slices.Contains(m.SourceTraceIDs[:i], m.SourceTraceIDs[i]) ||
			!validAction(s.Action, s.URL, m.TargetDomains[0], s.Key, s.Selector) || !s.PostCondition.valid(m.TargetDomains[0]) || s.PostCondition.Status >= 400 {
			return errInvalid
		}
		switch s.Action {
		case "fill", "select":
			if _, ok := sch.Properties[s.Parameter]; !ok {
				return errInvalid
			}
			used[s.Parameter] = true
		default:
			if s.Parameter != "" {
				return errInvalid
			}
		}
	}
	if len(used) != len(sch.Properties) {
		return errInvalid
	}
	return nil
}

func ValidateInputs(m Manifest, raw []byte) (map[string]string, error) {
	if m.Validate() != nil || len(raw) > 64<<10 {
		return nil, errInvalid
	}
	sch, _ := m.schema()
	var values map[string]string
	if strict(raw, &values) != nil || values == nil || len(values) != len(sch.Properties) {
		return nil, errInvalid
	}
	for name, p := range sch.Properties {
		if ValidateInputValue(p.Format, values[name], p.MaxLength) != nil {
			return nil, errInvalid
		}
	}
	return values, nil
}

// ValidateInputValue checks a single demonstration against the same rules as
// replay. A partial repair has no access to values from the original prefix.
// Execution must use ValidateInputs to check the entire object and its keys.
func ValidateInputValue(format, value string, maxLength int) error {
	if maxLength == 0 {
		maxLength = 512
	}
	if maxLength < 1 || maxLength > 512 || strings.TrimSpace(value) == "" ||
		utf8.RuneCountInString(value) > maxLength || !safeText(value, 2048) {
		return errInvalid
	}
	switch format {
	case "quarter":
		if !quarter.MatchString(value) {
			return errInvalid
		}
	case "date":
		if _, err := time.Parse("2006-01-02", value); err != nil {
			return errInvalid
		}
	case "id":
		if !itemID.MatchString(value) {
			return errInvalid
		}
	case "query", "filter":
	default:
		return errInvalid
	}
	return nil
}
