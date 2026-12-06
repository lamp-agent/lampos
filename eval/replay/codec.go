package replay

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval/harvester"
	"github.com/lamp-agent/lampos/providers"
)

var artifactURI = regexp.MustCompile(`artifact://([a-f0-9]{8}-[a-f0-9]{4}-8[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12})`)
var aliasID = regexp.MustCompile(`00000000-0000-8000-8000-[a-f0-9]{12}`)
var webURL = regexp.MustCompile(`https?://[^\s"'<>]+`)

// Trial artifacts are reissued to the new isolated owner. Bind only canonical
// artifact handles actually present in this request, retaining their ordering
// and repeated references. The underlying store still authorizes each read.
type resourceLinks struct{ toTape, fromTape *strings.Replacer }

func (v resourceLinks) save(b []byte) []byte {
	if v.toTape == nil {
		return b
	}
	return []byte(v.toTape.Replace(string(b)))
}
func (v resourceLinks) restore(b []byte) []byte {
	if v.fromTape == nil {
		return b
	}
	return []byte(v.fromTape.Replace(string(b)))
}

var resourceUUID = regexp.MustCompile(`^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$`)
var catalogUUID = regexp.MustCompile(`[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[89ab][a-f0-9]{3}-[a-f0-9]{12}`)

type boundResource struct{ id, name string }
type boundResourcesKey struct{}
type resourceCatalogKey struct{}

// WithResourceCatalog attaches a read-only index of handles obtained by the
// trial. Only IDs present in both the request and the index are rebound.
func WithResourceCatalog(ctx context.Context, catalog map[string]string) context.Context {
	return context.WithValue(ctx, resourceCatalogKey{}, catalog)
}

type timeBindingsKey struct{}
type ifcBoundaryKey struct{}

// BindIFCBoundary receives the private trial's nonce from the active tracker.
// A lookalike tag in a fixture, owner message or tool result has no authority.
func BindIFCBoundary(ctx context.Context, nonce string) context.Context {
	if nonce == "" || FromContext(ctx) == nil {
		return ctx
	}
	return context.WithValue(ctx, ifcBoundaryKey{}, nonce)
}

// Canonicalize only the two delimiters of a projected external data packet.
// Keep the content, source and all other text in the exact request digest.
// The live request and recorded model responses retain their original bytes.
func boundaryDigestInput(ctx context.Context, r providers.ChatRequest, data []byte) []byte {
	nonce, _ := ctx.Value(ifcBoundaryKey{}).(string)
	if len(nonce) != 32 || !bytes.Contains(data, []byte(nonce)) {
		return data
	}
	start := "<lamp_untrusted_data_" + nonce + " source=\""
	end := "\n</lamp_untrusted_data_" + nonce + ">"
	count := 0
	for _, msg := range r.Messages {
		if msg.TrustLevel != api.UntrustedExternal || msg.UntrustedSource == "" {
			continue
		}
		for _, part := range msg.Parts {
			if strings.HasPrefix(part.Text, start+msg.UntrustedSource+"\">\n") && strings.HasSuffix(part.Text, end) {
				count += 2
			}
		}
	}
	if count != bytes.Count(data, []byte(nonce)) {
		return data
	}
	// JSON encodes NUL as a Unicode escape, so no literal input can collide
	// with this digest-only marker.
	return bytes.ReplaceAll(data, []byte(nonce), []byte{0})
}

// BindTime marks a timestamp read from the private fixture's canonical state.
// Its role is included in the request digest, never inferred from user text.
func BindTime(ctx context.Context, t time.Time, stableName string) context.Context {
	if FromContext(ctx) == nil {
		return ctx
	}
	prior, _ := ctx.Value(timeBindingsKey{}).([]boundResource)
	curr := append(append([]boundResource(nil), prior...), boundResource{t.UTC().Format(time.RFC3339Nano), stableName})
	return context.WithValue(ctx, timeBindingsKey{}, curr)
}

// BindResource identifies a trial-private handle read from an authoritative
// repository. The name describes this resource's fixture role across trials.
// Unknown identifiers in user text remain part of the exact request hash.
func BindResource(ctx context.Context, id, stableName string) context.Context {
	if FromContext(ctx) == nil {
		return ctx
	}
	prior, _ := ctx.Value(boundResourcesKey{}).([]boundResource)
	resources := append(append([]boundResource(nil), prior...), boundResource{id, stableName})
	return context.WithValue(ctx, boundResourcesKey{}, resources)
}

func requestKey(ctx context.Context, r providers.ChatRequest) (string, resourceLinks, error) {
	var links resourceLinks
	defs, err := providers.CanonicalTools(r.Tools)
	if err != nil {
		return "", links, err
	}
	r.Tools = defs
	// Cache breakpoints affect the protocol but have json:"-" on Message.
	var breakpoints []int
	for i, m := range r.Messages {
		if m.CacheBreakpoint {
			breakpoints = append(breakpoints, i)
		}
	}
	raw, err := json.Marshal(struct {
		Request     providers.ChatRequest
		Breakpoints []int
	}{r, breakpoints})
	if err != nil || len(raw) > 16<<20 {
		return "", links, errors.New("invalid or oversized model request")
	}
	if aliasID.Match(raw) {
		return "", links, errors.New("reserved cassette resource alias in model request")
	}
	seen := make(map[string]string)
	aliases := make(map[string]string)
	var save, restore []string
	bind := func(id, alias string) error {
		if existing := seen[id]; existing != "" {
			if existing != alias {
				return errors.New("ambiguous cassette resource binding")
			}
			return nil
		}
		if aliases[alias] != "" {
			return errors.New("duplicate cassette resource alias")
		}
		seen[id], aliases[alias] = alias, id
		save = append(save, id, alias)
		restore = append(restore, alias, id)
		return nil
	}
	registered, _ := ctx.Value(boundResourcesKey{}).([]boundResource)
	if catalog, _ := ctx.Value(resourceCatalogKey{}).(map[string]string); len(catalog) > 0 {
		registered = append([]boundResource(nil), registered...)
		inCatalog := make(map[string]bool)
		for _, id := range catalogUUID.FindAllString(string(raw), -1) {
			if name, ok := catalog[id]; ok && !inCatalog[id] {
				registered = append(registered, boundResource{id, name})
				inCatalog[id] = true
			}
		}
	}
	for _, resource := range registered {
		if !resourceUUID.MatchString(resource.id) || resource.name == "" || len(resource.name) > 256 {
			return "", links, errors.New("invalid cassette resource binding")
		}
		if bytes.Contains(raw, []byte(resource.id)) {
			if err := bind(resource.id, "00000000-0000-8000-8000-f"+digest([]byte(resource.name))[:11]); err != nil {
				return "", links, err
			}
		}
	}
	ordinal := 0
	for _, msg := range r.Messages {
		if msg.Role != api.Tool {
			continue
		}
		for _, part := range msg.Parts {
			for _, match := range artifactURI.FindAllStringSubmatch(part.Text, -1) {
				id := match[1]
				if seen[id] != "" {
					continue
				}
				ordinal++
				if err := bind(id, fmt.Sprintf("00000000-0000-8000-8000-%012x", ordinal)); err != nil {
					return "", links, err
				}
			}
		}
	}
	if len(save) > 0 {
		links = resourceLinks{strings.NewReplacer(save...), strings.NewReplacer(restore...)}
	}
	keyData := boundaryDigestInput(ctx, r, links.save(raw))
	times, _ := ctx.Value(timeBindingsKey{}).([]boundResource)
	for _, v := range times {
		if v.name == "" || len(v.name) > 256 {
			return "", links, errors.New("invalid timestamp binding")
		}
		alias := []byte("lamp-cassette-time-" + digest([]byte(v.name)))
		if bytes.Contains(keyData, alias) {
			return "", links, errors.New("colliding timestamp binding")
		}
		keyData = bytes.ReplaceAll(keyData, []byte(v.id), alias)
	}
	return digest(keyData), links, nil
}

// An adapter may split a reference inside an argument or visible token. The
// UUID aliases have identical byte lengths, preserving every chunk boundary.
func restoreFragments(events []providers.ChatDelta, links resourceLinks, saving bool) {
	transform := links.fromTape
	if saving {
		transform = links.toTape
	}
	if transform == nil {
		return
	}
	streams := fragmentStreams(events)
	for _, fields := range streams {
		var joined strings.Builder
		for _, field := range fields {
			joined.WriteString(*field)
		}
		text := transform.Replace(joined.String())
		for _, field := range fields {
			n := len(*field)
			*field = text[:n]
			text = text[n:]
		}
	}
}

func fragmentStreams(events []providers.ChatDelta) map[string][]*string {
	streams := make(map[string][]*string)
	for i := range events {
		e := &events[i]
		if e.Text != "" {
			streams["text"] = append(streams["text"], &e.Text)
		}
		if e.PublicSummary != "" {
			streams["summary"] = append(streams["summary"], &e.PublicSummary)
		}
		for j := range e.Tools {
			d := &e.Tools[j]
			for name, s := range map[string]*string{"args": &d.Arguments, "id": &d.ID, "name": &d.Name} {
				if *s != "" {
					key := fmt.Sprintf("%s/%d", name, d.Index)
					streams[key] = append(streams[key], s)
				}
			}
		}
	}
	return streams
}

func configuredSecrets() []string {
	var values []string
	for _, item := range os.Environ() {
		name, value, _ := strings.Cut(item, "=")
		if len(value) < 4 {
			continue
		}
		name = strings.ToUpper(name)
		if strings.HasSuffix(name, "_TOKEN") || strings.HasSuffix(name, "_KEY") || strings.Contains(name, "PASSWORD") || strings.Contains(name, "SECRET") || strings.HasSuffix(name, "_DSN") {
			values = append(values, value)
		}
	}
	return values
}

var unsafeContent = errors.New("cassette refused sensitive response content")

func checkText(s string, secrets []string) error {
	for _, secret := range secrets {
		if strings.Contains(s, secret) {
			return unsafeContent
		}
	}
	// Allow plain public links and typed resource placeholders. The harvester
	// masks every URL; a credentialed link or query must still be rejected.
	text := webURL.ReplaceAllStringFunc(s, func(link string) string {
		u, err := url.Parse(link)
		if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return link
		}
		return strings.TrimPrefix(strings.TrimPrefix(link, "https://"), "http://")
	})
	text = aliasID.ReplaceAllString(text, "lamp-cassette-resource")
	text = strings.ReplaceAll(text, "artifact://lamp-cassette-resource", "lamp-cassette-resource")
	if harvester.RedactSecretsAndPII(text) != strings.TrimSpace(text) {
		return unsafeContent
	}
	return nil
}

func checkValue(v any, secrets []string) error {
	switch x := v.(type) {
	case string:
		return checkText(x, secrets)
	case []any:
		for _, child := range x {
			if err := checkValue(child, secrets); err != nil {
				return err
			}
		}
	case map[string]any:
		for k, child := range x {
			if err := checkText(k+"=private", nil); err != nil {
				return err
			}
			if err := checkValue(child, secrets); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkBodyText(s string, secrets []string) error {
	if err := checkText(s, secrets); err != nil {
		return err
	}
	if len(s) > 0 && (s[0] == '{' || s[0] == '[' || s[0] == '"') && json.Valid([]byte(s)) {
		var object any
		if err := json.Unmarshal([]byte(s), &object); err != nil {
			return unsafeContent
		}
		return checkValue(object, secrets)
	}
	return nil
}

func validateResponse(method string, raw []byte, secrets []string) error {
	if len(raw) == 0 || len(raw) > maxResponse || bytes.Equal(raw, []byte("null")) {
		return errors.New("invalid cassette payload")
	}
	checkCalls := func(calls []providers.ToolCall) error {
		for _, c := range calls {
			for _, s := range []string{c.ID, c.Name, c.Arguments} {
				if err := checkBodyText(s, secrets); err != nil {
					return err
				}
			}
		}
		return nil
	}
	switch method {
	case "complete":
		var r providers.ChatResult
		if err := strict(raw, &r); err != nil {
			return err
		}
		if len(r.Message.Parts) == 0 && len(r.Message.ToolCalls) == 0 && r.FinishReason == "" {
			return errors.New("empty chat recording")
		}
		for _, s := range []string{r.FinishReason, string(r.Message.Role), r.Message.ToolCallID} {
			if err := checkText(s, secrets); err != nil {
				return err
			}
		}
		var joined strings.Builder
		for _, p := range r.Message.Parts {
			if p.ImageURL != "" {
				return errors.New("cannot record raw model image output")
			}
			joined.WriteString(p.Text)
		}
		if err := checkBodyText(joined.String(), secrets); err != nil {
			return err
		}
		if err := r.Usage.ValidateAfter(providers.Usage{}); err != nil {
			return err
		}
		return checkCalls(r.Message.ToolCalls)
	case "stream":
		var events []providers.ChatDelta
		if err := strict(raw, &events); err != nil {
			return err
		}
		if len(events) == 0 || len(events) > maxDeltas {
			return errors.New("invalid number of provider events")
		}
		seen := providers.Usage{}
		for _, e := range events {
			if err := checkText(e.FinishReason, secrets); err != nil {
				return err
			}
			if e.Usage != nil {
				if err := e.Usage.ValidateAfter(seen); err != nil {
					return err
				}
				seen = *e.Usage
			}
			if err := checkCalls(e.ToolCalls); err != nil {
				return err
			}
			for _, d := range e.Tools {
				if d.Index < 0 || d.Index >= 1024 {
					return errors.New("invalid tool stream index")
				}
			}
		}
		for _, fields := range fragmentStreams(events) {
			var joined strings.Builder
			for _, s := range fields {
				joined.WriteString(*s)
			}
			if err := checkBodyText(joined.String(), secrets); err != nil {
				return err
			}
		}
		return nil
	default:
		return errors.New("unsupported cassette method")
	}
}

func strict(raw []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return errors.New("invalid cassette message")
	}
	return nil
}
