// Package extension validates declarative, tenant-scoped lamp extensions.
// Hosts must authorize the installation scope and each deployment destination
// separately. The document itself never establishes an identity or a grant.
package extension

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/santhosh-tekuri/jsonschema/v5"
	"gopkg.in/yaml.v3"
)

const MaxManifestBytes = 256 << 10

type Scope struct {
	TenantID string `json:"tenant_id"`
	AppID    string `json:"app_id,omitempty"`
	AgentID  string `json:"agent_id,omitempty"`
}

type Manifest struct {
	ID        string     `json:"id"`
	Version   string     `json:"version"`
	Tools     []Tool     `json:"tools,omitempty"`
	Enrichers []Enricher `json:"enrichers,omitempty"`
	Triggers  []Trigger  `json:"triggers,omitempty"`
}

type Tool struct {
	api.RemoteToolSpec
	Transform string `json:"transform,omitempty"`
}

type Enricher struct {
	Tag         string `json:"tag"`
	CardType    string `json:"card_type"`
	Type        string `json:"type"`
	Destination string `json:"destination"`
	Transform   string `json:"transform,omitempty"`
}

type Trigger struct {
	Source    string `json:"source"`
	Transform string `json:"transform"`
}

var (
	slug    = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)
	card    = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}$`)
	appID   = regexp.MustCompile(`^[a-z][a-z0-9-]{0,63}$`)
	wireKey = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)
	version = regexp.MustCompile(`^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[a-zA-Z0-9-]+(\.[a-zA-Z0-9-]+)*)?(\+[a-zA-Z0-9-]+(\.[a-zA-Z0-9-]+)*)?$`)
)

func (s Scope) Validate() error {
	if s.TenantID == "" || !utf8.ValidString(s.TenantID) || strings.TrimSpace(s.TenantID) != s.TenantID ||
		strings.IndexFunc(s.TenantID, unicode.IsControl) >= 0 || (s.AgentID == "") == (s.AppID == "") ||
		s.AgentID != "" && !api.ValidAgentID(s.AgentID) ||
		s.AppID != "" && (!appID.MatchString(s.AppID) || s.TenantID != "app."+s.AppID) {
		return fmt.Errorf("%w: extension scope", api.ErrInvalid)
	}
	return nil
}

func ValidID(id string) bool { return slug.MatchString(id) }

func validVersion(v string) bool {
	if len(v) > 64 || !version.MatchString(v) {
		return false
	}
	core, _, _ := strings.Cut(v, "+")
	_, pre, _ := strings.Cut(core, "-")
	for _, identifier := range strings.Split(pre, ".") {
		if len(identifier) > 1 && identifier[0] == '0' && strings.Trim(identifier, "0123456789") == "" {
			return false
		}
	}
	return true
}

func (m Manifest) Validate() error {
	count := len(m.Tools) + len(m.Enrichers) + len(m.Triggers)
	if !ValidID(m.ID) || !validVersion(m.Version) || count < 1 || count > 32 {
		return fmt.Errorf("%w: extension identity or contribution count", api.ErrInvalid)
	}
	if raw, err := json.Marshal(m); err != nil || len(raw) > MaxManifestBytes {
		return fmt.Errorf("%w: extension size or encoding", api.ErrInvalid)
	}
	names := make(map[string]bool)
	for i, t := range m.Tools {
		if names[t.Name] || api.ValidateRemoteToolSpec(t.RemoteToolSpec) != nil || !validSchema(t.ParametersSchema) ||
			!validOptionalTransform(t.Transform) {
			return fmt.Errorf("%w: extension tool %d", api.ErrInvalid, i)
		}
		names[t.Name] = true
	}
	clear(names)
	for i, e := range m.Enrichers {
		if names[e.CardType] || e.Tag != "lamp-card" || !card.MatchString(e.CardType) ||
			e.CardType == "tool_result" || e.CardType == "tool-result" || !slug.MatchString(e.Destination) ||
			(e.Type != api.RemoteHTTP && e.Type != api.RemoteGRPC) || !validOptionalTransform(e.Transform) {
			return fmt.Errorf("%w: extension enricher %d", api.ErrInvalid, i)
		}
		names[e.CardType] = true
	}
	clear(names)
	for i, t := range m.Triggers {
		if names[t.Source] || !slug.MatchString(t.Source) || t.Transform == "" || !validOptionalTransform(t.Transform) {
			return fmt.Errorf("%w: extension trigger %d", api.ErrInvalid, i)
		}
		names[t.Source] = true
	}
	return nil
}

// Store reads revalidate manifests. Cache only the digest of a successful
// schema compilation, never a scope, grant or allow-list decision.
var schemas = struct {
	sync.Mutex
	valid map[[32]byte]bool
}{valid: make(map[[32]byte]bool)}

func validSchema(raw json.RawMessage) bool {
	digest := sha256.Sum256(raw)
	schemas.Lock()
	known := schemas.valid[digest]
	schemas.Unlock()
	if known {
		return true
	}
	compiler := jsonschema.NewCompiler()
	compiler.LoadURL = func(string) (io.ReadCloser, error) { return nil, api.ErrInvalid }
	const ref = "https://schema.invalid/extension.json"
	if err := compiler.AddResource(ref, bytes.NewReader(raw)); err != nil {
		return false
	}
	if _, err := compiler.Compile(ref); err != nil {
		return false
	}
	schemas.Lock()
	if len(schemas.valid) >= 512 {
		clear(schemas.valid)
	}
	schemas.valid[digest] = true
	schemas.Unlock()
	return true
}

// Parse accepts a single YAML or JSON document. Decode into a bounded tree
// before binding to Go fields so aliases, duplicate keys (including escaped
// JSON keys) and case-folded names cannot change the installed definition.
func Parse(raw []byte) (Manifest, error) {
	invalid := fmt.Errorf("%w: extension document", api.ErrInvalid)
	if len(raw) == 0 || len(raw) > MaxManifestBytes || !utf8.Valid(raw) {
		return Manifest{}, invalid
	}
	var data any
	if json.Valid(raw) {
		var err error
		data, err = jsonTree(context.Background(), raw, 16384, 32)
		if err != nil {
			return Manifest{}, invalid
		}
	} else {
		var doc, extra yaml.Node
		dec := yaml.NewDecoder(bytes.NewReader(raw))
		if dec.Decode(&doc) != nil || len(doc.Content) != 1 || dec.Decode(&extra) != io.EOF {
			return Manifest{}, invalid
		}
		left := 16384
		var ok bool
		data, ok = yamlValue(doc.Content[0], &left, 32)
		if !ok {
			return Manifest{}, invalid
		}
	}
	if !exactFields(data) {
		return Manifest{}, invalid
	}
	wire, err := json.Marshal(data)
	if err != nil || len(wire) > MaxManifestBytes {
		return Manifest{}, invalid
	}
	dec := json.NewDecoder(bytes.NewReader(wire))
	dec.DisallowUnknownFields()
	var m Manifest
	if err := dec.Decode(&m); err != nil {
		return Manifest{}, invalid
	}
	if err := m.Validate(); err != nil {
		return Manifest{}, err
	}
	return m, nil
}

func exactFields(value any) bool {
	switch x := value.(type) {
	case map[string]any:
		for k, v := range x {
			if !wireKey.MatchString(k) || v == nil {
				return false
			}
			if k != "parameters_schema" && k != "headers" && !exactFields(v) {
				return false
			}
		}
	case []any:
		for _, v := range x {
			if !exactFields(v) {
				return false
			}
		}
	}
	return value != nil
}

func yamlValue(n *yaml.Node, left *int, depth int) (any, bool) {
	*left--
	if depth <= 0 || *left < 0 || n.Anchor != "" || n.Style&yaml.TaggedStyle != 0 {
		return nil, false
	}
	switch n.Kind {
	case yaml.MappingNode:
		out := map[string]any{}
		for i := 0; i < len(n.Content); i += 2 {
			k := n.Content[i]
			if k.Kind != yaml.ScalarNode || k.ShortTag() != "!!str" || k.Anchor != "" || k.Style&yaml.TaggedStyle != 0 {
				return nil, false
			}
			if _, ok := out[k.Value]; ok {
				return nil, false
			}
			v, ok := yamlValue(n.Content[i+1], left, depth-1)
			if !ok {
				return nil, false
			}
			out[k.Value] = v
		}
		return out, true
	case yaml.SequenceNode:
		out := make([]any, 0, len(n.Content))
		for _, item := range n.Content {
			v, ok := yamlValue(item, left, depth-1)
			if !ok {
				return nil, false
			}
			out = append(out, v)
		}
		return out, true
	case yaml.ScalarNode:
		switch n.ShortTag() {
		case "!!str", "!!int", "!!float", "!!bool", "!!null":
			var v any
			if n.Decode(&v) == nil {
				return v, true
			}
		}
	}
	return nil, false
}
