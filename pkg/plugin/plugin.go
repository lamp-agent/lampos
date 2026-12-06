// Package plugin hosts compiled lamp extensions. A slot owner defines and
// checks its typed interface and always retains the final authority to dispatch.
// The registry owns configuration, ordering, fault isolation and diagnostics.
package plugin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/redaction"
	"github.com/santhosh-tekuri/jsonschema/v5"
)

type Kind string

const (
	SlotProvider          Kind = "provider"
	SlotSandboxDriver     Kind = "sandbox_driver"
	SlotHarnessMiddleware Kind = "harness_middleware"
	SlotToolAndPack       Kind = "tool_and_pack"
	SlotTriggerAdapter    Kind = "trigger_adapter"
	SlotBFFEnricher       Kind = "bff_enricher"
)

// HostContext intentionally contains no ambient credentials or policy setters.
// The host gives each plugin a private copy of its validated configuration.
type HostContext struct{ Config json.RawMessage }

type Plugin interface {
	ID() string
	Kind() Kind
	Version() string
	ConfigSchema() json.RawMessage
	Init(context.Context, HostContext) error
	Start(context.Context) error
	HealthCheck(context.Context) error
	Close(context.Context) error
}

// Base is an embeddable plugin with a no-op lifecycle and no configuration.
type Base struct {
	Name    string
	Slot    Kind
	Release string
	Schema  json.RawMessage
}

func (b Base) ID() string { return b.Name }
func (b Base) Kind() Kind { return b.Slot }
func (b Base) Version() string {
	if b.Release == "" {
		return "1.0.0"
	}
	return b.Release
}

const emptySchema = `{"type":"object","additionalProperties":false}`

func (b Base) ConfigSchema() json.RawMessage {
	if len(b.Schema) == 0 {
		return json.RawMessage(emptySchema)
	}
	return slices.Clone(b.Schema)
}
func (Base) Init(context.Context, HostContext) error { return nil }
func (Base) Start(context.Context) error             { return nil }
func (Base) HealthCheck(context.Context) error       { return nil }
func (Base) Close(context.Context) error             { return nil }

type FailurePolicy string

const (
	FailClosed FailurePolicy = "fail_closed"
	FailOpen   FailurePolicy = "fail_open"
)

type options struct {
	deps    []string
	timeout time.Duration
	hooks   map[string]time.Duration
	policy  FailurePolicy
}

type Option func(*options)

func WithDependencies(ids ...string) Option {
	ids = slices.Clone(ids)
	return func(o *options) { o.deps = append(o.deps, ids...) }
}

func WithTimeout(d time.Duration) Option {
	return func(o *options) { o.timeout = d }
}

// WithHookTimeout overrides the default duration for one named hook. The
// caller's own deadline always wins if it is earlier.
func WithHookTimeout(name string, d time.Duration) Option {
	return func(o *options) {
		if o.hooks == nil {
			o.hooks = make(map[string]time.Duration)
		}
		o.hooks[name] = d
	}
}

// WithFailurePolicy governs execution hooks only. Invalid configuration,
// lifecycle errors and parent cancellation always reach the host.
func WithFailurePolicy(p FailurePolicy) Option {
	return func(o *options) { o.policy = p }
}

type Descriptor struct {
	ID            string          `json:"id"`
	Kind          Kind            `json:"kind"`
	Version       string          `json:"version"`
	ConfigSchema  json.RawMessage `json:"config_schema"`
	Health        string          `json:"health"`
	Dependencies  []string        `json:"dependencies,omitempty"`
	TimeoutMS     int64           `json:"timeout_ms"`
	FailurePolicy string          `json:"failure_policy"`
}

var (
	ErrInvalid     = errors.New("invalid plugin definition or configuration")
	ErrPanic       = errors.New("plugin panicked")
	ErrUnavailable = errors.New("plugin unavailable")
	ErrDuplicate   = errors.New("duplicate plugin ID")
	symbol         = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9.:_/-]{0,191}$`)
	versionLabel   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._+-]{0,191}$`)
)

func validID(s string) bool { return symbol.MatchString(s) && !strings.Contains(s, "://") }

type entry struct {
	desc    Descriptor
	impl    Plugin
	config  json.RawMessage
	timeout time.Duration
	hooks   map[string]time.Duration
	// Hard-timeout calls that ignore their context retain a permit until they
	// exit. A broken extension must not accumulate unbounded goroutines.
	permits chan struct{}
}

func prepare(p Plugin, cfg json.RawMessage, opts []Option) (e *entry, err error) {
	defer func() {
		if recover() != nil {
			e, err = nil, ErrPanic
		}
	}()
	o := options{timeout: 30 * time.Second, policy: FailClosed}
	for _, opt := range opts {
		if opt == nil {
			return nil, ErrInvalid
		}
		opt(&o)
	}
	if p == nil {
		return nil, ErrInvalid
	}
	id, kind, version := p.ID(), p.Kind(), p.Version()
	switch kind {
	case SlotProvider, SlotSandboxDriver, SlotHarnessMiddleware, SlotToolAndPack, SlotTriggerAdapter, SlotBFFEnricher:
	default:
		return nil, ErrInvalid
	}
	if !validID(id) || !versionLabel.MatchString(version) || o.timeout <= 0 {
		return nil, ErrInvalid
	}
	for hook, d := range o.hooks {
		if !validID(hook) || d <= 0 {
			return nil, ErrInvalid
		}
	}
	if o.policy == FailOpen {
		if kind != SlotBFFEnricher && kind != SlotHarnessMiddleware {
			return nil, ErrInvalid
		}
		switch id {
		case api.MiddlewareIFC, api.MiddlewareSkillBarrier, api.MiddlewareArtifact:
			return nil, ErrInvalid
		}
	} else if o.policy != FailClosed {
		return nil, ErrInvalid
	}
	for _, dep := range o.deps {
		if !validID(dep) || dep == id {
			return nil, ErrInvalid
		}
	}
	slices.Sort(o.deps)
	if len(cfg) == 0 {
		cfg = json.RawMessage("{}")
	}
	schema := p.ConfigSchema()
	public, err := validate(schema, cfg)
	if err != nil {
		return nil, fmt.Errorf("%w: %s", ErrInvalid, id)
	}
	return &entry{
		impl: p, config: slices.Clone(cfg), timeout: o.timeout, hooks: o.hooks, permits: make(chan struct{}, 256),
		desc: Descriptor{
			ID: id, Kind: kind, Version: version, ConfigSchema: public,
			Dependencies: slices.Compact(o.deps), TimeoutMS: max(1, o.timeout.Milliseconds()), FailurePolicy: string(o.policy),
		},
	}, nil
}

// All schema resolution stays in the supplied document, including during
// registration of packages sourced from an external distribution.
func validate(schema, cfg json.RawMessage) (json.RawMessage, error) {
	if string(schema) == emptySchema && string(cfg) == "{}" {
		return json.RawMessage(emptySchema), nil
	}
	if !json.Valid(schema) || !json.Valid(cfg) {
		return nil, ErrInvalid
	}
	compiler := jsonschema.NewCompiler()
	compiler.LoadURL = func(string) (io.ReadCloser, error) { return nil, ErrInvalid }
	const doc = "https://schema.invalid/lamp-plugin.json"
	if err := compiler.AddResource(doc, bytes.NewReader(schema)); err != nil {
		return nil, err
	}
	s, err := compiler.Compile(doc)
	if err != nil {
		return nil, err
	}
	var value any
	dec := json.NewDecoder(bytes.NewReader(cfg))
	dec.UseNumber()
	if err := dec.Decode(&value); err != nil {
		return nil, err
	}
	if err := s.Validate(value); err != nil {
		return nil, err
	}
	public := PublicSchema(schema)
	if public == nil {
		return nil, ErrInvalid
	}
	return public, nil
}

// PublicSchema drops documentation annotations before catalog publication.
// Structural constraints (including enum/const) must themselves be public.
func PublicSchema(schema json.RawMessage) json.RawMessage {
	if !json.Valid(schema) {
		return nil
	}
	var value any
	dec := json.NewDecoder(bytes.NewReader(schema))
	dec.UseNumber()
	if err := dec.Decode(&value); err != nil {
		return nil
	}
	switch value.(type) {
	case map[string]any, bool:
	default:
		return nil
	}
	if !sanitizeSchema(value) {
		return nil
	}
	out, _ := json.Marshal(value)
	return out
}

// A schema describes public structure. Defaults and sample payloads are not
// needed by the inspector and can carry deployment-specific values.
func sanitizeSchema(v any) bool {
	switch item := v.(type) {
	case map[string]any:
		for k, child := range item {
			switch k {
			case "default", "example", "examples", "$comment", "description", "title":
				delete(item, k)
			case "const", "enum": // Literal data, not a nested schema.
				if !publicLiteral(child) {
					return false
				}
			case "properties", "patternProperties", "$defs", "definitions", "dependentSchemas":
				if fields, ok := child.(map[string]any); ok {
					for _, field := range fields {
						if !sanitizeSchema(field) {
							return false
						}
					}
				}
			default:
				if !sanitizeSchema(child) {
					return false
				}
			}
		}
	case []any:
		for _, child := range item {
			if !sanitizeSchema(child) {
				return false
			}
		}
	}
	return true
}

// Never silently edit a literal constraint. Reject private data in nested
// const/enum values so the published contract agrees with validation.
func publicLiteral(v any) bool {
	switch x := v.(type) {
	case map[string]any:
		for k, child := range x {
			if !publicLiteral(k) || !publicLiteral(child) {
				return false
			}
		}
	case []any:
		for _, child := range x {
			if !publicLiteral(child) {
				return false
			}
		}
	case string:
		return redaction.RedactSecretsAndPII(x) == strings.TrimSpace(x)
	}
	return true
}
