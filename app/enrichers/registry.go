// Package enrichers turns a model's semantic reference into a typed presentation
// payload. Only the application layer interprets these component types.
package enrichers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/app/stream"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/pkg/resilience/chaos"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"
)

type SessionContext struct {
	TenantID, UserID, SessionID, RunID string
	Authorization                      string `json:"-"`
	AppID, ActorID, ActorType          string
	AgentID                            string
}

type UICardPayload struct {
	ComponentType string         `json:"component_type"`
	Props         map[string]any `json:"props"`
}

type TagEnricher interface {
	Enrich(context.Context, stream.ParsedTag, SessionContext) (*UICardPayload, error)
}

// BFFEnricherPlugin binds a compiled Go extension to one <lamp-card> type.
// The gateway bearer is reserved for the built-in scoped resource readers.
type BFFEnricherPlugin interface {
	plugin.Plugin
	TagEnricher
	CardType() string
}

type cardPlugin struct {
	plugin.Base
	TagEnricher
	key string
}

func (p cardPlugin) CardType() string { return strings.TrimPrefix(p.key, "card:") }

// Options transfers ownership of an unstarted registry to the BFF. All
// handlers, including the built-ins, share its lifecycle and instrumentation.
type Options struct {
	Plugins       *plugin.Registry
	Destinations  []Destination
	RegisterCards func(*Registry) error
}

// Limits cap both active RPCs and pending callbacks in this process.
type Limits struct {
	Concurrency, PerEnricher, Queue int
	Timeout                         time.Duration
}

type entry struct {
	id         string
	handler    TagEnricher
	active     chan struct{}
	timeout    time.Duration
	credential bool
}

type Registry struct {
	mu              sync.RWMutex
	entries         map[string]entry
	active, pending chan struct{}
	drillPending    chan struct{}
	plugins         *plugin.Registry
}

func New(gatewayURL string, client *http.Client, business BusinessRPC, limits Limits) (*Registry, error) {
	return Open(context.Background(), gatewayURL, client, business, limits, Options{})
}

func Open(ctx context.Context, gatewayURL string, client *http.Client, business BusinessRPC, limits Limits, opts Options) (*Registry, error) {
	g, err := newGateway(gatewayURL, client)
	if err != nil {
		return nil, err
	}
	if limits.Concurrency == 0 {
		limits.Concurrency = 16
	}
	if limits.PerEnricher == 0 {
		limits.PerEnricher = min(8, limits.Concurrency)
	}
	if limits.Queue == 0 {
		limits.Queue = 64
	}
	if limits.Timeout == 0 {
		limits.Timeout = 3 * time.Second
	}
	if limits.Concurrency < 1 || limits.Concurrency > 512 || limits.PerEnricher < 1 || limits.PerEnricher > limits.Concurrency || limits.Queue < 0 || limits.Queue > 4096 || limits.Timeout < 0 || limits.Timeout > time.Minute {
		return nil, errors.New("invalid enrichment limits")
	}
	if opts.Plugins == nil {
		opts.Plugins = plugin.NewRegistry()
	}
	r := &Registry{plugins: opts.Plugins, entries: map[string]entry{}, active: make(chan struct{}, limits.Concurrency), pending: make(chan struct{}, limits.Concurrency+limits.Queue)}
	r.drillPending = make(chan struct{}, min(8, cap(r.pending)))
	external := r.plugins.Describe()
	for _, lane := range []struct {
		key     string
		handler TagEnricher
	}{
		{"artifact", ArtifactMediaEnricher{g}}, {"canvas", CanvasEnricher{g}}, {"tool", ToolResultCardEnricher{g}},
	} {
		if err = r.register(lane.key, lane.handler, limits.PerEnricher, limits.Timeout, true); err != nil {
			return nil, err
		}
	}
	if business != nil {
		if err = r.register("business", BusinessRPCEnricher{business}, limits.PerEnricher, limits.Timeout, false); err != nil {
			return nil, err
		}
	}
	if len(opts.Destinations) > 0 {
		remote, err := newRuntimeEnricher(g, opts.Destinations, r)
		if err != nil {
			return nil, err
		}
		if err = r.register("runtime", remote, limits.PerEnricher, limits.Timeout, true); err != nil {
			return nil, err
		}
	}
	if opts.RegisterCards != nil {
		if err = opts.RegisterCards(r); err != nil {
			return nil, err
		}
	}
	if err = r.plugins.Start(ctx); err != nil {
		return nil, err
	}
	for _, d := range external {
		if d.Kind != plugin.SlotBFFEnricher {
			continue
		}
		if err = r.bind(ctx, d.ID, limits); err != nil {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			return nil, errors.Join(err, r.Close(cleanup))
		}
	}
	return r, nil
}

func (r *Registry) List(ctx context.Context) []plugin.Descriptor {
	return r.plugins.List(ctx)
}

func (r *Registry) Close(ctx context.Context) error { return r.plugins.Close(ctx) }

func validCardType(s string) bool {
	return safeID.MatchString(s) && s != "tool_result" && s != "tool-result"
}

func (r *Registry) bind(ctx context.Context, id string, limits Limits) error {
	p, _ := r.plugins.Lookup(id)
	card, ok := p.(BFFEnricherPlugin)
	if !ok {
		return errors.New("missing card plugin contract")
	}
	ctx, cancel := context.WithTimeout(ctx, limits.Timeout)
	defer cancel()
	name, err := plugin.Invoke(ctx, r.plugins, id, "card_type", func(context.Context) (string, error) { return card.CardType(), nil })
	if err != nil || !validCardType(name) {
		return errors.New("invalid card plugin type")
	}
	key := "card:" + name
	if _, exists := r.entries[key]; exists {
		return errors.New("card handler already registered")
	}
	r.entries[key] = entry{id: id, handler: card, active: make(chan struct{}, limits.PerEnricher), timeout: limits.Timeout}
	return nil
}

// Register adapts a trusted local handler to a compiled plugin during setup.
func (r *Registry) Register(key string, h TagEnricher, limit int, timeout time.Duration) error {
	if name, ok := strings.CutPrefix(key, "card:"); !ok || !validCardType(name) {
		return errors.New("invalid card plugin type")
	}
	return r.register(key, h, limit, timeout, false)
}

func (r *Registry) register(key string, h TagEnricher, limit int, timeout time.Duration, credential bool) error {
	if key == "" || h == nil || limit < 1 || limit > cap(r.active) || timeout <= 0 || timeout > time.Minute {
		return errors.New("invalid card handler")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.entries[key]; exists {
		return errors.New("card handler already registered")
	}
	p := cardPlugin{Base: plugin.Base{Name: "bff." + key, Slot: plugin.SlotBFFEnricher}, TagEnricher: h, key: key}
	if err := r.plugins.Register(p, nil, plugin.WithTimeout(timeout)); err != nil {
		return err
	}
	r.entries[key] = entry{id: p.ID(), handler: p, active: make(chan struct{}, limit), timeout: timeout, credential: credential}
	return nil
}

func (r *Registry) handler(t stream.ParsedTag) (entry, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	key := "artifact"
	switch t.Kind {
	case "canvas":
		key = "canvas"
	case "media", "file":
	case "card":
		if t.Type == "tool_result" || t.Type == "tool-result" || isCallRef(t.Ref) {
			key = "tool"
		} else if e, ok := r.entries["card:"+t.Type]; ok {
			return e, true
		} else if e, ok := r.entries["runtime"]; ok {
			return e, true
		} else {
			key = "business"
		}
	default:
		return entry{}, false
	}
	e, ok := r.entries[key]
	return e, ok
}
func acquire(ctx context.Context, sem chan struct{}) error {
	select {
	case sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *Registry) Enrich(ctx context.Context, tag stream.ParsedTag, s SessionContext) (card *UICardPayload, err error) {
	if !validSession(s) {
		return nil, errors.New("missing authenticated card context")
	}
	scope, err := traffic.ForRequest(ctx, s.TenantID, s.UserID)
	if err != nil || (traffic.Reserved(s.AppID) && s.AppID != scope.AppID) {
		return nil, traffic.ErrChaosOnRealUserForbidden
	}
	if scope.Class == traffic.DrillShadow {
		if s.AppID != scope.AppID {
			return nil, traffic.ErrChaosOnRealUserForbidden
		}
		if err := chaos.CheckFor(ctx, s.TenantID, s.UserID, chaos.EnricherStall); err != nil {
			return nil, err
		}
		// Card handlers can invoke business RPCs or fetch an artifact using
		// a bearer. An authenticated drill only receives a local preview.
		return Fallback(tag), nil
	}
	e, ok := r.handler(tag)
	if !ok {
		return nil, errors.New("unknown card type")
	}
	if telemetry.Enabled() {
		defer telemetry.TimeStage(ctx, s.AgentID, telemetry.StageEnrichment)()
		traced, span := telemetry.Start(ctx, "bff.tag_enricher",
			telemetry.App(s.AppID), telemetry.Session(s.SessionID), telemetry.Run(s.RunID),
			attribute.String("lamp.tag.kind", tag.Kind))
		ctx = traced
		defer func() { telemetry.End(span, err) }()
	}
	ctx, cancel := context.WithTimeout(ctx, defcon.Current().EnrichmentTimeout(e.timeout))
	defer cancel()
	if !e.credential {
		s.Authorization = ""
	}
	return plugin.Invoke(ctx, r.plugins, e.id, "enrich", func(ctx context.Context) (*UICardPayload, error) {
		// Keep capacity reserved until even an uncooperative extension exits.
		if err := acquire(ctx, e.active); err != nil {
			return nil, err
		}
		defer func() { <-e.active }()
		if err := acquire(ctx, r.active); err != nil {
			return nil, err
		}
		defer func() { <-r.active }()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		card, err := e.handler.Enrich(ctx, tag, s)
		if err != nil || e.credential {
			return card, err
		}
		return detachedCard(card)
	})
}

// Materialize third-party output while still inside the plugin boundary. A
// custom JSON marshaler must never execute later in a projection transaction.
func detachedCard(card *UICardPayload) (*UICardPayload, error) {
	if card == nil || !safeID.MatchString(card.ComponentType) {
		return nil, errors.New("invalid plugin card")
	}
	raw, err := json.Marshal(card.Props)
	if err != nil || len(raw) > 256<<10 {
		return nil, errors.New("invalid plugin card properties")
	}
	props := map[string]any{}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if dec.Decode(&props) != nil || props == nil {
		return nil, errors.New("invalid plugin card properties")
	}
	displayValue(props, 0)
	return &UICardPayload{ComponentType: card.ComponentType, Props: props}, nil
}

// TrySubmit returns immediately. A saturated stream can emit its fallback
// inline, while completed slots hydrate independently of subsequent text.
func (r *Registry) TrySubmit(ctx context.Context, tag stream.ParsedTag, s SessionContext, done func(*UICardPayload)) bool {
	if done == nil || ctx.Err() != nil {
		return false
	}
	pending := r.pending
	scope, err := traffic.ForRequest(ctx, s.TenantID, s.UserID)
	if err != nil {
		return false
	}
	if scope.Class == traffic.DrillShadow {
		pending = r.drillPending
	}
	select {
	case pending <- struct{}{}:
	default:
		return false
	}
	go func() {
		defer func() { <-pending }()
		card, err := r.Enrich(ctx, tag, s)
		if err != nil || card == nil {
			card = Fallback(tag)
		}
		done(card)
	}()
	return true
}
func Fallback(t stream.ParsedTag) *UICardPayload {
	title := t.Title
	if title == "" {
		title = t.Caption
	}
	if title == "" {
		title = "Preview unavailable"
	}
	return &UICardPayload{"fallback", map[string]any{"title": safeText(title), "reason": "unavailable"}}
}
