package providers

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/providers/internal/model"
)

type Role string

const (
	DotChat            Role = "dot.chat"
	Economy            Role = "dot.economy"
	Frontier           Role = "dot.frontier"
	Compactor          Role = "dot.compactor"
	DotRealtime        Role = "dot.realtime"
	Worker             Role = "subagent.worker"
	Judge              Role = "eval.judge"
	UserSim            Role = "eval.user_sim"
	MemoryEmbedding    Role = "memory.embedding"
	MemoryRerank       Role = "memory.rerank"
	MemoryWeaver       Role = "memory.weaver"
	EvolutionArchitect Role = "evolution.architect"
	SecurityVerifier   Role = "security.verifier"
	MediaImage         Role = "media.image"
	MediaVideo         Role = "media.video"
	MediaAudio         Role = "media.audio"
)

var roles = []Role{DotChat, Compactor, DotRealtime, Worker, Judge, MemoryEmbedding}
var ErrUnavailable = errors.New("no available provider")

type Endpoint = model.Endpoint
type TokenPricing = model.TokenPricing

func matches(r Role, p string) bool {
	switch r {
	case MemoryRerank:
		return p == "rerank"
	case SecurityVerifier:
		// The deployment's isolated intent verifier is a kernel policy gate.
		return model.NativeHTTPChat(p) || p == "loopback"
	case MediaImage:
		return p == "openai-images" || p == "media-mock" || p == "plugin-media"
	case MediaVideo:
		return p == "async-video" || p == "media-mock" || p == "plugin-media"
	case MediaAudio:
		return p == "openai-speech" || p == "media-mock" || p == "plugin-media"
	}
	if p == "loopback" {
		return true
	}
	switch r {
	case DotRealtime:
		return p == "openai-realtime" || p == "openai_realtime" || p == "gemini-live" || p == "gemini_live" || p == "composed-sts" || p == "composed_sts" || p == "scripted-loopback" || p == "plugin-realtime"
	case MemoryEmbedding:
		return model.NativeHTTPEmbedding(p) || p == "plugin-embeddings"
	default:
		return model.NativeHTTPChat(p) || p == "plugin-chat"
	}
}

type Config struct {
	DegradedModelRole Role                `yaml:"degraded_model_role"`
	SmartRouting      RouterConfig        `yaml:"smart_routing"`
	Endpoints         map[string]Endpoint `yaml:"endpoints"`
	Routes            map[Role][]string   `yaml:"routes"`
}

type Target struct {
	Name     string
	Endpoint Endpoint
}

type Registry struct {
	degradedRole Role
	routes       map[Role][]Target
	health       map[string]*circuit
	shadowHealth map[string]*circuit
}

// Routes are copied at startup and immutable. Fallbacks are explicit and ordered.
func NewRegistry(c Config) (*Registry, error) {
	if c.SmartRouting.SlowFirstToken < 0 {
		return nil, errors.New("smart_routing.slow_first_token must not be negative")
	}
	out := &Registry{routes: make(map[Role][]Target), health: make(map[string]*circuit), shadowHealth: make(map[string]*circuit)}
	for name, e := range c.Endpoints {
		if strings.TrimSpace(name) == "" {
			return nil, errors.New("empty endpoint name")
		}
		if err := e.Validate(); err != nil {
			return nil, fmt.Errorf("endpoint %s: %w", name, err)
		}
		out.health[name] = newCircuit(e)
		switch e.Protocol {
		case "loopback", "scripted-loopback", "media-mock":
			out.shadowHealth[name] = newCircuit(e)
		}
		if e.Protocol == "composed-sts" || e.Protocol == "composed_sts" {
			chat := c.Endpoints[e.Chat].Protocol
			if c.Endpoints[e.ASR].Protocol != "openai-asr" || !matches(DotChat, chat) || c.Endpoints[e.TTS].Protocol != "openai-tts" {
				return nil, fmt.Errorf("endpoint %s references missing or incompatible ASR, chat or TTS endpoints", name)
			}
		}
	}
	var known []Role
	if c.DegradedModelRole != "" {
		if c.DegradedModelRole != Economy && c.DegradedModelRole != Worker {
			return nil, errors.New("degraded_model_role must be dot.economy or subagent.worker")
		}
		out.degradedRole = c.DegradedModelRole
	}
	if _, configured := c.Routes[Economy]; configured || c.DegradedModelRole == Economy || c.SmartRouting.Enabled {
		known = append(known, Economy)
	}
	for _, role := range roles {
		if role != MemoryEmbedding || c.Routes[role] != nil {
			known = append(known, role)
		}
	}
	for _, role := range []Role{Frontier, UserSim, MemoryWeaver, MemoryRerank, EvolutionArchitect, SecurityVerifier, MediaImage, MediaVideo, MediaAudio} {
		if _, ok := c.Routes[role]; ok {
			known = append(known, role)
		}
	}
	for _, role := range known {
		names := c.Routes[role]
		if len(names) == 0 {
			return nil, fmt.Errorf("missing route %s", role)
		}
		seen := map[string]bool{}
		for _, n := range names {
			e, ok := c.Endpoints[n]
			if role == MediaVideo && e.Protocol == "plugin-media" && !e.MediaIdempotent {
				return nil, errors.New("video provider plugin requires a durable idempotency-key contract")
			}
			if !ok || seen[n] || !matches(role, e.Protocol) {
				return nil, fmt.Errorf("invalid target %q for role %s", n, role)
			}
			seen[n] = true
			e.MediaDownloadOrigins = slices.Clone(e.MediaDownloadOrigins)
			e.Pricing = e.Pricing.Clone()
			out.routes[role] = append(out.routes[role], Target{n, e})
		}
	}
	if len(c.Routes) != len(known) {
		return nil, errors.New("unknown role in configuration")
	}
	if _, configured := c.Routes[MemoryWeaver]; !configured {
		out.routes[MemoryWeaver] = out.routes[Compactor]
	}
	return out, nil
}

// Resolve looks up static endpoint metadata. ChatFor and EmbeddingFor check
// circuit health at each invocation, even when a caller retains the client.
func (r *Registry) Resolve(role Role, available func(Target) bool) (Target, error) {
	for _, t := range r.routes[role] {
		t.Endpoint.MediaDownloadOrigins = slices.Clone(t.Endpoint.MediaDownloadOrigins)
		t.Endpoint.Pricing = t.Endpoint.Pricing.Clone()
		if available == nil || available(t) {
			return t, nil
		}
	}
	return Target{}, fmt.Errorf("%w for %s", ErrUnavailable, role)
}
