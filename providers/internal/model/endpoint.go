package model

import (
	"errors"
	"net"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/pkg/lifecycle"
)

var envName = regexp.MustCompile("^[A-Za-z_][A-Za-z0-9_]*$")

const DefaultGeminiLiveOrigin = "https://generativelanguage.googleapis.com"

type Endpoint struct {
	Protocol               string        `yaml:"protocol"`
	PluginID               string        `yaml:"plugin_id"`
	BaseURL                string        `yaml:"base_url"`
	APIKeyEnv              string        `yaml:"api_key_env"`
	Model                  string        `yaml:"model"`
	Timeout                time.Duration `yaml:"timeout"`
	ConnectTimeout         time.Duration `yaml:"connect_timeout"`
	FirstTokenTimeout      time.Duration `yaml:"first_token_timeout"`
	FailureThreshold       int           `yaml:"failure_threshold"`
	FailureWindow          time.Duration `yaml:"failure_window"`
	CircuitCooldown        time.Duration `yaml:"circuit_cooldown"`
	MaxConcurrency         int           `yaml:"max_concurrency"`
	CacheControl           bool          `yaml:"cache_control"`
	Pricing                *TokenPricing `yaml:"pricing,omitempty"`
	ThinkingBudgetTokens   int64         `yaml:"thinking_budget_tokens,omitempty"`
	ReasoningEffort        string        `yaml:"reasoning_effort,omitempty"`
	AdaptiveThinking       bool          `yaml:"adaptive_thinking,omitempty"`
	ExposeReasoningSummary bool          `yaml:"expose_reasoning_summary,omitempty"`
	EmbeddingDimensions    int           `yaml:"embedding_dimensions,omitempty"`
	// A composed endpoint references separately configured ASR, chat and TTS
	// endpoints. It has no separate model URL or credential.
	ASR                  string   `yaml:"asr"`
	Chat                 string   `yaml:"chat"`
	TTS                  string   `yaml:"tts"`
	Voice                string   `yaml:"voice"`
	MediaDownloadOrigins []string `yaml:"media_download_origins"`
	// MediaIdempotent attests that the remote gateway durably attaches a
	// repeated Idempotency-Key to the original job, including after a lost reply.
	MediaIdempotent bool `yaml:"media_idempotent"`
}

func (e Endpoint) ValidateCredential(getenv func(string) string) error {
	if e.APIKeyEnv == "" {
		return nil
	}
	return lifecycle.RequireSecret("provider api_key_env", e.APIKeyEnv, getenv)
}

func NativeHTTPChat(protocol string) bool {
	switch protocol {
	case "openai-chat", "ollama", "openai-responses", "anthropic", "anthropic-messages", "gemini", "google-gemini":
		return true
	default:
		return false
	}
}

func NativeHTTPEmbedding(protocol string) bool {
	return protocol == "openai-embeddings" || protocol == "gemini-embeddings"
}

func (e Endpoint) Validate() error {
	anthropic := e.Protocol == "anthropic" || e.Protocol == "anthropic-messages"
	compatible := e.Protocol == "openai-chat" || e.Protocol == "ollama"
	httpChat := NativeHTTPChat(e.Protocol)
	httpEmbedding := NativeHTTPEmbedding(e.Protocol)
	rerank := e.Protocol == "rerank"
	chat := httpChat || e.Protocol == "plugin-chat" || e.Protocol == "loopback"
	embedding := httpEmbedding || e.Protocol == "plugin-embeddings"
	if e.Pricing != nil && (!e.Pricing.valid() || (!chat && !embedding && !rerank)) {
		return errors.New("token pricing requires non-negative rates on a chat, embedding or rerank endpoint")
	}
	if e.ThinkingBudgetTokens != 0 && (!anthropic || e.ThinkingBudgetTokens < 1024) {
		return errors.New("thinking_budget_tokens requires Anthropic and a budget of at least 1024")
	}
	if e.AdaptiveThinking && (!anthropic || e.ThinkingBudgetTokens != 0) {
		return errors.New("adaptive_thinking requires Anthropic without a manual token budget")
	}
	if e.ReasoningEffort != "" {
		if !compatible && e.Protocol != "openai-responses" {
			return errors.New("reasoning_effort requires openai-chat, openai-responses or ollama")
		}
		switch e.ReasoningEffort {
		case "none", "minimal", "low", "medium", "high", "xhigh":
		default:
			return errors.New("reasoning_effort must be none, minimal, low, medium, high or xhigh")
		}
	}
	if e.ExposeReasoningSummary && !httpChat {
		return errors.New("expose_reasoning_summary requires a native HTTP chat endpoint")
	}
	if e.EmbeddingDimensions < 0 || e.EmbeddingDimensions != 0 && !httpEmbedding {
		return errors.New("embedding_dimensions requires a native embedding endpoint and positive dimensions")
	}
	if err := (lifecycle.TimeoutBudget{Connect: e.ConnectTimeout, FirstToken: e.FirstTokenTimeout, Turn: e.Timeout}).Validate(); err != nil {
		return err
	}
	if e.FirstTokenTimeout != 0 && !chat {
		return errors.New("first_token_timeout requires a chat endpoint")
	}
	if e.ConnectTimeout != 0 {
		if !httpChat && !httpEmbedding && !rerank {
			return errors.New("connect_timeout requires an HTTP chat, embedding or rerank endpoint")
		}
		if chat && e.FirstTokenTimeout == 0 && e.ConnectTimeout >= min(15*time.Second, e.Timeout) {
			return errors.New("connect_timeout must be shorter than the effective first token timeout")
		}
	}
	if e.FailureThreshold < 0 || e.FailureThreshold > 1024 || e.FailureWindow < 0 || e.CircuitCooldown < 0 ||
		(e.FailureThreshold != 0 || e.FailureWindow != 0 || e.CircuitCooldown != 0) && !chat && !embedding && !rerank {
		return errors.New("invalid model circuit breaker configuration")
	}
	if strings.HasPrefix(e.Protocol, "plugin-") {
		switch e.Protocol {
		case "plugin-chat", "plugin-embeddings", "plugin-realtime", "plugin-media":
		default:
			return errors.New("unsupported provider plugin protocol")
		}
		// A compiled adapter owns its configuration. Endpoint credentials and
		// transport hints for the native HTTP implementations must never leak in.
		if strings.TrimSpace(e.PluginID) == "" || strings.TrimSpace(e.Model) == "" || e.Timeout <= 0 ||
			e.MaxConcurrency < 1 || e.MaxConcurrency > 4096 || e.BaseURL != "" || e.APIKeyEnv != "" ||
			e.ASR != "" || e.Chat != "" || e.TTS != "" || e.CacheControl || len(e.MediaDownloadOrigins) > 0 ||
			(e.MediaIdempotent && e.Protocol != "plugin-media") {
			return errors.New("invalid provider plugin endpoint")
		}
		return nil
	}
	if e.PluginID != "" {
		return errors.New("plugin_id requires a provider plugin protocol")
	}
	if e.Protocol == "async-video" && !e.MediaIdempotent || e.MediaIdempotent && e.Protocol != "async-video" {
		return errors.New("async-video requires a durable idempotency-key contract")
	}
	if len(e.MediaDownloadOrigins) > 16 || len(e.MediaDownloadOrigins) > 0 && e.Protocol != "openai-images" && e.Protocol != "async-video" {
		return errors.New("invalid media download origins")
	}
	for _, origin := range e.MediaDownloadOrigins {
		u, err := url.Parse(origin)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Path != "" || u.ForceQuery || u.RawQuery != "" || u.Fragment != "" || strings.ContainsAny(origin, "*%\\#") {
			return errors.New("media download origin must be an exact HTTPS origin")
		}
	}
	if e.CacheControl && !compatible && !anthropic {
		return errors.New("cache_control requires a compatible chat endpoint")
	}
	if e.Timeout <= 0 || e.MaxConcurrency < 1 || (e.APIKeyEnv != "" && !envName.MatchString(e.APIKeyEnv)) {
		return errors.New("invalid model, timeout, concurrency or key reference")
	}
	switch e.Protocol {
	case "composed-sts", "composed_sts":
		if e.ASR == "" || e.Chat == "" || e.TTS == "" || e.BaseURL != "" || e.APIKeyEnv != "" {
			return errors.New("composed realtime requires ASR, chat and TTS endpoint references")
		}
		return nil
	}
	if e.ASR != "" || e.Chat != "" || e.TTS != "" || strings.TrimSpace(e.Model) == "" {
		return errors.New("invalid endpoint references or missing model")
	}
	if e.Protocol == "media-mock" {
		if e.BaseURL != "" || e.APIKeyEnv != "" {
			return errors.New("media mock runs locally")
		}
		return nil
	}
	if (e.Protocol == "loopback" || e.Protocol == "scripted-loopback") && e.BaseURL == "" {
		return nil
	}
	geminiLive := e.Protocol == "gemini-live" || e.Protocol == "gemini_live"
	if geminiLive && e.BaseURL == "" {
		return nil // The native client uses Google's HTTPS origin by default.
	}
	u, err := url.Parse(e.BaseURL)
	if err != nil || u.Hostname() == "" || u.User != nil || u.ForceQuery || u.RawQuery != "" || u.Fragment != "" {
		return errors.New("invalid endpoint URL")
	}
	if geminiLive {
		if u.Scheme == "wss" || u.Scheme == "https" {
			return nil
		}
		if (u.Scheme == "ws" || u.Scheme == "http") && (strings.EqualFold(u.Hostname(), "localhost") || net.ParseIP(u.Hostname()).IsLoopback()) {
			return nil
		}
	} else if httpChat || httpEmbedding || rerank {
		if u.Scheme == "http" || u.Scheme == "https" {
			return nil
		}
	} else {
		switch e.Protocol {
		case "openai-asr", "openai-tts", "openai-images", "openai-speech", "async-video":
			if u.Scheme == "http" || u.Scheme == "https" {
				return nil
			}
		case "openai-realtime", "openai_realtime":
			if u.Scheme == "ws" || u.Scheme == "wss" {
				return nil
			}
		}
	}
	return errors.New("unsupported protocol or URL scheme")
}
