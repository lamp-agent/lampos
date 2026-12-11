package providers

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/providers/gemini"
	"github.com/lamp-agent/lampos/providers/internal/model"
	"github.com/lamp-agent/lampos/providers/realtime"
)

// NewRealtimeEndpoints builds the realtime routes using the same chat client
// instances as ordinary text turns and shares ASR/TTS limits across pipelines.
func NewRealtimeEndpoints(c Config, chat map[string]ChatProvider, httpClient *http.Client, lookup func(string) string) (map[string]RealtimeProvider, error) {
	r := plugin.NewRegistry()
	calls, err := registerRealtime(r, c, chat, httpClient, lookup)
	if err != nil {
		return nil, err
	}
	return calls, r.Start(context.Background())
}

func registerRealtime(r *plugin.Registry, c Config, chat map[string]ChatProvider, httpClient *http.Client, lookup func(string) string) (map[string]RealtimeProvider, error) {
	speech := make(map[string]*realtime.SpeechHTTP)
	for name, e := range c.Endpoints {
		if e.Protocol == "openai-asr" || e.Protocol == "openai-tts" {
			client, err := realtime.NewSpeechHTTP(e, httpClient, lookup)
			if err != nil {
				return nil, fmt.Errorf("speech endpoint %s: %w", name, err)
			}
			speech[name] = client
		}
	}
	calls := make(map[string]RealtimeProvider)
	for name, e := range c.Endpoints {
		var p RealtimeProvider
		var err error
		switch e.Protocol {
		case "plugin-realtime":
			if err = e.Validate(); err != nil {
				return nil, err
			}
		case "loopback":
			p = Loopback{}
		case "openai-realtime", "openai_realtime":
			p, err = realtime.NewOpenAI(e, httpClient, lookup)
		case "gemini-live", "gemini_live":
			p, err = gemini.NewLive(e, httpClient, lookup)
		case "scripted-loopback":
			p = NewScriptedLoopback()
		case "composed-sts", "composed_sts":
			if speech[e.ASR] == nil || chat[e.Chat] == nil || speech[e.TTS] == nil ||
				c.Endpoints[e.ASR].Protocol != "openai-asr" || c.Endpoints[e.TTS].Protocol != "openai-tts" {
				return nil, fmt.Errorf("missing ASR, chat or TTS client for %s", name)
			}
			p, err = realtime.NewComposed(speech[e.ASR], chat[e.Chat], speech[e.TTS], e.Voice)
		default:
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("realtime endpoint %s: %w", name, err)
		}
		if e.Protocol == "composed_sts" || e.Protocol == "composed-sts" || e.Protocol == "scripted-loopback" {
			if err := e.Validate(); err != nil {
				return nil, fmt.Errorf("realtime endpoint %s: %w", name, err)
			}
			p = &limitedRealtime{provider: p, timeout: e.Timeout, slots: make(chan struct{}, e.MaxConcurrency)}
		}
		id := e.PluginID
		if p != nil {
			a := realtimeAdapter{BuiltinBase("realtime", e.Protocol, name), p}
			if err := r.Register(a, nil, plugin.WithTimeout(e.Timeout)); err != nil {
				return nil, err
			}
			id = a.ID()
		}
		adapter, err := ResolvePlugin[RealtimePlugin](r, id)
		if err != nil {
			return nil, err
		}
		calls[name] = guardedRealtime{r, id, adapter, e.PluginID != ""}
		if e.Protocol == "plugin-realtime" {
			calls[name] = &limitedRealtime{provider: calls[name], timeout: e.Timeout, slots: make(chan struct{}, e.MaxConcurrency)}
		}
	}
	return calls, nil
}

type guardedRealtime struct {
	r      *plugin.Registry
	id     string
	p      RealtimePlugin
	custom bool
}

func (p guardedRealtime) SupportsRealtimeBudget() bool {
	// Budget callbacks are reserved for trusted, built-in adapters.
	return !p.custom && supportsRealtimeBudget(p.p)
}

func (p guardedRealtime) scope(ctx context.Context) context.Context {
	if p.custom {
		return model.PluginContext(ctx)
	}
	return ctx
}

func (p guardedRealtime) Open(ctx context.Context, opts RealtimeOptions) (RealtimeSession, error) {
	tools, err := CanonicalTools(opts.Tools)
	if err != nil {
		return nil, err
	}
	opts.Tools = tools
	opts.Context = cloneMessages(opts.Context)
	if opts.VAD != nil {
		v := *opts.VAD
		opts.VAD = &v
	}
	var s RealtimeSession
	err = p.r.Open(ctx, p.id, "open", func(c context.Context) error {
		var e error
		s, e = p.p.Open(p.scope(c), opts)
		if s == nil && e == nil {
			return ErrUnavailable
		}
		return e
	})
	if err != nil {
		if s != nil {
			_ = p.r.Open(context.WithoutCancel(ctx), p.id, "close_session", func(context.Context) error { return s.Close() })
		}
		return nil, err
	}
	return guardedSession{p, s, context.WithoutCancel(ctx)}, nil
}

// Keep the session's lifetime context alive across calls. The underlying
// transport owns stream deadlines and Close must unblock both directions.
type guardedSession struct {
	guardedRealtime
	s        RealtimeSession
	lifetime context.Context
}

func (s guardedSession) Send(ctx context.Context, e RealtimeEvent) error {
	if len(e.Tools) > 0 {
		var err error
		e.Tools, err = CanonicalTools(e.Tools)
		if err != nil {
			return err
		}
	}
	return s.r.Open(ctx, s.id, "send", func(c context.Context) error { return s.s.Send(s.scope(c), e) })
}
func (s guardedSession) Receive(ctx context.Context) (e RealtimeEvent, err error) {
	err = s.r.Open(ctx, s.id, "receive", func(c context.Context) error {
		var x error
		e, x = s.s.Receive(s.scope(c))
		return x
	})
	return
}
func (s guardedSession) Close() error {
	return s.r.Open(s.lifetime, s.id, "close_session", func(context.Context) error { return s.s.Close() })
}
func (s guardedSession) ReplaceToolOutputs(ctx context.Context, edits []ToolOutputEdit) error {
	p, ok := s.s.(RealtimeHistoryEditor)
	if !ok {
		return fmt.Errorf("realtime adapter cannot replace tool history")
	}
	return s.r.CallSync(ctx, s.id, "replace_history", func(c context.Context) error { return p.ReplaceToolOutputs(s.scope(c), edits) })
}
func (s guardedSession) AcknowledgeUserTurn(ctx context.Context, id string) error {
	p, ok := s.s.(RealtimeTurnAcknowledger)
	if !ok {
		return ctx.Err()
	}
	return s.r.CallSync(ctx, s.id, "acknowledge", func(c context.Context) error { return p.AcknowledgeUserTurn(s.scope(c), id) })
}

type limitedRealtime struct {
	provider RealtimeProvider
	timeout  time.Duration
	slots    chan struct{}
}

func (p *limitedRealtime) SupportsRealtimeBudget() bool {
	return supportsRealtimeBudget(p.provider)
}

func supportsRealtimeBudget(p RealtimeProvider) bool {
	capable, ok := p.(RealtimeBudgetProvider)
	return ok && capable.SupportsRealtimeBudget()
}

func (p *limitedRealtime) Open(ctx context.Context, opts RealtimeOptions) (RealtimeSession, error) {
	life, cancel := context.WithTimeout(ctx, p.timeout)
	if err := model.AcquireSlot(life, p.slots); err != nil {
		cancel()
		return nil, err
	}
	session, err := p.provider.Open(life, opts)
	if err != nil {
		cancel()
		<-p.slots
		return nil, err
	}
	s := &leasedRealtimeSession{RealtimeSession: session, release: func() {
		cancel()
		<-p.slots
	}}
	context.AfterFunc(life, func() { _ = s.Close() })
	return s, nil
}

type leasedRealtimeSession struct {
	RealtimeSession
	release func()
	once    sync.Once
	err     error
}

func (s *leasedRealtimeSession) Close() error {
	s.once.Do(func() {
		defer s.release()
		s.err = s.RealtimeSession.Close()
	})
	return s.err
}

func (s *leasedRealtimeSession) ReplaceToolOutputs(ctx context.Context, edits []ToolOutputEdit) error {
	if editor, ok := s.RealtimeSession.(RealtimeHistoryEditor); ok {
		return editor.ReplaceToolOutputs(ctx, edits)
	}
	return fmt.Errorf("realtime adapter cannot replace tool history")
}

func (s *leasedRealtimeSession) AcknowledgeUserTurn(ctx context.Context, id string) error {
	if ack, ok := s.RealtimeSession.(RealtimeTurnAcknowledger); ok {
		return ack.AcknowledgeUserTurn(ctx, id)
	}
	return ctx.Err()
}
