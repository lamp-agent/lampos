package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http/httptest"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/benchmarks/adapters/gaia"
	"github.com/lamp-agent/lampos/benchmarks/adapters/longmemeval"
	"github.com/lamp-agent/lampos/benchmarks/adapters/osworld"
	"github.com/lamp-agent/lampos/benchmarks/adapters/taubench"
	personalbench "github.com/lamp-agent/lampos/benchmarks/lamp-personal-bench"
	host "github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/graders"
	"github.com/lamp-agent/lampos/internal/evalhost"
	"github.com/lamp-agent/lampos/providers"
)

type suiteBinding struct {
	target eval.AgentTarget
	loader eval.SuiteLoader
	driver eval.EpisodeDriver
	grader eval.EpisodeGrader
	close  func() error
}

func bindSuite(ctx context.Context, name, dir, config, backend string) (suiteBinding, error) {
	return bindAgentSuite(ctx, name, dir, config, backend, "", 0)
}

func bindAgentSuite(ctx context.Context, name, dir, config, backend, id string, version int) (suiteBinding, error) {
	var b suiteBinding
	env, err := evalhost.OpenEvalEnvironment(ctx, config, backend)
	if err != nil {
		return b, err
	}
	ok := false
	defer func() {
		if !ok {
			env.Close()
		}
	}()
	if id != "" {
		b.target, err = env.SelectAgent(ctx, id, version)
		if err != nil {
			return b, err
		}
	}
	b.close = env.Close
	pipe := graders.Pipeline{Judge: env.Judge}
	b.grader = pipe
	switch name {
	case "lamp-personal-bench":
		b.loader = personalbench.Loader{}
		b.driver = env.Native().WithRewindFixture(host.EvaluateWorkspaceRewind)
	case "gaia":
		suite := gaia.New(dir, env.Native().RunGAIA)
		b.loader, b.driver, b.grader = suite, suite, suite
	case "longmemeval":
		suite := longmemeval.New(env.Native(), env.Judge != nil && dir != "")
		b.loader, b.driver = suite, suite
	case "swebench":
		if b.target.AgentID == "" {
			b.target, err = env.SelectAgent(ctx, "computer-operator", 0)
			if err != nil {
				return b, err
			}
		}
		var release func() error
		b.loader, b.driver, b.grader, release, err = bindSWEBench(ctx, dir, env, b.target)
		if err != nil {
			return b, err
		}
		b.close = func() error { return errors.Join(release(), env.Close()) }
	case "taubench":
		d, err := tauDriver(ctx, dir, env)
		if err != nil {
			return b, err
		}
		b.loader, b.driver, b.grader = taubench.Suite{}, d, taubench.StateGrader{}
	case "osworld":
		d := osworld.Driver{Owner: api.Scope{TenantID: "lamp-eval", UserID: "osworld"}, Actor: osworld.FixtureActor{}}
		cleanup, err := configureOSWorldHands(ctx, &d)
		if err != nil {
			return b, err
		}
		b.close = func() error { cleanup(); return env.Close() }
		if id != "" {
			candidate := env.Native()
			if env.Chat == nil {
				candidate = candidate.WithChatFixture("osworld-scripted-candidate", osworldFixtureChat{})
			}
			d.Candidate = candidate
		} else if env.Chat != nil {
			chat, err := env.Chat(ctx, providers.DotChat)
			if err != nil {
				cleanup()
				return b, err
			}
			d.Actor = osworld.ChatActor{Complete: func(ctx context.Context, model string, h []osworld.Message) (string, int64, int64, error) {
				history := make([]providers.Message, 0, len(h))
				for _, m := range h {
					history = append(history, textMessage(m.Role, m.Text))
				}
				text, u, err := completeText(ctx, chat, model, history)
				return text, u.InputTokens, u.OutputTokens, err
			}}
		}
		pipe.Sandbox = &graders.SandboxStateGrader{Client: d.Client}
		b.loader, b.driver, b.grader = osworld.Loader{}, d, pipe
	default:
		return b, fmt.Errorf("unknown suite %q (see list-suites)", name)
	}
	ok = true
	return b, nil
}

func textMessage(role api.Role, text string) providers.Message {
	return providers.Message{Role: role, Parts: []providers.Part{{Text: text}}}
}
func completeText(ctx context.Context, p providers.ChatProvider, model string, msgs []providers.Message) (string, providers.Usage, error) {
	r, err := p.Complete(ctx, providers.ChatRequest{Model: model, Messages: msgs})
	if err != nil {
		return "", r.Usage, err
	}
	if len(r.Message.Parts) != 1 || r.Message.Parts[0].ImageURL != "" || len(r.Message.ToolCalls) > 0 || (r.FinishReason != "" && r.FinishReason != "stop") {
		return "", r.Usage, errors.New("expected a completed text response")
	}
	return r.Message.Parts[0].Text, r.Usage, nil
}

func evalHands(ctx context.Context) (*wire.Client, func(), error) {
	// The development fixture communicates over authenticated loopback HTTP.
	// Only a dedicated computerd host may open an actual container daemon.
	svc, err := host.New(ctx, host.Config{HostID: "eval", EnableEval: true}, host.NewMock())
	if err != nil {
		return nil, nil, err
	}
	var secret [32]byte
	if _, err := rand.Read(secret[:]); err != nil {
		svc.Close()
		return nil, nil, err
	}
	token := hex.EncodeToString(secret[:])
	h, err := svc.Handler(token)
	if err != nil {
		svc.Close()
		return nil, nil, err
	}
	s := httptest.NewServer(h)
	clean := func() { s.Close(); svc.Close() }
	c, err := wire.NewClient(s.URL, token, s.Client())
	if err != nil {
		clean()
		return nil, nil, err
	}
	return c, clean, nil
}
