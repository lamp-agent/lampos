// Package adapters normalizes authenticated scheduler inputs. Identity, event
// deduplication, signing keys and scheduling authority never enter a plugin.
package adapters

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/pkg/plugin/extension"
)

const (
	Generic           = "trigger.generic"
	GitHub            = "trigger.github"
	GitHubFailure     = "trigger.github_failure"
	GitHubPullRequest = "trigger.github_pull_request"
	Slack             = "trigger.slack"
	Cron              = "trigger.cron"
	runtimeID         = "trigger.extension"
	ExtensionPrefix   = "extension."
	maxPayload        = 64 << 10
)

// Input is a private copy for one invocation. Only the manifest dispatcher
// can supply a transform. No script is ever taken from a webhook body.
type Input struct {
	Payload   json.RawMessage
	transform string
}

type TriggerAdapter interface {
	plugin.Plugin
	Normalize(context.Context, Input) (json.RawMessage, error)
}

type builtin struct {
	plugin.Base
	normalize func(context.Context, Input) (json.RawMessage, error)
}

func (a builtin) Normalize(ctx context.Context, in Input) (json.RawMessage, error) {
	return a.normalize(ctx, in)
}

// RegisterBuiltins must run before Start. An explicit registry also lets a
// distribution register additional TriggerAdapters alongside these adapters.
func RegisterBuiltins(r *plugin.Registry) error {
	for _, a := range []struct {
		id string
		fn func(context.Context, Input) (json.RawMessage, error)
	}{
		{Generic, func(_ context.Context, in Input) (json.RawMessage, error) { return in.Payload, nil }},
		{GitHub, github},
		{GitHubFailure, func(_ context.Context, in Input) (json.RawMessage, error) {
			var f pulse.GitHubFailure
			if json.Unmarshal(in.Payload, &f) != nil || !f.Valid() {
				return nil, api.ErrInvalid
			}
			return json.Marshal(f)
		}},
		{GitHubPullRequest, func(_ context.Context, in Input) (json.RawMessage, error) {
			var p pulse.GitHubPullRequest
			if json.Unmarshal(in.Payload, &p) != nil || !p.Valid() {
				return nil, api.ErrInvalid
			}
			return json.Marshal(p)
		}},
		{Slack, slack},
		{Cron, cron},
		{runtimeID, func(ctx context.Context, in Input) (json.RawMessage, error) {
			return extension.Transform(ctx, in.transform, in.Payload)
		}},
	} {
		p := builtin{plugin.Base{Name: a.id, Slot: plugin.SlotTriggerAdapter}, a.fn}
		if err := r.Register(p, nil, plugin.WithTimeout(time.Second)); err != nil {
			return err
		}
	}
	return nil
}

func normalize(ctx context.Context, r *plugin.Registry, id string, in Input) (json.RawMessage, error) {
	if len(in.Payload) > maxPayload || !json.Valid(in.Payload) {
		return nil, api.ErrInvalid
	}
	p, ok := r.Lookup(id)
	if !ok {
		return nil, api.ErrInvalid
	}
	adapter, ok := p.(TriggerAdapter)
	if !ok {
		return nil, api.ErrInvalid
	}
	in.Payload = bytes.Clone(in.Payload)
	// Bound lock duration even when a compiled adapter sets a longer timeout.
	call, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	out, err := plugin.Invoke(call, r, id, "normalize", func(ctx context.Context) (json.RawMessage, error) {
		out, err := adapter.Normalize(ctx, in)
		if err != nil {
			return nil, err
		}
		if len(out) > maxPayload || !json.Valid(out) {
			return nil, fault.New(fault.InternalInvariant, errors.New("trigger adapter emitted invalid JSON"))
		}
		return bytes.Clone(out), nil
	})
	return out, fault.Transport(err)
}

// Event normalizes an incoming event with a compiled adapter. A signed or
// unsigned envelope cannot select cron or provide a runtime script.
func Event(ctx context.Context, r *plugin.Registry, id string, payload json.RawMessage) (json.RawMessage, error) {
	if id == "" {
		id = Generic
	}
	if id == runtimeID || id == Cron || strings.HasPrefix(id, ExtensionPrefix) {
		return nil, api.ErrInvalid
	}
	return normalize(ctx, r, id, Input{Payload: payload})
}

// Transform applies only the matching source in the current authorized scope.
// An absent or ambiguous binding cannot silently fall back to raw delivery.
func Transform(ctx context.Context, r *plugin.Registry, manifests []extension.Manifest, source string, payload json.RawMessage) (json.RawMessage, error) {
	var transform string
	for _, m := range manifests {
		for _, t := range m.Triggers {
			if t.Source != source {
				continue
			}
			if transform != "" {
				return nil, api.ErrConflict
			}
			transform = t.Transform
		}
	}
	if transform == "" {
		return nil, api.ErrInvalid
	}
	return normalize(ctx, r, runtimeID, Input{Payload: payload, transform: transform})
}

// Expression returns a canonical five-field expression. The scheduler still
// validates the expression, calendar, timezone and misfire policy itself.
func Expression(ctx context.Context, r *plugin.Registry, expr string) (string, error) {
	raw, err := json.Marshal(expr)
	if err != nil {
		return "", err
	}
	out, err := normalize(ctx, r, Cron, Input{Payload: raw})
	if err != nil {
		return "", err
	}
	if json.Unmarshal(out, &expr) != nil {
		return "", api.ErrInvalid
	}
	return expr, nil
}

func cron(_ context.Context, in Input) (json.RawMessage, error) {
	var expr string
	if json.Unmarshal(in.Payload, &expr) != nil {
		return nil, api.ErrInvalid
	}
	switch expr {
	case "@hourly":
		expr = "0 * * * *"
	case "@daily":
		expr = "0 0 * * *"
	default:
		expr = strings.Join(strings.Fields(expr), " ")
	}
	if len(strings.Fields(expr)) != 5 {
		return nil, api.ErrInvalid
	}
	return json.Marshal(expr)
}

func github(_ context.Context, in Input) (json.RawMessage, error) {
	var event struct {
		Action     string `json:"action"`
		Ref        string `json:"ref"`
		Repository struct {
			FullName string `json:"full_name"`
		} `json:"repository"`
		Sender struct {
			Login string `json:"login"`
		} `json:"sender"`
		Issue *struct {
			Number int64  `json:"number"`
			Title  string `json:"title"`
		} `json:"issue"`
	}
	if json.Unmarshal(in.Payload, &event) != nil || event.Repository.FullName == "" || (event.Action == "" && event.Ref == "") {
		return nil, api.ErrInvalid
	}
	out := map[string]any{"source": "github", "repository": event.Repository.FullName, "action": event.Action, "ref": event.Ref, "sender": event.Sender.Login}
	if issue := event.Issue; issue != nil {
		if issue.Number <= 0 || len(issue.Title) > 4096 {
			return nil, api.ErrInvalid
		}
		out["issue_number"], out["title"] = issue.Number, issue.Title
	}
	return json.Marshal(out)
}

func slack(_ context.Context, in Input) (json.RawMessage, error) {
	var envelope struct {
		Team  string                                     `json:"team_id"`
		Event struct{ Type, Channel, User, Text string } `json:"event"`
	}
	if json.Unmarshal(in.Payload, &envelope) != nil || envelope.Event.Type == "" || envelope.Event.Channel == "" {
		return nil, api.ErrInvalid
	}
	e := envelope.Event
	return json.Marshal(map[string]string{"source": "slack", "team": envelope.Team, "type": e.Type, "channel": e.Channel, "user": e.User, "text": e.Text})
}

// Check rejects misconfigured slot registrations before the scheduler opens.
func Check(r *plugin.Registry) error {
	for _, d := range r.Describe() {
		if d.Kind != plugin.SlotTriggerAdapter || strings.HasPrefix(d.ID, ExtensionPrefix) {
			return errors.New("invalid scheduler plugin slot or reserved adapter ID")
		}
		p, _ := r.Lookup(d.ID)
		if _, ok := p.(TriggerAdapter); !ok {
			return errors.New("trigger adapter missing Normalize")
		}
	}
	return nil
}
