package evalhost

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"mime"
	"path/filepath"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/replay"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/codemode"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/providers"
)

type gaiaReadStore struct {
	artifacts.Store
	ep *nativeEpisode
}

func (s gaiaReadStore) Read(ctx context.Context, o api.Scope, sid string, q artifacts.ReadRequest) (artifacts.Page, error) {
	page, err := s.Store.Read(ctx, o, sid, q)
	if err == nil {
		s.ep.Observe("artifact.read", map[string]any{"digest": page.SHA256, "offset": page.Offset, "next_offset": page.NextOffset})
	}
	return page, err
}

// RunGAIA stages an authorized split attachment in the trial's session. The
// grader's answer and the annotator's private steps never enter the prompt.
func (d *NativeEvalDriver) RunGAIA(ctx context.Context, req eval.EpisodeRequest, question, fileName string, contents []byte, synthetic bool) (eval.EpisodeResult, error) {
	if !synthetic && d.Options.Chat == nil {
		return eval.EpisodeResult{}, errors.New("mounted GAIA cases require a configured chat provider")
	}
	e, err := d.episode(ctx, req)
	if err != nil {
		return eval.EpisodeResult{}, err
	}
	js, err := codemode.New(codemode.Limits{})
	if err != nil {
		return eval.EpisodeResult{}, err
	}
	var files gaiaReadStore
	if err = e.Open(ctx, gaiaFixtureChat{}, func(cfg *engine.Config) {
		files = gaiaReadStore{cfg.Artifacts, e}
		cfg.Artifacts = files
		cfg.CodeMode = js
		cfg.Primary.ToolNames = []string{"read_artifact", "run_tool_script"}
	}); err != nil {
		return eval.EpisodeResult{}, err
	}
	if fileName != "" {
		format, _, _ := mime.ParseMediaType(mime.TypeByExtension(filepath.Ext(fileName)))
		if format == "" {
			format = "application/octet-stream"
		}
		var ref artifacts.Reference
		ref, err = files.Put(ctx, e.Owner, e.Session.ID, format, contents)
		if err == nil {
			ctx = replay.BindResource(ctx, ref.ID, "gaia:staged-attachment")
			question += fmt.Sprintf("\nAttached file %q (%s, %d bytes). Read its contents with read_artifact.\nAttachment URI: %s", fileName, ref.MIME, ref.Size, ref.URI)
		}
	}
	if err == nil {
		err = e.Turn(ctx, question+"\nReply with the final answer alone.")
	}
	result, collectErr := e.Result()
	return result, errors.Join(err, collectErr)
}

// This offline model exercises the attached synthetic JSON manifest. Other
// datasets must provide their own chat model through NativeEvalOptions.Chat.
type gaiaFixtureChat struct{}

func (gaiaFixtureChat) Complete(ctx context.Context, req providers.ChatRequest) (providers.ChatResult, error) {
	if err := ctx.Err(); err != nil {
		return providers.ChatResult{}, err
	}
	var reply providers.Message
	if len(req.Messages) == 0 {
		return providers.ChatResult{}, api.ErrInvalid
	}
	m := req.Messages[len(req.Messages)-1]
	if len(m.Parts) == 0 {
		return providers.ChatResult{}, api.ErrInvalid
	}
	switch m.Role {
	case api.User:
		_, suffix, found := strings.Cut(m.Parts[0].Text, "\nAttachment URI: ")
		uri, _, _ := strings.Cut(suffix, "\n")
		if !found || !strings.HasPrefix(uri, "artifact://") {
			return providers.ChatResult{}, api.ErrInvalid
		}
		reply = evalToolReply(evalToolCall("read-manifest", "read_artifact", artifacts.ReadRequest{URI: uri}))
		return providers.ChatResult{Message: reply, FinishReason: "tool_calls"}, nil
	case api.Tool:
		var page artifacts.Page
		var manifest struct {
			Label string `json:"tracking_label"`
		}
		if err := json.Unmarshal([]byte(evalFixtureData(m, m.Parts[0].Text)), &page); err != nil {
			return providers.ChatResult{}, err
		}
		if err := json.Unmarshal([]byte(page.Content), &manifest); err != nil {
			return providers.ChatResult{}, err
		}
		if manifest.Label == "" {
			return providers.ChatResult{}, api.ErrInvalid
		}
		return providers.ChatResult{Message: evalTextReply(manifest.Label), FinishReason: "stop"}, nil
	default:
		return providers.ChatResult{}, api.ErrInvalid
	}
}

func (m gaiaFixtureChat) Stream(ctx context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	result, err := m.Complete(ctx, r)
	if err != nil {
		return err
	}
	d := providers.ChatDelta{FinishReason: result.FinishReason, ToolCalls: result.Message.ToolCalls}
	if len(result.Message.Parts) > 0 {
		d.Text = result.Message.Parts[0].Text
	}
	return emit(d)
}
