// Package crystallizer turns scoped, successful browser episodes into
// declarative, content-addressed workflows. It has no storage or browser access.
package crystallizer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/harness/skills/bundler"
	"github.com/lamp-agent/lampos/providers"
)

// Request is assembled from committed, owner-authorized evidence. A repair
// supplies only the successful actions following an independently verified
// drift receipt. FailedStep is one-based in the previous manifest.
type Request struct {
	OwnerPrompt  string
	TrustLevel   api.TrustLevel
	Successful   bool
	Steps        []browserflow.BrowserActionTrace
	Previous     *browserflow.Manifest
	FailedStep   int
	Name         string
	SourceTokens int64
}

type Result struct {
	Workflow browserflow.Manifest
	Digest   string
	Data     []byte
}

type BrowserTraceCrystallizer struct {
	Resolve func(context.Context, providers.Role) (providers.ChatProvider, error)
}

func (c BrowserTraceCrystallizer) Compile(ctx context.Context, q Request) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	e, err := prepare(ctx, q)
	if err != nil {
		return Result{}, err
	}
	if c.Resolve == nil {
		return Result{}, providers.ErrUnavailable
	}
	architect, err := c.Resolve(ctx, providers.EvolutionArchitect)
	if err != nil {
		return Result{}, err
	}
	if architect == nil {
		return Result{}, providers.ErrUnavailable
	}
	// The architect receives only enums and offsets, never owner text, typed
	// values, selectors, URLs, hashes, identity, or network observations.
	input, err := json.Marshal(e.observations)
	if err != nil {
		return Result{}, err
	}
	reply, err := architect.Complete(ctx, providers.ChatRequest{
		Messages: []providers.Message{
			{Role: api.System, Parts: []providers.Part{{Text: instruction}}},
			{Role: api.User, Parts: []providers.Part{{Text: string(input)}}},
		}, MaxCompletionTokens: 2048,
	})
	if err != nil {
		return Result{}, err
	}
	m := reply.Message
	var proposal struct {
		Slots []slot `json:"slots"`
	}
	if (m.Role != "" && m.Role != api.Assistant) || m.ToolCallID != "" || len(m.ToolCalls) != 0 ||
		len(m.Parts) != 1 || m.Parts[0].ImageURL != "" || len(m.Parts[0].Text) > 16<<10 ||
		(reply.FinishReason != "" && reply.FinishReason != "stop") ||
		!decode([]byte(m.Parts[0].Text), &proposal) || proposal.Slots == nil {
		return Result{}, api.ErrInvalid
	}
	w, err := e.materialize(proposal.Slots)
	if err != nil {
		return Result{}, err
	}
	return Build(ctx, w)
}

func decode(raw []byte, v any) bool {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	return d.Decode(v) == nil && d.Decode(new(any)) == io.EOF
}

// Build renders only the trusted template and validated data. The deterministic
// archive builder fixes paths, modes, ordering, line endings and timestamps.
func Build(ctx context.Context, w browserflow.Manifest) (Result, error) {
	files, err := browserflow.SkillFiles(w)
	if err != nil {
		return Result{}, err
	}
	bundle, err := bundler.Build(ctx, w.Name, files)
	if err != nil {
		return Result{}, err
	}
	return Result{Workflow: w, Digest: bundle.Digest, Data: bundle.Data}, nil
}

// ValidateResult re-derives the immutable object at a persistence boundary.
func ValidateResult(w browserflow.Manifest, digest string) error {
	rebuilt, err := Build(context.Background(), w)
	if err != nil {
		return err
	}
	if rebuilt.Digest != digest {
		return api.ErrInvalid
	}
	return nil
}

// ValidateSource independently checks the proposed parameter choices against
// the original evidence and reconstructs every byte without a model call.
func ValidateSource(q Request, w browserflow.Manifest) error {
	if err := w.Validate(); err != nil {
		return err
	}
	e, err := prepare(context.Background(), q)
	if err != nil {
		return err
	}
	var schema inputSchema
	if json.Unmarshal(w.InputSchema, &schema) != nil || len(e.workflow.Steps) != len(w.Steps) {
		return api.ErrInvalid
	}
	var choices []slot
	for _, o := range e.observations {
		name := w.Steps[o.Step-1].Parameter
		choices = append(choices, slot{Step: o.Step, Name: name, Format: schema.Properties[name].Format})
	}
	expected, err := e.materialize(choices)
	if err != nil {
		return err
	}
	files, err := browserflow.SkillFiles(expected)
	if err != nil {
		return err
	}
	return browserflow.VerifyFiles(w, files)
}

func prepare(ctx context.Context, q Request) (*episode, error) {
	if q.TrustLevel != api.TrustedOwner || !q.Successful {
		return nil, api.ErrForbidden
	}
	if len(q.Steps) == 0 || len(q.Steps) > 32 || len(q.OwnerPrompt) > 16<<10 ||
		strings.TrimSpace(q.OwnerPrompt) == "" || !utf8.ValidString(q.OwnerPrompt) || q.SourceTokens < 0 || q.SourceTokens > 100000000 {
		return nil, api.ErrInvalid
	}
	first := q.Steps[0]
	e := &episode{
		workflow:     browserflow.Manifest{Name: q.Name, SkillKind: browserflow.Kind, TargetDomains: []string{first.TargetDomain}, FallbackOnDrift: true, SourceTokens: q.SourceTokens},
		observations: []observation{}, properties: map[string]property{},
	}
	w := &e.workflow
	if old := q.Previous; old != nil {
		if old.Validate() != nil || q.FailedStep < 1 || q.FailedStep > len(old.Steps) ||
			(w.Name != "" && w.Name != old.Name) || old.TargetDomains[0] != first.TargetDomain {
			return nil, api.ErrInvalid
		}
		w.Name = old.Name
		n := q.FailedStep - 1
		w.Steps = slices.Clone(old.Steps[:n])
		w.SourceTraceIDs = slices.Clone(old.SourceTraceIDs[:n])
		var schema inputSchema
		if json.Unmarshal(old.InputSchema, &schema) != nil {
			return nil, api.ErrInvalid
		}
		for _, s := range w.Steps {
			if s.Parameter != "" {
				e.properties[s.Parameter] = schema.Properties[s.Parameter]
			}
		}
		// A partial recovery cannot substantiate a full historical baseline.
		w.SourceTokens = 0
	} else if q.FailedStep != 0 || first.Step != 1 {
		return nil, api.ErrInvalid
	}
	if w.Name == "" {
		sum := sha256.Sum256([]byte(first.TraceID))
		w.Name = "browser-" + hex.EncodeToString(sum[:8])
	}
	if !skillbundle.ValidName(w.Name) || len(w.Steps)+len(q.Steps) < 4 || len(w.Steps)+len(q.Steps) > 32 {
		return nil, api.ErrInvalid
	}
	seen := make(map[string]bool)
	measured := q.Previous == nil
	var duration int64
	for i, t := range q.Steps {
		if t.Validate() != nil || !t.Success || t.Contextual || t.Action == "scroll" || t.Action == "hover" || t.TargetDomain != first.TargetDomain || t.RunID != first.RunID ||
			t.SessionID != first.SessionID || t.Step != first.Step+i || seen[t.OperationID] ||
			slices.Contains(w.SourceTraceIDs, t.TraceID) || t.PostCondition.Status >= 400 ||
			(t.Action == "fill" || t.Action == "select") && t.ValueHash == "" {
			return nil, api.ErrInvalid
		}
		seen[t.OperationID] = true
		w.SourceTraceIDs = append(w.SourceTraceIDs, t.TraceID)
		w.Steps = append(w.Steps, browserflow.Step{Action: t.Action, Selector: t.Selector, URL: t.URL, Key: t.Key, PostCondition: t.PostCondition})
		measured = measured && t.DurationMS > 0
		duration += t.DurationMS
	}
	if measured {
		w.SourceDurationMS = duration
	}
	if err := e.align(ctx, q); err != nil {
		return nil, err
	}
	return e, nil
}
