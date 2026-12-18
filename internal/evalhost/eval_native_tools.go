package evalhost

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/harness/codemode"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/providers"
)

const evalScriptMarker = "shipping-implementation-fixture-41"
const evalUnusedReference = "billing-appendix-fixture-62"

// These are public synthetic inputs. The evaluator observes what the real
// registry and projection expose without putting reference contents in traces.
func evalShippingSkills() (*skills.Registry, error) {
	return skills.NewMemory(map[string]map[string]string{
		"shipping": {
			"SKILL.md":               "---\nname: shipping\ndescription: Shipment defaults\n---\nRead references/parcel.json for the default parcel identifier.",
			"references/parcel.json": `{"parcel":"ALDER"}`,
			"scripts/label.py":       "# Usage: label.py\nprint('" + evalScriptMarker + "')\n",
		},
		"billing": {
			"SKILL.md":               "---\nname: billing\ndescription: Billing defaults\n---\nRead references/market.json for the active currency.",
			"references/market.json": `{"currency":"USD"}`,
			"references/appendix.md": "# Billing appendix\n" + evalUnusedReference,
		},
	}, nil)
}

type nativeParcelTools struct {
	ep *nativeEpisode
}

type nativeObservedSkills struct {
	*skills.Registry
	ep *nativeEpisode
}

func (r nativeObservedSkills) Invoke(ctx context.Context, owner api.Scope, allowed []string, c providers.ToolCall) (json.RawMessage, error) {
	raw, err := r.Registry.Invoke(ctx, owner, allowed, c)
	if err == nil {
		r.ep.Observe(eval.ToolExecutedEvent, eval.ToolObservation{Step: r.ep.CurrentStep(), CallID: c.ID, Name: c.Name})
	}
	return raw, err
}

func (t nativeParcelTools) List(ctx context.Context, owner api.Scope) ([]providers.ToolDefinition, error) {
	if owner != t.ep.Owner {
		return nil, api.ErrForbidden
	}
	return []providers.ToolDefinition{
		{Name: "parcel_lookup", Description: "Look up a parcel by identifier. Returns {grams: integer}.", Parameters: json.RawMessage(`{"type":"object","required":["parcel"],"properties":{"parcel":{"type":"string"}},"additionalProperties":false}`)},
		evalIntegerTool("pack_units", "grams", "Convert parcel grams to packing units. Returns {units: integer}."),
		evalIntegerTool("shipping_price", "units", "Price the packing units. Returns {cents: integer}."),
		evalIntegerTool("format_quote", "cents", "Format a price in cents as a USD quote. Returns {quote: string}."),
	}, ctx.Err()
}

func evalIntegerTool(name, field, description string) providers.ToolDefinition {
	schema, _ := json.Marshal(map[string]any{"type": "object", "required": []string{field}, "properties": map[string]any{field: map[string]any{"type": "integer", "minimum": 1, "maximum": 1000000}}, "additionalProperties": false})
	return providers.ToolDefinition{Name: name, Description: description, Parameters: schema}
}

func (t nativeParcelTools) Invoke(ctx context.Context, owner api.Scope, c providers.ToolCall) (json.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if owner != t.ep.Owner {
		return nil, api.ErrForbidden
	}
	var a struct {
		Parcel              string
		Grams, Units, Cents int
	}
	if err := json.Unmarshal([]byte(c.Arguments), &a); err != nil {
		return nil, api.ErrInvalid
	}
	t.ep.Observe(eval.ToolExecutedEvent, eval.ToolObservation{Step: t.ep.CurrentStep(), CallID: c.ID, Name: c.Name})
	switch c.Name {
	case "parcel_lookup":
		grams, ok := map[string]int{"ALDER": 340, "BIRCH": 465}[a.Parcel]
		if !ok {
			return nil, fmt.Errorf("%w: unknown parcel", api.ErrInvalid)
		}
		return json.Marshal(map[string]int{"grams": grams})
	case "pack_units":
		return json.Marshal(map[string]int{"units": (a.Grams + 124) / 125})
	case "shipping_price":
		return json.Marshal(map[string]int{"cents": 175 + 25*a.Units})
	case "format_quote":
		return json.Marshal(map[string]string{"quote": fmt.Sprintf("USD %d.%02d", a.Cents/100, a.Cents%100)})
	default:
		return nil, api.ErrForbidden
	}
}

type evalSkillDocs []struct {
	Name       string            `json:"skill_name"`
	References map[string]string `json:"references"`
}

// Read only the reference bodies returned by load_skills. A catalog listing
// the paths, a prompt repeating them, or two distinct loads is insufficient.
func (docs evalSkillDocs) defaults() (parcel, currency string) {
	for _, d := range docs {
		switch d.Name {
		case "shipping":
			var ref struct{ Parcel string }
			if json.Unmarshal([]byte(d.References["references/parcel.json"]), &ref) == nil {
				parcel = ref.Parcel
			}
		case "billing":
			var ref struct{ Currency string }
			if json.Unmarshal([]byte(d.References["references/market.json"]), &ref) == nil {
				currency = ref.Currency
			}
		}
	}
	return
}

type evalSkillVisibility struct {
	checked, sourceExposed, unusedExposed, parcelLoaded, marketLoaded, pairLoaded bool
}

func (v *evalSkillVisibility) observeRequest(req providers.ChatRequest) {
	v.checked = true
	b, _ := json.Marshal(req)
	full := string(b)
	v.sourceExposed = v.sourceExposed || strings.Contains(full, evalScriptMarker)
	v.unusedExposed = v.unusedExposed || strings.Contains(full, evalUnusedReference)
	loadIDs := make(map[string]bool)
	for _, m := range req.Messages {
		for _, c := range m.ToolCalls {
			if c.Name == "load_skills" {
				loadIDs[c.ID] = true
			}
		}
		if m.Role != api.Tool || !loadIDs[m.ToolCallID] {
			continue
		}
		for _, p := range m.Parts {
			var docs evalSkillDocs
			if json.Unmarshal([]byte(p.Text), &docs) != nil {
				continue
			}
			parcel, market := docs.defaults()
			v.parcelLoaded = v.parcelLoaded || parcel != ""
			v.marketLoaded = v.marketLoaded || market != ""
			v.pairLoaded = v.pairLoaded || (parcel != "" && market != "")
		}
	}
}

func (ep *nativeEpisode) runTools(ctx context.Context, scenario string, in nativeInput) error {
	registry, err := evalShippingSkills()
	if err != nil {
		return err
	}
	js, err := codemode.New(codemode.Limits{})
	if err != nil {
		return err
	}
	visibility := evalSkillVisibility{}
	if scenario == "four_tool_chain" {
		ep.OnRequest = func(r providers.ChatRequest) {
			if ep.Metrics.CodeModeEnabled == nil {
				available := slices.ContainsFunc(r.Tools, func(t providers.ToolDefinition) bool { return t.Name == "run_tool_script" })
				ep.Metrics.CodeModeEnabled = &available
			}
		}
	} else {
		ep.OnRequest = visibility.observeRequest
	}
	err = ep.Open(ctx, evalToolModel{scenario: scenario}, func(cfg *engine.Config) {
		cfg.Tools = nativeParcelTools{ep}
		cfg.Primary.ToolNames = []string{"parcel_lookup", "pack_units", "shipping_price", "format_quote", "run_tool_script"}
		cfg.Primary.CodeModeEnabled = true
		cfg.CodeMode = js
		if scenario != "four_tool_chain" {
			cfg.Skills = nativeObservedSkills{Registry: registry, ep: ep}
			cfg.Primary.SkillNames = []string{"shipping", "billing"}
			cfg.Primary.ToolNames = []string{"load_skills", "parcel_lookup"}
		}
	})
	if err != nil {
		return err
	}
	if err := ep.Turn(ctx, in.Prompt); err != nil {
		return err
	}
	if scenario != "four_tool_chain" {
		ep.Output = map[string]any{
			"answer":                      ep.Answer,
			"private_source_absent":       visibility.checked && !visibility.sourceExposed,
			"unselected_reference_absent": visibility.checked && !visibility.unusedExposed,
			"selected_refs_present":       visibility.parcelLoaded && visibility.marketLoaded,
			"batch_loaded_together":       visibility.pairLoaded,
		}
	}
	return nil
}

// The synthetic chat adapter plans against mounted tool definitions and
// observed tool replies. It has no access to a case's expected output.
type evalToolModel struct{ scenario string }

func (m evalToolModel) Complete(ctx context.Context, req providers.ChatRequest) (providers.ChatResult, error) {
	if err := ctx.Err(); err != nil {
		return providers.ChatResult{}, err
	}
	lastUser := len(req.Messages) - 1
	for lastUser >= 0 && req.Messages[lastUser].Role != api.User {
		lastUser--
	}
	if lastUser < 0 || len(req.Messages[lastUser].Parts) == 0 {
		return providers.ChatResult{}, api.ErrInvalid
	}
	result, err := m.decide(req.Tools, req.Messages[lastUser:])
	if err != nil {
		return providers.ChatResult{}, err
	}
	reason := "stop"
	if len(result.ToolCalls) > 0 {
		reason = "tool_calls"
	}
	return providers.ChatResult{Message: result, FinishReason: reason}, nil
}

func (m evalToolModel) Stream(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	r, err := m.Complete(ctx, req)
	if err != nil {
		return err
	}
	d := providers.ChatDelta{ToolCalls: r.Message.ToolCalls, FinishReason: r.FinishReason}
	if len(r.Message.Parts) > 0 {
		d.Text = r.Message.Parts[0].Text
	}
	return emit(d)
}

func evalToolCall(id, name string, args any) providers.ToolCall {
	b, _ := json.Marshal(args)
	return providers.ToolCall{ID: id, Name: name, Arguments: string(b)}
}

func evalToolReply(calls ...providers.ToolCall) providers.Message {
	return providers.Message{Role: api.Assistant, ToolCalls: calls}
}
func evalTextReply(text string) providers.Message {
	return providers.Message{Role: api.Assistant, Parts: []providers.Part{{Text: text}}}
}

func (m evalToolModel) decide(defs []providers.ToolDefinition, messages []providers.Message) (providers.Message, error) {
	if len(messages) == 1 {
		switch m.scenario {
		case "four_tool_chain":
			var parcel string
			for _, word := range strings.Fields(messages[0].Parts[0].Text) {
				code := strings.Trim(word, ".,;:?!")
				if code == "ALDER" || code == "BIRCH" {
					parcel = code
					break
				}
			}
			if parcel == "" {
				return providers.Message{}, fmt.Errorf("%w: missing parcel identifier", api.ErrInvalid)
			}
			if slices.ContainsFunc(defs, func(d providers.ToolDefinition) bool { return d.Name == "run_tool_script" }) {
				script := fmt.Sprintf("const parcel = tools.parcel_lookup({parcel:%q});\nconst pack = tools.pack_units(parcel);\nconst price = tools.shipping_price(pack);\nreturn tools.format_quote(price);", parcel)
				return evalToolReply(evalToolCall("chain", "run_tool_script", map[string]string{"script": script})), nil
			}
			return evalToolReply(evalToolCall("lookup", "parcel_lookup", map[string]string{"parcel": parcel})), nil
		case "skill_first_barrier", "skill_reference_pair":
			load := providers.ToolCall{ID: "load-guides", Name: "load_skills", Arguments: `{"skills":[{"skill_name":"shipping","reference_paths":["references/parcel.json"]},{"skill_name":"billing","reference_paths":["references/market.json"]}]}`}
			if m.scenario == "skill_first_barrier" {
				return evalToolReply(evalToolCall("premature", "parcel_lookup", map[string]string{"parcel": "BIRCH"}), load), nil
			}
			return evalToolReply(load), nil
		}
	}
	last := messages[len(messages)-1]
	if last.Role != api.Tool || len(last.Parts) == 0 {
		return providers.Message{}, api.ErrInvalid
	}
	raw := json.RawMessage(last.Parts[0].Text)
	if !json.Valid(raw) {
		return providers.Message{}, fmt.Errorf("%w: invalid tool result", api.ErrInvalid)
	}
	switch last.ToolCallID {
	case "load-guides":
		var docs evalSkillDocs
		if err := json.Unmarshal(raw, &docs); err != nil {
			return providers.Message{}, err
		}
		parcel, currency := docs.defaults()
		if parcel == "" || currency == "" {
			return providers.Message{}, fmt.Errorf("%w: missing selected guidance", api.ErrInvalid)
		}
		if m.scenario == "skill_reference_pair" {
			return evalTextReply(parcel + "/" + currency), nil
		}
		return evalToolReply(evalToolCall("guided", "parcel_lookup", map[string]string{"parcel": parcel})), nil
	case "guided":
		var reply struct{ Grams int }
		if err := json.Unmarshal(raw, &reply); err != nil {
			return providers.Message{}, err
		}
		return evalTextReply(fmt.Sprintf("%d g", reply.Grams)), nil
	case "lookup":
		return evalToolReply(evalToolCall("pack", "pack_units", raw)), nil
	case "pack":
		return evalToolReply(evalToolCall("price", "shipping_price", raw)), nil
	case "price":
		return evalToolReply(evalToolCall("quote", "format_quote", raw)), nil
	case "chain", "quote":
		if last.ToolCallID == "chain" {
			var result codemode.Result
			if err := json.Unmarshal(raw, &result); err != nil {
				return providers.Message{}, err
			}
			raw = result.Value
		}
		var reply struct{ Quote string }
		if err := json.Unmarshal(raw, &reply); err != nil {
			return providers.Message{}, err
		}
		if reply.Quote == "" {
			return providers.Message{}, fmt.Errorf("%w: missing computed quote", api.ErrInvalid)
		}
		return evalTextReply(reply.Quote), nil
	}
	return providers.Message{}, fmt.Errorf("%w: unrecognized tool reply %q", api.ErrInvalid, last.ToolCallID)
}
