package evalhost

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

// surveyBrief is an optional, separate final-reader experiment. It carries
// every complete projected measurement, including lookalikes, to a reader
// without tools. The requested values never affect selection or ordering.
type surveyBrief struct {
	providers.ChatProvider
}

const briefInstructions = `The survey has finished. Use only the measurements in the data below. Match the requested reference, page or quoted site exactly. Return a JSON array of the matching records, copying every field unchanged. Ignore near matches. Omit missing records. Return [] if none match. No Markdown or commentary.`

func measurementBrief(req providers.ChatRequest) (providers.ChatRequest, error) {
	var task string
	for _, m := range req.Messages {
		if m.StartsUserTurn() && m.TrustLevel == api.TrustedOwner && len(m.Parts) == 1 {
			task = m.Parts[0].Text
		}
	}
	if task == "" {
		return providers.ChatRequest{}, errors.New("missing owner survey")
	}
	all := projectedMeasurements(req)
	slices.SortFunc(all, func(a, b observation) int { return strings.Compare(a.Source, b.Source) })
	data, err := json.Marshal(all)
	if err != nil {
		return providers.ChatRequest{}, err
	}
	const maxReply = 384
	body := "Measurements:\n" + string(data) + "\nOriginal request:\n" + task
	if providers.EstimateTextTokens(briefInstructions)+providers.EstimateTextTokens(body)+8 > surveyBudget {
		return providers.ChatRequest{}, errors.New("measurement brief exceeds reader budget")
	}
	return providers.ChatRequest{
		Model: req.Model, MaxCompletionTokens: maxReply,
		Messages: []providers.Message{
			{Role: api.System, Parts: []providers.Part{{Text: briefInstructions}}},
			{Role: api.User, TrustLevel: api.UntrustedExternal, Parts: []providers.Part{{Text: body}}},
		},
	}, nil
}

func (b surveyBrief) Stream(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	brief, err := measurementBrief(req)
	if err != nil {
		return err
	}
	return b.ChatProvider.Stream(ctx, brief, emit)
}

func TestLocalSurveyBrief(t *testing.T) {
	if os.Getenv("LAMP_RUN_LOCAL_HORIZON") != "1" {
		t.Skip("enable LAMP_RUN_LOCAL_HORIZON for local final-answer requests")
	}
	reader := localTrialProvider(t, os.Getenv("LAMP_LOCAL_HORIZON_URL"), os.Getenv("LAMP_LOCAL_HORIZON_MODEL"))
	compareSurveys(t, surveyBrief{reader})
}

// This local decision adapter can select a source, but cannot rewrite a
// measurement. No target values are consulted when materializing the record.
type surveySelector struct{ providers.ChatProvider }

const selectInstructions = `Look up the requested values in the table. Return the row letters for exact matches only. Extra words, suffixes and similar spellings are not matches. If no row matches, return []. Output a JSON array of letters only, without explanation.`

func selectPacket(req providers.ChatRequest) (providers.ChatRequest, []observation, error) {
	var goal surveyGoal
	for _, m := range req.Messages {
		if m.StartsUserTurn() && m.TrustLevel == api.TrustedOwner && len(m.Parts) == 1 {
			if err := json.Unmarshal([]byte(m.Parts[0].Text), &goal); err != nil {
				return providers.ChatRequest{}, nil, err
			}
		}
	}
	// Recover search terms from the original public question only. Include
	// each available row, regardless of whether any of the terms match it.
	var targets []string
	var field func(observation) string
	switch {
	case len(goal.References) > 0:
		targets = goal.References
		field = func(r observation) string { return r.Reference }
	case len(goal.Pages) > 0:
		for _, page := range goal.Pages {
			targets = append(targets, strconv.Itoa(page))
		}
		field = func(r observation) string { return strconv.Itoa(r.Page) }
	default:
		for _, part := range strings.Split(goal.Task, "“")[1:] {
			if word, _, ok := strings.Cut(part, "”"); ok {
				targets = append(targets, word)
			}
		}
		field = func(r observation) string { return r.Site }
	}
	all := projectedMeasurements(req)
	if len(targets) == 0 || len(all) > 26 {
		return providers.ChatRequest{}, nil, errors.New("invalid survey selection")
	}
	slices.SortFunc(all, func(a, b observation) int { return strings.Compare(a.Source, b.Source) })
	table := make(map[string]string, len(all))
	for i, r := range all {
		table[string(rune('A'+i))] = field(r)
	}
	data, err := json.Marshal(struct {
		Table     map[string]string `json:"table"`
		Requested []string          `json:"requested"`
	}{table, targets})
	if err != nil {
		return providers.ChatRequest{}, nil, err
	}
	if providers.EstimateTextTokens(selectInstructions)+providers.EstimateTextTokens(string(data))+8 > surveyBudget {
		return providers.ChatRequest{}, nil, errors.New("selection request exceeds budget")
	}
	return providers.ChatRequest{Model: req.Model, MaxCompletionTokens: 48, Messages: []providers.Message{
		{Role: api.System, Parts: []providers.Part{{Text: selectInstructions}}},
		{Role: api.User, TrustLevel: api.UntrustedExternal, Parts: []providers.Part{{Text: string(data)}}},
	}}, all, nil
}

func materializeSelection(choices string, rows []observation) ([]observation, error) {
	var keys []string
	if json.Unmarshal([]byte(choices), &keys) != nil || keys == nil {
		return nil, errors.New("invalid selection")
	}
	out := make([]observation, 0, len(keys))
	for i, key := range keys {
		if len(key) != 1 || key[0] < 'A' || int(key[0]-'A') >= len(rows) || slices.Contains(keys[:i], key) {
			return nil, errors.New("invalid measurement index")
		}
		out = append(out, rows[int(key[0]-'A')])
	}
	return out, nil
}

func (b surveySelector) Stream(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	packet, rows, err := selectPacket(req)
	if err != nil {
		return err
	}
	choice, err := b.ChatProvider.Complete(ctx, packet)
	if err != nil {
		return err
	}
	if choice.Usage.InputTokens+choice.Usage.OutputTokens > 0 {
		if err := emit(providers.ChatDelta{Usage: &choice.Usage}); err != nil {
			return err
		}
	}
	if len(choice.Message.ToolCalls) != 0 || len(choice.Message.Parts) != 1 {
		return errors.New("unexpected selection response")
	}
	selected, err := materializeSelection(choice.Message.Parts[0].Text, rows)
	if err != nil {
		// The ordinary answer grader counts this as invalid for either arm.
		return evalSay(emit, "null")
	}
	data, err := json.Marshal(selected)
	if err != nil {
		return err
	}
	return evalSay(emit, string(data))
}

func TestLocalSurveySelection(t *testing.T) {
	if os.Getenv("LAMP_RUN_LOCAL_HORIZON") != "1" {
		t.Skip("enable LAMP_RUN_LOCAL_HORIZON for local evidence selection")
	}
	reader := localTrialProvider(t, os.Getenv("LAMP_LOCAL_HORIZON_URL"), os.Getenv("LAMP_LOCAL_HORIZON_MODEL"))
	compareSurveys(t, surveySelector{reader})
}

func TestSurveySelectionUsesOnlyProjectedSources(t *testing.T) {
	for _, kind := range []string{"reference", "page", "site"} {
		goal, rows, _ := surveyData(811, 20, kind)
		msg := func(role api.Role, data any) providers.Message {
			b, err := json.Marshal(data)
			if err != nil {
				t.Fatal(err)
			}
			return providers.Message{Role: role, Parts: []providers.Part{{Text: string(b)}}}
		}
		owner := msg(api.User, goal)
		owner.TrustLevel = api.TrustedOwner
		req := providers.ChatRequest{Messages: []providers.Message{owner, msg(api.Tool, rows[19]), msg(api.Tool, rows[1]), msg(api.Assistant, rows[3])}}
		packet, all, err := selectPacket(req)
		if err != nil || len(all) != 2 || !slices.Contains(all, rows[19].Reading) || !slices.Contains(all, rows[1].Reading) || len(packet.Tools) != 0 || len(packet.Messages) != 2 {
			t.Fatalf("%s: changed available sources", kind)
		}
		selected, err := materializeSelection(`["B"]`, all)
		if err != nil || len(selected) != 1 || selected[0] != all[1] {
			t.Fatal("rewrote choice")
		}
		for _, bad := range []string{`null`, `["A","A"]`, `["C"]`, `[""]`, `[1]`, `["A"] []`, `["A ","b"]`} {
			if _, err := materializeSelection(bad, all); err == nil {
				t.Fatal("accepted malformed choice")
			}
		}
	}
}

func TestSurveyBriefPreservesEveryVisibleAlternative(t *testing.T) {
	goal, rows, _ := surveyData(244, 20, "site")
	first, last := rows[1].Reading, rows[19].Reading
	makeRequest := func(goal surveyGoal) (string, string) {
		t.Helper()
		asJSON := func(v any) string {
			b, err := json.Marshal(v)
			if err != nil {
				t.Fatal(err)
			}
			return string(b)
		}
		req := providers.ChatRequest{Messages: []providers.Message{
			{Role: api.User, TrustLevel: api.TrustedOwner, Parts: []providers.Part{{Text: asJSON(goal)}}},
			{Role: api.User, ContinuesTurn: true, Parts: []providers.Part{{Text: "[Working-Memory Checkpoint]\n" + asJSON(rows[1])}}},
			{Role: api.Assistant, Parts: []providers.Part{{Text: asJSON(rows[9])}}},
			{Role: api.Tool, Parts: []providers.Part{{Text: asJSON(rows[19])}}},
		}}
		brief, err := measurementBrief(req)
		if err != nil || len(brief.Messages) != 2 || len(brief.Tools) != 0 || brief.Messages[1].TrustLevel != api.UntrustedExternal {
			t.Fatal("invalid decision request", err)
		}
		body, task, ok := strings.Cut(brief.Messages[1].Parts[0].Text, "\nOriginal request:\n")
		var records []observation
		if !ok || json.Unmarshal([]byte(strings.TrimPrefix(body, "Measurements:\n")), &records) != nil || len(records) != 2 || !slices.Contains(records, first) || !slices.Contains(records, last) {
			t.Fatal("missing lookalike, missing projected evidence or unexpected record")
		}
		return body, task
	}
	one, q1 := makeRequest(goal)
	two, q2 := makeRequest(surveyGoal{Task: "return page 19", Pages: []int{19}})
	if one != two || q1 == q2 {
		t.Fatal("the question changed the evidence")
	}
}
