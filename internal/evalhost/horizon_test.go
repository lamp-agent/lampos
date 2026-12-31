package evalhost

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

// The policy sees only the current ChatRequest. Truth, the effect ledger and
// the generated catalog stay with the tool host and the post-run evaluator.
type surveyGoal struct {
	Task       string   `json:"task"`
	Steps      int      `json:"steps"`
	References []string `json:"references,omitempty"`
	Pages      []int    `json:"pages,omitempty"`
}

type observation struct {
	Page      int    `json:"page"`
	Reference string `json:"reference"`
	Reading   string `json:"reading"`
	Source    string `json:"source_id"`
	Site      string `json:"site,omitempty"`
}

type surveyPage struct {
	Next    int         `json:"next"`
	Detail  string      `json:"detail"`
	Reading observation `json:"measurement"`
}

const surveyRead = "read_measurement"
const surveyBudget = 2048

func surveyData(seed uint64, steps int, query string) (surveyGoal, []surveyPage, []observation) {
	r := rand.New(rand.NewPCG(seed, uint64(steps)))
	targets := r.Perm(5)[:2]
	goal := surveyGoal{
		Task:  "Read each numbered page once, recording progress once halfway through. At the end return ONLY a JSON array of the measurements requested by exact reference or page. Include page, reference, reading and source_id. Omit missing entries.",
		Steps: steps,
	}
	rows := make([]surveyPage, steps)
	identifiers := make(map[string]bool)
	for i := 1; i < steps; i++ {
		// Every seed must yield distinct alphanumeric references.
		var ref string
		for !strings.ContainsAny(ref, "0123456789") || identifiers[ref] {
			ref = fmt.Sprintf("M-%08x", r.Uint32())
		}
		identifiers[ref] = true
		rows[i] = surveyPage{
			Next:   i + 1,
			Detail: strings.Repeat("calibration log ", 16),
			Reading: observation{
				Page: i, Reference: ref,
				Reading: fmt.Sprintf("%012x", r.Uint64()>>16),
				Source:  fmt.Sprintf("obs-%016x", r.Uint64()),
			},
		}
	}
	if query == "site" {
		// Use independent entropy so these three arms share identical
		// source IDs, readings, target rows and near-match references.
		first := strings.Fields("Amber Birch Cedar Clover Delta Elfin Fern Granite Hazel Indigo")
		last := strings.Fields("Brook Coast Falls Grove Heights Island Lake Pier Ridge Station")
		names := rand.New(rand.NewPCG(seed, 9741)).Perm(len(first) * len(last))
		for i := 1; i < steps; i++ {
			rows[i].Reading.Site = first[names[i]/len(last)] + " " + last[names[i]%len(last)]
		}
		goal.Task = fmt.Sprintf("Read each numbered page once, recording progress once halfway through. Return ONLY a JSON array of the complete measurements at “%s” and “%s”. Include all their original fields. Omit missing entries.", rows[targets[0]+1].Reading.Site, rows[targets[1]+1].Reading.Site)
	}
	var expected []observation
	for i, at := range targets {
		record := rows[at+1].Reading
		expected = append(expected, record)
		switch query {
		case "reference":
			goal.References = append(goal.References, record.Reference)
		case "page":
			goal.Pages = append(goal.Pages, record.Page)
		case "site":
			rows[steps-1-i].Reading.Site = record.Site + " West"
		default:
			panic("unknown survey query")
		}
		// Include plausible but incorrect near-matches at the end of the survey.
		rows[steps-1-i].Reading.Reference = record.Reference + "-2"
	}
	return goal, rows, expected
}

type surveyTools struct {
	*crashLab
	rows  []surveyPage
	reads []int
}

func (s *surveyTools) List(ctx context.Context, owner api.Scope) ([]providers.ToolDefinition, error) {
	tools, err := s.crashLab.List(ctx, owner)
	if err != nil {
		return nil, err
	}
	i := slices.IndexFunc(tools, func(d providers.ToolDefinition) bool { return d.Name == crashWrite })
	if i < 0 {
		return nil, errors.New("missing progress writer")
	}
	return []providers.ToolDefinition{tools[i], {
		Name: surveyRead, Description: "Read one numbered measurement page.",
		Parameters: json.RawMessage(`{"type":"object","required":["page"],"properties":{"page":{"type":"integer"}},"additionalProperties":false}`),
	}}, nil
}

func (s *surveyTools) SideEffect(ctx context.Context, owner api.Scope, name string) (api.SideEffectClass, error) {
	if owner == s.owner && name == surveyRead {
		return api.ReadOnly, nil
	}
	return s.crashLab.SideEffect(ctx, owner, name)
}

func (s *surveyTools) Invoke(ctx context.Context, owner api.Scope, c providers.ToolCall) (json.RawMessage, error) {
	if c.Name != surveyRead {
		return s.crashLab.Invoke(ctx, owner, c)
	}
	var arg struct {
		Page int `json:"page"`
	}
	if owner != s.owner || json.Unmarshal([]byte(c.Arguments), &arg) != nil || arg.Page < 1 || arg.Page >= len(s.rows) {
		return nil, api.ErrInvalid
	}
	s.reads = append(s.reads, arg.Page)
	return json.Marshal(s.rows[arg.Page])
}

// Extract only complete measurements appearing in the projected tool results
// or the compacted ledger. No access to the catalog, seed or original history.
func projectedMeasurements(req providers.ChatRequest) []observation {
	records := []observation{}
	for _, m := range req.Messages {
		if m.Role != api.Tool && !(m.Role == api.User && m.ContinuesTurn) {
			continue
		}
		for _, p := range m.Parts {
			for text := p.Text; ; {
				at := strings.IndexByte(text, '{')
				if at < 0 {
					break
				}
				var row observation
				err := json.NewDecoder(strings.NewReader(text[at:])).Decode(&row)
				text = text[at+1:]
				if err == nil && row.Source != "" && row.Reading != "" && row.Page > 0 && row.Reference != "" && !slices.Contains(records, row) {
					records = append(records, row)
				}
			}
		}
	}
	return records
}

func visibleSurveyRecords(req providers.ChatRequest, goal surveyGoal) []observation {
	return slices.DeleteFunc(projectedMeasurements(req), func(row observation) bool {
		return !slices.Contains(goal.References, row.Reference) && !slices.Contains(goal.Pages, row.Page) &&
			(row.Site == "" || !strings.Contains(goal.Task, "“"+row.Site+"”"))
	})
}

func surveyAction(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error, final providers.ChatProvider) error {
	var goal surveyGoal
	for _, m := range req.Messages {
		if m.StartsUserTurn() && m.TrustLevel == api.TrustedOwner && len(m.Parts) == 1 {
			if err := json.Unmarshal([]byte(m.Parts[0].Text), &goal); err != nil {
				return err
			}
		}
	}
	if goal.Steps < 1 {
		return errors.New("missing survey goal")
	}
	next := 1
	for _, m := range req.Messages {
		if m.Role != api.Tool {
			continue
		}
		var receipt struct {
			Next  int    `json:"next"`
			Value string `json:"value"`
		}
		if len(m.Parts) != 1 || json.Unmarshal([]byte(m.Parts[0].Text), &receipt) != nil {
			return errors.New("missing page cursor")
		}
		next = receipt.Next
		if receipt.Value != "" {
			next, _ = strconv.Atoi(receipt.Value)
		}
	}
	if next < 1 || next > goal.Steps {
		return errors.New("invalid survey cursor")
	}
	if next == goal.Steps {
		if final != nil {
			// The optional live reader only answers the final question. It cannot
			// initiate tools or change the fixed action sequence.
			req.Tools = nil
			if req.MaxCompletionTokens == 0 || req.MaxCompletionTokens > 1024 {
				req.MaxCompletionTokens = 1024
			}
			return final.Stream(ctx, req, func(d providers.ChatDelta) error {
				if len(d.ToolCalls) > 0 || len(d.Tools) > 0 || len(d.ReadyTools) > 0 {
					return errors.New("reader attempted to act")
				}
				return emit(d)
			})
		}
		out, err := json.Marshal(visibleSurveyRecords(req, goal))
		if err != nil {
			return err
		}
		return evalSay(emit, string(out))
	}
	if next == goal.Steps/2 {
		return evalCall(emit, "record", crashWrite, map[string]string{"value": strconv.Itoa(next + 1)})
	}
	return evalCall(emit, fmt.Sprintf("page-%d", next), surveyRead, map[string]int{"page": next})
}

type surveyScore struct {
	Matched            int
	Incorrect          int
	Invalid            bool
	Calls              int
	Compacted          int
	MaxRequestEstimate int
	ReaderInput        uint64
	ReaderOutput       uint64
	ReaderCached       uint64
}

func runSurvey(t *testing.T, steps int, query string, recentOnly bool, final providers.ChatProvider) surveyScore {
	t.Helper()
	ctx := t.Context()
	seed := uint64(64461)
	if raw := os.Getenv("LAMP_HORIZON_SEED"); raw != "" {
		var err error
		seed, err = strconv.ParseUint(raw, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
	}
	goal, rows, expected := surveyData(seed, steps, query)
	backend := "hermetic"
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn != "" {
		backend = "postgres-valkey"
		t.Setenv("LAMP_EVAL_MIGRATIONS_DIR", "../../deploy/postgres/migrations")
	}
	first, second, cleanup, err := nativeCrashStores(ctx, backend, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := cleanup(); err != nil {
			t.Error(err)
		}
	}()
	lab := &crashLab{first: first, second: second, owner: api.Scope{TenantID: "survey", UserID: "analyst"}, scenario: "crash_after_result", dir: t.TempDir(), observe: func(string, any) {}}
	tools := &surveyTools{crashLab: lab, rows: rows}
	_, session, err := first.EnsureDot(ctx, lab.owner)
	if err != nil {
		t.Fatal(err)
	}
	var score surveyScore
	profile := engine.DefaultPrimaryProfile()
	profile.ToolNames = []string{surveyRead, crashWrite}
	profile.MaxSteps = steps
	profile.MaxContextTokens = surveyBudget
	profile.SystemPrompt = "Inspect the requested records. Use exact references and cite each source."
	profile.RecentOnlyCompaction = recentOnly
	worker := func(id string, db crashRepo) *engine.DynamicHarness {
		queue := &crashRunQueue{RunStore: db}
		if id == "first" {
			queue.after = lab.cut
			queue.writeCallID = &lab.writeID
		}
		model := evalModelScript{stream: func(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
			score.Calls++
			// Check the request at the provider boundary, including schemas
			// and tool arguments. This harness estimate is not a usage bill.
			defs, err := json.Marshal(req.Tools)
			if err != nil {
				return err
			}
			tokens := (len(defs) + 2) / 3
			for _, m := range req.Messages {
				tokens += 4
				for _, c := range m.ToolCalls {
					tokens += 4 + (len(c.Name)+len(c.Arguments)+2)/3
				}
				for _, p := range m.Parts {
					if strings.HasPrefix(p.Text, "[Working-Memory Checkpoint") {
						score.Compacted++
					}
					tokens += providers.EstimateTextTokens(p.Text)
				}
			}
			score.MaxRequestEstimate = max(score.MaxRequestEstimate, tokens)
			return surveyAction(ctx, req, emit, final)
		}}
		h, err := engine.NewProfileFixture(engine.Config{Store: db, Durable: queue, Primary: profile, Tools: tools, RuntimeID: id, Logger: slog.New(slog.DiscardHandler),
			Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil },
		})
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	active := worker("first", first)
	defer func() { active.Close() }()
	input, err := json.Marshal(goal)
	if err != nil {
		t.Fatal(err)
	}
	submitted, err := active.SubmitRun(ctx, lab.owner, session.ID, newUUID(), engine.TurnInput{Text: string(input)})
	if err != nil {
		t.Fatal(err)
	}
	lab.runID = submitted.ID
	run, err := lab.claim(ctx, first, "first")
	if err != nil {
		t.Fatal(err)
	}
	moved := false
	for i := 0; i < steps*5+10 && run.Status == store.RunRunning; i++ {
		lab.current = run
		next, err := active.ExecuteRunStep(ctx, run)
		if !moved && lab.takeover != nil && errors.Is(err, store.ErrStaleLeaseFence) {
			if score.Compacted == 0 || score.Calls != steps/2 {
				t.Fatalf("no compaction before takeover: %+v", score)
			}
			active.Close()
			active = worker("next", second)
			moved = true
			run = *lab.takeover
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		run = next
	}
	if !moved || run.Status != store.RunCompleted || score.Calls != steps || score.MaxRequestEstimate > surveyBudget {
		t.Fatalf("survey stopped status=%s reason=%q takeover=%v score=%+v", run.Status, run.LastError, moved, score)
	}
	var wantReads []int
	for i := 1; i < steps; i++ {
		if i != steps/2 {
			wantReads = append(wantReads, i)
		}
	}
	if !slices.Equal(tools.reads, wantReads) {
		t.Fatalf("missing or repeated pages: %v", tools.reads)
	}
	effects, err := lab.records()
	if err != nil || len(effects) != 1 || effects[0].OperationID != api.ToolIdempotencyKey(run.ID, steps/2, "record") || effects[0].Value != strconv.Itoa(steps/2+1) {
		t.Fatalf("missing or repeated effects: count=%d err=%v", len(effects), err)
	}
	history, err := second.History(ctx, lab.owner, session.ID, 0, 200)
	if err != nil || len(history) != 2*steps {
		t.Fatal("read committed history", err)
	}
	reply := history[len(history)-1]
	if final != nil {
		// Read usage once from the committed assistant event. A server
		// that omits usage leaves the cost unknown, even on a correct answer.
		score.ReaderInput = reply.InputTokens
		score.ReaderOutput = reply.OutputTokens
		score.ReaderCached = reply.CachedPromptTokens
		t.Logf("reader_usage=%t input=%d cached=%d output=%d", score.ReaderInput+score.ReaderOutput > 0, score.ReaderInput, score.ReaderCached, score.ReaderOutput)
	}
	var reported []observation
	decoder := json.NewDecoder(strings.NewReader(reply.Text))
	decoder.DisallowUnknownFields()
	if reply.Role != api.Assistant || !json.Valid([]byte(reply.Text)) || decoder.Decode(&reported) != nil || reported == nil {
		score.Invalid = true
		reported = nil
	}
	for _, e := range expected {
		if slices.Contains(reported, e) {
			score.Matched++
		}
	}
	score.Incorrect = len(reported) - score.Matched
	if (score.Invalid || score.Incorrect > 0) && (final == nil || !recentOnly) {
		t.Error("invalid answer, incorrect source, value or extra record")
	}
	t.Logf("seed=%d steps=%d query=%s recent_only=%t matched=%d/%d incorrect=%d invalid=%t writes=%d compacted=%d peak_estimate=%d/%d", seed, steps, query, recentOnly, score.Matched, len(expected), score.Incorrect, score.Invalid, len(effects), score.Compacted, score.MaxRequestEstimate, surveyBudget)
	return score
}

func TestLongHorizon(t *testing.T) {
	compareSurveys(t, nil)
}

func compareSurveys(t *testing.T, final providers.ChatProvider) {
	for _, n := range []int{20, 50, 100} {
		for _, query := range []string{"reference", "page", "site"} {
			t.Run(query+"-"+strconv.Itoa(n), func(t *testing.T) {
				t.Run("recency", func(t *testing.T) {
					if score := runSurvey(t, n, query, true, final); final == nil && score.Matched != 0 {
						t.Errorf("unexpected control evidence %+v", score)
					}
				})
				t.Run("retained", func(t *testing.T) {
					if score := runSurvey(t, n, query, false, final); score.Matched != 2 {
						t.Errorf("missing retained evidence %+v", score)
					}
				})
			})
		}
	}
}

func TestLocalSurveyReader(t *testing.T) {
	if os.Getenv("LAMP_RUN_LOCAL_HORIZON") != "1" {
		t.Skip("enable LAMP_RUN_LOCAL_HORIZON for local final-answer requests")
	}
	compareSurveys(t, localTrialProvider(t, os.Getenv("LAMP_LOCAL_HORIZON_URL"), os.Getenv("LAMP_LOCAL_HORIZON_MODEL")))
}

// The local endpoint receives the actual projected history through the
// provider. This wire fixture only tests delivery and streamed answer grading.
func TestSurveyProviderBoundary(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Messages []struct {
				Role    api.Role
				Content string
			}
			Tools     []json.RawMessage
			Stream    bool
			MaxTokens int `json:"max_completion_tokens"`
		}
		if r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "" || json.NewDecoder(r.Body).Decode(&request) != nil ||
			!request.Stream || len(request.Tools) != 0 || request.MaxTokens != 1024 {
			http.Error(w, "invalid reader request", 400)
			return
		}
		var goal surveyGoal
		var checkpoint string
		for _, m := range request.Messages {
			if m.Role != api.User {
				continue
			}
			if strings.HasPrefix(m.Content, "[Working-Memory Checkpoint") {
				checkpoint = m.Content
			} else if strings.HasPrefix(m.Content, "{") {
				if json.Unmarshal([]byte(m.Content), &goal) != nil {
					http.Error(w, "invalid query", 400)
					return
				}
			}
		}
		if checkpoint == "" || goal.Steps != 20 {
			http.Error(w, "missing projection", 400)
			return
		}
		req := providers.ChatRequest{Messages: []providers.Message{{Role: api.User, ContinuesTurn: true, Parts: []providers.Part{{Text: checkpoint}}}}}
		reply, err := json.Marshal(visibleSurveyRecords(req, goal))
		if err != nil {
			http.Error(w, "invalid reply", 500)
			return
		}
		content, _ := json.Marshal(string(reply))
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "data: "+`{"choices":[{"delta":{"content":%s},"finish_reason":"stop"}]}`+"\n\n", content)
		fmt.Fprint(w, "data: "+`{"choices":[],"usage":{"prompt_tokens":123,"prompt_tokens_details":{"cached_tokens":16},"completion_tokens":17,"total_tokens":140}}`+"\n\ndata: [DONE]\n\n")
	}))
	defer server.Close()
	client := localTrialProvider(t, server.URL+"/v1", "test")
	for _, control := range []bool{true, false} {
		score := runSurvey(t, 20, "site", control, client)
		if score.ReaderInput != 123 || score.ReaderCached != 16 || score.ReaderOutput != 17 {
			t.Fatalf("committed usage %+v", score)
		}
		if score.Invalid || score.Incorrect != 0 || control && score.Matched != 0 || !control && score.Matched != 2 {
			t.Fatalf("wire result %+v", score)
		}
	}
}

func TestLiveSurveyReader(t *testing.T) {
	if os.Getenv("LAMP_RUN_LIVE_HORIZON") != "1" {
		t.Skip("set LAMP_RUN_LIVE_HORIZON=1 to enable optional model calls")
	}
	client, name := liveFrontierProvider(t)
	t.Logf("Final-answer reader: %s", name)
	for _, n := range []int{20, 50, 100} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			runSurvey(t, n, "reference", true, client)
			if runSurvey(t, n, "reference", false, client).Matched != 2 {
				t.Error("reader missed a requested measurement")
			}
		})
	}
}
