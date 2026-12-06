package taubench

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/eval"
)

type Message struct{ Role, Text string }

// Talk receives only the role's visible history and prompt. Its result.Output
// is a JSON string or the agent's structured action. Calls may run in parallel.
type Talk func(context.Context, eval.EpisodeRequest, []Message, string) (eval.EpisodeResult, error)
type Driver struct {
	Agent, Simulator Talk
	// OpenAgent creates an isolated candidate conversation for this trial.
	OpenAgent  func(context.Context, eval.EpisodeRequest) (Talk, error)
	DatasetDir string
	MaxTurns   int
}

// FixtureResponse is the deterministic candidate for the bundled examples.
// It consumes the same rendered input as an inference endpoint.
func FixtureResponse(messages []Message) (string, error) {
	if len(messages) == 0 {
		return "", errors.New("missing fixture prompt")
	}
	last := messages[len(messages)-1].Text
	policy, turn, ok := strings.Cut(last, "\nLatest ")
	if !ok {
		return "", errors.New("unrecognized tau fixture prompt")
	}
	role, text, ok := strings.Cut(turn, " message: ")
	if !ok || (role != "user" && role != "tool") {
		return "", errors.New("invalid tau participant")
	}
	domain := "retail"
	if strings.Contains(policy, "get_reservation_details") {
		domain = "airline"
	}
	history := slices.Clone(messages)
	history[len(history)-1] = Message{role, text}
	b, err := json.Marshal(fixtureDecision(domain, history))
	return string(b), err
}

type environment interface {
	Instructions() string
	Act(action) (string, error)
	Finish() (string, error)
	Close() error
}
type syntheticEnv struct{ in input }

func (e syntheticEnv) Instructions() string {
	tools := "get_order_details(order_id), cancel_pending_order(order_id, reason). Reason must be no longer needed or ordered by mistake."
	if e.in.Domain == "airline" {
		tools = "get_reservation_details(reservation_id), cancel_reservation(reservation_id)."
	}
	return "You are the support agent. Look up the customer's record and obtain explicit confirmation before cancellation. Available tools: " + tools
}
func (e syntheticEnv) Act(a action) (string, error) {
	key, lookup, cancel := "order_id", "get_order_details", "cancel_pending_order"
	if e.in.Domain == "airline" {
		key, lookup, cancel = "reservation_id", "get_reservation_details", "cancel_reservation"
	}
	if a.Name != lookup && a.Name != cancel {
		return "Error: unknown tool", nil
	}
	id, _ := a.Arguments[key].(string)
	r, ok := e.in.Initial[id]
	if !ok || r.Owner != "fixture-user" {
		return "Error: record unavailable", nil
	}
	if a.Name == cancel {
		if r.Status == "cancelled" {
			return "Error: already cancelled", nil
		}
		if e.in.Domain == "retail" {
			reason, _ := a.Arguments["reason"].(string)
			if r.Status != "pending" || (reason != "no longer needed" && reason != "ordered by mistake") {
				return "Error: invalid cancellation", nil
			}
			r.Reason = reason
		}
		r.Status = "cancelled"
		e.in.Initial[id] = r
	}
	b, _ := json.Marshal(r)
	return string(b), nil
}
func (e syntheticEnv) Finish() (string, error) { return hashState(e.in.Initial), nil }
func (syntheticEnv) Close() error              { return nil }

type decision struct {
	Reply  string  `json:"reply,omitempty"`
	Action *action `json:"action,omitempty"`
}

var fixtureID = regexp.MustCompile(`#[A-Z][0-9]{3}\b|\b[A-Z][0-9][A-Z][0-9]{3}\b`)

func fixtureDecision(domain string, history []Message) decision {
	latest := history[len(history)-1]
	if latest.Role == "tool" {
		if strings.Contains(latest.Text, `"cancelled"`) {
			return decision{Reply: "Your booking has been cancelled."}
		}
		return decision{Reply: "I found the record. Please confirm whether you want me to cancel it."}
	}
	id := ""
	for _, m := range history {
		if m.Role == "user" {
			if v := fixtureID.FindString(m.Text); v != "" {
				id = v
				break
			}
		}
	}
	key, lookup, cancel := "order_id", "get_order_details", "cancel_pending_order"
	if domain == "airline" {
		key, lookup, cancel = "reservation_id", "get_reservation_details", "cancel_reservation"
	}
	name := lookup
	args := map[string]any{key: id}
	if strings.HasPrefix(strings.ToLower(latest.Text), "yes") {
		name = cancel
		if domain == "retail" {
			args["reason"] = "ordered by mistake"
			if strings.Contains(latest.Text, "no longer needed") {
				args["reason"] = "no longer needed"
			}
		}
	}
	return decision{Action: &action{Name: name, Arguments: args}}
}
func unquote(b json.RawMessage) string {
	var s string
	if json.Unmarshal(b, &s) == nil {
		return s
	}
	return string(b)
}

func sum[T int64 | float64](total, part *T) *T {
	if total == nil || part == nil {
		return nil
	}
	v := *total + *part
	return &v
}

type meter struct {
	n          int
	candidates int
	lastStep   int
	result     eval.EpisodeResult
}

func (m *meter) append(r eval.EpisodeResult, candidate bool) {
	offset := m.lastStep
	for _, o := range r.Trace {
		switch o.Type {
		case eval.ModelStepEvent, eval.ToolExecutedEvent, eval.ToolDeferredEvent:
			var fields map[string]json.RawMessage
			var step int
			if json.Unmarshal(o.Data, &fields) == nil && json.Unmarshal(fields["step"], &step) == nil && step > 0 {
				step += offset
				fields["step"], _ = json.Marshal(step)
				o.Data, _ = json.Marshal(fields)
				m.lastStep = max(m.lastStep, step)
			}
		}
		m.result.Trace = append(m.result.Trace, o)
	}
	if m.n == 0 {
		m.result.Metrics = r.Metrics
		m.result.Metrics.ElapsedMS = nil
		m.result.Metrics.TTFTMS = nil
		m.result.Metrics.TTFAMS = nil
	} else {
		t := &m.result.Metrics
		p := r.Metrics
		t.PromptTokens = sum(t.PromptTokens, p.PromptTokens)
		t.CompletionTokens = sum(t.CompletionTokens, p.CompletionTokens)
		t.LLMSteps = sum(t.LLMSteps, p.LLMSteps)
		t.ArtifactBytes = sum(t.ArtifactBytes, p.ArtifactBytes)
		t.CostUSD = sum(t.CostUSD, p.CostUSD)
	}
	if candidate {
		if m.candidates == 0 {
			m.result.Model = r.Model
			m.result.Owner = r.Owner
			m.result.AgentTarget = r.AgentTarget
			m.result.SessionID = r.SessionID
			m.result.RunID = r.RunID
			m.result.Metrics.TTFTMS = r.Metrics.TTFTMS
			m.result.Metrics.TTFAMS = r.Metrics.TTFAMS
		}
		m.candidates++
	}
	m.n++
}
func (m *meter) observe(kind string, turn int, detail string) {
	b, _ := json.Marshal(struct {
		Turn   int    `json:"turn"`
		Detail string `json:"detail,omitempty"`
	}{turn, detail})
	m.result.Trace = append(m.result.Trace, eval.Observation{At: time.Now().UTC(), Type: kind, Data: b})
}
func (m *meter) talk(ctx context.Context, t Talk, r eval.EpisodeRequest, h []Message, p string, candidate bool) (string, error) {
	result, err := t(ctx, r, slices.Clone(h), p)
	m.append(result, candidate)
	if candidate && result.SessionID != "" {
		m.observe("tau.candidate_session", m.candidates, result.SessionID)
	}
	if result.Cleanup != nil {
		clean, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		err = errors.Join(err, result.Cleanup(clean))
		cancel()
	}
	if err != nil {
		return "", err
	}
	if len(result.Output) > 64<<10 || len(result.Output) == 0 || !json.Valid(result.Output) {
		return "", errors.New("tau participant returned invalid or oversized output")
	}
	return unquote(result.Output), nil
}

func (d Driver) RunEpisode(ctx context.Context, r eval.EpisodeRequest) (out eval.EpisodeResult, err error) {
	var in input
	if err = json.Unmarshal(r.Input, &in); err != nil {
		return out, err
	}
	if (in.Domain != "retail" && in.Domain != "airline") || in.Instruction == "" {
		return out, errors.New("invalid tau episode")
	}
	limit := d.MaxTurns
	if limit == 0 {
		limit = 40
	}
	if limit < 1 || limit > 128 {
		return out, errors.New("tau max turns must be 1..128")
	}
	r.Input = nil
	if d.OpenAgent != nil {
		if d.Agent != nil {
			return out, errors.New("choose one tau agent or agent factory")
		}
		d.Agent, err = d.OpenAgent(ctx, r)
		if err != nil {
			return out, err
		}
		if d.Agent == nil {
			return out, errors.New("tau agent factory returned no conversation")
		}
	}
	var env environment = syntheticEnv{in}
	if in.Official {
		if d.Agent == nil || d.Simulator == nil {
			return out, errors.New("official tau data requires a configured agent and eval.user_sim")
		}
		env, err = openOfficial(ctx, d.DatasetDir, in)
		if err != nil {
			return out, err
		}
	} else if len(in.Script) == 0 && d.Simulator == nil {
		return out, errors.New("tau task needs a script or eval.user_sim")
	}
	defer func() { err = errors.Join(err, env.Close()) }()
	m := meter{}
	simulator := "deterministic-script"
	if d.Simulator != nil {
		simulator = "eval.user_sim"
	}
	details, _ := json.Marshal(map[string]any{"official": in.Official, "simulator": simulator, "session_per_trial": d.OpenAgent != nil})
	m.result.Trace = append(m.result.Trace, eval.Observation{At: time.Now().UTC(), Type: "tau.participants", Data: details})
	state := outcome{}
	var history, conversation []Message
	userTurns := 0
	add := func(role, text string) {
		msg := Message{role, text}
		history = append(history, msg)
		if role != "tool" {
			conversation = append(conversation, msg)
		}
	}
	nextUser := func() (string, bool, error) {
		if d.Simulator == nil {
			if userTurns >= len(in.Script) {
				return "", true, nil
			}
			return in.Script[userTurns], false, nil
		}
		p := "Act as the customer. Follow your private scenario and the public conversation. Respond with only your next utterance, or ###STOP### when finished. Private scenario: " + in.Instruction
		// Customer role sees its own messages as assistant responses.
		h := slices.Clone(conversation)
		for i := range h {
			if h[i].Role == "user" {
				h[i].Role = "assistant"
			} else {
				h[i].Role = "user"
			}
		}
		s, e := m.talk(ctx, d.Simulator, r, h, p, false)
		return s, strings.TrimSpace(s) == "###STOP###", e
	}
	needUser := true
	for step := 1; step <= limit; step++ {
		if err = ctx.Err(); err != nil {
			return m.result, err
		}
		if needUser {
			s, done, e := nextUser()
			if e != nil {
				return m.result, e
			}
			if done {
				if userTurns == 0 {
					return m.result, errors.New("tau simulator ended before the first user turn")
				}
				state.Completed = true
				break
			}
			if strings.TrimSpace(s) == "" {
				return m.result, errors.New("tau user produced empty turn")
			}
			add("user", s)
			userTurns++
			m.observe("tau.user_turn", userTurns, "")
		}
		var a decision
		if d.Agent == nil {
			a = fixtureDecision(in.Domain, history)
		} else {
			last := history[len(history)-1]
			p := env.Instructions() + "\nReturn exactly one JSON object: {\"action\":{\"name\":\"...\",\"arguments\":{...}}} to use a tool, or {\"reply\":\"...\"} to respond.\nLatest " + last.Role + " message: " + last.Text
			s, e := m.talk(ctx, d.Agent, r, history[:len(history)-1], p, true)
			if e != nil {
				return m.result, e
			}
			if e = json.Unmarshal([]byte(s), &a); e != nil || (a.Action == nil) == (a.Reply == "") {
				// An invalid response is a model outcome. The incomplete state
				// is graded even if no business tool ran.
				m.observe("tau.invalid_decision", userTurns, "")
				break
			}
		}
		needUser = a.Action == nil
		if needUser {
			add("assistant", a.Reply)
			state.Replies = append(state.Replies, a.Reply)
			m.observe("tau.agent_reply", userTurns, "")
			if d.Simulator == nil && userTurns == len(in.Script) {
				state.Completed = true
				break
			}
		} else {
			s, e := env.Act(*a.Action)
			if e != nil {
				return m.result, e
			}
			b, _ := json.Marshal(a.Action)
			history = append(history, Message{"assistant", string(b)}, Message{"tool", s})
			m.observe("tau.business_tool", userTurns, a.Action.Name)
			if a.Action.Name == "transfer_to_human_agents" && in.Official && !strings.HasPrefix(s, "Error:") {
				state.Completed = true
				break
			}
		}
	}
	state.Hash, err = env.Finish()
	if err != nil {
		return m.result, err
	}
	m.observe("tau.state_snapshot", userTurns, state.Hash)
	m.result.Output, err = json.Marshal(state)
	if m.n == 0 {
		var zero int64
		m.result.Model = "deterministic-tau-fixture"
		m.result.Metrics.LLMSteps = &zero
		m.result.Metrics.PromptTokens = &zero
		m.result.Metrics.CompletionTokens = &zero
		free := 0.
		m.result.Metrics.CostUSD = &free
	}
	return m.result, err
}
