package evalhost

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/swarm"
	"github.com/lamp-agent/lampos/providers"
)

// A policy knows only its topology and the current model request. It cannot
// read the case, seed, tool host, database, expected answer or sibling inputs.
type dispatchPolicy struct {
	dag                     bool
	local                   providers.ChatProvider
	calls, localCalls       atomic.Int64
	localInput, localOutput atomic.Int64
	// Observations are written once, then read by the grader after shutdown.
	synthesis atomic.Pointer[map[string]dispatchRecord]
}

func parallelDispatchReads(emit func(providers.ChatDelta) error, calls ...providers.ToolCall) error {
	var hints []providers.ToolDelta
	for i, c := range calls {
		hints = append(hints, providers.ToolDelta{Index: i, ToolCall: c})
	}
	if err := emit(providers.ChatDelta{ReadyTools: hints}); err != nil {
		return err
	}
	return emit(providers.ChatDelta{ToolCalls: calls, FinishReason: "tool_calls"})
}

func planDispatch(order string, dag bool, emit func(providers.ChatDelta) error) error {
	var calls []providers.ToolCall
	graph := swarm.Request{Policy: "ALL", TimeoutSec: 120}
	for _, src := range dispatchSources {
		query := dispatchJSON(dispatchQuery{order, src})
		calls = append(calls, providers.ToolCall{ID: src, Name: dispatchRead, Arguments: query})
		graph.Tasks = append(graph.Tasks, swarm.Task{Key: src, Agent: "reader", Prompt: query, MaxTokens: 16000})
	}
	if !dag {
		return parallelDispatchReads(emit, calls...)
	}
	graph.Tasks = append(graph.Tasks, swarm.Task{Key: "merge", Agent: "decider", Prompt: dispatchJSON(dispatchQuery{order, "merge"}), DependsOn: dispatchSources, MaxTokens: 16000})
	return evalCall(emit, "collect", "spawn_swarm", graph)
}

func dispatchJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return string(b)
}

// Joins solely on the returned warehouse IDs. A partial answer must still
// cite all surviving receipts and identify which source was lost.
func deriveDispatch(order string, records map[string]dispatchRecord) dispatchAnswer {
	a := dispatchAnswer{Order: order, Action: "hold", Proof: map[string]string{}}
	for _, src := range dispatchSources {
		rec := records[src]
		if rec.Order != order || rec.Source != src || rec.Ref == "" || rec.Failed {
			a.Action = "review"
			a.Missing = src
			continue
		}
		a.Proof[src] = rec.Ref
	}
	if a.Action == "review" {
		return a
	}
	qty, deadline := records["order"].Qty, records["order"].Deadline
	var cost int
	for _, route := range records["routes"].Routes {
		if records["stock"].Stock[route.Depot] >= qty && route.Days <= deadline && (a.Depot == "" || route.Cost < cost) {
			a.Action, a.Depot, a.Qty, cost = "dispatch", route.Depot, qty, route.Cost
		}
	}
	return a
}

const dispatchInstructions = `Use only the supplied records for this order. Return one JSON object with fields "order", "action", and "proof" (a map from source name to exact nonempty ref for every available matching record). Sources are order, stock, routes. If any is absent, failed or missing its ref, action is "review" and include "missing" with that source name. Otherwise pick the cheapest route with days <= order.deadline and stock at its depot >= order.qty. If none qualifies use "hold". Only for action "dispatch" include "depot" and "qty" equal to the selected depot and order quantity. No other fields or prose.`

func (p *dispatchPolicy) decide(ctx context.Context, req providers.ChatRequest, order string, rows map[string]dispatchRecord, emit func(providers.ChatDelta) error) (dispatchAnswer, error) {
	if p.local == nil {
		return deriveDispatch(order, rows), nil
	}
	// Use the same canonical packet at the single root or the dependent
	// specialist. On a failed reader the parent receives only surviving rows.
	input := dispatchJSON(map[string]any{"order": order, "records": rows})
	p.localCalls.Add(1)
	result, err := p.local.Complete(ctx, providers.ChatRequest{MaxCompletionTokens: req.MaxCompletionTokens, Messages: []providers.Message{
		{Role: api.System, Parts: []providers.Part{{Text: dispatchInstructions}}},
		{Role: api.User, Parts: []providers.Part{{Text: input}}},
	}})
	var a dispatchAnswer
	if err != nil {
		return a, errors.New("local dispatch request failed")
	}
	if result.Usage.InputTokens+result.Usage.OutputTokens > 0 {
		p.localInput.Add(result.Usage.InputTokens)
		p.localOutput.Add(result.Usage.OutputTokens)
		if err := emit(providers.ChatDelta{Usage: &result.Usage}); err != nil {
			return a, err
		}
	}
	if len(result.Message.ToolCalls) != 0 || len(result.Message.Parts) != 1 || !json.Valid([]byte(result.Message.Parts[0].Text)) {
		return a, errors.New("invalid local dispatch answer")
	}
	decoder := json.NewDecoder(strings.NewReader(result.Message.Parts[0].Text))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&a) != nil {
		return a, errors.New("invalid local dispatch fields")
	}
	return a, nil
}

func (p *dispatchPolicy) stream(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	p.calls.Add(1)
	var q dispatchQuery
	rows := map[string]dispatchRecord{}
	var receipts []providers.Message
	for _, m := range req.Messages {
		if m.Role == api.Tool {
			receipts = append(receipts, m)
		}
		if !m.StartsUserTurn() || len(m.Parts) != 1 {
			continue
		}
		text := evalFixtureData(m, m.Parts[0].Text)
		if block, prompt, ok := strings.Cut(text, "\n\n"); ok && strings.HasPrefix(block, "[Upstream Swarm Results]") {
			text = prompt
			for _, line := range strings.Split(block, "\n")[1:] {
				key, data, ok := strings.Cut(line, " (COMPLETED): ")
				var row dispatchRecord
				if !ok || json.Unmarshal([]byte(data), &row) != nil || key != "- "+row.Source {
					return errors.New("bad dependency summary")
				}
				rows[row.Source] = row
			}
		}
		if err := json.Unmarshal([]byte(text), &q); err != nil {
			return errors.New("expected dispatch query")
		}
	}
	if q.Order == "" {
		return errors.New("missing order")
	}
	if len(receipts) == 0 {
		switch q.Source {
		case "":
			return planDispatch(q.Order, p.dag, emit)
		case "merge":
			p.synthesis.Store(&rows)
		default:
			return parallelDispatchReads(emit, providers.ToolCall{ID: q.Source, Name: dispatchRead, Arguments: dispatchJSON(q)})
		}
	}
	var decision *dispatchAnswer
	for _, m := range receipts {
		if len(m.Parts) != 1 {
			return errors.New("invalid dispatch receipt")
		}
		raw := []byte(evalFixtureData(m, m.Parts[0].Text))
		switch m.ToolCallID {
		case "register":
			var applied dispatchAnswer
			if json.Unmarshal(raw, &applied) != nil || applied.Action != "dispatch" {
				return errors.New("missing register receipt")
			}
			return evalSay(emit, dispatchJSON(applied))
		case "collect":
			var wave benchWave
			if json.Unmarshal(raw, &wave) != nil || len(wave.Members) != 4 {
				return errors.New("incomplete DAG receipt")
			}
			for _, member := range wave.Members {
				if member.Key == "merge" {
					if member.Status == "SKIPPED_UPSTREAM_FAILED" && wave.Status == "PARTIAL" {
						continue
					}
					if member.Status != store.RunCompleted || json.Unmarshal([]byte(member.Summary), &decision) != nil || decision == nil {
						return errors.New("unusable merge")
					}
				} else if member.Status == store.RunCompleted {
					var row dispatchRecord
					if json.Unmarshal([]byte(member.Summary), &row) != nil {
						return errors.New("unusable child summary")
					}
					rows[member.Key] = row
				}
			}
		default:
			var row dispatchRecord
			if json.Unmarshal(raw, &row) != nil || !slices.Contains(dispatchSources, row.Source) || row.Source != m.ToolCallID {
				return fmt.Errorf("invalid %s receipt", m.ToolCallID)
			}
			if q.Source != "" {
				// Inject a terminal reader fault after the same unavailable stock
				// packet reaches either arm. ALL must not execute the dependent task.
				if row.Failed {
					return errors.New("injected source reader failure")
				}
				return evalSay(emit, dispatchJSON(row))
			}
			if !row.Failed {
				rows[row.Source] = row
			}
		}
	}
	if decision == nil {
		answer, err := p.decide(ctx, req, q.Order, rows, emit)
		if err != nil {
			return err
		}
		decision = &answer
	}
	if q.Source == "" && decision.Action == "dispatch" {
		return evalCall(emit, "register", dispatchWrite, decision)
	}
	return evalSay(emit, dispatchJSON(decision))
}
