package graders

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
)

// TurnCheck is one-based. It never addresses the separately graded final reply.
type TurnCheck struct {
	Turn   int    `json:"turn"`
	Answer string `json:"answer"`
	Grader string `json:"grader"`
}

func nonemptyTurn(text string) bool {
	return strings.TrimSpace(text) != "" && utf8.ValidString(text) && !strings.ContainsRune(text, 0)
}

// Capture every preceding reply, including turns without an oracle. Sparse
// checks must not shift when a missing reply leaves a gap in the episode.
func validateTurns(input json.RawMessage, r eval.EpisodeResult, steps int) error {
	var in struct {
		Capture   bool     `json:"capture_turns"`
		Followups []string `json:"followups"`
	}
	if decode(input, &in, false) != nil || !in.Capture || len(in.Followups) < 1 || len(in.Followups) > 3 ||
		len(r.IntermediateAnswers) != len(in.Followups) {
		return fmt.Errorf("%w: incomplete intermediate turn capture", api.ErrInvalid)
	}
	for i, prompt := range in.Followups {
		if !nonemptyTurn(prompt) || !nonemptyTurn(r.IntermediateAnswers[i]) {
			return fmt.Errorf("%w: missing turn content", api.ErrInvalid)
		}
	}
	// A driver can supply just the captured replies. When it also reports
	// native steps or session receipts they must describe the same episode.
	total := len(in.Followups) + 1
	if steps > 0 && steps < total || r.Metrics.LLMSteps != nil &&
		(*r.Metrics.LLMSteps < int64(total) || steps > 0 && *r.Metrics.LLMSteps != int64(steps)) {
		return fmt.Errorf("%w: inconsistent turn step count", api.ErrInvalid)
	}
	var last uint64
	count := 0
	for _, event := range r.Trace {
		if event.Type != "session.answer" {
			continue
		}
		var receipt struct {
			Seq      uint64       `json:"seq"`
			Role     api.Role     `json:"role"`
			Modality api.Modality `json:"modality"`
		}
		if decode(event.Data, &receipt, true) != nil || receipt.Seq <= last || receipt.Role != api.Assistant || receipt.Modality != api.Text {
			return fmt.Errorf("%w: inconsistent assistant turn receipt", api.ErrInvalid)
		}
		last = receipt.Seq
		count++
	}
	if count > 0 && count != total {
		return fmt.Errorf("%w: incomplete assistant turn receipts", api.ErrInvalid)
	}
	return nil
}

func (check TurnCheck) oracle() (exactSpec, error) {
	if !nonemptyTurn(check.Answer) || len(check.Answer) > 4096 {
		return exactSpec{}, api.ErrInvalid
	}
	switch check.Grader {
	case "exact":
		raw, err := json.Marshal(check.Answer)
		return exactSpec{Answer: raw}, err
	case "contains":
		return exactSpec{Pattern: regexp.QuoteMeta(check.Answer)}, nil
	case "json_schema":
		return creatorSchemaSpec(check.Answer)
	case "json_equal":
		if wire.ValidAnswerJSON(check.Answer) {
			return exactSpec{Answer: json.RawMessage(check.Answer), ParseJSON: true}, nil
		}
	}
	return exactSpec{}, api.ErrInvalid
}

func gradeTurns(ctx context.Context, checks []TurnCheck, input json.RawMessage, r eval.EpisodeResult, steps int) (bool, map[string]float64, error) {
	if err := validateTurns(input, r, steps); err != nil {
		return false, nil, err
	}
	all := true
	results := make(map[string]float64, len(checks))
	last := 0
	for _, check := range checks {
		if check.Turn <= last || check.Turn > len(r.IntermediateAnswers) {
			return false, nil, fmt.Errorf("%w: invalid intermediate turn order", api.ErrInvalid)
		}
		last = check.Turn
		spec, err := check.oracle()
		if err != nil {
			return false, nil, err
		}
		answer, err := json.Marshal(r.IntermediateAnswers[check.Turn-1])
		if err != nil || len(answer) > 8<<20 {
			return false, nil, api.ErrInvalid
		}
		grade, err := gradeExact(ctx, spec, answer)
		if err != nil {
			return false, nil, err
		}
		key := "turn_check_" + strconv.Itoa(check.Turn)
		if grade.Passed {
			results[key] = 1
		} else {
			results[key] = 0
			all = false
		}
	}
	return all, results, nil
}
