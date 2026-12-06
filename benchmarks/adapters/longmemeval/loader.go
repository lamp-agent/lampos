// Package longmemeval reads the timestamped dialogue format of LongMemEval (ICLR 2025).
package longmemeval

import (
	"bytes"
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
)

//go:embed testdata/fixture.json
var fixture []byte

// UseJudge selects semantic grading with a separately configured evaluation
// model. The default exact grader is intended for normalized short answers.
type Loader struct{ UseJudge bool }

type record struct {
	ID       string                  `json:"question_id"`
	Type     string                  `json:"question_type"`
	Question string                  `json:"question"`
	Date     string                  `json:"question_date"`
	Answer   json.RawMessage         `json:"answer"`
	IDs      []string                `json:"haystack_session_ids"`
	Dates    []string                `json:"haystack_dates"`
	Sessions [][]eval.HistoryMessage `json:"haystack_sessions"`
}

func (l Loader) Load(ctx context.Context, path string) ([]eval.Case, error) {
	if path == "" {
		return l.decode(ctx, bytes.NewReader(fixture))
	}
	path, err := splitPath(path)
	if err != nil {
		return nil, err
	}
	f, err := openSplit(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return l.decode(ctx, f)
}

func (l Loader) decode(ctx context.Context, src io.Reader) ([]eval.Case, error) {
	var cases []eval.Case
	var total int
	err := l.visit(ctx, src, maxRowBytes, func(c eval.Case, _, _ string, _ int64, _ []byte) error {
		total += len(c.Input) + len(c.Expected)
		if total > 64<<20 {
			return errors.New("in-memory LongMemEval loader exceeds 64 MiB; use the indexed Suite")
		}
		cases = append(cases, c)
		return nil
	})
	return cases, err
}

func parseDate(s string) (time.Time, error) {
	for _, layout := range []string{"2006/01/02 (Mon) 15:04", "2006/01/02", "2006/1/2", time.DateOnly, time.RFC3339} {
		if t, err := time.Parse(layout, s); err == nil {
			return t, nil
		}
	}
	return time.Time{}, errors.New("invalid LongMemEval timestamp")
}

func (l Loader) convert(row record) (eval.Case, error) {
	var c eval.Case
	if strings.TrimSpace(row.ID) == "" || strings.TrimSpace(row.Question) == "" || len(row.Answer) == 0 || string(row.Answer) == "null" || len(row.IDs) != len(row.Dates) || len(row.IDs) != len(row.Sessions) || row.Sessions == nil {
		return c, api.ErrInvalid
	}
	switch row.Type {
	case "single-session-user", "single-session-assistant", "single-session-preference", "temporal-reasoning", "knowledge-update", "multi-session":
	default:
		return c, fmt.Errorf("%w: unknown question type", api.ErrInvalid)
	}
	if _, err := parseDate(row.Date); err != nil {
		return c, err
	}
	type dated struct {
		time    time.Time
		session eval.DatedSession
	}
	hist := make([]dated, 0, len(row.Sessions))
	ids := map[string]bool{}
	for i, turns := range row.Sessions {
		if row.IDs[i] == "" || ids[row.IDs[i]] || len(turns) == 0 {
			return c, fmt.Errorf("%w: empty or duplicate history session", api.ErrInvalid)
		}
		ids[row.IDs[i]] = true
		at, err := parseDate(row.Dates[i])
		if err != nil {
			return c, err
		}
		for _, msg := range turns {
			if (msg.Role != api.User && msg.Role != api.Assistant) || strings.TrimSpace(msg.Content) == "" {
				return c, fmt.Errorf("%w: invalid history turn", api.ErrInvalid)
			}
		}
		// Upstream IDs can start with "answer_". Preserve identity but hide that annotation.
		id := fmt.Sprintf("%x", sha256.Sum256([]byte(row.IDs[i])))
		hist = append(hist, dated{at, eval.DatedSession{ID: id, Date: row.Dates[i], Messages: turns}})
	}
	sort.SliceStable(hist, func(i, j int) bool { return hist[i].time.Before(hist[j].time) })
	in := eval.DatedHistory{Question: row.Question, QuestionDate: row.Date, Sessions: make([]eval.DatedSession, 0, len(hist))}
	for _, s := range hist {
		in.Sessions = append(in.Sessions, s.session)
	}
	input, err := json.Marshal(in)
	if err != nil {
		return c, err
	}
	category := row.Type
	if strings.HasSuffix(row.ID, "_abs") {
		category = "abstention"
	}
	var answer string
	if row.Answer[0] == '"' {
		if err := json.Unmarshal(row.Answer, &answer); err != nil {
			return c, err
		}
	} else {
		answer = string(row.Answer)
	}
	grader := "exact"
	oracle := map[string]any{"answer": answer}
	if l.UseJudge {
		grader = "llm-judge"
		oracle = map[string]any{"reference": row.Answer, "criteria": []map[string]string{{"name": "correctness", "description": "Compare the candidate answer to the reference, allowing equivalent wording and requiring appropriate abstention when evidence is insufficient."}}}
	}
	expected, err := json.Marshal(oracle)
	return eval.Case{ID: row.ID, Revision: 1, Category: category, Grader: grader, Input: input, Expected: expected}, err
}

type MemoryRuntime interface {
	RunLongMemory(context.Context, eval.EpisodeRequest) (eval.EpisodeResult, error)
}
type Driver struct{ Runtime MemoryRuntime }

func (d Driver) RunEpisode(ctx context.Context, r eval.EpisodeRequest) (eval.EpisodeResult, error) {
	if d.Runtime == nil {
		return eval.EpisodeResult{}, errors.New("missing LongMemEval memory runtime")
	}
	return d.Runtime.RunLongMemory(ctx, r)
}
