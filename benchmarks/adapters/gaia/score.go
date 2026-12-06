package gaia

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"strings"
	"unicode"

	"github.com/lamp-agent/lampos/eval"
)

func number(text string) (float64, bool) {
	v, err := strconv.ParseFloat(strings.TrimSpace(text), 64)
	return v, err == nil && !math.IsNaN(v) && !math.IsInf(v, 0)
}

func normalized(text string, stripPunctuation bool) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsSpace(r) {
			return -1
		}
		if stripPunctuation && ((r >= '!' && r <= '/') || (r >= ':' && r <= '@') || (r >= '[' && r <= '`') || (r >= '{' && r <= '~')) {
			return -1
		}
		return unicode.ToLower(r)
	}, text)
}

func elementMatches(want, got string, stripPunctuation bool) bool {
	if w, numeric := number(want); numeric {
		v, ok := number(strings.NewReplacer("$", "", "%", "", ",", "").Replace(got))
		return ok && w == v
	}
	return normalized(want, stripPunctuation) == normalized(got, stripPunctuation)
}

// Match the GAIA scorer's scalar, ordered-list, and numeric dispatch.
func matches(want, got string) bool {
	if !strings.ContainsAny(want, ",;") {
		return elementMatches(want, got, true)
	}
	w := strings.Split(strings.ReplaceAll(want, ";", ","), ",")
	g := strings.Split(strings.ReplaceAll(got, ";", ","), ",")
	if len(w) != len(g) {
		return false
	}
	for i := range w {
		if !elementMatches(w[i], g[i], false) {
			return false
		}
	}
	return true
}

func (s *Suite) GradeEpisode(ctx context.Context, c eval.Case, r eval.EpisodeResult) (eval.Grade, error) {
	if err := ctx.Err(); err != nil {
		return eval.Grade{}, err
	}
	var want, got string
	if err := json.Unmarshal(c.Expected, &want); err != nil || strings.TrimSpace(want) == "" {
		return eval.Grade{}, errors.New("GAIA task has no scorable answer")
	}
	ok := json.Unmarshal(r.Output, &got) == nil && matches(want, got)
	if ok {
		return eval.Grade{Passed: true, Score: 1, Evidence: "GAIA normalized answer matched"}, nil
	}
	return eval.Grade{Evidence: "GAIA normalized answer differed"}, nil
}
