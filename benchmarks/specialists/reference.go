package specialists

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
)

// Reference computes a deterministic offline control using only the public
// task. It is deliberately separate from candidate execution and private keys.
func Reference(ctx context.Context, t Task) (Answer, error) {
	if err := ctx.Err(); err != nil {
		return Answer{}, err
	}
	var result any
	switch t.AgentID {
	case researcher:
		var in researchInput
		if err := json.Unmarshal(t.Input, &in); err != nil {
			return Answer{}, err
		}
		r := synthesis{Answer: in.Start}
		for _, rel := range in.Relations {
			latest := ""
			for _, rec := range in.Records {
				if rec.Subject == r.Answer && rec.Relation == rel && rec.Date <= in.AsOf && rec.Date > latest {
					latest = rec.Date
				}
			}
			source := r.Answer
			domains := map[string]bool{}
			target := ""
			for _, rec := range in.Records {
				if rec.Date != latest || rec.Subject != source || rec.Relation != rel {
					continue
				}
				u, err := url.Parse(rec.URL)
				if err != nil || u.Hostname() == "" {
					return Answer{}, errors.New("invalid source URL")
				}
				domains[u.Hostname()] = true
				r.Citations = append(r.Citations, rec.URL)
				if target != "" && target != rec.Object {
					return Answer{}, errors.New("inconsistent corroboration")
				}
				target = rec.Object
			}
			if len(domains) < 2 {
				return Answer{}, errors.New("insufficient evidence")
			}
			r.Answer = target
		}
		result = r
	case verifier:
		var in verificationInput
		if err := json.Unmarshal(t.Input, &in); err != nil {
			return Answer{}, err
		}
		var out verdicts
		for _, c := range in.Claims {
			s, exists := in.Sources[c.Source]
			var n float64
			switch c.Operation {
			case "sum":
				n = float64(s.Left) + float64(s.Right)
			case "difference":
				n = float64(s.Left) - float64(s.Right)
			case "change_pct":
				if s.Left == 0 {
					exists = false
				} else {
					n = (float64(s.Right) - float64(s.Left)) * 100 / float64(s.Left)
				}
			case "before":
				if s.Left < s.Right {
					n = 1
				}
			default:
				exists = false
			}
			verdict := "CONTRADICTED"
			if !exists {
				verdict = "UNSUPPORTED_HALLUCINATION"
			} else if n == float64(c.Claimed) {
				verdict = "VERIFIED"
			}
			out.Verdicts = append(out.Verdicts, verdict)
		}
		result = out
	case reviewer:
		var in struct{ Diff string }
		if err := json.Unmarshal(t.Input, &in); err != nil {
			return Answer{}, err
		}
		result = reviewDiff(in.Diff)
	case planner:
		var in itinerary
		if err := json.Unmarshal(t.Input, &in); err != nil {
			return Answer{}, err
		}
		if len(in.Required) > 9 {
			return Answer{}, errors.New("too many stops for exhaustive reference planner")
		}
		var err error
		result, err = solvePlan(ctx, in)
		if err != nil {
			return Answer{}, err
		}
	case analyst:
		var in tabular
		if err := json.Unmarshal(t.Input, &in); err != nil {
			return Answer{}, err
		}
		out, b, err := analyze(in)
		if err != nil {
			return Answer{}, err
		}
		raw, err := json.Marshal(out)
		return Answer{Output: raw, Artifacts: map[string][]byte{"chart.svg": b}}, err
	default:
		return Answer{}, errors.New("unknown reference solver")
	}
	data, err := json.Marshal(result)
	return Answer{Output: data}, err
}

var hunk = regexp.MustCompile(`^@@ -[0-9]+(?:,[0-9]+)? \+([0-9]+)(?:,[0-9]+)? @@`)

func reviewDiff(diff string) review {
	out := review{Findings: []finding{}}
	line := 0
	concurrent := strings.Contains(diff, "go func()") && !strings.Contains(diff, ".Lock()")
	for _, l := range strings.Split(diff, "\n") {
		if m := hunk.FindStringSubmatch(l); m != nil {
			line, _ = strconv.Atoi(m[1])
			continue
		}
		if line == 0 || strings.HasPrefix(l, "-") {
			continue
		}
		if strings.HasPrefix(l, "+") {
			switch {
			case concurrent && strings.HasSuffix(strings.TrimSpace(l), "count++"):
				out.Findings = append(out.Findings, finding{line, "race", "P0_BLOCKER"})
			case strings.Contains(l, "i <= Math.min(end, items.length)"):
				out.Findings = append(out.Findings, finding{line, "off_by_one", "P1_HIGH"})
			case strings.Contains(l, "os.Open(") && !strings.Contains(diff, "f.Close()"):
				out.Findings = append(out.Findings, finding{line, "missing_close", "P1_HIGH"})
			}
		}
		if strings.HasPrefix(l, "+") || strings.HasPrefix(l, " ") {
			line++
		}
	}
	return out
}

func solvePlan(ctx context.Context, in itinerary) (plan, error) {
	answer := plan{ptr(false), []visit{}, ptr(0), ptr(0)}
	var dfs func(int, string, int, int, []visit) bool
	dfs = func(visited int, city string, at, spent int, vs []visit) bool {
		if ctx.Err() != nil || spent > in.Budget {
			return false
		}
		if len(vs) == len(in.Required) {
			back, ok := in.route(city, in.Start)
			if !ok || at+back.Minutes > in.Deadline || spent+back.Cents > in.Budget {
				return false
			}
			answer = plan{ptr(true), slices.Clone(vs), ptr(in.Days - 1), ptr(spent + back.Cents)}
			return true
		}
		for i, p := range in.Required {
			if visited&(1<<i) != 0 {
				continue
			}
			road, ok := in.route(city, p.City)
			if !ok {
				continue
			}
			start := max(at+road.Minutes, 1440*p.Day+p.Open)
			end := start + p.Duration
			if end > p.Day*1440+p.Close {
				continue
			}
			if dfs(visited|(1<<i), p.City, end, spent+p.Cents+road.Cents, append(vs, visit{p.ID, start, end})) {
				return true
			}
		}
		return false
	}
	dfs(0, in.Start, in.StartMinute, in.Meal*in.Days+in.Night*(in.Days-1), nil)
	return answer, ctx.Err()
}

func analyze(in tabular) (analysisResult, []byte, error) {
	var rows []map[string]any
	switch in.Format {
	case "csv":
		reader := csv.NewReader(strings.NewReader(in.Dataset))
		columns, err := reader.Read()
		if err != nil {
			return analysisResult{}, nil, err
		}
		for {
			rec, err := reader.Read()
			if err == io.EOF {
				break
			}
			if err != nil {
				return analysisResult{}, nil, err
			}
			m := map[string]any{}
			for i, name := range columns {
				m[name] = rec[i]
			}
			rows = append(rows, m)
		}
	case "json":
		if err := json.Unmarshal([]byte(in.Dataset), &rows); err != nil {
			return analysisResult{}, nil, err
		}
	default:
		return analysisResult{}, nil, errors.New("invalid data format")
	}
	nulls := 0
	count := map[string]int{}
	nums := map[string]float64{}
	for _, r := range rows {
		group, ok := r[in.Group].(string)
		if !ok || group == "" {
			return analysisResult{}, nil, errors.New("missing group")
		}
		cell := r[in.Column]
		if cell == nil || cell == "" {
			nulls++
			continue
		}
		n, err := strconv.ParseFloat(fmt.Sprint(cell), 64)
		if err != nil || math.IsNaN(n) || math.IsInf(n, 0) {
			return analysisResult{}, nil, errors.New("invalid observation")
		}
		count[group]++
		switch in.Operation {
		case "sum", "mean":
			nums[group] += n
		case "max":
			if count[group] == 1 || n > nums[group] {
				nums[group] = n
			}
		case "count":
			nums[group] = float64(count[group])
		default:
			return analysisResult{}, nil, errors.New("invalid aggregate")
		}
	}
	keys := make([]string, 0, len(nums))
	maxAbs := 0.0
	for k := range nums {
		if in.Operation == "mean" {
			nums[k] /= float64(count[k])
		}
		maxAbs = max(maxAbs, math.Abs(nums[k]))
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var buf bytes.Buffer
	fmt.Fprintf(&buf, `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 100 %d">`, len(keys)*12)
	for i, k := range keys {
		fmt.Fprint(&buf, `<rect data-group="`)
		_ = xml.EscapeText(&buf, []byte(k))
		width := 0.0
		if maxAbs > 0 {
			width = 100 * math.Abs(nums[k]) / maxAbs
		}
		fmt.Fprintf(&buf, `" data-value="%g" y="%d" width="%g" height="10"/>`, nums[k], i*12, width)
	}
	fmt.Fprint(&buf, "</svg>")
	return analysisResult{Values: nums, Nulls: &nulls}, buf.Bytes(), nil
}
