package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	catalog "github.com/lamp-agent/lampos/api/specialists"
	bench "github.com/lamp-agent/lampos/benchmarks/specialists"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/gateway"
)

type predictions struct {
	AgentID string                  `json:"agent_id"`
	Version int                     `json:"agent_version"`
	Digest  string                  `json:"dataset_sha256"`
	Answers map[string]bench.Answer `json:"answers"`
}

func readSpecialistFile(path string, value any, max int64) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, max+1))
	if err != nil {
		return err
	}
	if int64(len(raw)) > max || !json.Valid(raw) || !uniqueSpecialistFields(json.NewDecoder(bytes.NewReader(raw)), 0) {
		return errors.New("invalid or oversized specialist JSON file")
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	return d.Decode(value)
}

func uniqueSpecialistFields(d *json.Decoder, depth int) bool {
	if depth > 24 {
		return false
	}
	v, err := d.Token()
	if err != nil {
		return false
	}
	start, ok := v.(json.Delim)
	if !ok {
		return true
	}
	seen := map[string]bool{}
	for d.More() {
		if start == '{' {
			k, e := d.Token()
			s, ok := k.(string)
			if e != nil || !ok || seen[s] {
				return false
			}
			seen[s] = true
		}
		if !uniqueSpecialistFields(d, depth+1) {
			return false
		}
	}
	_, err = d.Token()
	return err == nil
}

func specialistThresholds(path string, digests map[string]string) (map[string]bench.Thresholds, error) {
	var raw map[string]map[string]*float64
	if err := readSpecialistFile(path, &raw, 64<<10); err != nil {
		return nil, err
	}
	if len(raw) != len(digests) {
		return nil, errors.New("threshold file must cover exactly the selected specialists")
	}
	result := map[string]bench.Thresholds{}
	for id, row := range raw {
		a, b, c := row["min_pass_at_1"], row["min_constraint_satisfaction"], row["max_hallucination_rate"]
		if digests[id] == "" || len(row) != 3 || a == nil || b == nil || c == nil {
			return nil, errors.New("invalid specialist threshold fields")
		}
		th := bench.Thresholds{MinPassAt1: *a, MinConstraintSatisfaction: *b, MaxHallucinationRate: *c}
		if !th.Valid() {
			return nil, errors.New("specialist threshold outside zero to one")
		}
		result[id] = th
	}
	return result, nil
}

func predictionSolver(path string, tasks []bench.Task) (bench.SolveFunc, map[string]int, error) {
	var entries []predictions
	if err := readSpecialistFile(path, &entries, 8<<20); err != nil {
		return nil, nil, err
	}
	want := map[string]map[string]bool{}
	for _, t := range tasks {
		if want[t.AgentID] == nil {
			want[t.AgentID] = map[string]bool{}
		}
		want[t.AgentID][t.ID] = true
	}
	answers := map[string]bench.Answer{}
	versions := map[string]int{}
	for _, p := range entries {
		cases := want[p.AgentID]
		digest, e := bench.Digest(p.AgentID)
		if e != nil || len(cases) == 0 || p.Version <= 0 || versions[p.AgentID] != 0 || p.Digest != digest || len(p.Answers) != len(cases) {
			return nil, nil, errors.New("candidate predictions do not match the complete pinned slice")
		}
		versions[p.AgentID] = p.Version
		for id, a := range p.Answers {
			if !cases[id] {
				return nil, nil, errors.New("unexpected case in candidate predictions")
			}
			answers[id] = a
		}
	}
	if len(answers) != len(tasks) {
		return nil, nil, errors.New("missing candidate predictions")
	}
	return func(_ context.Context, t bench.Task) (bench.Answer, error) { return answers[t.ID], nil }, versions, nil
}

func specialistCommand(ctx context.Context, args []string, out, log io.Writer) error {
	f := flags("specialists", log)
	agent := f.String("agent", "all", "sys.* specialist ID or all")
	check := f.Bool("baseline-check", false, "fail if any selected slice misses its thresholds")
	report := f.String("out-md", "", "write the Markdown leaderboard (default stdout)")
	badges := f.String("out-badges", "", "write version-one reference badges (all default thresholds)")
	exportTasks := f.String("out-tasks", "", "export public tasks and corpus digests instead of running")
	predictions := f.String("predictions", "", "evaluate recorded candidate answers against the frozen slice")
	config := f.String("config", "", "evaluate the selected Agent through the native harness and configured model")
	live := f.Bool("live", false, "run the native Agent with the provider supplied by --config")
	thresholds := f.String("thresholds", "", "JSON file with per-Agent pass lines for the selected slices")
	expected := f.Int("agent-version", 0, "expected published Agent revision with --config")
	minPass := f.Float64("min-pass-at-1", 1, "minimum fraction of cases passing on the first attempt")
	minConstraints := f.Float64("min-constraint-satisfaction", 1, "minimum fraction of scored constraints satisfied")
	maxHall := f.Float64("max-hallucination-rate", 0, "maximum fraction of cases with unsupported claims or outputs")
	if err := f.Parse(args); err != nil {
		return err
	}
	th := bench.Thresholds{MinPassAt1: *minPass, MinConstraintSatisfaction: *minConstraints, MaxHallucinationRate: *maxHall}
	customScalar := false
	f.Visit(func(flag *flag.Flag) {
		switch flag.Name {
		case "min-pass-at-1", "min-constraint-satisfaction", "max-hallucination-rate":
			customScalar = true
		}
	})
	if f.NArg() != 0 || !th.Valid() || (*live && *config == "") || (*thresholds != "" && customScalar) || *expected < 0 || *config != "" && *predictions != "" || *expected > 0 && (*config == "" || *agent == "all") ||
		*badges != "" && (*agent != "all" || *config != "" || *predictions != "" || *thresholds != "" || th != bench.DefaultThresholds("") || *report == *badges) {
		return errors.New("invalid specialist selection or thresholds")
	}
	tasks, err := bench.Tasks(*agent)
	if err != nil {
		return err
	}
	digests := map[string]string{}
	for _, t := range tasks {
		if digests[t.AgentID] == "" {
			digests[t.AgentID], err = bench.Digest(t.AgentID)
			if err != nil {
				return err
			}
		}
	}
	if *exportTasks != "" {
		if *report != "" || *check || *badges != "" || *config != "" || *predictions != "" || *thresholds != "" || customScalar {
			return errors.New("task export cannot publish a score")
		}
		return export(*exportTasks, out, func(w io.Writer) error {
			return json.NewEncoder(w).Encode(struct {
				Digests map[string]string `json:"dataset_sha256"`
				Tasks   []bench.Task      `json:"tasks"`
			}{digests, tasks})
		})
	}
	var individual map[string]bench.Thresholds
	if *thresholds != "" {
		individual, err = specialistThresholds(*thresholds, digests)
		if err != nil {
			return err
		}
	}
	solve := bench.SolveFunc(bench.Reference)
	versions := map[string]int{}
	source := "reference"
	if *predictions != "" {
		solve, versions, err = predictionSolver(*predictions, tasks)
		if err != nil {
			return err
		}
		source = "recorded candidate"
	} else if *config != "" {
		env, err := gateway.OpenEvalEnvironment(ctx, *config, "hermetic")
		if err != nil {
			return err
		}
		defer env.Close()
		if env.Chat == nil {
			return errors.New("configured model required for agent evaluation")
		}
		source = "native agent"
		// Run visits each specialist's entire slice before selecting the next
		// blueprint. Bind the version once and check the observed target per case.
		active := eval.AgentTarget{}
		solve = func(ctx context.Context, t bench.Task) (bench.Answer, error) {
			if active.AgentID != t.AgentID {
				target, err := env.SelectAgent(ctx, t.AgentID, *expected)
				if err != nil {
					return bench.Answer{}, err
				}
				active = target
				versions[t.AgentID] = active.AgentVersion
			}
			perCase, cancel := context.WithTimeout(ctx, 2*time.Minute)
			defer cancel()
			res, err := env.Native.RunChatEpisode(perCase, eval.EpisodeRequest{AgentTarget: active, RunID: "specialist-evaluation", Category: t.Track, CaseID: t.ID, Trial: 1, Variant: eval.Variant{Name: "candidate"}}, nil, t.Prompt+"\n"+string(t.Input))
			if res.Cleanup != nil {
				done, close := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				err = errors.Join(err, res.Cleanup(done))
				close()
			}
			if err != nil {
				return bench.Answer{}, err
			}
			if res.AgentTarget != active {
				return bench.Answer{}, errors.New("specialist revision changed during execution")
			}
			return bench.Answer{Output: json.RawMessage(res.PresentationText)}, nil
		}
	} else {
		for id := range digests {
			versions[id] = 1
		}
	}
	scores, err := bench.Run(ctx, *agent, solve)
	if err != nil {
		return err
	}
	passed := true
	results := map[string]catalog.Badge{}
	var md strings.Builder
	fmt.Fprint(&md, "# lamp specialist benchmark scorecard\n\n")
	if source == "reference" {
		fmt.Fprint(&md, "Offline reference programs solved the synthetic tasks using only the public inputs. These results measure fixture and grader behavior. Production Agent quality requires a separate candidate run.\n\n")
	}
	fmt.Fprintf(&md, "**Execution** %s. One attempt per case. An unexpected citation, verdict, itinerary claim, finding or analysis result counts as a case with unsupported output.\n\n", source)
	if individual == nil {
		fmt.Fprintf(&md, "The pass line requires pass@1 ≥ %.3f, satisfied constraints ≥ %.3f and unsupported-output rate ≤ %.3f.\n\n", th.MinPassAt1, th.MinConstraintSatisfaction, th.MaxHallucinationRate)
	} else {
		for _, s := range scores {
			line := individual[s.AgentID]
			fmt.Fprintf(&md, "- %s requires pass@1 ≥ %.3f, satisfied constraints ≥ %.3f and unsupported-output rate ≤ %.3f.\n", s.AgentID, line.MinPassAt1, line.MinConstraintSatisfaction, line.MaxHallucinationRate)
		}
		fmt.Fprintln(&md)
	}
	fmt.Fprint(&md, "| Specialist | Revision | Slice | Passed | Pass@1 | Constraints | Unsupported | Precision | Recall | Gate |\n| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |\n")
	for _, s := range scores {
		line := th
		if individual != nil {
			line = individual[s.AgentID]
		}
		ok := s.Meets(line)
		passed = passed && ok
		verdict := "PASS"
		if !ok {
			verdict = "FAIL"
		}
		fmt.Fprintf(&md, "| %s | %d | %s | %d/%d | %.3f | %.3f | %.3f | %.3f | %.3f | %s |\n", s.AgentID, versions[s.AgentID], s.Track, s.Passed, s.Cases, s.PassAt1, s.ConstraintSatisfaction, s.HallucinationRate, s.Precision, s.Recall, verdict)
		results[s.AgentID] = catalog.Badge{Version: versions[s.AgentID], Track: s.Track, Cases: s.Cases, Passed: s.Passed, PassAt1: s.PassAt1, ConstraintSatisfaction: s.ConstraintSatisfaction, HallucinationRate: s.HallucinationRate, Precision: s.Precision, Recall: s.Recall, MeetsBaseline: ok, Source: source}
	}
	fmt.Fprint(&md, "\n## Corpus digests\n\n")
	for _, s := range scores {
		fmt.Fprintf(&md, "- %s · SHA-256 `%s`\n", s.AgentID, digests[s.AgentID])
		if len(s.Failed) > 0 {
			fmt.Fprintf(&md, "  Failed cases include %s.\n", strings.Join(s.Failed, ", "))
		}
	}
	if err := export(*report, out, func(w io.Writer) error { _, err := io.WriteString(w, md.String()); return err }); err != nil {
		return err
	}
	if *badges != "" {
		if !passed {
			return errors.New("refusing to publish a failed reference baseline")
		}
		if err := export(*badges, out, func(w io.Writer) error { e := json.NewEncoder(w); e.SetIndent("", "  "); return e.Encode(results) }); err != nil {
			return err
		}
	}
	if *check && !passed {
		return errors.New("specialist baseline gate failed")
	}
	return nil
}
