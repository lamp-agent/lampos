// Command lamp-eval executes scoped benchmark matrices and inspects their reports.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/replay"
	"github.com/lamp-agent/lampos/eval/runner"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

func main() {
	telemetry.InstallLogging()
	ctx, cancel := lifecycle.ProcessContext()
	defer cancel()
	// Offline commands do not need deployment exporters, listeners or the
	// default audit sink. The drill owns its temporary audit segment.
	if len(os.Args) > 1 && (os.Args[1] == "drill" || os.Args[1] == "demo" || os.Args[1] == "route-review" || os.Args[1] == "--version") {
		if err := command(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil && !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(os.Stderr, "lamp-eval:", err)
			os.Exit(1)
		}
		return
	}
	stop, err := telemetry.StartService(ctx, "lamp-eval", telemetry.Config{})
	if err == nil {
		err = command(ctx, os.Args[1:], os.Stdout, os.Stderr)
		stop()
	}
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "lamp-eval:", err)
		os.Exit(1)
	}
}

func command(ctx context.Context, args []string, out, log io.Writer) error {
	const commands = "lamp-eval demo | list-suites | run | compare | gate | route-review | harvest | evolution | specialists | drill | --version"
	if len(args) == 1 && args[0] == "--version" {
		_, err := fmt.Fprintln(out, "LampOS v"+lifecycle.ReleaseVersion)
		return err
	}
	if len(args) == 0 {
		return errors.New("usage: " + commands)
	}
	switch args[0] {
	case "-h", "--help", "help":
		_, err := fmt.Fprintln(out, "Usage: "+commands+"\nUse a subcommand with --help for options.")
		return err
	case "demo":
		return demoCommand(ctx, args[1:], out, log)
	case "drill":
		return drillCommand(ctx, args[1:], out, log)
	case "list-suites":
		if len(args) != 1 {
			return errors.New("list-suites takes no arguments")
		}
		for _, s := range eval.SuiteCatalog() {
			if _, err := fmt.Fprintf(out, "%s\t%s\n", s.ID, s.Description); err != nil {
				return err
			}
			for _, track := range s.Tracks {
				if _, err := fmt.Fprintf(out, "  %s\n", track); err != nil {
					return err
				}
			}
		}
		return nil
	case "specialists":
		return specialistCommand(ctx, args[1:], out, log)
	case "run":
		return run(ctx, args[1:], out, log)
	case "compare":
		return compare(ctx, args[1:], out, log)
	case "gate":
		return gate(ctx, args[1:], out, log)
	case "route-review":
		return routeReview(ctx, args[1:], out, log)
	case "harvest":
		return harvest(ctx, args[1:], out, log)
	case "evolution":
		return evolutionCommand(ctx, args[1:], out, log)
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func flags(name string, log io.Writer) *flag.FlagSet {
	f := flag.NewFlagSet(name, flag.ContinueOnError)
	f.SetOutput(log)
	return f
}

type matrix struct {
	Variants []eval.Variant          `json:"variants"`
	Prices   map[string]runner.Price `json:"prices"`
}

func readMatrix(path, names string) (matrix, error) {
	var m matrix
	if path != "" {
		if names != "" {
			return m, errors.New("choose either --variants or --matrix")
		}
		f, err := os.Open(path)
		if err != nil {
			return m, err
		}
		defer f.Close()
		b, err := readBounded(f, 1<<20)
		if err != nil {
			return m, err
		}
		dec := json.NewDecoder(strings.NewReader(string(b)))
		dec.DisallowUnknownFields()
		if !json.Valid(b) {
			return m, errors.New("invalid matrix JSON")
		}
		if err := dec.Decode(&m); err != nil {
			return m, err
		}
		if len(m.Variants) == 0 {
			return m, errors.New("missing matrix variants")
		}
		for _, v := range m.Variants {
			if err := api.ValidateDisabledMiddleware(v.DisabledMiddleware); err != nil {
				return m, err
			}
		}
		return m, nil
	}
	if names == "" {
		names = "default"
	}
	for _, name := range strings.Split(names, ",") {
		v, err := runner.NamedVariant(strings.TrimSpace(name))
		if err != nil {
			return m, err
		}
		m.Variants = append(m.Variants, v)
	}
	return m, nil
}

// Publish each requested file only after the complete representation is written.
func export(path string, stdout io.Writer, write func(io.Writer) error) error {
	if path == "" || path == "-" {
		return write(stdout)
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".lamp-report-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err := write(f); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

func run(ctx context.Context, args []string, out, log io.Writer) (err error) {
	f := flags("run", log)
	name := f.String("suite", "lamp-personal-bench", "suite from list-suites")
	track := f.String("track", "", "run only cases in this track")
	mode := f.String("mode", "agent-api", "agent-api or bff")
	injectFaults := f.Bool("inject-faults", false, "enable deterministic evaluation faults")
	cassetteMode := f.String("cassette-mode", "", "record or replay provider exchanges")
	cassetteDir := f.String("cassette-dir", "", "directory for the selected cassette")
	agentID := f.String("agent-id", "", "published agent blueprint to evaluate")
	agentVersion := f.Int("agent-version", 0, "expected current agent revision (omit to select the current revision at startup)")
	dataset := f.String("dataset-dir", "", "mounted dataset directory or native JSONL")
	variants := f.String("variants", "", "comma-separated predefined variants or disable:<middleware-id>")
	matrixPath := f.String("matrix", "", "JSON file with variants and optional model prices per million tokens")
	k := f.Int("k", 1, "trials per variant and case")
	workers := f.Int("concurrency", 2, "maximum concurrent episodes")
	output := f.String("output", "", "Markdown (.md) or JSON (.json) report, default stdout as Markdown")
	jsonPath := f.String("out-json", "", "write the full JSON report (use - for stdout)")
	mdPath := f.String("out-md", "", "write the Markdown report (use - for stdout)")
	strict := f.Bool("require-pass", false, "return failure if a trial fails grading or execution")
	config := f.String("config", "", "lamp YAML with configured inference roles (default: suite fixtures)")
	backend := f.String("backend", "hermetic", "hermetic or postgres-valkey using dedicated eval services")
	store := storageFlags(f)
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("unexpected run arguments")
	}
	if *mode != "agent-api" && *mode != "bff" {
		return errors.New("--mode must be agent-api or bff")
	}
	if *output != "" && (*jsonPath != "" || *mdPath != "") {
		return errors.New("use --output or --out-json/--out-md")
	}
	if *output != "" {
		if strings.EqualFold(filepath.Ext(*output), ".json") {
			*jsonPath = *output
		} else {
			*mdPath = *output
		}
	}
	if *jsonPath == "" && *mdPath == "" {
		*mdPath = "-"
	}
	if *jsonPath != "" && *mdPath != "" {
		if *jsonPath == "-" && *mdPath == "-" {
			return errors.New("JSON and Markdown require separate destinations")
		}
		if *jsonPath != "-" && *mdPath != "-" {
			jsonFile, err := filepath.Abs(*jsonPath)
			if err != nil {
				return err
			}
			mdFile, err := filepath.Abs(*mdPath)
			if err != nil {
				return err
			}
			if rel, err := filepath.Rel(jsonFile, mdFile); err == nil && rel == "." {
				return errors.New("JSON and Markdown require separate destinations")
			}
		}
	}
	if *injectFaults && *name != "lamp-personal-bench" {
		return errors.New("--inject-faults requires the native benchmark suite")
	}
	if (*cassetteMode == "") != (*cassetteDir == "") || *cassetteMode != "" && *cassetteMode != "record" && *cassetteMode != "replay" {
		return errors.New("--cassette-mode=record|replay and --cassette-dir must be supplied together")
	}
	var explicitVersion bool
	f.Visit(func(flag *flag.Flag) {
		if flag.Name == "agent-version" {
			explicitVersion = true
		}
	})
	if explicitVersion && (*agentVersion <= 0 || *agentID == "") {
		return errors.New("--agent-version requires --agent-id and a positive version")
	}
	m, err := readMatrix(*matrixPath, *variants)
	if err != nil {
		return err
	}
	reports, closeReports, err := store.open(ctx)
	if err != nil {
		return err
	}
	defer closeReports()
	var tape *replay.Cassette
	if *cassetteMode != "" {
		tape, err = replay.Open(*cassetteMode, *cassetteDir)
		if err != nil {
			return err
		}
		ctx = replay.WithCassette(ctx, tape)
	}
	binding, err := bindAgentSuite(ctx, *name, *dataset, *config, *backend, *agentID, *agentVersion)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, binding.close()) }()
	if *track != "" {
		binding.loader = trackLoader{binding.loader, *track}
	}
	binding.driver, err = evaluationDriver(*mode, binding.driver)
	if err != nil {
		return err
	}
	r, err := runner.Run(ctx, runner.Options{AgentTarget: binding.target, Suite: *name, DatasetDir: *dataset, Mode: *mode, CassetteMode: *cassetteMode, InjectFaults: *injectFaults, Variants: m.Variants, K: *k, Concurrency: *workers, Prices: m.Prices}, binding.loader, binding.driver, binding.grader)
	if r.ID == "" {
		return err
	}
	runErr := err
	if runErr == nil {
		runErr = ctx.Err()
	}
	if runErr != nil {
		r.IncompleteReason = eval.RunInterrupted
	} else if tape != nil {
		if finishErr := tape.Finish(); finishErr != nil {
			r.IncompleteReason = eval.CassetteValidationFailed
			runErr = fmt.Errorf("finalize cassette: %w", finishErr)
		}
	}
	// A canceled job can already have consumed provider tokens. Retain its
	// observations under the original owner's context and a bounded save.
	defer func() { err = errors.Join(runErr, err) }()
	saveCtx, cancelSave := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancelSave()
	saveErr := reports.save(saveCtx, r)
	if saveErr == nil {
		fmt.Fprintln(log, "Saved run", r.ID)
	}
	var jsonErr, mdErr error
	if *jsonPath != "" {
		jsonErr = export(*jsonPath, out, func(w io.Writer) error { return runner.JSON(w, r) })
	}
	if *mdPath != "" {
		mdErr = export(*mdPath, out, func(w io.Writer) error { return runner.Markdown(w, r) })
	}
	writeErr := errors.Join(jsonErr, mdErr)
	if saveErr != nil {
		if *jsonPath != "" && jsonErr == nil {
			return fmt.Errorf("save run %s: %w (full report exported to %s)", r.ID, errors.Join(saveErr, mdErr), *jsonPath)
		}
		path := filepath.Join(store.dir, "recovery", r.ID+".json")
		recoveryErr := export(path, io.Discard, func(w io.Writer) error { return runner.JSON(w, r) })
		if recoveryErr != nil {
			return fmt.Errorf("persist or recover run %s: %w", r.ID, errors.Join(saveErr, writeErr, recoveryErr))
		}
		return fmt.Errorf("save run %s: %w (full report recovered at %s)", r.ID, errors.Join(saveErr, writeErr), path)
	}
	if writeErr != nil {
		return fmt.Errorf("export saved run %s: %w", r.ID, writeErr)
	}
	for _, v := range r.Variants {
		if v.Metrics.Errors > 0 || (*strict && v.Metrics.Failed > 0) {
			return fmt.Errorf("variant %q had %d failed and %d errored trials (report saved)", v.Variant.Name, v.Metrics.Failed, v.Metrics.Errors)
		}
	}
	return nil
}

type trackLoader struct {
	loader eval.SuiteLoader
	track  string
}

func (l trackLoader) Load(ctx context.Context, dir string) ([]eval.Case, error) {
	cases, err := l.loader.Load(ctx, dir)
	if err != nil {
		return nil, err
	}
	var matches []eval.Case
	for _, c := range cases {
		if c.Category == l.track {
			matches = append(matches, c)
		}
	}
	if len(matches) == 0 {
		return nil, fmt.Errorf("track %q has no cases in the selected suite", l.track)
	}
	return matches, nil
}

func compare(ctx context.Context, args []string, out, log io.Writer) error {
	f := flags("compare", log)
	output := f.String("output", "", "Markdown (.md) or JSON (.json) output")
	baseline := f.String("baseline", "", "baseline JSON report or stored run ID")
	candidate := f.String("candidate", "", "candidate JSON report or stored run ID")
	store := storageFlags(f)
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() == 2 && *baseline == "" && *candidate == "" {
		*baseline, *candidate = f.Arg(0), f.Arg(1)
	} else if f.NArg() != 0 {
		return errors.New("provide two report paths/IDs or --baseline and --candidate")
	}
	a, b, err := reportPair(ctx, *store, *baseline, *candidate)
	if err != nil {
		return err
	}
	return export(*output, out, func(w io.Writer) error {
		if strings.EqualFold(filepath.Ext(*output), ".json") {
			return runner.CompareJSON(w, a, b)
		}
		return runner.CompareMarkdown(w, a, b)
	})
}
