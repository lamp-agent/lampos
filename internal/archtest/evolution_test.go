package archtest

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const anchorCatalog = module + "benchmarks/lamp-personal-bench"

// The synthesizer sees scoped observations and emits declarative patches. The
// evaluator alone may use the frozen graders and the embedded anchor suite.
// Both consume injected capabilities for I/O. Exact imports also cover new
// helper subpackages, build tags, embed, host filesystem and database clients.
type boundary struct {
	imports []string
	symbols map[string][]string
}

var synthesizer = boundary{
	imports: strings.Fields("bytes context encoding/json errors slices strings unicode/utf8"),
	symbols: map[string][]string{
		"fmt":                             {"Errorf"},
		"io":                              {"EOF"},
		"reflect":                         {"DeepEqual"},
		module + "api":                    nil,
		module + "api/evolution":          strings.Fields("CanonicalEventPayload GeneratedGuidance HarnessTuning ParetoFeedback Policy Prompt Proposal SkillCrystallization Synthesis SynthesisRequest ValidBusinessFeedbackReasons ValidMutationJSON"),
		module + "api/skillbundle":        strings.Fields("MediaType ObjectKey ValidName"),
		module + "eval/harvester":         strings.Fields("Message RedactSecretsAndPII"),
		module + "harness/skills/bundler": strings.Fields("Build Bundle CanonicalFile"),
		module + "providers":              strings.Fields("ChatProvider ChatRequest ErrUnavailable EstimateTextTokens EvolutionArchitect Message Part Role"),
	},
}

// A trace compiler can propose typed parameters and build a deterministic
// archive. It receives neither browser access nor an evaluation or SQL client.
var traceCompiler = boundary{
	imports: strings.Fields("bytes context crypto/sha256 encoding/hex encoding/json errors regexp slices strings unicode unicode/utf8"),
	symbols: map[string][]string{
		"fmt":                             {"Errorf"},
		"io":                              {"EOF"},
		"strconv":                         {"Itoa"},
		module + "api":                    nil,
		module + "api/browserflow":        nil,
		module + "api/skillbundle":        {"ValidName", "ValidDigest"},
		module + "eval/harvester":         {"RedactSecretsAndPII"},
		module + "harness/skills/bundler": {"Build", "Bundle"},
		module + "providers":              strings.Fields("ChatProvider ChatRequest EvolutionArchitect Message Part Role ErrUnavailable"),
	},
}

var evaluator = boundary{
	imports: strings.Fields("bytes context crypto/sha256 encoding/json errors math slices strings sync"),
	symbols: map[string][]string{
		"fmt":                    {"Sprintf"},
		"io":                     {"EOF"},
		module + "api":           nil,
		module + "api/evolution": strings.Fields("AgentSuiteCase AgentToolFixture ArenaRequest FeedbackGate Candidate CandidateHistory HistoryPair HistoryArm HasToolStages ParetoFeedback Passed Policy Rejected RequireMissedAlert RequireUnwantedAlert RequireWrongTool RequireIncorrectAnswer RequireMissedContext RequireIncompleteTask RequireBriefingRepair RequireIncorrectBriefing Scorecard ValidAnswerJSON ValidAnswerSchema ValidEventDecision AgentStateCheck ValidateStateCheck ValidateToolFixtures"),
		module + "eval":          strings.Fields("AgentTarget Case EpisodeDriver ProactiveOutcome RunResult SecurityCounts TrialError TrialFailed TrialPassed TrialStatus"),
		module + "eval/runner":   {"DatasetHash", "Options", "Run"},
		module + "eval/graders":  {"LLMJudgeGrader", "Pipeline", "ValidRubricCase"},
		anchorCatalog:            {"Loader"},
	},
}

func evolutionBoundary(pkg string) *boundary {
	switch {
	case within(pkg, "evolution/crystallizer"):
		return &traceCompiler
	case within(pkg, "evolution/mutator"):
		return &synthesizer
	case within(pkg, "evolution/arena"):
		return &evaluator
	}
	return nil
}

func (b *boundary) allowsImport(name string) bool {
	_, local := b.symbols[name]
	return local || slices.Contains(b.imports, name)
}

func (b *boundary) checkUses(file *ast.File) []error {
	var issues []error
	aliases := map[string]string{}
	for _, imp := range file.Imports {
		name, _ := strconv.Unquote(imp.Path.Value)
		if _, ok := b.symbols[name]; !ok {
			continue
		}
		alias := path.Base(name)
		if name == anchorCatalog {
			alias = "personalbench"
		}
		if imp.Name != nil {
			alias = imp.Name.Name
		}
		if alias == "." || alias == "_" {
			issues = append(issues, fmt.Errorf("use a named import for the scoped dependency %s", name))
		}
		aliases[alias] = name
	}
	// Loader.Load accepts a filesystem path. Its empty argument is the
	// embedded release catalog. Keep its constructor bound to that call.
	embedded := map[*ast.SelectorExpr]bool{}
	frozenGrade := map[*ast.SelectorExpr]bool{}
	ast.Inspect(file, func(n ast.Node) bool {
		switch v := n.(type) {
		case *ast.CallExpr:
			if selector := embeddedLoaderCall(v); selector != nil {
				embedded[selector] = true
			}
			if run, grader := frozenRunnerCall(v, aliases); run != nil {
				frozenGrade[run], frozenGrade[grader] = true, true
			}
		case *ast.SelectorExpr:
			id, ok := v.X.(*ast.Ident)
			if !ok || id.Obj != nil {
				break
			}
			pkg, ok := aliases[id.Name]
			if !ok {
				break
			}
			if allowed := b.symbols[pkg]; allowed != nil && !slices.Contains(allowed, v.Sel.Name) {
				issues = append(issues, fmt.Errorf("%s.%s is outside the evaluation data boundary", pkg, v.Sel.Name))
			}
			if pkg == anchorCatalog && !embedded[v] {
				issues = append(issues, fmt.Errorf("use the embedded anchor catalog with Loader{}.Load(ctx, \"\")"))
			}
			if (pkg == module+"eval/runner" && v.Sel.Name == "Run" || pkg == module+"eval/graders" && v.Sel.Name == "Pipeline") && !frozenGrade[v] {
				issues = append(issues, fmt.Errorf("pass the frozen graders.Pipeline directly to runner.Run with only the scoped rubric judge allowed"))
			}
		}
		return true
	})
	return issues
}

func frozenRunnerCall(call *ast.CallExpr, aliases map[string]string) (*ast.SelectorExpr, *ast.SelectorExpr) {
	if len(call.Args) != 5 {
		return nil, nil
	}
	match := func(expr ast.Expr, pkg, symbol string) *ast.SelectorExpr {
		selector, ok := ast.Unparen(expr).(*ast.SelectorExpr)
		if !ok || selector.Sel.Name != symbol {
			return nil
		}
		alias, ok := selector.X.(*ast.Ident)
		if !ok || alias.Obj != nil || aliases[alias.Name] != module+pkg {
			return nil
		}
		return selector
	}
	run := match(call.Fun, "eval/runner", "Run")
	literal, ok := ast.Unparen(call.Args[4]).(*ast.CompositeLit)
	if run == nil || !ok || len(literal.Elts) > 1 {
		return nil, nil
	}
	grade := match(literal.Type, "eval/graders", "Pipeline")
	if grade == nil {
		return nil, nil
	}
	if len(literal.Elts) == 1 {
		field, ok := literal.Elts[0].(*ast.KeyValueExpr)
		if !ok {
			return nil, nil
		}
		key, ok := field.Key.(*ast.Ident)
		judge, isSelector := field.Value.(*ast.SelectorExpr)
		if !ok || key.Name != "Rubric" || !isSelector || judge.Sel.Name != "rubric" {
			return nil, nil
		}
		receiver, ok := judge.X.(*ast.Ident)
		if !ok || receiver.Name != "e" {
			return nil, nil
		}
	}
	return run, grade
}

func embeddedLoaderCall(call *ast.CallExpr) *ast.SelectorExpr {
	method, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || method.Sel.Name != "Load" || len(call.Args) != 2 {
		return nil
	}
	arg, ok := call.Args[1].(*ast.BasicLit)
	if !ok || arg.Kind != token.STRING {
		return nil
	}
	path, err := strconv.Unquote(arg.Value)
	if err != nil || path != "" {
		return nil
	}
	receiver, ok := ast.Unparen(method.X).(*ast.CompositeLit)
	if !ok {
		return nil
	}
	selector, _ := receiver.Type.(*ast.SelectorExpr)
	return selector
}

func TestArenaUsesFrozenGrader(t *testing.T) {
	const imports = "package sample\nimport (r \"" + module + "eval/runner\"; g \"" + module + "eval/graders\")\n"
	for expr, want := range map[string]bool{
		"r.Run(ctx,opts,suite,driver,g.Pipeline{})":                        true,
		"r.Run(ctx,opts,suite,driver,g.Pipeline{Judge:replacement})":       false,
		"r.Run(ctx,opts,suite,driver,g.Pipeline{Rubric:e.rubric})":         true,
		"r.Run(ctx,opts,suite,driver,g.Pipeline{Rubric:replacement})":      false,
		"r.Run(ctx,opts,suite,driver,g.Pipeline{Rubric:e.rubric,Judge:j})": false,
		"r.Run(ctx,opts,suite,driver,replacement)":                         false,
		"r.Run": false,
	} {
		file, err := parser.ParseFile(token.NewFileSet(), "arena.go", imports+"var result = "+expr, 0)
		if err != nil {
			t.Fatal(err)
		}
		if got := evaluator.checkUses(file); (len(got) == 0) != want {
			t.Errorf("%s: %v", expr, got)
		}
	}
}

func TestArenaReceivesDecisionRequirementsOnly(t *testing.T) {
	const header = "package sample\nimport e \"" + module + "api/evolution\"\nvar result = e."
	for expr, allowed := range map[string]bool{
		"FeedbackGate(0)": true, "RequireMissedAlert": true, "RequireUnwantedAlert": true,
		"RequireWrongTool": true, "RequireIncorrectAnswer": true, "RequireMissedContext": true, "RequireIncompleteTask": true,
		"RequireBriefingRepair": true, "RequireIncorrectBriefing": true, "ValidAnswerJSON": true,
		"FeedbackRequirements": false, "FeedbackRepairs": false, "FeedbackContent": false,
		"ReviewedDecisions": false, "Campaign{}": false, "BriefingTrial{}": false, "Lease{}": false,
	} {
		file, err := parser.ParseFile(token.NewFileSet(), "arena.go", header+expr, 0)
		if err != nil {
			t.Fatal(err)
		}
		if issues := evaluator.checkUses(file); (len(issues) == 0) != allowed {
			t.Errorf("unexpected Arena access for %s: %v", expr, issues)
		}
	}
}

func TestEvolutionCapabilities(t *testing.T) {
	for _, pkg := range []string{"evolution/mutator", "evolution/arena", "evolution/mutator/helper", "evolution/arena/helper", "evolution/crystallizer", "evolution/crystallizer/helper"} {
		b := evolutionBoundary(pkg)
		for _, name := range []string{"os", "embed", "io/ioutil", "io/fs", "path/filepath", "database/sql", "net", "syscall", "unsafe", module + "eval/storage"} {
			if b.allowsImport(name) {
				t.Errorf("%s allows %s", pkg, name)
			}
		}
	}
	for _, name := range []string{module + "eval/graders", module + "eval/runner", anchorCatalog, module + "evolution/storage", module + "evolution/arena"} {
		if synthesizer.allowsImport(name) || traceCompiler.allowsImport(name) {
			t.Errorf("synthesizer allows %s", name)
		}
	}
	for _, tc := range []struct {
		b                *boundary
		dep, alias, expr string
		ok               bool
	}{
		{&traceCompiler, module + "providers", "p", "p.EvolutionArchitect", true},
		{&traceCompiler, module + "providers", "p", "p.NewRouter", false},
		{&traceCompiler, module + "harness/skills/bundler", "b", "b.Build", true},
		{&traceCompiler, module + "api/skillbundle", "s", "s.NewDirectory", false},
		{&synthesizer, module + "eval/harvester", "h", "h.RedactSecretsAndPII", true},
		{&synthesizer, module + "eval/harvester", "h", "h.HarvestSessionToCase", false},
		{&synthesizer, module + "api/skillbundle", ".", "NewDirectory", false},
		{&evaluator, "fmt", "output", "output.Println", false},
		{&evaluator, anchorCatalog, "suite", `(suite.Loader{}).Load(ctx,"")`, true},
		{&evaluator, anchorCatalog, "suite", `(suite.Loader{}).Load(ctx,filename)`, false},
		{&evaluator, anchorCatalog, "suite", `suite.Loader{}`, false},
	} {
		source := fmt.Sprintf("package sample\nimport %s %q\nvar probe = %s", tc.alias, tc.dep, tc.expr)
		file, err := parser.ParseFile(token.NewFileSet(), "sample.go", source, 0)
		if err != nil {
			t.Fatal(err)
		}
		if got := tc.b.checkUses(file); (len(got) == 0) != tc.ok {
			t.Errorf("%s: %v", tc.expr, got)
		}
	}
}
