// Package archtest verifies package and deployment boundaries across build targets.
package archtest

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const module = "github.com/lamp-agent/lampos/"
const storeFixture = "harness/store/internal/storetest"

// Command imports are exact. The two local Hands factories are explicit development
// and evaluation fixtures. Production entry points only compose their own role.
var commands = map[string][]string{
	"lamp-evolved":     {"api/evolution/controlrpc", "internal/evolved", "pkg/identity", "pkg/telemetry", "pkg/lifecycle"},
	"lamp-app":         {"app", "pkg/telemetry", "pkg/identity", "pkg/lifecycle", "pkg/resilience/host", "pkg/resilience/defcon"},
	"lamp-gateway":     {"internal/host/gateway"},
	"lamp-runtime":     {"internal/host/runtime"},
	"lamp-realtime":    {"internal/host/realtime"},
	"lamp-scheduler":   {"scheduler"},
	"lamp-computerd":   {"computer/hands", "computer/cluster", "pkg/telemetry", "pkg/lifecycle", "pkg/resilience/host", "pkg/resilience/defcon"},
	"lamp-guestd":      {"computer/guestd", "pkg/telemetry", "pkg/lifecycle"},
	"lamp-guest-relay": {"computer/security/egress", "pkg/lifecycle", "pkg/telemetry"},
	"lamp-edge":        {"api", "api/edge", "pkg/identity", "computer/edge/exec", "computer/edge/transport", "computer/edge/workspace", "pkg/telemetry", "pkg/lifecycle"},
	"lamp-mcp-worker":  {"pkg/lifecycle", "pkg/telemetry", "pkg/fault"},
	"lamp-eval":        {"api", "api/specialists", "benchmarks/specialists", "api/hands", "benchmarks/adapters/gaia", "benchmarks/adapters/longmemeval", "benchmarks/adapters/osworld", "benchmarks/adapters/swebench", "benchmarks/adapters/taubench", "benchmarks/lamp-personal-bench", "computer/hands", "eval", "eval/graders", "eval/replay", "eval/runner", "eval/storage", "internal/evalhost", "providers", "pkg/lifecycle", "pkg/telemetry"},
	"lampd":            {"internal/host/allinone", "app", "computer/hands", "internal/evolved"},
}

var layers = map[string][]string{
	"api":        {},
	"pkg":        {"api"},
	"app":        {"api", "pkg/telemetry", "pkg/plugin", "pkg/pgpool", "pkg/stream"},
	"providers":  {"api", "pkg/telemetry", "pkg/plugin"},
	"harness":    {"api", "providers", "pkg/identity", "pkg/runqueue", "pkg/telemetry", "pkg/plugin"},
	"computer":   {"api", "pkg/identity", "pkg/telemetry", "pkg/plugin", "pkg/pgpool", "pkg/lifecycle"},
	"realtime":   {"api", "providers", "pkg/telemetry"},
	"eval":       {"api", "providers", "pkg/telemetry"},
	"evolution":  {"api", "eval"},
	"benchmarks": {"api", "eval"},
	"scheduler":  {"api", "pkg/outbox", "pkg/identity", "pkg/runqueue", "pkg/telemetry", "pkg/plugin", "pkg/pgpool", "pkg/lifecycle", "pkg/compliance"},
	"gateway":    {"api", "pkg/identity", "pkg/outbox", "providers", "harness", "computer/security", "computer/edge/routing", "computer/edge/transport", "realtime", "eval", "scheduler", "pkg/telemetry", "pkg/plugin", "pkg/pgpool", "pkg/lifecycle", "pkg/stream", "pkg/compliance"},
	"cmd":        {},
	"internal":   {},
	"deploy":     {},
}

// Each engineering plane has a narrow group of production callers. Listing
// these edges separately preserves the existing service and protocol boundaries.
var planeConsumers = map[string][]string{
	"pkg/crypto/envelope":           {"gateway", "gateway/connectors", "pkg/outbox"},
	"pkg/resilience":                {"app", "gateway", "harness/engine"},
	"pkg/resilience/chaos":          {"pkg/resilience", "gateway", "providers", "harness/engine", "harness/store", "harness/artifacts", "app/enrichers", "internal/evalhost"},
	"pkg/resilience/defcon":         {"pkg/resilience", "pkg/outbox", "harness/durable", "harness/memory", "harness/tools/remote", "app", "app/enrichers", "computer/hands", "computer/lifecycle", "computer/node", "computer/scheduler", "gateway", "gateway/authn", "gateway/connectors", "harness/engine", "harness/store/memstore", "harness/store/pgstore", "providers", "pkg/resilience/defcon/cluster", "pkg/resilience/host", "pkg/telemetry", "scheduler", "internal/evalhost"},
	"pkg/resilience/defcon/cluster": {"pkg/resilience/host"},
	"pkg/resilience/host":           {"gateway", "scheduler"},
	"pkg/boundary":                  {"gateway", "harness/engine", "harness/tools", "providers/internal/model", "providers/mediagen", "providers/openai", "realtime", "internal/evalhost"},
	"pkg/admission":                 {"app", "computer/hands", "computer/security", "gateway", "gateway/calls", "gateway/preview"},
	"pkg/fault":                     {"harness/durable", "app", "computer/hands", "computer/node", "computer/scheduler", "computer/skillcache", "gateway", "gateway/calls", "gateway/internalrpc", "gateway/preview", "harness/engine", "harness/store", "harness/store/contracts", "harness/tools/remote", "pkg/admission", "pkg/resilience/chaos", "pkg/resilience/defcon", "pkg/telemetry", "providers", "providers/anthropic", "providers/gemini", "providers/mediagen", "providers/openai", "providers/search", "scheduler/adapters", "scheduler/rpc"},
}

func within(path, prefix string) bool {
	return path == prefix || strings.HasPrefix(path, prefix+"/")
}

// Only the facade composes store implementations. Both backends can run
// shared contract assertions without importing one another, even in tests.
func allowsStoreImport(pkg, name string, test bool) bool {
	if within(name, "database/sql") {
		return !within(pkg, "harness/store/contracts") && !within(pkg, "harness/store/memstore") && !within(pkg, storeFixture)
	}
	if name == module+storeFixture {
		return test && slices.Contains(testFixtures[pkg], storeFixture)
	}
	if !within(name, module+"harness/store") || within(name, module+"harness/store/contracts") {
		return true
	}
	for _, component := range []string{"harness/store/contracts", "harness/store/memstore", "harness/store/pgstore", "harness/store/admission", storeFixture} {
		if within(pkg, component) {
			return within(name, module+component)
		}
	}
	return true
}

func TestStoreIsolation(t *testing.T) {
	if allowsStoreImport("harness/store", module+storeFixture, false) || !allowsStoreImport("harness/store", module+storeFixture, true) {
		t.Error("only facade tests may use store fixtures in the root package")
	}
	components := []string{"contracts", "memstore", "pgstore", "admission"}
	for _, component := range components {
		pkg := "harness/store/" + component
		sql := component == "pgstore" || component == "admission"
		if allowsStoreImport(pkg, "database/sql", false) != sql {
			t.Errorf("unexpected database/sql access for %s", pkg)
		}
		if allowsStoreImport(pkg, module+"harness/store", false) {
			t.Errorf("%s may not depend on its facade", pkg)
		}
		backend := component == "memstore" || component == "pgstore"
		if allowsStoreImport(pkg, module+storeFixture, false) || allowsStoreImport(pkg, module+storeFixture, true) != backend {
			t.Errorf("unexpected store fixture access for %s", pkg)
		}
		for _, dep := range components {
			name := module + "harness/store/" + dep
			if allowsStoreImport(pkg+"/helper", name, false) != (dep == "contracts" || dep == component) {
				t.Errorf("unexpected access from %s/helper to %s", pkg, name)
			}
		}
	}
}

func checkImport(t *testing.T, file, pkg, name string) {
	t.Helper()
	if name == "plugin" {
		t.Errorf("%s: use static plugin registration instead of shared objects", file)
	}
	if within(pkg, "pkg/plugin") {
		if other, ok := strings.CutPrefix(name, module); ok && !within(other, "api") && !within(other, "pkg/plugin") && !within(other, "pkg/telemetry") {
			t.Errorf("%s: plugin contracts cannot depend on service implementations: %s", file, name)
		}
		if name == "os/exec" || name == "net/http" || name == "net" || name == "database/sql" && !within(pkg, "pkg/plugin/extension/store") {
			t.Errorf("%s: plugin contracts cannot own process, network or database clients: %s", file, name)
		}
	}
	if within(pkg, "gateway/interop") {
		// Protocol codecs receive the same narrow backend in local and split deployments.
		if other, ok := strings.CutPrefix(name, module); ok && !within(other, "api") && other != "gateway/interop" && !within(other, pkg) {
			t.Errorf("%s: interoperability adapters may only import API contracts and their own protocol layer: %s", file, name)
		}
	}
	if within(pkg, "harness/security/ifc") {
		// Keep policy independent of the session store, engine and service wiring.
		if other, ok := strings.CutPrefix(name, module); ok && !slices.Contains([]string{"api", "providers", "pkg/telemetry"}, other) {
			t.Errorf("%s: IFC may only depend on the shared contracts and telemetry: %s", file, name)
		}
	}
	if boundary := evolutionBoundary(pkg); boundary != nil {
		if !boundary.allowsImport(name) {
			t.Errorf("%s: dependency outside %s capabilities: %s", file, pkg, name)
		}
		return
	}
	layer, _, _ := strings.Cut(pkg, "/")
	if other, ok := strings.CutPrefix(name, module); ok {
		if (pkg == "harness/registry" || pkg == "harness/compaction") && within(other, "harness/store") {
			t.Errorf("%s: %s must be independent of session storage: %s", file, pkg, name)
		}
		if other == "computer/edge/exec" && pkg != "cmd/lamp-edge" {
			t.Errorf("%s: local execution belongs to the paired device command dispatcher", file)
			return
		}
		if within(other, "pkg/plugin/extension/store") && !within(pkg, "pkg/plugin/extension/store") && pkg != "gateway" && pkg != "scheduler" {
			t.Errorf("%s: extension persistence belongs to its gateway and scheduler hosts: %s", file, name)
			return
		}
		if layer == "pkg" && !within(other, "api") && !within(other, "pkg") {
			t.Errorf("%s: shared foundation imports a service: %s", file, name)
			return
		} else if (within(other, "deploy") || within(other, "internal")) &&
			!(layer == "cmd" && slices.Contains(commands[strings.TrimPrefix(pkg, "cmd/")], other)) &&
			!(pkg == "internal/evalhost" && other == "internal/evalhost/drillfixture") {
			t.Errorf("%s: production package may not import deployment or private test tooling: %s", file, name)
		} else if layer == "evolution" && strings.HasPrefix(other, "eval/") {
			t.Errorf("%s: evaluation internals are reserved for the arena and the mutator's evidence redactor: %s", file, name)
		} else if pkg == "internal/evolved" {
			allowed := []string{"api", "benchmarks/specialists", "evolution", "gateway", "harness/registry", "harness/store", "providers", "pkg/telemetry", "pkg/pgpool", "pkg/lifecycle", "pkg/resilience/host", "pkg/resilience/defcon"}
			if other != "eval" && !slices.ContainsFunc(allowed, func(prefix string) bool { return within(other, prefix) }) {
				t.Errorf("%s: forbidden evolution service dependency %s", file, name)
			}
		} else if layer == "cmd" {
			if file == "cmd/lamp-eval/evolution.go" && other != "api" {
				t.Errorf("%s: evolution controls use the authenticated Agent API: %s", file, name)
			}
			if !slices.Contains(commands[strings.TrimPrefix(pkg, "cmd/")], other) {
				t.Errorf("%s: forbidden command dependency %s", file, name)
			}
		} else if callers, plane := planeConsumers[other]; plane {
			if !slices.Contains(callers, pkg) {
				t.Errorf("%s: unregistered %s consumer %s", file, other, pkg)
			}
		} else if layer == "pkg" && !within(other, "api") && !slices.Contains(foundationImports[pkg], other) {
			t.Errorf("%s: unregistered shared foundation dependency %s", file, other)
		} else if layer == "deploy" || layer == "internal" {
			if !slices.Contains(toolImports[pkg], other) {
				t.Errorf("%s: undeclared tooling dependency %s", file, other)
			}
		} else if strings.HasPrefix(pkg, "gateway/") && !within(other, "api") && !slices.Contains(gatewayAdapterImports[pkg], other) {
			t.Errorf("%s: adapter dependency belongs in gateway composition: %s", file, other)
		} else if pkg == "providers/internal/model" && other == "pkg/lifecycle" {
			// Validate model deadlines before constructing the network transport.
		} else if layer != "providers" && strings.HasPrefix(other, "providers/") && !slices.Contains(providerAdapters[pkg], other) {
			t.Errorf("%s: consume the model contracts, not provider-specific implementations: %s", file, other)
		} else if !within(other, layer) && !slices.ContainsFunc(layers[layer], func(prefix string) bool { return within(other, prefix) }) {
			t.Errorf("%s: forbidden package dependency %s", file, name)
		}
		return
	}
	if strings.HasPrefix(name, "go.opentelemetry.io/otel/sdk") || strings.HasPrefix(name, "go.opentelemetry.io/otel/exporters") || strings.HasPrefix(name, "github.com/prometheus/") {
		if !within(pkg, "pkg/telemetry") {
			t.Errorf("%s: telemetry SDKs and exporters belong in pkg/telemetry: %s", file, name)
		}
	}
	if layer == "api" {
		first, _, _ := strings.Cut(name, "/")
		if strings.Contains(first, ".") || name == "C" || name == "database/sql" || name == "os/exec" {
			t.Errorf("%s: API contracts may not import %s", file, name)
		}
	}
	if layer == "evolution" && (name == "os" || name == "net/http" || name == "syscall" || name == "unsafe") {
		t.Errorf("%s: offline evolution code must use scoped persistence and provider contracts: %s", file, name)
	}
	if layer == "harness" || layer == "evolution" || pkg == "cmd/lamp-edge" || within(pkg, "computer/edge") {
		if (name == "os/exec" && pkg != "computer/edge/exec") || slices.ContainsFunc([]string{"github.com/docker/docker", "github.com/moby/moby", "github.com/containerd/containerd", "github.com/containers/podman", "github.com/opencontainers/runc", "github.com/firecracker-microvm/firecracker-go-sdk"}, func(s string) bool { return within(name, s) }) {
			t.Errorf("%s: host execution dependency %s", file, name)
		}
	}
	if layer == "harness" || layer == "eval" || layer == "realtime" {
		businessTransport := pkg == "harness/tools/remote"
		if strings.Contains(name, "openai") || (layer != "realtime" && name == "net/http" && !businessTransport) {
			t.Errorf("%s: model transports belong in providers: %s", file, name)
		}
	}
}

// Foundation-to-foundation imports beyond the dedicated capabilities in planeConsumers.
var foundationImports = map[string][]string{
	"pkg/plugin":                 {"pkg/telemetry"},
	"pkg/plugin/extension/store": {"pkg/plugin", "pkg/plugin/extension"},
	"pkg/compliance":             {"pkg/identity"},
	"pkg/outbox":                 {"pkg/telemetry"},
	"pkg/resilience/chaos":       {"pkg/identity"},
	"pkg/resilience/host":        {"pkg/telemetry"},
}

// Gateway adapters may use API contracts and these exact dependencies. Explicit
// sibling edges keep composition in the root even across platform build tags.
var gatewayAdapterImports = map[string][]string{
	// Arena fixtures exercise the same tool, egress, and grant checks as live runs.
	"gateway/agenteval": {
		"computer/security", "eval", "eval/harvester", "eval/replay", "gateway/connectors", "gateway/internalrpc",
		"harness", "harness/artifacts", "harness/engine", "harness/plan", "harness/quota", "harness/registry",
		"harness/security/ifc", "harness/skills", "harness/store", "harness/store/contracts", "harness/tools",
		"pkg/identity", "pkg/lifecycle", "pkg/pgpool", "pkg/plugin", "providers",
	},
	"gateway/authn": {"harness", "harness/store", "pkg/identity"}, // Scoped principals and persistent grants.
	// The split call driver bridges the media transport to the session and artifact stores.
	"gateway/calls": {
		"gateway/internalrpc", "harness", "harness/artifacts", "harness/engine", "harness/memory",
		"harness/registry", "harness/store/contracts", "pkg/telemetry", "providers", "realtime",
	},
	// Outbound tools share authenticated credentials, public web policy and speculative limits.
	"gateway/connectors": {
		"computer/security", "computer/security/egress", "gateway/authn", "gateway/channels", "gateway/internalrpc",
		"gateway/speculative", "harness", "harness/mcp", "harness/registry", "harness/security/ifc",
		"harness/speculative", "harness/store/contracts", "harness/tools", "harness/tools/vault",
		"pkg/identity", "pkg/plugin", "pkg/telemetry", "providers", "providers/search", "scheduler/adapters",
	},
	"gateway/edgeregistry": {"harness"},                       // Scoped session reader contract.
	"gateway/internalrpc":  {"pkg/identity", "pkg/telemetry"}, // Signed service requests and trusted trace propagation.
	"gateway/interop/a2a":  {"gateway/interop"},
	"gateway/interop/mcp":  {"gateway/interop"},
	"gateway/preview":      {"pkg/identity"},
	"gateway/speculative":  {"pkg/telemetry"},
}

var providerAdapters = map[string][]string{
	"gateway/connectors":  {"providers/search"}, // Public search tool backend.
	"gateway":             {"providers/mediagen", "providers/search"},
	"harness/tools/media": {"providers/mediagen"}, // Operation, request and streaming asset contracts.
}

// Role hosts, the eval host and its fixtures are libraries linked by their commands.
// Other registered tools are standalone executables outside deployment closures.
func standaloneTool(pkg string) bool {
	_, registered := toolImports[pkg]
	return registered && !within(pkg, "internal/evalhost") && !within(pkg, "internal/host")
}

var toolImports = map[string][]string{
	"internal/host/gateway":  {"gateway"},
	"internal/host/runtime":  {"gateway"},
	"internal/host/realtime": {"gateway"},
	"internal/host/allinone": {"gateway"},

	"internal/evalhost":              {"api", "api/canvas", "api/hands", "api/outbox", "api/pulse", "api/rewind", "api/traffic", "benchmarks/specialists", "eval", "eval/drills", "eval/replay", "gateway", "harness", "harness/artifacts", "harness/codemode", "harness/engine", "harness/memory", "harness/plan", "harness/quota", "harness/registry", "harness/rewind", "harness/security/ifc", "harness/skills", "harness/store", "harness/swarm", "harness/tools/media", "internal/evalhost/drillfixture", "pkg/identity", "pkg/lifecycle", "pkg/outbox", "pkg/stream", "pkg/telemetry", "providers", "providers/mediagen", "scheduler"},
	"internal/evalhost/drillfixture": {"api", "harness", "harness/tools/remote"},
	"internal/buildtool":             {},
	"deploy/identity":                {"api/traffic", "pkg/identity"},
	"deploy/tests/phase3_bundle":     {"api/skillbundle", "harness/skills/bundler"},
	"deploy/tests/phase7_client":     {"api", "api/hands", "api/s3", "api/skillbundle", "pkg/identity", "harness/skills/bundler"},
}

type testImport struct{ file, pkg, other string }

// Walk every build target, including files excluded by the current GOOS.
func walkGoFiles(t *testing.T, root string, visit func(path, pkg string, test bool) error) error {
	t.Helper()
	return fs.WalkDir(os.DirFS(root), ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			// These exact .gitignore paths contain deployment data, build output and
			// frontend dependencies. A developer's live workspace can contain Go
			// documents and may change while this test runs.
			switch path {
			case "var", "bin", "dist", "web/node_modules":
				return fs.SkipDir
			}
			// Follow the Go tool's source directory discovery.
			if path != "." && (strings.HasPrefix(entry.Name(), ".") || strings.HasPrefix(entry.Name(), "_") ||
				entry.Name() == "testdata" || entry.Name() == "vendor") {
				return fs.SkipDir
			}
			return nil
		}
		if entry.Name() == "go.mod" && path != "go.mod" {
			t.Errorf("%s: nested Go module has no registered architecture boundary", path)
		}
		if !strings.HasSuffix(path, ".go") || strings.HasPrefix(entry.Name(), ".") || strings.HasPrefix(entry.Name(), "_") {
			return nil
		}
		pkg := filepath.ToSlash(filepath.Dir(path))
		return visit(path, pkg, strings.HasSuffix(path, "_test.go"))
	})
}

func TestPackageBoundaries(t *testing.T) {
	root := filepath.Join("..", "..")
	graph := map[string]map[string]bool{}
	testPackages := map[string]bool{}
	mains := map[string]bool{}
	var testImports []testImport
	var productionFiles, testFiles int
	err := walkGoFiles(t, root, func(path, pkg string, test bool) error {
		layer, _, _ := strings.Cut(pkg, "/")
		if _, ok := layers[layer]; !ok {
			t.Errorf("%s: unregistered package layer %s", path, layer)
		}
		standalone := standaloneTool(pkg)
		mode := parser.ImportsOnly
		boundary := evolutionBoundary(pkg)
		if !test && boundary != nil {
			mode = 0
		} else if !test && (layer == "cmd" || standalone) {
			mode = parser.SkipObjectResolution
		}
		file, err := parser.ParseFile(token.NewFileSet(), filepath.Join(root, filepath.FromSlash(path)), nil, mode)
		if err != nil {
			return err
		}
		if !test && boundary != nil {
			for _, err := range boundary.checkUses(file) {
				t.Errorf("%s: %v", path, err)
			}
		}
		if layer == "cmd" || standalone {
			if layer == "cmd" {
				if _, ok := commands[strings.TrimPrefix(pkg, "cmd/")]; !ok {
					t.Errorf("%s: unregistered deployment package %s", path, pkg)
				}
			}
			if file.Name.Name != "main" && !(test && file.Name.Name == "main_test") {
				t.Errorf("%s: registered executable must use package main", path)
			}
			if !test {
				for _, decl := range file.Decls {
					if fn, ok := decl.(*ast.FuncDecl); ok && fn.Name.Name == "main" && fn.Recv == nil &&
						fn.Type.Params.NumFields() == 0 && fn.Type.Results.NumFields() == 0 && fn.Type.TypeParams.NumFields() == 0 {
						mains[pkg] = true
					}
				}
			}
		}
		if test {
			testFiles++
			testPackages[pkg] = true
		} else {
			productionFiles++
			if graph[pkg] == nil {
				graph[pkg] = map[string]bool{}
			}
		}
		for _, imp := range file.Imports {
			name, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				return err
			}
			if name == strings.TrimSuffix(module, "/") || strings.HasPrefix(name, ".") {
				t.Errorf("%s: invalid local package import %q", path, name)
			}
			if !allowsStoreImport(pkg, name, test) {
				t.Errorf("%s: forbidden store dependency %s", path, name)
			}
			other, local := strings.CutPrefix(name, module)
			if strings.HasPrefix(pkg, "gateway/") && other == "gateway" {
				t.Errorf("%s: gateway adapters must not import the composition root", path)
			}
			if test {
				if local {
					testImports = append(testImports, testImport{path, pkg, other})
				} else if layer == "api" || name == "plugin" {
					checkImport(t, path, pkg, name)
				}
			} else {
				checkImport(t, path, pkg, name)
				if local {
					graph[pkg][other] = true
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	usedFixtures := map[string]map[string]bool{}
	for _, imp := range testImports {
		if _, ok := graph[imp.other]; !ok {
			t.Errorf("%s: unresolved test import %s", imp.file, imp.other)
		}
		if !allowsTestImport(imp, graph[imp.pkg]) {
			t.Errorf("%s: unregistered test dependency %s", imp.file, imp.other)
		}
		if !graph[imp.pkg][imp.other] && slices.Contains(testFixtures[imp.pkg], imp.other) {
			if usedFixtures[imp.pkg] == nil {
				usedFixtures[imp.pkg] = map[string]bool{}
			}
			usedFixtures[imp.pkg][imp.other] = true
		}
	}
	for pkg, extras := range testFixtures {
		for _, dep := range extras {
			if !usedFixtures[pkg][dep] {
				t.Errorf("%s: remove obsolete test fixture access to %s", pkg, dep)
			}
		}
	}
	var edges, onlyTests int
	for pkg, deps := range graph {
		edges += len(deps)
		for dep := range deps {
			if graph[dep] == nil {
				t.Errorf("%s: unresolved production import %s", pkg, dep)
			}
		}
	}
	for pkg := range testPackages {
		if graph[pkg] == nil {
			onlyTests++
		}
	}
	t.Logf("%d package directories (%d production, %d test-only), %d production files, %d test files, %d distinct local production edges, %d deployment commands", len(graph)+onlyTests, len(graph), onlyTests, productionFiles, testFiles, edges, len(commands))

	for cmd, deps := range commands {
		if !mains["cmd/"+cmd] {
			t.Errorf("missing cmd/%s build target with main()", cmd)
		}
		for _, dep := range deps {
			if !graph["cmd/"+cmd][dep] {
				t.Errorf("cmd/%s: remove unused command dependency %s", cmd, dep)
			}
		}
	}
	for pkg := range toolImports {
		if standaloneTool(pkg) && !mains[pkg] {
			t.Errorf("missing main() for standalone tool %s", pkg)
		}
	}
	checkImageImports(t, root, graph)
	// Parse all OS-specific files as one architecture so a reverse dependency
	// in a Windows or Darwin implementation is visible on the Linux CI worker.
	state := map[string]int{}
	var visit func(string, []string)
	visit = func(pkg string, chain []string) {
		if state[pkg] == 1 {
			t.Errorf("import cycle: %s", strings.Join(append(chain, pkg), " -> "))
			return
		}
		if state[pkg] == 2 {
			return
		}
		state[pkg] = 1
		for dep := range graph[pkg] {
			visit(dep, append(chain, pkg))
		}
		state[pkg] = 2
	}
	for pkg := range graph {
		visit(pkg, nil)
	}
	checkPackageGraph(t, root, graph, testPackages, testImports)
}
