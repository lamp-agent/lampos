package archtest

import (
	"slices"
	"strings"
)

// An integration fixture can compose more services than its package can serve.
// Keep these extra local imports exact and limited to *_test.go. External and
// same-package tests can always exercise the dependencies shipped by their host.
var testFixtures = map[string][]string{
	"app":                          {"internal/streamtest"},
	"app/enrichers":                {"pkg/identity"},
	"benchmarks/adapters/gaia":     {"eval/runner"},
	"benchmarks/adapters/osworld":  {"computer/hands"},
	"benchmarks/adapters/taubench": {"eval/runner"},
	"cmd/lamp-app":                 {"pkg/plugin"},
	"cmd/lamp-eval":                {"harness/registry", "pkg/identity"},
	"computer/cluster":             {"pkg/identity"},
	"computer/drivers/dockerdev":   {"computer/drivers/firecracker", "pkg/admission"},
	"computer/drivers/mock":        {"computer/security"},
	"computer/guestd":              {"computer/security/egress"},
	"computer/images":              {"computer/drivers", "computer/drivers/dockerdev", "computer/guestd", "computer/security"},
	"computer/lifecycle":           {"pkg/pgpool"},
	"computer/node":                {"computer/drivers/mock"},
	"computer/scheduler":           {"pkg/pgpool"},
	"deploy/tests/phase7_client":   {"computer/hands"},
	"deploy/tests/phase8":          {"computer/drivers", "computer/guestd", "computer/node", "computer/security", "computer/skillcache", "computer/snapshot", "harness/skills", "providers"},
	"eval/runner":                  {"eval/storage", "providers"},
	"eval/storage":                 {"eval/runner", "pkg/pgpool"},
	"evolution/pipeline":           {"eval/harvester", "evolution/mutator", "harness/registry", "internal/evalhost", "providers"},
	"evolution/storage":            {"evolution/crystallizer", "evolution/miner", "evolution/pipeline", "gateway", "harness", "harness/registry", "harness/store", "internal/evalhost", "pkg/pgpool", "providers", "scheduler"},
	"evolution/workflow":           {"providers"},
	"gateway":                      {"app", "app/enrichers", "app/stream", "benchmarks/lamp-personal-bench", "computer/cluster", "computer/drivers/mock", "computer/edge/workspace", "computer/guestd", "computer/hands", "computer/lifecycle", "computer/node", "computer/scheduler", "computer/snapshot", "harness/mcp", "harness/plan", "harness/skills/bundler", "harness/swarm", "harness/tools/vault", "internal/evalhost/drillfixture", "internal/streamtest", "providers/openai", "scheduler/rpc"},
	"gateway/connectors":           {"pkg/fault"},
	"gateway/edgeregistry":         {"harness/store"},
	"harness/catalog":              {"harness/skills", "harness/tools", "providers"},
	"harness/durable":              {"harness"},
	"harness/engine":               {"harness/catalog", "harness/skills/bundler", "pkg/identity", "pkg/pgpool", "providers/mediagen"},
	"harness/memory":               {"harness/store", "pkg/pgpool"},
	"harness/registry":             {"harness/skills", "harness/store"},
	"harness/store":                {"harness/artifacts", "harness/plan", "harness/rewind", storeFixture, "pkg/compliance", "pkg/identity", "pkg/outbox", "pkg/pgpool", "pkg/resilience/defcon"},
	"harness/store/memstore":       {storeFixture},
	"harness/store/pgstore":        {storeFixture, "pkg/pgpool"},
	"harness/tools/media":          {"harness/store"},
	"internal/browserflowtest":     {"computer/guestd", "evolution/crystallizer", "evolution/miner", "evolution/storage", "evolution/workflow", "gateway", "harness", "harness/engine", "harness/registry", "harness/security/ifc", "harness/skills", "harness/store", "pkg/pgpool", "providers", "scheduler"},
	"internal/evalhost":            {"benchmarks/adapters/gaia", "benchmarks/adapters/longmemeval", "benchmarks/lamp-personal-bench", "computer/hands", "eval/graders", "eval/runner", "harness/middleware", "pkg/plugin"},
	"internal/verif":               {"app/stream", "pkg/boundary"},
	"pkg/compliance":               {"pkg/pgpool"},
	"pkg/lifecycle":                {"pkg/pgpool"},
	"pkg/outbox":                   {"pkg/pgpool"},
	"providers":                    {"pkg/boundary", "pkg/identity", "providers/mediagen", "providers/search"},
	"providers/openai":             {"providers"},
	"providers/realtime":           {"providers"},
	"scheduler":                    {"harness", "harness/registry", "harness/store"},
}

func allowsTestImport(i testImport, production map[string]bool) bool {
	layer, _, _ := strings.Cut(i.pkg, "/")
	if layer == "api" && !within(i.other, "api") || layer == "pkg" && !within(i.other, "pkg") && !within(i.other, "api") {
		return false
	}
	if i.pkg == i.other || within(i.other, "api") || production[i.other] {
		return true
	}
	return slices.Contains(testFixtures[i.pkg], i.other)
}
