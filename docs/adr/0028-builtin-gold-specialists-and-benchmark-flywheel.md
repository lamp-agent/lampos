# ADR 0028 · Built-in specialists, typed handoffs and benchmark-gated publication

Accepted for lamp. A business Agent can delegate research, verification, review, travel planning and data analysis by declaring specialist IDs in its published blueprint. The platform owns the specialist revisions. The caller retains control of which specialists receive work, the data they receive and the limits on that work.

## Releases and authority

The registry seeds five `TASK_SPECIALIST` definitions with visibility `PUBLIC_PLATFORM` and logical owner `SYSTEM`. SQL represents this owner with a null user foreign key. Each revision contains its model role, prompt, limits, tool grants, delegation contract and exact SHA-256 skill mount. The skill registry publishes deterministic archives assembled from embedded release files. Repeated startup verifies existing definitions and mounts. PostgreSQL migration 0022 introduces the platform namespace and durable release records. [Catalog](../../harness/catalog/catalog.go) · [PostgreSQL schema](../../deploy/postgres/migrations/0022_system_specialist_catalog.up.sql)

A bare ID and `@stable` select the current active published revision. An explicit `@v1` selects a previously published, unrevoked revision. A parent may grant multiple channels for one ID. Bare and `@stable` name the same channel. An explicit pin needs its own grant. The worker resolves the requested channel, records its observed revision and rechecks current authority at dispatch. An explicit pin preserves behavior subject to current tool, skill, sandbox, memory and egress restrictions. Rollback revokes the withdrawn revision, including explicit pins. Tenant write APIs reject creation or publication in the reserved namespace.

Studio fetches the public catalog through authenticated `GET /bff/v1/specialists`, backed by `GET /v1/agent-api/specialists`. The API returns declared capabilities, skill names, input and output contracts, the active revision and the source of its benchmark badge. The picker presents the description, capabilities, release channels and badge. Saving a Studio selection writes to the caller's `handoff_agent_ids`. Execution requires an authorized installed parent, a committed source event and a matching current handoff. Task and swarm admission carry the initiating participant, quota, deployment and request ceilings, and IFC restrictions. [Agent API](../../api/openapi/v1/agent-api.yaml) · [Delegation checks](../../harness/engine/specialist_delegation.go)

## A three-line museum concierge

Create the business Agent with an authenticated `POST /v1/agent-api/agents`. The complete blueprint uses the three prompt lines from the public API integration test.

```json
{
  "agent_id": "museum-concierge",
  "archetype": "COMPANION",
  "visibility": "PRIVATE",
  "version": {
    "system_prompt": "Help a museum visitor.\nAsk specialists to check the facts and plan the visit.\nSummarize the evidence.",
    "handoff_agent_ids": ["sys.deep-researcher", "sys.travel-planner", "sys.cross-verifier@v1"]
  }
}
```

These mounts expose `spawn_subagent`, `spawn_swarm`, `get_task_status` and `read_artifact` within the effective grants. A single delegation can send `{"target_agent_id":"sys.cross-verifier@v1","input":{"task":"Check the gallery ticket prices."}}`. The initial receipt identifies the accepted child. The parent can retrieve its synthesis with `get_task_status`. A swarm can send research and itinerary tasks together with one `input` per member. An itinerary request needs `constraints.max_budget_cents`, such as `{"task":"Plan a gallery visit","constraints":{"max_budget_cents":5000,"required_pois":["gallery"]}}`. The durable barrier returns each child's synthesis under its task key. [Museum integration test](../../gateway/specialists_e2e_test.go)

All five input contracts require a nonblank `task`. A caller may add structured `context`, `constraints` and explicit parent-session `artifact_ids` as permitted by the selected schema. The runtime checks the schema and authorizes each artifact before creating a child. After admission, the child's durable receipt identifies which parent artifacts it can read. Reads require the same owner, parent and child binding. An ID from a sibling session fails this check.

The parent receives `status`, `confidence`, `executive_summary`, `citations` and a host-issued `detail_artifact_uri` (empty for an inline response). Explicit detail, a report over 4 KiB, or a synthesis over the configured budget triggers artifact storage under the parent's scope and the active child lease. The default budget is 800 tokens. The current implementation bounds serialized UTF-8 bytes conservatively, including citations and the URI. A parent can read the full artifact on demand. [Output policy](../../harness/engine/specialist_output.go)

## Released capabilities

| Specialist and skill | Runtime behavior and scope |
| --- | --- |
| `sys.deep-researcher` · `research-methodology` | The plan ledger tracks the claims. `web_search` and `web_fetch` provide dated evidence when the deployment has configured them. `read_artifact` accepts scoped evidence. `memory_search` uses the same implementation as `search_memory` and requires permission to read this Agent's memory. The skill calls for two independent sources per key claim and labels evidence gaps. |
| `sys.cross-verifier` · `claim-audit-protocol` | Works in its own task with memory disabled. It checks supplied artifacts and web sources, uses `run_tool_script` for arithmetic or date checks and reports supported, contradicted and unsupported claims with corrections. |
| `sys.code-reviewer` · `rigorous-code-review` | Reads supplied text and explicitly delegated diff, snapshot and test-result artifacts. A fixed Python script in the ephemeral worker computes a unified diff, literal search matches and exact-line assertions. Reviews cover correctness, concurrency, resource lifetime and missing tests. Repository test outcomes come from supplied receipts. A personal device mount belongs to the owner's interactive root session. |
| `sys.travel-planner` · `constraint-itinerary-solver` | Uses the plan ledger, web search and Code Mode. For every successful answer the host runs its fixed goja verifier over up to 31 consecutive days and 256 stops, checking integer-cent costs, hotel nights, opening windows, transfers and required stops. The plan can carry rainy-day alternatives. Fares and opening hours are as reliable as the supplied evidence. |
| `sys.data-analyst` · `reproducible-data-analysis` | Requires one CSV, JSON or SQLite artifact, a format and a numeric column. SQLite also needs a table. The host binds up to 47 KiB of input to the pinned worker script. The script checks up to 20,000 rows. The execution receipt ties the source hash and skill digest to the computed statistics. The host publishes a CSV summary and SVG chart in the parent's artifact namespace. |

The runtime can accept a zero-confidence `FAILED` response when it cannot verify a travel or analysis result. The public contracts describe the normalized output. A successful travel response also supplies an `itinerary` to the host, which validates it and includes it in the detailed report. [Released blueprints](../../harness/catalog/builtins/v1.go) · [Computation checks](../../harness/engine/specialist_compute.go)

## Benchmark evidence and publication

The release includes 23 synthetic cases across five tracks. The checks score research provenance, claim-level precision and recall, line-anchored review findings and clean controls, itinerary feasibility, and numerical results with artifact evidence. Each frozen track has a SHA-256 digest. The v1 defaults require full first-attempt passage, full constraint satisfaction and zero cases with unsupported output. These locally authored slices exercise selected skills from the corresponding benchmark families. [Cases and grading](../../benchmarks/specialists) · [Reference scorecard](../BENCHMARK_SCORECARD.md)

```sh
go run ./cmd/lamp-eval specialists --baseline-check --out-md docs/BENCHMARK_SCORECARD.md
go run ./cmd/lamp-eval specialists --agent sys.travel-planner --config "$LAMP_EVAL_CONFIG" --agent-version 1 --baseline-check
```

The first command grades the deterministic reference programs offline. Its badge says `reference` and applies to v1. The second command needs a configured model and evaluates the selected revision in an isolated native harness over supplied evidence. The hermetic evaluation disables personal computer access. Its scores measure returned answers and submitted evidence. The separate production integration tests exercise real artifact storage, goja itinerary validation and sandbox job recovery. The CLI can also grade complete recorded candidate answers with `--predictions`, matching their version and corpus digest. Its reports support regression analysis. Platform publication follows the fenced evolution workflow.

An allowlisted operator with an unexpired signed personal bearer may call `POST /v1/agent-api/agents/sys.travel-planner/evolution/trigger`. Both the gateway and the evolution worker check the authenticated tenant/user against `LAMP_SPECIALIST_ADMINS`, a JSON array of `tenant_id` and `user_id` objects. Static development credentials and business app credentials have no platform administration grant. The worker measures the baseline and candidate over the complete frozen specialist slice and the fixed Arena anchors. Promotion requires measured token usage and latency, the specialist pass line, the anchor and security gates, the policy's targeted gain, and operator approval. The approval transaction verifies the campaign, candidate revision, slice digest and current release before publishing the `candidate` badge and moving the stable pointer. [Arena measurements](../../internal/evolved/specialists.go) · [Promotion transaction](../../evolution/storage/specialists.go)

