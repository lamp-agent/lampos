# ADR 0025 · First-class plugins and cognitive middleware

Accepted for lamp Phase 25

## Decision

Each host owns a [registry](../../pkg/plugin) of statically linked adapters and a typed interface for each of its slots. A deployment can supply a registration function from its own Go module. The same registry starts built-ins and custom adapters, validates their configurations, limits hook lifetimes and publishes diagnostics. The dependency graph remains acyclic across services. No binary loading or global mutable registration is required.

Runtime extension packages bind existing adapters to an authorized scope. This separation gives operators control over code and credentials while creators can publish a workflow without rolling any processes. The [development guide](../PLUGIN_DEVELOPMENT.md) contains a buildable main package and a sample `lamp-extension.yaml`.

| Slot | Host and contract | Responsibility |
| --- | --- | --- |
| `provider` | [Providers](../../providers/plugins.go) | Chat, embeddings, realtime, search and media. Resolve a configured logical route and family. Keep the verifier on a reserved route. |
| `sandbox_driver` | [Computer](../../computer/drivers) and [edge routing](../../computer/edge/routing) | Start and manage the selected carrier or access an already paired device. A tunnel cannot provision a VM. |
| `harness_middleware` | [DynamicHarness](../../harness/engine/middleware.go) | Ordered, bounded observations and optional contributions to model context. |
| `tool_and_pack` | [Tool registry](../../harness/tools) | Native tools, exact skill mounts, MCP, HTTP and gRPC. Share grant checks and durable dispatch between direct and scripted calls. |
| `trigger_adapter` | [Scheduler](../../scheduler/adapters) | Normalize an authenticated event or cron slot before transactional admission. |
| `bff_enricher` | [Application](../../app/enrichers/registry.go) | Resolve a typed tag to a presentation slot under the verified viewer and session. |

## Kernel authority

The runtime owns lease epochs, durable receipts, quota reservations, policy intersection and delegated passports. Providers retain deterministic prefix construction. The host propagates W3C trace context. Neither a package field nor a middleware return value can replace these facilities. External observers receive immutable metadata. A context enricher may contribute bounded untrusted data outside the static prefix. The integration tests cover [declared plugins in a full turn](../../gateway/plugin_compiled_test.go) and [IFC enforcement](../../harness/engine/middleware_test.go).

The [pipeline](../../harness/middleware/pipeline.go) sorts by priority then ID. Entry hooks traverse forward, exit hooks unwind. The host owns each continuation. Priorities at or below zero belong to `SYSTEM_SECURITY_BAND`. The pipeline verifies the concrete built-in type, ID and fixed priority before use. It rejects missing or forged gates. It invokes the skill barrier on the original model batch, IFC before dispatch and artifact handling at the result boundary. Scripts and resumed steps retain these checks.

| Middleware | Priority | Run override |
| --- | ---: | --- |
| `middleware.taint_ifc` | −300 | Locked |
| `middleware.skill_two_phase_barrier` | −200 | Locked |
| `middleware.artifact_offload` | −100 | Locked |
| `middleware.memory_recall` | 100 | Optional |
| `middleware.tail_pin_plan_and_canvas` | 200 | Optional |
| `middleware.speculative_cache` | 300 | Optional |

An external middleware chooses a priority from 1 through 10000. Only optional middleware IDs can appear in `disabled_middleware` on run overrides or trial variants. Unknown IDs fail validation against the active registry. Use a paired evaluation to measure the effect of a change.

## Activation, faults and shutdown

1. Snapshot configuration and schema, validate locally and reject duplicate IDs. Order dependencies deterministically before any initializer runs.
2. Initialize and start in dependency order. Unwind initialized plugins when startup fails. Publish the ready service only after its typed bindings have been checked.
3. Isolate callback panics. A failed optional observer discards its result. A failed authorization check blocks work. Never automatically replay a remote write just because its response could not be projected.
4. Drain service work on shutdown. Stop accepting hooks, wait for in-flight callbacks to release state and close plugins in reverse dependency order. Flush telemetry after service teardown.

Go adapters are trusted native code. Deadlines bound the wait for isolated hooks and abandoned callbacks retain concurrency permits. Go cannot forcibly terminate a goroutine. A driver borrowing mutable buffers or holding an execution fence must cooperate with cancellation. A streaming connection retains its parent lifetime. Deploy code requiring process-level isolation behind a separately managed service.

The [runtime transformer](../../pkg/plugin/extension/transform.go) admits a bounded subset of JavaScript expressions. It caps input, output, syntax, reference count, concurrent VMs and execution time. A fresh VM receives JSON data without filesystem, network or host function bindings. These are work and allocation bounds in a shared Go heap. There is no private OS heap quota per expression.

## Scope and consistency

[Migration 0019](../../deploy/postgres/migrations/0019_extension_packages.up.sql) follows the interoperability migration. Apply it before starting Runtime or Scheduler. The [store](../../pkg/plugin/extension/store) serializes writes to one tenant and target, including the first installation, and rejects collisions. Replacing a package is atomic. The memory backend is for an individual development runtime.

An Agent creator manages a non-system definition within their tenant. An app key manages its own application. The two scopes never implicitly merge. A user credential cannot operate on another person's installation. The BFF resolves card bindings through the authorized session, including room membership and actor type for business traffic. Destination configuration belongs to the operator. Plugin inventory excludes executable text, actual configuration and endpoint secrets.

A committed change is visible on the next resolution. Runtime rechecks pending [tool bindings](../../harness/engine/tool_extensions.go) before side effects, including Code Mode. A changed binding invalidates prior authorization for that proposal. An accepted remote action retains its receipt. Scheduler holds the scope through event admission. BFF resolves current bindings when filling a new slot. A previously committed view keeps its original history.

## Inventory and troubleshooting

Use `GET /v1/agent-api/plugins` with the authenticated caller. Add exactly one managed target to include installed contributions. The scoped package list distinguishes installation from remote availability. A health read does not invoke a business tool. [Gateway](../../gateway/plugins.go) merges matching kinds, IDs and versions, retaining unhealthy replica status. Runtime, Realtime and Scheduler publish every 30 seconds and remove their own snapshot on graceful shutdown. PostgreSQL ages out snapshots after 90 seconds. Authorized computer status supplies driver information.

A co-located application exposes its registry directly. For a separate application, set `LAMP_APP_PLUGIN_INVENTORY=true` on lamp-app with the public workload JWKS and pin `LAMP_APP_PLUGIN_URL` to its internal HTTPS origin on Gateway. The BFF checks a Gateway workload token with audience `app`. It needs no signing key or runtime database access. Keep `/internal/v1/plugins` off the public reverse proxy. If this lookup fails, Gateway marks the partial result with `X-Lamp-Plugin-Inventory-Partial: app`. Studio also merges the serving BFF's own inventory.

With telemetry enabled, inspect `lamp.plugin.call`, `lamp_plugin_duration_ms` and `lamp_plugin_failures_total`. Administrative checks without a request ancestor record metrics without disconnected root traces. Start with [the split-service test](../../gateway/plugin_hydration_test.go) to distinguish publication, model exposure, remote tool dispatch, response projection and final card hydration.

## Rollback

Remove the scoped package or replace it with a reviewed prior document. This affects future dispatch and leaves durable history intact. Roll back native adapters by deploying a known build. The [down migration](../../deploy/postgres/migrations/0019_extension_packages.down.sql) deletes package definitions and process health rows. Reserve it for an intentional schema rollback after stopping dependent services and preserving approved manifests.
