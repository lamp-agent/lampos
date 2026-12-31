# LampOS Architecture

LampOS is a multi-tenant Agent platform. A creator publishes a blueprint and test suites. A business server calls the Agent API on behalf of an authenticated user. The runtime owns the canonical execution history, scoped model context, checkpoints and tool receipts. The business application owns its IM records, delivery state and rendering. A UI cursor and a run journal sequence are never interchangeable.

**Lumi** is a consumer of this platform. Its BFF can select an ordinary registered companion, maintains a separate [IM ledger](LUMI_IM.md), and calls the Gateway over HTTP. Existing `dot-default` conversations retain their identity. Application credentials grant runtime access to the associated Agent. Creator controls for suites, evaluation jobs and rollout require a separate creator identity.

The [creator example](../examples/business-sdk/creator_loop.py) exercises this separation. [Platform acceptance](../deploy/tests/creator_platform.py) tests the five-process path, including retries, holdout isolation, negative feedback, rollback, later promotion and a separate Lumi registration. The test model is deterministic.

The [business server example](../examples/business-server/README.md) runs outside the platform with an application key and its own message store. It can serve a custom specialist or the registered Lumi companion. Only the application maps its login to an external user and room.

For a creator's tool evaluation, the [trial driver](../gateway/agenteval/eval_fixture_tools.go) copies the allowed catalog of the pinned release into an isolated session. The copy contains schemas and descriptions only. Each synthetic response requires a matching invocation in its specified turn. The [grader](../eval/graders/trajectory.go) compares per-step proposals with dispatch observations. [Arena](../evolution/arena/fixture_checks.go) checks the resulting evidence for training and held-out cases before rollout. Live HTTP and gRPC endpoints are outside that trial environment.

## Service map

The default [Compose stack](../docker-compose.yml) runs three containers, `postgres`, `lampd` and `web`. The combined server embeds the scheduler and BFF. It reads session windows directly from PostgreSQL and wakes workers and stream readers in process. The optional `cluster` profile adds Valkey, MinIO and a one-time bucket initializer.

Configure Valkey for OIDC sign-in, OAuth connectors, messaging channels, LiveKit, chaos drills and Edge gateway advertisement. Owner erasure requires both Valkey and object storage.

The [Helm chart](../deploy/helm/lampos/README.md) runs Gateway, Runtime and Realtime as separate deployments of the same `lampos` image using `--roles gateway`, `--roles harness` and `--roles realtime`. Each deployment receives its own signing key. Split services share Valkey and object storage.

| Process | Authority and work | Peers |
| --- | --- | --- |
| `lamp-app` | Consumer BFF. Attaches presentation directives, lexes model text incrementally, publishes skeleton slots, and hydrates them asynchronously. Persists authorized UI projections. | Browser via `/bff/v1`, platform via authenticated Gateway HTTP, optional business enrichment RPC |
| `lamp-gateway` | Public authentication, scoped admission and rate limits, Agent REST and resumable SSE, authenticated MCP and A2A endpoints, fleet views, call admission, paired-device ingress and wildcard-origin port previews. Standalone startup requires a Runtime origin. | App and API callers, Runtime, Realtime, remote Hands and paired Edge |
| `lamp-runtime` | Runs the DynamicHarness, durable turn workers, model and tool dispatch, interactive decisions, plan and swarm checkpoints, memory extraction, canvas edits and media reconciliation. | PostgreSQL, Valkey, object storage, providers, authenticated Hands, business tools and Scheduler |
| `lamp-scheduler` | Owns cron, timers, debounced events, idle memory admission, due remote waits, swarm timeouts, evolution signals and campaign admission, business and A2A webhook delivery, and leased erasure jobs. Reconciles due media by signed RPC to Runtime. | PostgreSQL, Valkey, private Runtime, Computerd, object storage, BFF projections and registered webhook receivers |
| `lamp-computerd` | Places and fences personal computers and headless leases within the owner’s data region. Cluster nodes operate their assigned Docker or Firecracker carrier, warm pool, verified skills and portable snapshots. | Authenticated Runtime / Gateway, peer nodes, Guestd and object storage |
| `lamp-guestd` | In-sandbox daemon for durable jobs, skill installation, scoped working directories, browser targets, file checkpoints and guest port access. | Computerd through the configured guest transport |
| `lamp-edge` | Serves a paired directory through an outbound gateway tunnel. Mounts default to read-only. Local flags enable checkpointed edits, individually approved commands and private previews on exact loopback ports. The device owner controls restore. | Local owner, gateway WebSocket and multiplexed streams |
| `lamp-realtime` | Owns live audio/video connections, vision frame selection, barge-in and synchronized final turns. Uses the same Agent policy and delegates background work to Runtime. | Call clients, model providers, Runtime and session storage |
| `lamp-evolved` | Owns offline campaigns, bounded synthesis, candidate evaluation and transactional canary decisions. Verifies the Gateway workload and Agent creator. | PostgreSQL, skill CAS, providers, isolated evaluation environments and Gateway |
| `lamp-eval` | Executes benchmark suites and grading, stores trial receipts and compares variants. Harvesting uses authorized sessions and redacts identifiers. | Benchmark adapters, providers, evaluation storage, production API or local test harness |
| `lampd` | Single-binary composition of gateway, runtime, realtime and BFF for local development and single-node deployments, with an optional offline loopback mode. | Local workbench and configured dependencies |
| `lamp-guest-relay`, `lamp-mcp-worker` | Two restricted deployment helpers. The former relays guest egress and the latter bridges deployment-declared stdio MCP programs. | Guest network and MCP transport, respectively |

The server composition code lives in `gateway/` with cohesive domain sub-packages (`connectors`, `authn`, `agenteval`, `calls`, `internalrpc`). The public gateway returns from service construction before model clients and the harness are created. Model HTTP and WebSocket protocols live in `providers/`, storage is isolated into `harness/store/{contracts,admission,memstore,pgstore}` behind the `harness/store` facade, and `harness/engine` delegates standalone tools and active-turn folding to `harness/builtins` and `harness/compaction`. Package dependency boundaries and LOC cohesion budgets are enforced automatically in CI. [Role entry points](../cmd) · [Service composition](../gateway/service.go) · [Dependency fitness test](../internal/archtest/architecture_test.go) · [Cohesion budgets](../internal/archtest/package_cohesion_test.go)

## From a message to a visible result

1. Gateway resolves the authenticated tenant, owner, Agent and session. For a business room it also checks the application and acting participant. An external message ID deduplicates submission. An `INGEST_ONLY` event joins history without scheduling inference.
2. Runtime serializes admission for the session and resolves the authorized session behavior revision under the current Agent grant. PostgreSQL commits work before a local or Valkey wake hint. A worker can discover committed work after a lost hint. The common SQL queue operation lives in `pkg/runqueue`.
3. TurnDriver constructs the model request from the active history, pinned skill guidance, plan and selected canvas lines. The context tail carries changing state. Provider adapters canonicalize schemas and the static prefix. StreamDriver uses the same policy for call history and tools.
4. Runtime saves a model's proposed tool batch before executing it. A fenced step records the intent and stable operation ID. A result and its associated history or journal events become visible after commit. A run transition also records any business notification in its transaction. Scheduler delivers the outbox outside that transaction.
5. BFF consumes neutral events and addresses hydration by slot ID. Browsers retrieve authorized canvas revisions or short-lived media access when displaying a card. Session history sequence, session journal cursor and BFF view cursor are different positions. A reconnect must present the cursor from that endpoint under the same viewing authority.

The public and consumer contracts specify the request shapes, cursors and authentication. Business gRPC tools use the configured service method and descriptor or reflection at the destination. [Agent API](../api/openapi/v1/agent-api.yaml) · [Gateway API](../api/openapi/v1/gateway.yaml) · [Consumer BFF](../api/openapi/v1/bff.yaml) · [Business RPC](../harness/tools/remote)

At stream admission the gateway bounds the connection by the remaining verified credential lifetime on a monotonic clock. The BFF derives its local deadline from the authorized session response and includes the request's travel time in that budget. Subsequent authorization checks can shorten the deadline. Application revocation and wall-clock expiry remain independently effective. While the workbench authorizes a switch to another conversation, it suspends interaction with the previous composer and restores its draft if the switch fails.

## State and ownership

| State | Authority and recovery |
| --- | --- |
| Users, sessions, events and revisions | PostgreSQL 17 is authoritative. Bootstrap creates the user, default Lumi companion, and primary session atomically. Each installed companion has one primary per owner. Published Agent revisions are execution preconditions. A subsequent turn resolves the current active revision or an eligible experiment assignment. Manual publishing supersedes experimental pins. |
| Session windows | The SQL snapshot loads the latest eligible summary and events after its coverage boundary. When configured, Valkey 8 caches expiring projections. Fills coalesce per owner, session and lineage. A stale fill cannot replace a newer head. The default window is 10 conversational turns for a companion and 50 for a specialist. |
| Branches, rewind and memory | A fork records visible event intervals. New commits allocate above the physical high-water mark. Rewind can select conversation, workspace or both. Restoring files first saves a safety checkpoint and preserves Git metadata and ignored paths. Memory extraction uses authorized local evidence with coverage and supersession lineage. |
| Agent runs | PostgreSQL stores the checkpoint, lease epoch, expiry, tool journal, steering, queue and barriers. Workers recheck the current grant and lease before side effects. Only an expired running lease increments the crash-takeover counter. The fourth consecutive takeover with the default maximum of three quarantines the run. |
| Skills, artifacts and workspaces | Single-node Compose stores media, immutable artifacts, skill bundles and imports under `/app/var/media` on the application volume. Split services use object storage for immutable bytes and portable snapshots. SQL metadata binds references to the owner and session. Skill bundles are content addressed and verified before installation. One owner has one logical computer, with separate session directories and browser targets. Guestd stores shadow objects under its private state directory on the persistent volume, outside the writable checkout. |
| Evolution campaigns | PostgreSQL stores idempotent triggers, leased stages, immutable candidate blueprints, evidence receipts and cohort outcomes. Skills use create-only CAS writes. The watchdog fences revoked revisions and switches routing in one transaction. |
| Interactive surfaces | Plan changes, swarm results and canvas revisions use the same run and session fences. Human canvas saves use revision preconditions. Private previews and generated media use scoped, limited-lived access. Persisted UI projections hold durable references. |

PostgreSQL migrations run in numerical order from 0001 through [0045](../deploy/postgres/migrations/0045_evolution_history_index.up.sql). Schema 0045 accepts 0044 and 0045 binaries (`min_binary_version = 44`). Keep calendar preparation and fixed GitHub workflow alerts off until all workers understand their inputs. On a fresh volume the [Compose initializer](../deploy/compose/init-postgres.sh) verifies the sequence and applies only the up migrations. For existing databases, follow the [0044 upgrade guide](UPGRADE_0044.md). [PostgreSQL migrations](../deploy/postgres/migrations) · [Deployment configuration](../deploy/configs)

See [dispatch and lock budgets](DISPATCH.md), [checkpoint compatibility](RUN_CHECKPOINTS.md), [provider continuations](../providers/CONTINUATIONS.md), [outbound MCP](../harness/mcp/README.md) and [connector events](CONNECTOR_EVENTS.md) for operational constraints.

## Production boundaries

- **Database and cache.** [Transaction pools](../pkg/pgpool) can use PgBouncer. Session advisory locks and LISTEN require direct connections to the same primary. PostgreSQL owns the lease epoch and expiry. Valkey liveness hints cannot extend a lease. Bound authorized SQL recall when Valkey fails and reject operations that require unavailable authoritative state.
- **Model and stream delivery.** [Provider routes](../providers/failover.go) may advance to the next configured endpoint after a transient failure before output. Never replay a partial response, tool proposal, usage receipt or downstream failure. [Stream queues](../pkg/stream) batch adjacent deltas without changing event boundaries. A slow subscriber resumes from its own last committed cursor.
- **Shutdown.** [HTTP admission](../pkg/lifecycle/drain.go) closes on SIGTERM while health probes remain live. Jittered SSE retry frames and Edge GOAWAY messages share a drain window with the start of durable step handoff. A stream control frame cannot extend the verified deadline.
- **Keys and erasure.** Rotate workload signers by `kid` with a verification overlap. Keep [envelope keys](../pkg/crypto/envelope) separate. Runtime fences the owner at admission. Scheduler retries [erasure phases](../pkg/compliance/coordinator.go) under a leased job, covering computer state, object versions, caches, BFF views, SQL data and wrapped credentials before signing a receipt. Retain the digest tombstone on restore.

Use [ADR 0026](adr/0026-production-engineering-fundamentals-and-erasure-saga.md) for the design and the [production readiness checklist](PRODUCTION_READINESS_CHECKLIST.md) for configuration, rollout checks and the scope of an erasure receipt.

## Invariants and executable evidence

| # | Rule | Implementation or verification |
| --- | --- | --- |
| 1 | Authenticated install, one primary per companion, current Agent policy and exact skill digests govern dispatch and handoff. | [Registry](../harness/registry) · [Execution policy tests](../harness/engine/agent_spec_test.go) |
| 2 | Positive cache TTL, summary coverage, active lineage and a safety file checkpoint govern recall and rewind. | [Session store](../harness/store) · [Cloud rewind integration](../gateway/timeline_cloud_integration_test.go) |
| 3 | The top system prefix is stable for a fixed blueprint and tool set. Loaded guidance, plans and selected lines are projected after it. | [Provider canonicalization](../providers/internal/model/prefix.go) · [Prefix tests](../providers/prefix_test.go) |
| 4 | A mixed skill-load batch runs only the loads. Other calls receive `DEFERRED_FOR_SKILL_GUIDANCE`. Expose authorized references, require explicit source inspection and expire active guidance by user turns. | [Skill registry](../harness/skills) · [End-to-end test](../deploy/tests/architecture_golden.py) |
| 5 | Inline tool data defaults to 8 KiB. Large results use scoped artifacts. The model sees full tool detail for three recent user turns. Deferred listings mount authorized schemas on demand. | [Artifact output](../harness/engine/artifact_output.go) · [Context and tools](adr/0003-brain-hands-separation-and-context-offloading.md) |
| 6 | Each Code Mode script gets a fresh bounded goja VM. JSON tool calls use the normal dispatcher. Durable replay binds results to the run, model step and inner invocation. | [VM](../harness/codemode) · [Persistent replay](../harness/engine/run_code.go) |
| 7 | Claims skip locked rows. Lease fences and saved tool intents distinguish safe reads, reusable idempotent jobs and uncertain external mutations. Graceful drain releases at a step boundary. | [Lease transactions](../harness/store/pgstore/run_worker.go) · [Recovery](adr/0005-ungraceful-crash-recovery.md) |
| 8 | Each workload signs for its own role. A delegated passport carries effective scope, Agent revision, actor lineage and the active lease. An executor rechecks the lease. | [Identity](../pkg/identity) · [Run identity](../gateway/run_identity.go) |
| 9 | User requests, approvals and edited arguments target the exact interaction. Queue promotion preserves scope. A swarm parks its parent and resumes it once the barrier resolves. | [Queue](../pkg/runqueue) · [Swarm store](../harness/store/contracts/swarm.go) |
| 10 | A logical personal computer survives carrier replacement. Active leases and desktop connections protect the workspace. Guestd verifies the executable skill digest and installs read-only content. | [Cluster](../computer/cluster) · [Guestd](../computer/guestd) |
| 11 | Edge authenticates a paired session and mount, uses an `os.Root` for file operations and checks the device grant and signed request. Commands require individual approval, and previews bind to an explicitly shared loopback port. A device-local restore binds the selected files and safety manifest to the owner's confirmation. | [Local workspace](../computer/edge/workspace) · [Edge restore integration](../gateway/edge_snapshot_integration_test.go) |
| 12 | Search tries the configured provider chain, beginning with self-hosted SearXNG in the local profile. Tavily and Brave are optional backends. Successful searches use a scoped, expiring cache. Fetch validates the resolved destination and redirect hops before connecting. | [Search providers](../providers/search) · [Web tool wiring and tests](../gateway/connectors/web_tools_test.go) |
| 13 | Native and composed realtime routes process duplex media. Vision is throttled, barge-in accounts for played speech, impulsive clicks are rejected, optional smart backchanneling preserves playback on brief listener acknowledgements, and partial-ASR hesitation holds speculatively warm read-only memory recall before EOU completes. | [Realtime providers](../providers/realtime) · [Call design](adr/0005-unified-realtime-voice-video-and-barge-in.md) |
| 14 | Business ingress deduplicates by app, Agent, room and external message. Webhooks carry stable event IDs. HTTP and dynamic gRPC tools share policy, budgets and reconciliation. | [Outbox](../pkg/outbox) · [Business integration test](../deploy/tests/phase12_paas.py) |
| 15 | Non-overlapping canvas edits rebase. Overlapping edits return the current context. Private ports require current preview authority. Video parks and releases its worker until its artifact is ready. The BFF accepts streamed tags across arbitrary byte boundaries. | [Canvas and media integration](../deploy/tests/phase17_canvas_media.py) · [Preview design](adr/0014-plan-ledger-nonblocking-swarm-and-port-preview.md) · [BFF lexer](../app/stream) |
| 16 | Opted-in evolution creates immutable candidates under the parent grant. Only an independently scored candidate may enter a canary. Current authority governs pinned behavior and rollback fences it immediately. | [Evolution decision](adr/0019-bounded-rsi-skill-crystallization-and-canary-arena.md) · [Public acceptance](../deploy/tests/phase19_evolution.py) |
| 17 | Trace metadata follows the operation across queues, worker replacement, swarm joins and tunnels. Metrics use bounded labels. Saved telemetry excludes user text by default. | [Telemetry](../pkg/telemetry) · [Trace continuity test](../gateway/telemetry_waterfall_test.go) |
| 18 | Runtime persists external provenance before use, checks destinations and isolates intent verification from the main model history. A reviewer approves one specific action. | [Information flow control](adr/0021-run-information-flow-control.md) · [Receipt and replay tests](../harness/engine/ifc_dispatch_test.go) · [BFF approval test](../gateway/ifc_integration_test.go) |
| 19 | Draft and speech hints can warm authorized projections and briefly wake a personal computer. A formal read may join a safe in-flight read while the owner generation and lease remain current. | [Speculation design](adr/0022-speculative-prewarm-and-mutation-fenced-prefetch.md) · [Abandoned draft test](../gateway/prewarm_integration_test.go) |
| 20 | guestd records semantic browser actions. Runtime checkpoints eligible evidence. Scheduler projects successful runs and drift. lamp-evolved compiles typed workflows and evaluates candidates. A drift receipt hands the active tab back to the Agent. | [Browser workflow design](adr/0023-gui-trace-crystallization-and-dom-drift-self-healing.md) · [Chromium acceptance](../internal/browserflowtest/workflow_linux_test.go) |
| 21 | MCP transport sessions expire independently of durable tasks. A2A task IDs bind to one scoped run. Only matching interactions resume a run. Callback delivery rechecks policy and the destination after commit. | [Interop decision](adr/0024-outbound-mcp-streamablehttp-and-a2a-interop.md) · [Split MCP](../gateway/interop_e2e_mcp_test.go) · [Split A2A](../gateway/interop_e2e_a2a_test.go) |

## Resilience and drills

The gateway routes authenticated synthetic owners to a bounded drill host. Runtime checks the traffic class again before tool execution and the outbox dispatcher checks it before delivery. The control plane distributes DEFCON via Valkey. Service processes apply their local atomic snapshot at admission, model routing, background scheduling and side-effect boundaries. [ADR 0031](adr/0031-defcon-chaos-and-zero-pollution-drill-sinkhole.md) · [Incident runbook](RUNBOOK_INCIDENT_AND_DEGRADATION.md)

## Engineering boundaries

| Plane | Service responsibility | Enforced contract |
| --- | --- | --- |
| [Payload and model boundaries](../pkg/boundary) | Media ingress and providers inspect bytes before passing them to storage, a subscriber or the harness. | Each allowed file type has a byte budget. Image headers supply dimensions for the pixel limit. Text is validated and normalized. The model stream detector covers runaway whitespace and long, exact repetitions across fragment boundaries. |
| [Resource admission](../pkg/admission) | The computer host enforces the sandbox envelope. Serving processes reserve stream capacity for authenticated tenants and users. | Sandbox CPU, memory, swap, PID, workspace and network settings are checked by the driver. Stream reservations use the process memory limit and are released when the connection ends. |
| [Fault routing](../pkg/fault) | An owning service classifies its domain errors. The runtime consumes the recovery decision and the HTTP or SSE adapter serializes its public fields. | A public diagnostic ID correlates a safe code and message with server diagnostics. A retryable upstream error can select another configured endpoint with bounded backoff before output or usage. Capacity exhaustion returns 429 and a delay without a synchronous retry. |
| [Process lifecycle](../pkg/lifecycle) | A host validates typed config and the SQL version before serving. Connection and worker owners register drain behavior. | Readiness closes admission first. Active streams receive staggered reconnect signals within their verified lifetime. Workers checkpoint or release their leases at a step boundary before their stores and telemetry close. |
| [Verification](../internal/verif) | Fuzz targets exercise the production media inspector, tool codec and incremental app tag parser. | Ordinary Go tests exercise fixed seeds. `make planes-fuzz` also mutates inputs. The signed split-runtime integration test checks the six fault categories over HTTP and SSE. |

The model codec accepts a single JSON argument object and bounded formatting repairs. The authorized tool schema validates the repaired object before dispatch. Human-edited approvals use strict validation. The run journals its normalized proposal and the consecutive failure count so a takeover preserves the two-identical-failures limit.

For the selected deployment configuration, run `go run ./cmd/lampd doctor --config deploy/configs/lamp.loopback.yaml`. For a split deployment, pass the roles hosted by this process, for example `--roles gateway`. The JSON report gives each probe's mode and result. A probe whose prerequisite failed is marked as blocked. The PostgreSQL check binds the release to its migration version. Remote object storage uses a signed bucket check, remote Hands uses readiness, and OpenAI-compatible routes check the model catalog. An asynchronous video endpoint without a model catalog receives a connectivity check. Local fixtures appear under their own modes. [Preflight wiring](../gateway/doctor.go)

## Official specialist delegation

Runtime seeds the versioned definitions and deterministic skill bundles from [the catalog](../harness/catalog). Agent Studio reads the authorized `/bff/v1/specialists` projection and publishes selections as `handoff_agent_ids` on the parent. Only a delegated child may use a `PUBLIC_PLATFORM` specialist. Admission resolves a bare ID or `@stable` to the active release, or checks the requested `@vN`. The child records the observed revision. The parent must retain an explicit grant and the descendant remains subject to deployment, actor, tool, computer and budget limits. Normal specialists still require an owner installation.

The versioned delegation contract governs the child's input and the summary it returns to its parent. Oversized detail stays in owner-scoped artifacts. The [specialist benchmark](../benchmarks/specialists) scores built-in specialist suites and evaluates live candidate deployments. Scorecards label reference baselines and live candidate runs separately per revision. An authorized platform administrator can trigger targeted specialist evolution in `lamp-evolved` against the specialist's benchmark slice and Arena gates. [ADR 0028](adr/0028-builtin-gold-specialists-and-benchmark-flywheel.md)

## External Agent connections

Agent Studio manages the creator policy through the BFF. IDEs and peer Agents connect directly to the public Gateway. Both protocol adapters use the same [backend contract](../gateway/interop/backend.go). Runtime resolves policy and Agent authority, maps task IDs, submits native turns and projects their journal. The gateway never runs a second model loop. PostgreSQL retains task bindings and push subscriptions across gateway replacement. Scheduler signs and delivers committed status updates through the [outbox](../pkg/outbox). The local memory fixture models the protocols without durable failover or push.

## Host registries and scoped runtime packages

Each serving process owns its compiled [plugin registry](../pkg/plugin). Runtime and Realtime bind model routes, tool packs and the cognitive pipeline. The computer host selects sandbox drivers. Scheduler normalizes incoming events. The BFF resolves semantic cards. A host supplies the typed execution operation. The registry controls lifecycle, ordering, deadlines, failure accounting and traces. Runtime retains policy, fencing and durable side effects.

The authenticated [plugin API](../gateway/plugins.go) sends management requests to Runtime using a signed workload RPC. PostgreSQL serializes package changes by tenant and target. Trigger admission, tool dispatch and card hydration re-read the effective binding at their respective boundaries. The BFF only requests a single card type under the verified session. Compiled registries report health separately from installed package metadata. A standalone BFF can expose its inventory to a verified Gateway without opening a platform database connection.

See [ADR 0025](adr/0025-first-class-plugin-microkernel-and-middleware-chain.md) for the priority bands and failure model, and [Develop a plugin](PLUGIN_DEVELOPMENT.md) for a complete Go distribution and manifest example.

## Inspect a local trace

With Docker running, `make infra-tracing-up` starts only Jaeger on loopback. Its optional Compose profile exposes the UI on 16686 and OTLP over gRPC on 4317 or HTTP on 4318. Start a local process in a second terminal using the following settings, then send a turn through the workbench or the Agent API.

```sh
export LAMP_TELEMETRY_EXPORTER=otlp_http
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318
make run-lampd
```

Open [Jaeger](http://127.0.0.1:16686), choose `lampd` and select **Find Traces**. In a split deployment configure every participating process and search for `lamp-app`. Follow the admission to `invoke_agent`, expand the model and tool spans, and inspect `gen_ai.first_token`. A resumed parent links its children at `lamp.swarm.resume`. Scrape the local health listener at `/metrics` or configure `LAMP_METRICS_LISTEN` for a private admin endpoint. Stop the local collector with `make infra-tracing-stop`. [Telemetry decision and metric definitions](adr/0020-opentelemetry-genai-tracing-and-async-propagation.md)

### Langfuse and local diagnostics

Start a local Langfuse instance with an existing project. Load its public and secret keys into `LANGFUSE_PUBLIC_KEY` and `LANGFUSE_SECRET_KEY` from a local secret store. With the collector on port 3000, run the following from the repository root. Use a different port if the web client occupies 3000.

```sh
LANGFUSE_HOST=http://127.0.0.1:3000 LAMP_TELEMETRY_EXPORTER=langfuse make run-lampd
```

Send a turn, then search the project by session or Agent version. Expand `invoke_agent <agent_id>` and follow `plan`, `retriever`, `chat` and `execute_tool` when present. Set the same exporter and project on each split service. Set `LAMP_RELEASE` to the deployed build identifier. The preset appends the OTLP traces path and sends Basic credentials. Keep the keys out of config checked into source control. For a local text debugging session, set `LAMP_CONTENT_CAPTURE_MODE=REDACTED_SAMPLED` and `LAMP_DEBUG_SESSION_IDS` to the desired session ID. Remove the overrides and restart after debugging.

Mission Control reads the authenticated run tree independently of trace export. Expand a run to compare its own spend with its inclusive subtree. Configure endpoint pricing to obtain costs. To diagnose latency, give one process a dedicated `LAMP_ADMIN_LISTEN=127.0.0.1:6060` and a random `LAMP_ADMIN_TOKEN` of at least 32 bytes. Inspect it from the same host.

```sh
curl -fsS -H "Authorization: Bearer $LAMP_ADMIN_TOKEN" http://127.0.0.1:6060/metrics
curl -fsS -H "Authorization: Bearer $LAMP_ADMIN_TOKEN" http://127.0.0.1:6060/debug/pprof/
```

With a disposable PostgreSQL database initialized through the current migration, set `LAMP_TEST_POSTGRES_DSN` and run `make observability-e2e`. Its local OTLP receiver and model fixtures require no external account. See [ADR 0027](adr/0027-langfuse-otlp-correlated-logging-and-multiagent-telemetry.md) for configuration, capture limits, subtree semantics and audit retention.

## Build and verification

Run `go mod tidy`, `make build-all`, `make lint`, `make test`, `make cross-build` and `make eval-smoke` from the module root (requires Go 1.24+, GNU Make, and a C compiler for `-race`). `make cross-build` compiles all 13 commands across Linux, macOS (amd64/arm64), and Windows (amd64).

On Linux, `make golden-paths` runs the six workflows covering business streaming, recovery, collaborative editing and rewind, specialist delegation, security isolation, and scheduler/edge/voice continuity. The business case starts four independent processes and checks that one browser trace reaches both signed notifications. The recovery case kills a runtime holding a lease. The suite also exercises production Go routers on loopback with real SQL, Valkey, private S3 storage and deterministic external peers. The audit identifies the process boundaries and assertions for each workflow. [Golden paths](../internal/e2e/golden_paths_test.go) · [Audit report](ARCHITECTURE_AUDIT_REPORT.md) · [Verified package graph](ARCHITECTURE_PACKAGE_GRAPH.md) · [Continuous integration](../.github/workflows/ci.yml)
