# LampOS Engineering Rules

LampOS is a multi-tenant, horizontally scalable Personal Agent Operating System. Write the product name as `LampOS` in user-visible titles and wordmarks. Preserve exact protocol and environment identifiers such as `LAMP_LISTEN`, `X-Lamp-App-Key`, and `lampd`. Lumi is the default companion's display name (backing agent ID `dot-default` is preserved for storage compatibility). Use [the platform architecture](docs/ARCHITECTURE.md) for process ownership, storage, authorization and the cross-cutting invariants. Validate every change at the public entry point used by its caller.

## Dependencies

HTTP ingress, model streams and tool calls use the shared boundary, admission and fault contracts. The consumer list in `internal/archtest` governs imports at package granularity.

The root Go module is `github.com/lamp-agent/lampos`. Imports flow toward contracts. Service entry points and application engines may import `pkg/telemetry` where registered in the architecture test. The provider, harness, computer, scheduler, app and gateway layers may import `pkg/plugin` for their own slots. Keep extension persistence in the owning service. Use `pkg/lifecycle` for process limits and HTTP drain in the commands and service hosts allowed by `internal/archtest`. Keep API contracts standard-library only and pass a configured transport from the caller.

| Package | Permitted internal dependencies |
| --- | --- |
| api | Standard library |
| providers | api |
| harness | api, providers, pkg/identity and pkg/runqueue |
| computer | api, pkg/identity, pkg/pgpool and pkg/lifecycle |
| realtime, eval | api, providers |
| benchmarks/adapters | eval, api |
| evolution | Scoped API contracts and offline stages. The mutator and browser crystallizer use the provider interface and deterministic bundler. Keep the typed replay contract in api/browserflow. The arena reads the embedded anchor catalog and calls the evaluation runner. Storage owns fenced PostgreSQL writes. |
| scheduler | api, pkg/identity, pkg/runqueue, pkg/outbox, pkg/pgpool, pkg/lifecycle, pkg/compliance and external storage/transport libraries |
| gateway | api, providers, harness, realtime, eval, scheduler, pkg/identity, pkg/outbox, pkg/pgpool, pkg/lifecycle, pkg/stream, pkg/compliance and the computer ingress, transport and egress-policy packages |
| pkg/plugin | api, pkg/telemetry and plugin subpackages. Keep SQL access in pkg/plugin/extension/store. |
| pkg/boundary, pkg/admission, pkg/fault | Shared contracts and standard or external libraries. Keep service engines and configuration out of these packages. |
| pkg/telemetry | API value types, shared redaction, pkg/fault for the HTTP panic boundary and external telemetry libraries. Only this package owns SDK setup, registries and exporters. |
| gateway/interop | api and the protocol-neutral gateway/interop contracts. Compose the runtime backend in gateway. |
| pkg/identity, pkg/outbox, pkg/runqueue | api and the external libraries appropriate to their role. Keep PostgreSQL queue operations in pkg/runqueue. Outbox secret storage uses pkg/crypto/envelope. |
| pkg/pgpool, pkg/lifecycle, pkg/stream, pkg/crypto/envelope | api only for internal imports |
| pkg/compliance | api and pkg/identity for signed receipts |
| app | api, pkg/pgpool, pkg/stream and app subpackages. Access Agent data and controls through the authenticated HTTP gateway. |
| cmd/lamp-app | app, pkg/identity for the optional public-key workload verifier, pkg/telemetry |
| cmd/lamp-scheduler | scheduler |
| cmd/lamp-gateway, cmd/lamp-runtime, cmd/lamp-realtime | gateway |
| cmd/lamp-eval | benchmark loaders, eval, api, providers and gateway; computer/hands only for the explicit mock fixture |
| cmd/lamp-evolved | internal/evolved, api/evolution/controlrpc and pkg/identity |
| internal/evolved | Production wiring for the offline worker and its evaluation environment, including pkg/pgpool |
| cmd/lampd | gateway, app, the explicit Hands fixture and the optional internal/evolved worker |
| cmd/lamp-computerd | computer/hands, computer/cluster |
| cmd/lamp-guestd | computer/guestd |
| cmd/lamp-guest-relay | computer/security/egress |
| cmd/lamp-edge | api, api/edge, pkg/identity, computer/edge/transport, computer/edge/workspace and computer/edge/exec |
| cmd/lamp-mcp-worker | dedicated stdio bridge |

Keep sibling engines independent. Compose them at the gateway with narrow interfaces. Only providers may issue model HTTP or WebSocket calls. Route by logical role. The computer engine may use CDP and the realtime engine may carry client media. Neither owns model protocols. Hardware provisioning, model weights, inference libraries and GPU scheduling stay in external inference services.

## Storage

PostgreSQL 17 owns canonical append-only session events and durable execution. Initialize a clean schema with migration pairs 0001 through [0029](deploy/postgres/migrations/0029_enterprise_iam_oauth_and_channels.up.sql). Check new pairs with the migration linter. Keep session advisory locks and LISTEN on the same writable primary through direct connections when using a transaction pooler. Session heads, summaries and sandbox state are transactional projections. Authorize each operation using authenticated tenant and user identity. Serialize appends with a session row lock and expected head, allocate the next sequence, insert the event and advance the head in one transaction. Commit before updating Valkey. Make writes idempotent by stable operation or event ID.

Valkey 8 (Redis-compatible) caches active windows under tenant/user/session keys. Every write sets a positive TTL. On miss, singleflight by full owner and session key, recheck the cache, then read the latest summary from `latest_summary_event_id` and canonical events after the summary's coverage boundary ordered by sequence in a consistent database snapshot. Without a summary, load from the beginning. Prevent old fills replacing newer heads. Per-process singleflight coalesces local requests. Cache failure can degrade to authorized SQL recall.

## Production operation

Keep SQL lease fences authoritative even when Valkey liveness hints are available. Bound cache fallback and preserve authorization. Restrict model failover to retryable failures before output or usage. Bound each subscriber queue, retain event cursors and join writers before handler return. A drain must reject new work, preserve liveness and stagger reconnects without extending verified stream deadlines. Run the goroutine leak checks under the race detector.

Scope compute reservations and warm carriers by data region. Separate workload signing keys from credential wrapping keys. Admit erasure only under current same-tenant authority. Fence the owner and every job transition, retry each plane idempotently and sign a receipt only after all required live stores confirm removal. Preserve digest tombstones through recovery. Follow [ADR 0026](docs/adr/0026-production-engineering-fundamentals-and-erasure-saga.md) and the [production readiness checklist](docs/PRODUCTION_READINESS_CHECKLIST.md).

## Sessions and media

Create the user, owner Dot, default Agent binding and primary atomically. Each installed COMPANION has one primary per owner and Agent. Opening a TASK_SPECIALIST creates a separate task. Only tasks can be archived. Preserve canonical history. Only committed source events in the same parent, owner Dot and tenant may spawn children. Preserve the parent session, source event and target Agent. Workers support immediate parallel and queued per-parent dispatch.

A model context window is a projection. Compaction produces a canonical summary covering a contiguous prefix. Preserve the ordered uncovered tail. A call uses a temporary media session and the permanent primary ID. When sync_call_context is enabled, seed the call from primary history and append only final user/assistant turns, deduplicated by call, turn and role. When disabled, keep call transcripts out of shared context and omit primary history from call setup. Never persist partial ASR as separate chat messages.

## Code and review

The package fitness test in `internal/archtest` checks production and test imports across build targets, deployment entry points, import cycles and command reachability. It verifies the [package dependency graph](docs/ARCHITECTURE_PACKAGE_GRAPH.md). Build all commands with `make build-all`. Verify cross-plane changes from the BFF or authenticated gateway. The [six Linux golden paths](internal/e2e/golden_paths_test.go) run with the default race suite or independently via `make golden-paths`. Their business case follows one run across four service processes to its signed outbox delivery and hydrated BFF slots.

Use Go 1.24+, propagate context for I/O, wrap domain errors with %w and log structured metadata with log/slog. Keep API keys, raw media, prompts and signed stream URLs out of logs. Cross-tenant access, stale heads, retries, cancelation, partial streams and cache expiry require regression coverage when implemented. Format with gofmt. Run go mod tidy, go build ./..., go vet ./... and go test -race ./... before claiming a green change. Keep capabilities accurate.

## Dynamic harness and drivers

A session owns its Agent ID and conversation. Resolve the current published blueprint at execution time for ordinary sessions, including `dot-default`. Manual publishing updates those sessions. A delegated `sys.*` child keeps the release resolved at admission under the current authorization and rollback checks. During an opted-in evolution experiment, resolve behavior from the authorized session assignment and intersect it with current authority. Retain the assignment across promotion. A rollback fences the revoked revision immediately. Verify explicit version preconditions and record observed revisions on receipts, delegated work and evaluations. Require an explicit Agent identity on RPCs.

Assemble tools, MCP namespaces, exact CAS skill mounts and sandbox capabilities under both deployment and Agent policy. Recheck the revision at dispatch, including Code Mode and after a tool proposal is checkpointed. A handoff requires an authorized source event and an explicit grant on the parent. Ordinary target specialists require installation. A platform-owned `sys.*` target needs a verified delegation from that parent in place of an installation. Refuse direct installs and session creation for platform specialists. Preserve caller-imposed restrictions on descendants. `USER_GLOBAL` and `AGENT_SCOPED` facts must be filtered by authenticated owner, current Agent and memory policy on reads and writes. See [ADR 0010](docs/adr/0010-multi-agent-platform-and-specialist-handoff.md).

Use the same DynamicHarness kernel for primary sessions and task workers. Text, images and background tasks enter TurnDriver. Both voice and video enter StreamDriver; vision is an optional track. Both drivers share scope checks, the storage projection, tool and skill authorization, the dispatcher and canonical events. The public Agent API is served by cmd/lamp-gateway. The internal brain is cmd/lamp-runtime. cmd/lamp-realtime owns live media connections. cmd/lamp-computerd owns sandbox lifecycle on isolated worker hosts. cmd/lampd composes roles for development. Runtime replicas share the PostgreSQL primary and Valkey.

Coordinate a complete text turn, each call-side history/tool batch, and task archival through the same scoped writer. In replicated deployments, route all admission connections and event writers to the same writable database primary. Keep lock connections in a separate pool from event transactions. Record the provider's token usage once on the assistant event for each model step.

A server profile grants tools, skills, computer access, model roles and run limits. Narrow grants per request before model inference or tool execution. Default primary windows are 10 conversational turns and 8,000 context tokens. Task defaults are 50 turns and 64,000 tokens. Count a user-led conversational turn as a unit; an assistant tool iteration or interim transcript is part of that turn. Compaction persists the last covered sequence separately from the summary event's insertion sequence. Preserve recent uncovered events on both sides of a newly appended summary. Default cache expiry is 24 hours.

Native provider protocols support OpenAI (Chat Completions + Responses + Realtime), Anthropic Messages (extended thinking + 4-breakpoint prompt caching), Google Gemini (chat + 1536-dim embeddings), and OpenAI-compatible inference servers (Ollama, vLLM, DeepSeek, Qwen). Loopback is an explicit deterministic fixture. If an assistant tool batch includes load_skills, execute only the load calls. Reply to every other tool_call_id with DEFERRED_FOR_SKILL_GUIDANCE and let the model issue fresh arguments after it reads the guidance. Bound operational concurrency and return results in model order. Never let code mode or a skill script bypass the same checks and trace path.

Tier 1 uses a fresh goja VM for JSON-only tool chaining. Tier 2 runs declared skill scripts and personal computers on owner-scoped computer hosts. Runtime accesses the remote service through the authenticated `api/hands.Client`. Skill execution in the harness uses `harness/skills.SandboxExecutor`. Never import Docker, containerd, OS container SDKs or exec in harness. Only the dedicated computer host controls its local container daemon. The stdio MCP worker runs a deployment-declared program in a separate execution environment.

## Service boundaries and context

Authenticate end users at the gateway. Derive tenant/user scope there and authenticate each internal RPC using service credentials. Bind scope to every session, artifact, desktop and lease. Bind personal workspaces to their owner and assigned generation. A verified, owner-scoped snapshot permits a fenced migration to another host. Worker containers run once and are discarded before another lease. Route skill scripts using trusted registry metadata.

Above the configured tool threshold (default 12), expose authorized deferred entries by name and summary. Recheck grants when mounting schemas and executing calls. Keep the initial system prefix stable. Apply historical masking and skill unload tombstones during projection. Count user turns, bind activation to the session, and scope artifact reads to the same principal and session. Default inline threshold is 8 KiB, tool detail window is three user turns and skill leases are six user turns. Preserve canonical receipts and immutable object bytes.

## Skill delivery and personal workspaces

Publish registered skills as deterministic SHA-256 archives. Resolve the digest and declared script from the authorized registry. Nodes fetch verified archives through a bounded cache. Guestd owns installation into the root-owned skill directory. Treat the executable digest as part of durable job provenance.

The tenant and user jointly own one logical personal computer. Its sessions share files, installed tools and a browser profile. Bind the default working directory, workspace index metadata and dedicated browser target to the authenticated session. Track fenced active run leases and desktop connections before hibernating. COLD retains the portable workspace and destroys the carrier. Archival preserves a task directory by default. Only an authenticated user can request selective purge or factory reset. See [ADR 0008](docs/adr/0008-cas-skill-delivery-and-shared-session-workspace.md).

## Durable runs and workload identities

On PostgreSQL, bind each run to its tenant, user, Dot and session. Commit a step's checkpoint and canonical events under the same session head and database lease fence. Check the epoch and expiry for journal appends, renewals and delegated side effects. Graceful shutdown stops claiming and releases at the step boundary. A hard crash is recovered by a later claim at a higher epoch. Use stable operation IDs when submitting remote work and persist the returned job ID. Park uncertain external effects for reconciliation.

Each service signs for its own role. Verify issuer, audience, type and expiry on internal RPC. Derive child passports from the effective parent grant and active run lease. A request can narrow tool, skill and computer capabilities. Persist validated delegation metadata for recovery and keep signed tokens and keys out of run records and logs. The public history cursor and the resumable SSE journal cursor have independent sequence spaces.

## Information flow control

Derive trust from the authenticated speaker, the authorized catalog and immutable receipts. Persist external provenance before releasing data to a model, Code Mode or its replay cache. A takeover preserves the first tainted step, source labels, exact search URL hashes and random boundary. Freeze domain grants when the run first becomes tainted. Apply destination checks before intent review, including nested tools and edited approvals. Keep the verifier request independent of model history and tool output. Authorize every action again under the current Agent policy. [ADR 0021](docs/adr/0021-run-information-flow-control.md)

## Interactive runs and the consumer application

Gateway serves the neutral interactive Agent API. Runtime owns queue ordering, steering, human decisions and execution fences. Apply steering before building the next model request. Bind each response or approval to its specific interaction and tool call. Validate edited arguments under the current Agent policy. Expose only provider-authorized public summaries in the thinking channel.

The browser uses the BFF under `/bff/v1`. Keep presentation directives, semantic tags, component props and business RPC clients in `app/`. Resolve references with the caller's authority and the canonical session. Render tag attributes as untrusted text. Hydration may complete out of order and must address an existing slot. Keep credentials and short-lived access URLs out of persisted UI events. The BFF view cursor, neutral journal cursor and canonical history sequence each have a distinct scope. [ADR 0011](docs/adr/0011-interactive-agent-api-and-bff-enrichment-pipeline.md)

Derive the BFF viewer from the authenticated gateway response. Bind business projections and enrichment to the application, room, Agent and acting participant including actor type. Recheck current access when opening cards, minting preview credentials and resuming a view stream.

Limit each open stream to its verified remaining lifetime using a monotonic deadline. Propagate the bound to pending reads, writes and hydration. Reauthorization can only shorten it. Continue to check wall-clock expiry and changes in entitlement.

## Business applications and group IM

Authenticate each business app and bind the acting principal and allowed Agent at ingress. Use the app, Agent and external room key together for session identity. Commit an externally identified message once. Ingest passive group messages without scheduling inference. Preserve attributed user text as data in model input, and carry bot provenance when forwarding replies.

Commit outgoing business notifications with the run transition that produced them. Deliver webhooks outside database transactions and deduplicate by event ID at the recipient. Store secret references in configuration and keep secret values, app keys, passports and signed URLs out of management responses and logs.

Business tool calls may use HTTP or unary gRPC in `harness/tools/remote` to reach configured business destinations. Apply the same runtime grants, approval, crash-recovery keys, artifact handling and quota checks to direct and Code Mode tool execution. Keep model traffic in providers. Canonicalize static provider prefixes deterministically and report cached tokens as a subset of input tokens. Charge model and tool work to the authenticated application, Agent, user and run before dispatch, and settle model usage from the provider receipt. [ADR 0012](docs/adr/0012-thin-business-paas-group-im-and-dynamic-grpc-tools.md)

## Scheduled work, proactive output and memory

The time and event scheduler owns trigger firing, coalesced event batches, timer thawing, idle maintenance admission and outbox delivery. Runtime owns model inference, tool execution, durable run lease fences and memory extraction. Admit a firing, its run and consumed buffer entries in one PostgreSQL transaction. Deduplicate using the trigger ID and stable slot key. Publish a wake hint only after commit. Workers must find committed work after a missed hint. Apply trigger access checks to the authenticated app, owner, actor, Agent and target session.

Admit proactive work under the target Agent's current policy and the initiating grant. Keep untrusted event payloads and model instructions distinct. Keep proactive deliberation, intermediate tool traffic, and memory maintenance out of visible conversation history. Publish an actionable assistant message and its business notification in the same transaction. Suppression completes the run without publishing a message.

Restrict weaving and retrieval to authorized personal conversation evidence and eligible memory scopes. Preserve evidence session/sequence ranges and supersession lineage. Recheck policy and the active lease before committing proposed memory changes with the coverage cursor. Search returns active facts by default. Historical recall explicitly requests superseded facts under the same access checks. [ADR 0013](docs/adr/0013-pulse-scheduler-event-coalescing-and-memory-weaver.md)

## Plans, swarms and port previews

Persist plan revisions, ordered items, tool receipts and session stream events under the same run lease and checkpoint. Project the current revision after history when building each model request. Preserve the static system/tool prefix. Persist a verification nudge before executing another model step and apply it at most once per run.

Admit swarm children with their parent checkpoint, inherited grants and aggregate quota reservations in one transaction. Park the parent in WAITING_SUBAGENTS until its barrier resolves. Resume once for terminal, quorum or timeout, and preserve each child's scoped evidence.

Expose a private port only on an authorized PERSONAL_COMPUTER or an explicitly opted-in, bound Edge mount. Pass a durable preview receipt through the Agent and BFF streams. Mint short-lived access on a separate wildcard origin after verifying the receipt, owner, session, current Agent grant and business actor. Restrict the tunnel to the authorized cloud guest listener or device loopback port and prevent cookies, authorization and preview capabilities leaking through headers, logs or persisted data. [ADR 0014](docs/adr/0014-plan-ledger-nonblocking-swarm-and-port-preview.md)

## Paired personal workspaces

The owner pairs a device by confirming its short-lived code and Ed25519 key fingerprint. The device keeps its private key locally. Authorize each workspace operation against the tenant, user, session binding, current Agent grant and active run lease. The device verifies a short-lived, request-specific passport and accesses the selected directory through a retained `os.Root`. Mounts default to reading regular files and listing directories. Require local opt-in for checkpointed writes and deletes, exact human-approved commands, and authenticated previews of explicitly shared loopback ports. Bind command arguments, working directory, mount and lease epoch to the signed operation. Keep subprocess execution in `computer/edge/exec`. Cloud browser and skill operations in a hybrid session retain their own execution authority.

For a local restore, show the device owner the proposed operation digest and require approval of that exact digest. Bind the command, operation, mount, owner, session, target and safety manifests. On retry after a lost completion response, reuse the durable applied receipt.

Publish device routes under a tenant, owner and device key. Resolve gateway IDs through deployment-pinned origins first and then TTL-bound Valkey registrations. Verify private destinations at dial time. Fence peer registrations by process generation and device routes by connection generation. Handle a brief disconnect by looking up a fresh route within the request deadline. [ADR 0015](docs/adr/0015-reverse-multiplexed-edge-hands-and-os-root-jail.md)

## Session branches, workspace rewind and Mission Control

Preserve canonical event rows and allocate new sequence numbers above the physical high-water mark. Resolve history, summaries and model windows through the active lineage intervals. Freeze the eligible checkpoint boundary, Agent identity and source deployment profile when forking. Fence stale cache projections and realtime writers by lineage revision. Extract new memory only from evidence authored on the active local path.

Fence affected runs and session writers during rewind. Persist a verified safety checkpoint before applying any file restore. Resume with the same owner, operation ID and request. Publish the new conversation head after the cloud or paired device has confirmed restoration. Bind every file operation to the authorized session, workspace and manifest. Keep shadow objects outside the writable checkout and preserve Git metadata and ignored paths. Edge file restoration requires a local owner invocation and verified device receipts.

Scope Mission Control to the authenticated principal and current app, participant, Agent and room grants. Address each human decision by its run and interaction. A fleet snapshot replaces one authorized page. Preserve the individual session journal for detailed events. [ADR 0016](docs/adr/0016-zero-copy-session-fork-shadow-cas-rewind-and-mission-control.md)

## Co-editing canvases and generated media

Bind canvas edits, reads, selected text and artifacts to the authorized session and acting participant. Commit revision snapshots with their canonical markers and public event metadata. Rebase Agent patches only across unchanged, unambiguous lines in the selected revision. Preserve current user content on conflict. Verify selections against the visible immutable revision and project them at the model input tail. Model results may cross intervening canvas edits only after proving every sequence in the gap has a committed canvas receipt.

Send media model traffic through configured providers. Charge a stable operation before submission, keep credentialed URLs and provider identifiers private, and deduplicate immutable artifact receipts. Park accepted video jobs without a run lease. Recheck scope, current grants and the job claim before publishing a result and waking the run. Resolve presentation URLs at access time using current authority. [ADR 0017](docs/adr/0017-coediting-canvas-3way-rebase-and-multimodal-generation.md)

## Bounded offline evolution

Keep campaign execution in lamp-evolved. Scheduler projects committed references, records terminal outcomes and admits EVOLUTION_CYCLE jobs. Runtime resolves the session's assigned behavior and enforces the current grant at model and tool dispatch. Public controls require the authenticated creator of an eligible Agent. Use only the creator's authorized personal evidence to build targeted cases. Other eligible participants contribute aggregate counts within the same tenant.

Persist immutable candidate blueprints with lineage and create-only skill objects under their verified digest. Revalidate the proposal against the parent and current policy. Bound prompt growth, keep generated scripts within reviewed local transformations, and keep the judge, anchors and security ceilings outside the mutator's reach. Compare both targeted and fixed suites under the same trial controls. Require complete evidence, passing security controls, measured cost and latency, and a targeted gain before rollout. Fence every campaign write, approval and canary decision. Reuse durable stage results after takeover. Exercise the full public path with `make evolution-e2e`. [ADR 0019](docs/adr/0019-bounded-rsi-skill-crystallization-and-canary-arena.md)

## Official specialist delegation

Keep the reserved `sys.*` catalog in `harness/catalog`. Expose prompt-free capabilities and benchmark provenance through the authenticated catalog. Bare IDs and `@stable` resolve the current release when admitting a child. An explicit `@vN` requires an eligible published revision. Record the resolved revision and recheck the parent grant and current authority throughout resumed work. Validate delegated inputs and structured summaries against the resolved contract. Scope offloaded details and artifact reads to their authorized owner and session.

Use the fixed local slices for reproducible offline reference scores. Label measured candidate results with their actual revision. Never copy a score forward to another revision. Only an explicitly allowlisted platform administrator may request targeted specialist evolution. Use the specialist slice and the independent Arena controls before promotion. Verify the public path with `make specialists-e2e`. [ADR 0028](docs/adr/0028-builtin-gold-specialists-and-benchmark-flywheel.md)

## Distributed traces and metrics

Initialize telemetry once per process, drain serving work before shutdown, then flush under a fresh bounded context. Use static span names except the validated `invoke_agent <agent_id>` display name. Use the typed helpers in `pkg/telemetry`. Keep capture off by default. Route all optional free text through the bounded content redactor. Keep raw errors, credentials, media, URLs and request bodies out of attributes and events. Reserve high-cardinality identifiers for traces.

Use W3C context on trusted internal RPCs. Persist only the trace parent and state with a queued operation. Restore the original admission when claiming a run, including after waits. Record the current invocation under its lease fence. Link enrolled child invocations at fan-in and freeze the producing invocation on each outbox receipt. Keep baggage outside durable rows, untrusted tunnels and webhooks. Telemetry metadata has no authorization role.

Measure the first usable streaming fragment and first audio frame once per response. Count one provider usage receipt, including cached input as a subset of input. Count terminal transitions after commit and deliveries per attempt. Check the authenticated BFF-to-worker graph with PostgreSQL and the in-memory SDK. [ADR 0020](docs/adr/0020-opentelemetry-genai-tracing-and-async-propagation.md)

Use the [observability contract](docs/adr/0027-langfuse-otlp-correlated-logging-and-multiagent-telemetry.md) for correlated logging, OTLP capture, profiling and costs. Only authenticated local context supplies identity. Keep audit segments separate from stderr. Deduplicate usage by operation under the active lease and propagate each delta to all ancestors. Authorize the full tree before releasing aggregates. Run `make observability-e2e` with disposable PostgreSQL.

## Speculative work

Keep draft and speech hints separate from admission, event writes, tool execution and quota debits. Authenticate the owner, session, actor and current Agent policy. Preserve the 350 ms owner debounce. Never send an unsent draft to a model or log it. Prepare local memory ranks and merge the vector ranking on submission. Wake only an authorized personal computer for an operator or actionable intent. Bound abandoned holds and yield to real leases.

Allow prefetch only for explicitly safe READ_ONLY adapters. Enforce IFC, lease and revision checks at prediction and consumption. Check owner-wide mutation generations across every shared workspace session. Fence all writers before dispatch, release finished synchronous writers before advancing the checkpoint, and retain uncertain job markers through recovery. Shed optional work under pressure. Validate through the BFF and split Realtime paths. [ADR 0022](docs/adr/0022-speculative-prewarm-and-mutation-fenced-prefetch.md)

## Browser workflows

Keep semantic browser evidence scoped to the authorized guest tab, run and operation. Exclude sensitive fields, request headers and bodies, raw input values and page pixels. A gap in the evidence or an unconfirmed action disqualifies the episode from automatic compilation. Only the opted-in creator's successful personal runs can supply examples.

Compile typed steps offline in lamp-evolved. Verify the exact replay program, manifest, provenance and CAS digest. Keep unpublished candidates isolated and require the Arena gate for rollout. Recheck current tool, computer, skill, IFC and destination grants on replay. Only guestd may drive the tab from the fixed program. On confirmed DOM drift retain the tab and completed prefix. Reconcile uncertain actions before repeating them. Use `make browser-workflow-e2e` in the isolated Linux fixture. [ADR 0023](docs/adr/0023-gui-trace-crystallization-and-dom-drift-self-healing.md)

## MCP and A2A exposure

Keep each protocol disabled until explicitly enabled on an Agent. Intersect the creator or operator policy with the current installation and any tenant application override. Never put system prompts or access keys in Agent Cards or IDE configuration. Derive endpoint URLs from the configured public origin. Authenticate each request and bind streams to the verified deadline. Recheck access when reading resources and following tasks.

Translate external protocols through the shared backend and authenticated runtime RPC. Preserve tenant, owner, app, participant type, participant, Agent and protocol on every durable binding. Do not use the JSON-RPC request ID as the A2A task ID. Reuse native admission, metering, history, cancellations and interaction checks. Preserve external provenance across checkpoint recovery, tool dispatch and delegated work. Never accept an approval from an untrusted external caller.

Queue each push in the producing PostgreSQL transaction. Revalidate the subscription generation, active lineage, actor and public HTTPS destination before signing and sending. Keep endpoint credentials out of outbox bodies, management reads and logs. Run `make interop-e2e` for the split gateway and runtime path. [ADR 0024](docs/adr/0024-outbound-mcp-streamablehttp-and-a2a-interop.md)

## Plugins and middleware

Use explicit static registration with the owning host. Keep the standard library shared-object loader out of every platform target. Validate schemas, slot contracts and dependencies before serving work. Keep lease fencing, passports, quota, IFC, prefix canonicalization and tracing under host control. Never expose kernel continuations to external middleware. Validate optional middleware IDs before applying a run override or evaluation ablation.

Resolve runtime packages from the authenticated tenant and either the personal Agent or business app. Recheck tool bindings at side-effect boundaries and resolve card types against the authorized session. Project only bounded JSON in a fresh interpreter. Publish public schemas and health without configuration, endpoints, scripts or credentials. Verify compiled adapters, signed split-service queries and next-turn installation with `make plugin-e2e`. [ADR 0025](docs/adr/0025-first-class-plugin-microkernel-and-middleware-chain.md)

## Resilience and drill isolation

Derive the traffic class from the authenticated owner. Require separate Ed25519 drill authority before admitting synthetic traffic. Keep worker claims, storage keys, tool receipts, quota and callback delivery in that compartment. Plugins, nested calls and retries use the same kernel gate. Only operator-declared read twins may open a socket in a drill. Record synthetic observations outside production learning, billing and degradation signals. Apply process DEFCON at the owning admission or dispatch boundary and preserve authorized history reads in safe-readonly mode. [ADR 0031](docs/adr/0031-defcon-chaos-and-zero-pollution-drill-sinkhole.md)
