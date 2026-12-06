# ADR 0027 · Tracing, security audit and multi-agent costs

Accepted for lamp. This extends [ADR 0020](0020-opentelemetry-genai-tracing-and-async-propagation.md). The [quickstart](../ARCHITECTURE.md#inspect-a-local-trace) shows how to inspect a local turn.

## Decision

Keep the OpenTelemetry SDK and exporter lifecycle in [pkg/telemetry](../../pkg/telemetry). Use the standard library for structured operational logs, append-only audit segments and profiling. Store the execution graph and receipt totals under the run lease. A sampled trace can disappear, a collector can be unavailable and a worker can resume on another host. Mission Control must still show the committed work.

### Export and correlation

Each participating service starts one provider and flushes it under a fresh bounded context after draining work. Configure the exporter under `telemetry` or through `LAMP_TELEMETRY_EXPORTER`. The options are `none`, `memory` for tests, `otlp_http`, `otlp_grpc` and `langfuse`. Standard OTLP exporters use the OpenTelemetry endpoint settings. The Langfuse preset posts OTLP protobuf to `/api/public/otel/v1/traces` on the configured origin using HTTP Basic authentication over the public and secret key pair. HTTP is allowed only on loopback. Redirects are refused. No vendor SDK, query API or separate score upload is involved.

```yaml
telemetry:
  exporter: langfuse
  langfuse_host: http://127.0.0.1:3000
  release: local
  content_capture_mode: NONE
  content_sample_ratio: 0
  debug_app_ids: []
  debug_session_ids: []
  cost_anomaly_multiplier: 5
```

Supply `langfuse_public_key` and `langfuse_secret_key` from secret storage. The process accepts `LANGFUSE_HOST`, `LANGFUSE_PUBLIC_KEY` and `LANGFUSE_SECRET_KEY`. Their `LAMP_`-prefixed equivalents take precedence. Use `LAMP_RELEASE` for the deployment identifier. Keep collector credentials out of browser bundles, command lines, logs and untrusted worker environments.

The [span processor](../../pkg/telemetry/correlation.go) copies the local authenticated scope onto each observation as it starts. The scope includes user, app, session, Agent, resolved version, topology and canary state when known. It produces `gen_ai.conversation.id`, `gen_ai.agent.id`, `gen_ai.agent.name`, `gen_ai.operation.name`, `langfuse.user.id`, `langfuse.session.id`, `langfuse.version` in `<agent_id>@v<version>` form, release, trace name and tags. Unavailable fields remain absent before authentication. Treat IDs as sensitive metadata and enforce collector access and retention accordingly.

Each claimed invocation begins a fresh IFC scope. Only a validated Agent ID may be appended to the `invoke_agent` display name. The operation attribute stays stable. Plan, model, retriever and tool observations inherit that scope. Remote calls use W3C trace context. MCP carries `traceparent` and optional `tracestate` in JSON-RPC `params._meta`, including stdio. A2A carries them in HTTP headers. A parent reference conveys no identity, authorization, debug grant or billing relationship. Keep baggage off external calls, URLs and persistent records. A delegation to another system can be followed through its trace. Only owned runs and locally verified usage receipts participate in local accounting.

### Content and context

Configure `LAMP_CONTENT_CAPTURE_MODE` at startup. Changing the environment requires restarting the service. The policy evaluates the effective scope for each observation.

| Mode | Content policy |
| --- | --- |
| `NONE` | Default. No model or tool bodies. Operational metadata, tool names, token counts and latency remain available. |
| `REDACTED_SAMPLED` | Select a stable fraction of traces using `LAMP_CONTENT_SAMPLE_RATIO` from 0 to 1, or match comma-separated `LAMP_DEBUG_APP_IDS` or `LAMP_DEBUG_SESSION_IDS`. Apply secret and personal-data pattern redaction. A zero ratio with empty lists selects nothing. |
| `FULL_DEV` | Local debugging and synthetic evaluations only. The collector must be local. Personal text may remain. Credential and signed-link filtering still applies. |

Capture limits apply even in development. Inspect the most recent eligible plain-text user input, complete visible response and eligible tool JSON. Drop invalid UTF-8, oversize fields above 4 KiB, interrupted responses, script bodies, browser payloads and recognized binary or media envelopes. Never capture hidden reasoning or system messages. Pattern matching cannot recognize every secret in arbitrary text. Limit debug windows, restrict collector access and delete diagnostic data on schedule.

Hybrid recall emits a `retriever` observation with memory IDs, RRF scores, count and latency. Context attributes include `lamp.context.loaded_skill_digests`, `lamp.context.compaction_epoch` (summary event sequence or zero) and `lamp.context.cached_prompt_tokens`. Evaluation trials attach score, pass state and status to the span and emit `gen_ai.evaluation.result`. Case and variant identifiers are digested.

### Operations and audit

Guest services use `/home/lamp/.lamp-state/audit` on the private state disk. The isolated egress sidecar uses a dedicated 16 MiB tmpfs at `/var/log/lamp-egress`, and the MCP compose worker uses `mcp-audit` at `/var/lib/lamp/audit`. Collect and seal segment tips outside the container while it runs. The sidecar loses its segments when it stops, and removing a sandbox's state disk removes its local guest audit. A full audit mount surfaces a failed persistence count and an operational error.

Commands install a JSON `slog.Handler` on stderr. Use the context-aware log calls. The handler derives `trace_id`, `span_id`, `app_id`, `user_id`, `agent_id`, `agent_version`, `session_id`, `run_id` and `step_no` when available. Protocol output stays on stdout. A caller cannot override the reserved identity fields through arbitrary attributes. Log a digest of the model-supplied tool call ID and use a fixed label for rejected tools.

[Security audit](../../pkg/telemetry/audit.go) records IFC blocks, SSRF denials, edge approval receipts, key rotations and confirmed erasure separately from trace sampling. Erasure uses a digested reference without user or trace identifiers. Set `LAMP_AUDIT_DIR` to a private absolute path on durable storage. A serving process opens a segment at startup. The default directory is `lamp/audit` under the user configuration directory. An unavailable or unsafe directory prevents startup. Standalone handlers require an initialized service audit sink for persistence. `telemetry.AuditStatus` counts successful synchronizations and failed records, including attempts before startup. Each process creates an exclusive append-only JSONL segment, synchronizes each record and links records by sequence and SHA-256. A failed write raises an operational error. The next event attempts a new segment. Monitor and reconcile such failures against the authoritative security receipts.

Archive each segment and its final digest in independent write-once storage. Validate against that trusted digest using `telemetry.VerifyAuditSegment(reader, sealedTip)`. This detects edits, reordering and truncation. A privileged host operator could replace local files and local digests together. The external archive supplies the immutable retention boundary. Shipping, retention and archival access control belong to the deployment.

### Timing and profiling

Inspect `lamp_turn_stage_duration_ms{stage,agent_id}`. The stage labels are fixed.

| Label | Measurement |
| --- | --- |
| `1_gateway_auth_quota` | Gateway authentication and admission. Unverified Agent identities use `unknown`. |
| `2_context_hydration` | Session and context hydration |
| `3_memory_recall` | Memory retrieval |
| `4_sandbox_acquire` | Acquiring a sandbox or first personal computer lease |
| `5_llm_ttft` | First usable streaming model fragment |
| `6_tool_and_subagent_exec` | Tool and delegated worker execution |
| `7_bff_slot_enrichment` | Business card and slot enrichment |

A turn can skip stages or execute them repeatedly and concurrently. Inspect the trace for wall-clock latency. User, run and session IDs stay out of metric dimensions.

Profiling is disabled by default. Set `telemetry.admin_listen` or `LAMP_ADMIN_LISTEN` to a numeric loopback address. Store a random bearer token of at least 32 bytes in `LAMP_ADMIN_TOKEN` or the variable named by `telemetry.admin_token_env`. Only direct authenticated connections can reach the dedicated `/debug/pprof/` and `/metrics` routes. One profile at a time can run, with CPU and trace durations bounded to 30 seconds. Protect downloaded profiles like memory dumps. The admin endpoint exposes `lamp_go_goroutines`, `lamp_go_gc_cycles` and `lamp_go_heap_bytes` even with export disabled. Keep any separate metrics-only listener private.

## Execution tree and costs

[Migration 0021](../../deploy/postgres/migrations/0021_multiagent_observability.up.sql) follows the storage hygiene migration at 0020. It adds run counters, unique child edges, deduplicated operation receipts and committed barrier times. Its [down migration](../../deploy/postgres/migrations/0021_multiagent_observability.down.sql) discards these measurements. Use it only in a disposable database or after preserving required data.

A child edge is created under its parent's live lease at admission. The worker records the verified revision, delegation kind, budget, artifact bytes, returned summary length and group hop count. Trace events retain one entry per committed delegation. The latest completed barrier reports milliseconds since fan-out to the first and last qualifying member and to the join itself. Members finishing after quorum or timeout are excluded from this timing. The barrier assigns a completion sequence under its group lock. Clock corrections cannot change membership or completion order. Reported durations are bounded to the nonnegative wait interval and may lose precision after a clock step. A timeout with no qualifying completion leaves the straggler ID empty.

Each operation contributes one delta under a stable digest scoped to its run. The store updates self usage on the executing run and subtree usage on that run and every ancestor in one transaction. Identical retries contribute zero additional usage. Conflicting duplicates fail. The same path accounts for verifier and embedding receipts. Post-completion session maintenance has its own quota settlement outside the closed run. Cached input is part of input. To reconcile a tree, add each node's self usage once. The root's subtree already includes all of them.

Configure the following illustrative tariff on each physical provider endpoint, in integer micro-US dollars per million tokens.

```yaml
pricing:
  input_micros_per_million: 1000000
  cached_micros_per_million: 500000
  output_micros_per_million: 2000000
```

Multiply uncached input, cached input and output by their respective prices. Divide the sum by one million and round once per receipt. The endpoint serving the request supplies the tariff after failover. An explicit zero is free. Missing tariffs or unusable model receipts increment `unpriced_calls`. Report the known cost as a subtotal. Reconcile estimates with the provider before invoicing.

The invocation carries `lamp.self.*` and `lamp.subtree.*` snapshots. Late settlements can advance the durable tree after an invocation span ends. Check a terminal root when it or a descendant finishes. A fully priced positive root baseline triggers an anomaly when the known subtree cost strictly exceeds the baseline multiplied by `cost_anomaly_multiplier` (default 5, minimum 1, override `LAMP_COST_ANOMALY_MULTIPLIER`). A durable conditional claim suppresses repeated warnings. The winner emits a correlated warning and, when metrics are enabled, increments `lamp_multiagent_cost_anomaly_total`. The claim and telemetry export cannot commit atomically. Use the durable counters for reconciliation after a crash. An anomaly is advisory and cannot grant, cancel or charge work.

### Read path and verification

Use authenticated `GET /v1/agent-api/runs/{run_id}/trace-tree` or the browser route `GET /bff/v1/runs/{run_id}/trace-tree`. The BFF forwards the caller's credentials. The gateway dispatches through the signed Workbench RPC. Runtime checks the owner, installed Agents, application policy, originating room and exact actor ID and type. A single unauthorized descendant blocks the entire response because even the parent totals disclose child work. The requested node is first and its parent is hidden. The response contains at most 1,024 nodes in admission order. Oversize trees fail without a partial result. The [OpenAPI schema](../../api/openapi/v1/agent-api.yaml) defines the fields.

Mission Control polls the selected tree every four seconds and supports manual refresh. A revoked grant clears the view. The [integration test](../../gateway/observability_e2e_test.go) uses signed service calls, PostgreSQL, a local OTLP receiver, simulated streaming models and an MCP endpoint. It waits for workers one and three to finish, delays worker two another 120 ms, and checks the trace, redaction, receipts, barrier and access boundary. Run `make observability-e2e`, `make cross-build` and `go test -race ./...` before release.
