# ADR 0005. Recovering durable runs after a Runtime disappears

**Status** Accepted for Phase 4.1. This extends [ADR 0004 on leased runs and delegated identity](0004-durable-step-leases-and-delegated-identity.md).

## What survives a crash

PostgreSQL holds the lease, model output, ordered tool calls, dispatch intents and committed receipts. These records belong to a tenant, user, session and run. An elected leader or a shutdown handler is unnecessary for recovery. Each healthy Runtime polls the writable primary. An unexpired lease remains with its holder even if the process has become unreachable.

| Fault boundary | What the next Runtime does |
| --- | --- |
| The model request left the worker before its output committed | Reissue the model call. A second provider charge is possible. Discard the interrupted client draft on resume. |
| The model response committed at `MODEL_TURN_SAVED` | Read the saved assistant tool calls, including their original IDs and arguments. Resume at the first unfinished call. |
| A tool intent committed at `TOOL_DISPATCHING` but its receipt is missing | Apply the dispatch policy below. An intent is evidence of a possible attempt, even if the process actually died before sending the request. |
| The result and step committed | Continue after the recorded result. Canonical tool messages, the advancing checkpoint and their associated journal entries commit together. |

Workers claim eligible rows with `FOR UPDATE SKIP LOCKED`. Each successful claim advances the lease epoch. On expiry of a previously running lease, the same transaction also increments `crash_takeover_count`. The default limit permits three recoveries. The fourth expiry quarantines the run before any worker loads its potentially expensive payload. The limit accumulates over the life of that run. A scheduled wake, remote-job poll or successful graceful release uses no crash allowance. An isolated run remains available for inspection and other work in its session can proceed. A network partition can consume the same allowance as an OOM.

The default heartbeat is 5 seconds, lease TTL 15 seconds and polling interval 100 milliseconds. Handoff also requires an available database and worker slot. A peer fences writes from the old epoch after reassignment. The successor rebuilds the delegated identity with the same authenticated owner and grants and signs a short-lived credential for the new epoch. Renewal failure cannot revoke an effect already accepted by another system.

## Dispatch and reconciliation

For a new top-level call the key is the lowercase hex SHA-256 of UTF-8 `run_id:step_no:tool_call_id`. Here `step_no` is the saved model step, which remains stable across lease epochs. The journal also binds the tool, request fingerprint and effect class. Recovery checks the current grants before using an existing result or dispatching a new operation.

| Declared side effect | Recovery of a missing receipt |
| --- | --- |
| `READ_ONLY` | Repeat the read. The answer can reflect newer remote state. |
| `IDEMPOTENT` | Supply the original operation key to the implementing service. Hands attaches to the running/completed job on its assigned host or durably admits a first job. Artifact storage deduplicates immutable content under the authorized scope. |
| `EXTERNAL_MUTATION` | Park in `WAITING_APPROVAL` with reason `uncertain_side_effect_recovery`. An unclassified MCP mutation defaults to this treatment. |

For an identifiable external mutation, check the destination and read the pending interaction from `GET /v1/agent-api/runs/{run_id}`. Submit an allowed decision to `POST /v1/agent-api/runs/{run_id}/hitl` with its current `interaction_id` and `call_id`. An exact repeat reuses the recorded decision. A new attempt whose outcome is lost requires a fresh interaction. Retrying an external service can duplicate a payment or email if the destination already applied it.

An interrupted Hands job or an unverifiable receipt can require external reconciliation. A checkpoint with reason `uncertain_effect_requires_reconciliation` allows only `REJECT`, with optional feedback from that investigation. A retry or edited retry returns HTTP 409. The owner can also cancel the run. If the current blueprint revokes the tool, the previous grant cannot authorize a new action. [Interactive controls](0011-interactive-agent-api-and-bff-enrichment-pipeline.md)

Code Mode starts a fresh goja VM from the saved script. Each inner invocation records its sequence, tool, argument fingerprint, effect class and response. Its identity includes the outer tool call so two scripts in the same model turn cannot collide. Prior completed calls return recorded results after authorization. An unfinished read, computer job or external mutation follows the same dispatch policy as an outer call. Replay uses a stable clock and random seed. Divergent parameters or a changed sequence stop execution before reuse. VM and receipt budgets still apply.

## Deployment and fault boundaries

Apply PostgreSQL migration `0002_durable_run_recovery.up.sql` to the shared writable primary. The Runtime accepts saved dispatches with an explicit micro-phase, the original SHA-256 operation key and a matching tool fingerprint. Skill jobs also require their CAS bundle digest. An unsupported checkpoint fails the run before another model or tool call. Downgrade requires completing or canceling active runs with new journal state. The down migration rejects unresolved checkpoints, quarantined runs, crash takeover history and retained inner tool receipts.

Runtime replicas can move independently of a personal workspace. Hands keeps the workspace and job journal on the assigned host. Preserve its host identity, routing and durable volumes across restarts. When the host is temporarily offline, the Runtime parks the run, releases the worker slot and increases the delay between connection attempts from one second up to one minute. A valid job response resets the delay. Later work in the same FIFO session can wait behind it. If the only authoritative journal or workspace is permanently lost or rolled back, reconcile externally before directing outstanding operations at replacement storage. A complete rack outage additionally requires a recoverable PostgreSQL primary and the relevant Hands and object storage. Development memory mode loses its records with the process.

[PostgreSQL claims](../../harness/store/postgres_run_worker.go) · [Tool dispatch](../../harness/engine/run_intent.go) · [Code Mode replay](../../harness/engine/run_code.go) · [Public API](../../api/openapi/v1/gateway.yaml) · [Process crash tests](../../deploy/tests/phase41_crash.py) · [Quarantine test](../../deploy/tests/phase41_poison.py)
