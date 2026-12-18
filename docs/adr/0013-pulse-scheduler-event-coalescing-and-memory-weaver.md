# 0013. Scheduled runs, event coalescing and incremental personal memory

## Service boundary

A scheduler replica receives time and event work, claims due slots in PostgreSQL and enqueues durable runs. Runtime replicas execute those runs under the existing lease and quota rules. The scheduler can wake a worker through Valkey after commit. A missed notification leaves a recoverable run in PostgreSQL. The scheduler also dispatches the transactional business outbox. Keep model and computer credentials in the services that execute those operations.

| Source | Work admitted | Durable identity |
| --- | --- | --- |
| `CRON` | Periodic proactive turn | Trigger with a scheduled slot |
| `ONE_SHOT_TIMER` | Future proactive reminder | Trigger with one due instant |
| `WAITING_TIMER` | Continue an existing suspended turn | Existing run and its checkpoint |
| `EVENT_STREAM` | One turn with a bounded batch of incoming events | Trigger with a batch of deduplicated external events |
| Idle personal conversation | Low-priority memory maintenance | Session and contiguous unprocessed event range |

Multiple replicas may scan simultaneously. A row claim skips rows held by another transaction. The unique firing slot, attached run and consumed event batch commit together. This guarantees one durable admission per slot. The receiver of a business webhook still deduplicates the signed `event_id`, since network retries can deliver it multiple times.

## Run a scheduler replica

Start `go run ./cmd/lamp-scheduler --config deploy/configs/lamp.scheduler.yaml`. The private service defaults to `127.0.0.1:8093`. To run it on a separate host, set `LAMP_SCHEDULER_LISTEN` and configure `scheduler_url` or `LAMP_SCHEDULER_URL` on Gateway and Runtime. Supply the writable `LAMP_POSTGRES_DSN`, `LAMP_VALKEY_URL` and the workload verification JWKS in `LAMP_IDENTITY_JWKS_FILE`. Configure Gateway and Runtime with their own service signing identities. Keep the scheduler RPC and its operational endpoints on the private network.

The scheduler configuration controls polling (default one second), batch size (32), the idle interval before memory weaving (ten minutes) and webhook delivery attempts (eight). The HTTP endpoints `/healthz`, `/readyz` and `/metrics` expose liveness, readiness and per-replica JSON counters including firings, thawed timers, memory runs, swarm joins, tick errors and failed wake hints.

## Manage a trigger

Read `available` from [`GET /v1/system/Capabilities`](../../api/openapi/v1/gateway.yaml) or the [`GET /bff/v1/system/Capabilities` relay](../../api/openapi/v1/bff.yaml) before displaying scheduling controls. The response describes the local deployment. It grants no permissions and does not probe a remote service.

| Capability | Client behavior |
| --- | --- |
| `pulse_triggers` | Offer persistent timers and event subscriptions. In split deployments configure the same scheduler on Gateway and Runtime. |
| `pulse_config_only` | In the combined memory fixture, offer a temporary configuration editor. Even an `ACTIVE` entry has no executing worker. Restarting clears it. Disable event delivery, signing and snapshots. |
| Neither of the above | Treat execution as unavailable or unknown. A successful list request alone cannot establish that a timer will run. |
| `pulse_personal_snapshots` | At least one fixed read is configured alongside persistent scheduling. Check the account's read-only scopes and the current Agent grant before offering a specific operation. |

The neutral Agent API exposes `/v1/agent-api/triggers`. Authenticate with the usual user credential or an application's owner/actor-bound credentials. Select a session owned by that caller and name its Agent. A business app needs a live allowlist grant for the target. Trigger IDs identify records and grant no authority on their own. A room participant cannot control a different participant's subscription by sharing a room owner.

The corresponding browser path is `/bff/v1/triggers`. When organization RBAC applies, viewers may inspect their own triggers. Mutations, event ingestion and each personal execution step require at least the member role, including after worker takeover.

Use an event subscription when a domain service can publish changes. For an externally sourced event use a unique `external_event_id`, preserve it on retry and retain the original payload. When HMAC is configured, sign the exact bytes sent to the event endpoint. Authentication and signature checks both apply.

For example, send this object to `POST /v1/agent-api/triggers`, substituting an authorized session UUID.

```json
{"session_id":"65ae7595-f734-4bb8-8c14-446632743441","agent_id":"dot-default","kind":"CRON","instruction":"Remind me to review overnight failures.","cron":"0 8 * * 1-5","timezone":"Asia/Shanghai","misfire_policy":"FIRE_ONCE_NOW","max_catchup_seconds":3600,"operation_id":"weekday-brief-v1"}
```

Use a stable operation ID to retry a create. Read the trigger's ETag and send the same quoted revision in `If-Match` on update or cancellation. Cron defaults to UTC. The default catch-up window is one hour. Within that window `FIRE_ONCE_NOW` admits one missed firing and advances to the next future slot. `SKIP_MISSED` allows sub-minute polling delay and skips older slots. Event publishers POST `{"external_event_id":"change-854","payload":{"state":"ready"}}` to `/v1/agent-api/triggers/{trigger_id}/events`. The full body limit is 64 KiB. A signed subscription requires `X-Lamp-Signature-256` with `sha256=` followed by the hex HMAC-SHA256 digest of those exact bytes. Provision `stream_signing_keys` in the scheduler settings with a tenant or app, Agent allowlist, reference and secret environment-variable name. [Request and response schemas](../../api/openapi/v1/agent-api.yaml)

The default debounce interval is 30 seconds and the default batch contains up to ten events. The debounce window starts with the first buffered event. Reaching the size limit makes the batch eligible early. Otherwise the window determines when the buffered work becomes due. The runtime receives the external payloads as data. Treat fields supplied by subscribers as untrusted content.

## A reminder and a sleeping run

Use `schedule_wakeup` in reminder mode for an independent future action. Give it an absolute RFC 3339 `wake_at` and a short instruction. `list_wakeups` and `cancel_wakeup` operate on reminders within the issuing authority's session and Agent. Use `mode: sleep` to park the current turn at a checkpoint. It releases the worker and lease while retaining its place in the session. Cancel a sleeping run using its normal run control. A reminder leaves the original turn free to complete.

## Proactive output

A personal run analyzes its instruction and the current event batch or explicitly selected snapshot. Only a personal cron trigger can request a fixed snapshot of Gmail unread counts or the next 24 hours of Calendar events. Runtime verifies the account, trigger revision and Agent grant before reading. Event batches and snapshots retain their external provenance. The analysis has no access to general tools, remote MCP servers or conversation history.

The owner can review results across conversations at `GET /v1/inbox`. A text report commits an `INFO_ONLY` item with the assistant message. A single `propose_owner_action` call commits a `PENDING_APPROVAL` item with the run's terminal checkpoint. The owner has 72 hours to approve the proposal. The analysis never executes the proposed task.

To approve, send the displayed `action_hash` as `expected_action_hash` to `POST /v1/inbox/{item_id}/approve` with an `Idempotency-Key`. The hash binds the owner, Agent, action kind, connector, account label, foreground prompt and canonical draft. Approval and admission of the foreground run commit together. Reuse the same key to recover its `execution_run_id` after a lost response. The owner can dismiss a report or pending proposal at `POST /v1/inbox/{item_id}/dismiss`. The browser uses the matching `/bff/v1/inbox` routes.

A business watch may use the Agent's current tools under its application grant and normal approval and quota checks. Tools that require a committed user-origin event cannot treat a scheduled instruction as that user input. The runtime keeps drafts and tool traffic out of visible history and SSE. Numeric model usage remains available.

Calling `suppress_proactive_output(reason)` completes the run with `COMPLETED_SUPPRESSED`. Isolated analyses reject mixed tool batches. On tool-enabled business watches, a valid suppression discards sibling proposals in the same batch. Suppression produces no inbox item, assistant message or `proactive.message` notification.

An actionable reply produces a canonical assistant event. For a subscribed app, its `proactive.message` notification commits with that event and the terminal transition. The callback contains the final text, assistant event ID, external reply ID, hop count and origin. A trigger with no causal IM message has an empty `trigger_external_message_id`. The receiver can insert this reply using the signed, deduplicated inbox described in ADR 0012. Memory maintenance keeps extraction instructions, outputs and receipts out of the business IM feed.

## Incremental memory

A session cursor records which source events have been woven. Eligible idle sessions with a newer head can enqueue background maintenance. Runtime processes a bounded contiguous range under the current Agent policy. It proposes structured memory operations through the `memory.weaver` provider role, with `dot.compactor` as the fallback. Recheck the execution fence and source coverage before advancing the cursor with the changes. A failed extraction leaves a recoverable boundary.

| Tier | Content | Read behavior |
| --- | --- | --- |
| Core | Small versioned owner profile, scoped globally or to one Agent | Include authorized blocks in deterministic order |
| Facts | Statements, source evidence and temporal lineage | Active facts by default; explicit history can include replaced facts |
| Episodes | Summaries of bounded session ranges | Sequence and session references identify the source |

For example, if an authorized user explicitly says they moved from Beijing to Singapore, supersede the existing residential fact in the same transaction that inserts its replacement. A current-location query can return Singapore. A historical query can include Beijing under the same scope checks. Call `search_memory` (or the granted `memory_search` alias) with `include_superseded_history: true` to include replaced facts. Group turns keep personal recall and weaving disabled. Retraction removes the claim from active recall while preserving its lineage.

The weaver can propose `UPSERT_CORE_BLOCK`, `ADD_FACT`, `SUPERSEDE_FACT`, `RETRACT_FACT` or `NOOP`. A model-supplied target ID is a proposal. The store must confirm that the target belongs to the authorized scope. Retrieve lexical and optional vector candidates from the same authorized set before reciprocal rank fusion with `k = 60`. An unavailable embedding service leaves lexical retrieval available.
