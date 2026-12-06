# 0014. Durable plans, parallel specialists and private port previews

## Keep the plan across turns and replicas

A conversational run can call `plan_write` to create or replace an ordered plan and `plan_update` to change status or outcome notes. Both require their explicit tool grants. The first write uses `expected_revision: 0`. Subsequent writes require the observed revision. A stale writer receives a conflict. Each revision belongs to the authenticated session and run.

```json
{"expected_revision":0,"goal":"Publish a working demo","items":[{"item_id":"build","title":"Build the demo"},{"item_id":"verify","title":"Verify the rendered page","acceptance_criteria":"Page loads through the private preview"}]}
```

```json
{"expected_revision":1,"changes":[{"item_id":"build","status":"completed","outcome_note":"Build passed"},{"item_id":"verify","status":"in_progress"}]}
```

Each plan has at most 32 ordered items. A new item defaults to required and pending. A blocked or skipped item needs an outcome note. Assignment to an Agent records responsibility. Dispatching that Agent requires a separately authorized handoff. PostgreSQL records the revision and items together with the tool checkpoint and the session stream update under the current run lease. A retry resumes from that checkpoint.

Each model step reads a bounded projection of the active revision at the end of its input, after conversational history. This survives history compaction while keeping the static system prefix and tool schemas stable. If the model proposes a final answer with pending required work or an in-progress item, the engine can use one more allowed model step to ask for an update. It records the nudge in the checkpoint before continuing and keeps the provisional answer out of the response stream. The normal step and token limits still apply.

## Start and join a group of specialists

```json
{"tasks":[{"task_key":"test","target_agent_id":"computer-operator","prompt":"Exercise the demo","max_tokens":1200},{"task_key":"review","target_agent_id":"deep-researcher","prompt":"Review the acceptance evidence","max_tokens":1600}],"join_policy":"ALL","timeout_sec":120}
```

The parent calls `spawn_swarm` on a durable conversational turn. Every destination must be an installed specialist authorized by the parent's current handoff policy, source event, inherited restrictions and depth limit. Set `durable.max_swarm_fanout` to the maximum group size per call (default 8, supported range 1–32). Admission reserves the aggregate child budgets and binds each task to a distinct child session and run. Quota checks account for the owner, business app and target Agents. Children consume their prepaid allocations. Terminal settlement releases unused tokens. PostgreSQL records each group's reservation intent and its pending settlement jobs. Runtime workers reconcile these jobs with the idempotent Valkey ledger after cancellation, a crash, or late completion following a quorum or timeout.

The group, member runs and parent checkpoint commit together. The parent enters `WAITING_SUBAGENTS` and releases its worker lease. Child terminal transitions update the barrier in PostgreSQL. `ALL` resolves when every member is terminal. `QUORUM` also resolves once the requested number of members succeeds. If all members terminate before reaching quorum, their final statuses are available for synthesis. The scheduler can resolve an overdue group using its deadline even after a runtime restart. Use `timeout_sec` between 1 and 86400. Supply `quorum_count` only with `QUORUM`.

A ready barrier requeues the parent once with the group snapshot in its checkpoint. The model can use completed evidence and report failed, pending or timed-out work. Children still running after an early join can finish independently. Bounded summaries keep the parent context small. Large detail goes into an artifact readable under the parent session's authority. A late completion cannot trigger a second synthesis.

## Open a sandbox web server in the workbench

An Agent with a personal computer and the corresponding grants calls `list_ports` to discover listeners, then `expose_port` with a port, label and private visibility. Install and open the built-in `computer-operator` specialist, or publish an Agent with matching grants. The worker tool ceiling in the production example permits the specialist to launch a server with `computer_terminal` and inspect and expose its listener. Configure an authenticated computer service with a guest-backed sandbox. The offline mock computer cannot run a real development server. The host checks the authenticated personal sandbox, session and allowed port. Control listeners and privileged ports are excluded. The gateway reaches the guest through the computer service's scoped tunnel. Guests do not need a publicly mapped host port.

The session stream announces `agent.preview.ready`. Its public payload contains only `preview_id`, port, label and visibility. The ID is the positive decimal string for that committed **session stream** sequence. Clicking the pane makes an authenticated request.

```http
POST /v1/agent-api/sessions/{session_id}/runs/{run_id}/previews/{preview_id}/open
```

The consumer BFF serves the same suffix under `/bff/v1`. A matching owner, session, run receipt, current Agent revision and personal-computer permission are required. A business caller must also match the initiating app/actor. The launch response contains `url` and `expires_at` and uses `Cache-Control: no-store`. An expired launch can be reopened from the receipt after a fresh authorization check.

The gateway issues a five-minute Ed25519 preview credential. Its SHA-256 digest becomes a 52-character base32 DNS label. The gateway looks up the credential server-side in Valkey (in memory for composed development). Treat the unique host as a bearer capability. Keep it out of logs, telemetry, transcripts, SSE and persisted view events. Filter client cookies, authorization and internal credentials before forwarding. Filter upstream cookies and redirects. The gateway checks scope and expiry on HTTP and WebSocket access and periodically rechecks long streams. Response policy confines scripts, requests, forms and framing to the permitted origins.

For development configure `preview_base_url` or `LAMP_PREVIEW_BASE_URL` with the gateway port, for example `http://preview.localhost:8080`. Set the web build's `NEXT_PUBLIC_LAMP_PREVIEW_BASE_URL` to the same origin. For production point wildcard DNS and TLS at the gateway, e.g. `*.preview.lamp.example.org` with base `https://preview.lamp.example.org`. Set `workbench_origin` or `LAMP_WORKBENCH_ORIGIN` to the exact trusted embedding origin. Use host-only application authentication cookies. Deployments that already share parent-domain cookies should use a separate registrable domain for untrusted previews. Configure the reverse proxy to preserve the host, stream HTTP/WebSockets and redact preview hostnames in logs.

## Resume the workbench

| Neutral session event | Consumer event | Projection |
| --- | --- | --- |
| `agent.plan.updated` | `ui.plan.updated` | Latest revision and ordered checklist for the run |
| `agent.swarm.updated` | `ui.swarm.updated` | Group and per-member state keyed by group ID |
| `agent.preview.ready` | `ui.preview.ready` | Private preview descriptor with an explicit open action |

Reconnect using the cursor for the stream being consumed. The session SSE sequence, canonical conversation sequence and BFF view cursor are independent. Replay reconstructs panes from committed events. A preview URL is minted only when opened. [Agent API](../../api/openapi/v1/agent-api.yaml) · [BFF API](../../api/openapi/v1/bff.yaml)
