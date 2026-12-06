# ADR 0024 · Serving lamp Agents over MCP and A2A

Accepted for lamp Phase 24

## Decision

External clients use the same durable runs as the workbench. The public Gateway implements [MCP Streamable HTTP, 2025-11-25](https://modelcontextprotocol.io/specification/2025-11-25/basic/transports) and the [A2A v0.1.0 tasks binding](https://a2a-protocol.org/v0.1.0/specification/). These versions define the handshake and method names below. A client that uses a different discovery path or method family needs a matching adapter.

The [protocol packages](../../gateway/interop) accept a scoped caller and a narrow backend. They have no access to model clients, stores or service keys. [Gateway composition](../../gateway/interop_gateway.go) dispatches locally in lampd or calls the authenticated Interop RPC as Gateway. Runtime resolves authority, controls native runs, reads committed evidence and records task bindings. The scheduler owns network delivery. The [BFF](../../app/server.go) exposes the management API to Agent Studio. IDEs and peers connect to Gateway directly.

## Enable one Agent

Apply [PostgreSQL migration 0018](../../deploy/postgres/migrations/0018_agent_interop_mcp_a2a.up.sql) after 0017, which belongs to browser crystallization. The schema includes exposure settings, shared request counters, scoped task mappings, callback subscriptions and transactional triggers. The down migration removes these settings, bindings, subscriptions and A2A queue rows. Use a disposable database for rollback tests. Run the scheduler against the same primary. Memory supports local development without durable failover or push.

Set `interop_public_origin` or `LAMP_INTEROP_PUBLIC_ORIGIN` to the externally reachable HTTPS gateway origin without a path, query or fragment. Plain HTTP is accepted only on loopback. A direct local fixture can infer a loopback origin. Proxy forwarding headers cannot select the advertised origin. The management response supplies `X-Lamp-Interop-Origin` to the IDE configuration panel. Route both protocol prefixes and `/.well-known/agent.json` to the gateway. Disable response buffering for SSE.

Create and install an Agent, grant the required tools, and open **Agent Hub → Connect**. The authenticated creator can read or replace the policy at `/v1/agent-api/agents/{agent_id}/interop`, also available under `/bff/v1`. A PUT replaces the entire configuration. Its response contains the normalized policy. A creator can inspect the enabled card through `GET /interop/card` relative to the Agent path. The preview does not consume external RPM. A deployment operator can provision a SYSTEM Agent through its database definition. Ordinary installations grant no permission to edit shared definitions.

```json
{
  "mcp_server_enabled": true,
  "a2a_enabled": true,
  "external_caller_trust_level": "UNTRUSTED_EXTERNAL",
  "exposed_skills_summary": ["Review a quarterly report"],
  "rate_limit_rpm": 60,
  "prompts": [
    {"name":"review","description":"Review a report","template":"Identify the main changes and cite the source for each."}
  ]
}
```

Both protocols default to off. The default trust is `UNTRUSTED_EXTERNAL`. The per-Agent rate defaults to 60 requests per minute and accepts 1 to 10,000. MCP and A2A share this budget across replicas. For a business application, omission of `tenant_apps.interop_config` inherits the Agent policy. A configured override intersects enablement, trust, summaries and templates, and caps the rate. Update the tenant application revision when changing its override. The app's Agent allowlist and the owner's installation are still required.

## Request authority and resource limits

- Use `Authorization: Bearer <access token>` or the existing service credential flow. An app key requires `X-Lamp-App-Key` and `X-Lamp-User-ID`. The authenticated application supplies its participant with `X-Lamp-Actor-ID` and `X-Lamp-Actor-Type`. An Agent acting for a bot chain must propagate a positive `X-Lamp-Bot-Hop-Count` below the deployment maximum. Do not combine authentication mechanisms.
- Each request enters the ordinary W3C trace middleware, identity verifier, tenant admission, Agent exposure check and shared rate limit. The quota probe reads application, Agent, user and, when bound, actual run usage. The native runtime reserves model and tool work atomically. A poll never charges another model step. Preserve status reads, cancellation and rejection when a token budget is exhausted. A quota probe cannot promise that capacity will remain available.
- Recheck authorization on subsequent reads and stream polls. A verified credential deadline limits execution, reads and writes. The task outlives its connection. A revoked grant or a changed Agent revision can require reconnecting. Keep access tokens, raw requests, provider internals and signed URLs out of logs.
- Untrusted external text is data for the model. Persist its origin through the queue, checkpoint and descendants. Restrict owner memory and paired workspaces. Apply IFC for external effects. The caller can answer a question or reject an operation. Approving or editing a proposed operation requires a trusted delegate with the applicable grants or an authorized human in the workbench. An untrusted challenge omits proposed arguments. Restrict `TRUSTED_DELEGATE` to deployments where the entire authorized client population merits that trust.
- The durable task key includes tenant, owner, app, actor type and ID, Agent, protocol and external task ID. A reservation stores an intent digest. A matching retry uses the same native operation ID even after an interrupted admission. A conflicting original prompt cannot replace the task. Keep the JSON-RPC correlation ID, MCP transport ID, conversation ID, task ID and journal cursor separate.

## MCP client sequence

Use `/mcp/v1/agents/{agent_id}`. Every POST carries one JSON-RPC object with `Content-Type: application/json` and `Accept: application/json, text/event-stream`. A browser must present a matching origin. Native clients can omit Origin.

1. POST `initialize` with protocol version `2025-11-25`, client information and capabilities. Save the response's `Mcp-Session-Id`. The advertised capabilities are tools, resources, prompts and logging.
2. Supply that session ID and `MCP-Protocol-Version: 2025-11-25` on subsequent requests. POST `notifications/initialized` without an ID. Use `ping` and `tools/list` to verify readiness.
3. Send the following request. The response stream carries `notifications/progress` with the supplied token, then the result for request 3. Read the structured task ID early if the client may disconnect.

```json
{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"ask_agent","arguments":{"prompt":"Create a canvas summarizing the report."},"_meta":{"progressToken":"report-progress"}}}
```

4. Pass a returned `session_id` to continue that conversation. For asynchronous work, use `start_background_task`, then `poll_task_status` or `cancel_task` with the returned `task_id`. Use `respond_to_interaction` with the task, interaction, call and permitted decision. A transport cancellation only stops waiting for that RPC.
5. Use `resources/list` and `resources/read` for `lamp://sessions/{sid}/canvases/{cid}` and `lamp://artifacts/{aid}`. Text uses the source MIME type and UTF-8 content. Binary resources use base64 blobs. Resource URIs are locators. A read rechecks current visibility, session and participant, and validates the immutable artifact receipt. The list is bounded to 200 results over the most recent 200 bound sessions. An individual read is limited to 32 MiB. The adapter does not implement ranged downloads. `prompts/list` and `prompts/get` expose curated static starter messages.
6. GET with `Accept: text/event-stream` opens the optional server stream. The originating POST owns its progress. DELETE ends the transport session. Gateways sharing Valkey accept the same session handle. Handshakes expire 30 minutes after creation, with limits of 32 sessions per caller, 4,096 per issuing gateway and 16 active requests per session. Replicas hold their own cancellation functions and check shared request reservations every three seconds while streaming. The memory development fixture keeps these limits within one process. After expiry, a 404 requires a new handshake. Use the previous task ID to resume polling under the same identity.

## A2A discovery and continuation

The authorized default companion card lives at `/.well-known/agent.json`. Each enabled Agent also has `GET /a2a/v1/agents/{agent_id}/agent.json`. Cards reflect the current revision, mounted skill names, declared summaries, authentication schemes and deployment capabilities. They exclude the system prompt, server destinations, private skill bytes and keys.

POST `tasks/send` to wait for a result or a question. Use `tasks/sendSubscribe` with SSE to watch status and artifact updates. The caller assigns `params.id`. A later independent task needs a new ID. The optional `sessionId` identifies a previously authorized conversation.

```json
{"jsonrpc":"2.0","id":"request-1","method":"tasks/sendSubscribe","params":{"id":"report-42","message":{"role":"user","parts":[{"type":"text","text":"Prepare the quarterly report. Ask me which quarter."}]}}}
```

| Runtime state | A2A state | Client action |
| --- | --- | --- |
| QUEUED | submitted | Keep the task ID |
| RUNNING, WAITING_SUBAGENTS, WAITING_TIMER, WAITING_REMOTE_JOB | working | Consume ordered step, plan and tool progress |
| WAITING_USER_INPUT, WAITING_APPROVAL | input-required | Read the structured DataPart and return a matching decision |
| COMPLETED, COMPLETED_SUPPRESSED | completed | Process the final status and available task artifacts |
| FAILED, QUARANTINED_POISON_PILL | failed | Inspect the outcome without resubmitting a side effect |
| CANCELED | canceled | Stop watching |

An input request ends the current streaming exchange. Respond with a fresh JSON-RPC ID, the same task ID and the exact identifiers from the challenge. For a multiple-choice question use `option_ids`. A freeform answer requires the question to allow it.

```json
{"jsonrpc":"2.0","id":"request-2","method":"tasks/send","params":{"id":"report-42","message":{"role":"user","parts":[{"type":"data","data":{"interaction_id":"<from challenge>","call_id":"<from challenge>","decision":"RESPOND","freeform":"2026-Q4"}}]}}}
```

Use `tasks/get` for the current state, typed file and text artifacts and optional `historyLength`. History retains the newest complete messages within 100 entries and an 8 MiB encoded budget. Use `tasks/cancel` for durable cancellation. To continue an SSE stream, use `tasks/resubscribe` with the last successful event ID in `Last-Event-ID` or `after_seq`. Conflicting cursor values are invalid. The cursor addresses committed run journal events. The final status advances the cursor after the indexed artifact set, so clients can replace artifacts by index after an interrupted flush. A2A yields typed file references and no independently authorized download links.

## Signed callbacks

Use `tasks/pushNotification/set` after admission. Pass `params.id` and `params.pushNotificationConfig` containing a public HTTPS `url` and a separate high-entropy `token` of 32–256 visible ASCII bytes. Do not reuse an access token. The token is the shared HMAC key. A set or get response returns only the URL. Explicit `pushNotificationConfig: null` removes the subscription. Inline registration on send is unsupported.

The callback validator rejects credentials, queries, fragments, non-public addresses and local interfaces. Resolve every address at registration and recheck before delivery. Pin the connection to an approved address while preserving TLS hostname verification. The client uses neither ambient proxy settings nor redirects.

The transaction changing a run's status also enqueues its status notification. A registration racing completion takes the run lock and captures the current deliverable state. Delivery verifies the subscription generation, active task lineage, participant and current policy. Protect the subscription table and backups as secret-bearing storage. The delivery queue contains a reference and public status data. It does not carry the callback URL or signing key.

The receiver verifies `X-Lamp-Signature-256` against `sha256=` followed by the lowercase hex HMAC-SHA256 of the exact HTTP body with the shared key. Deduplicate `X-Lamp-Event-ID` before applying effects. Delivery is at least once. A 2xx acknowledges the event. Transient failures use bounded retries. A changed destination invalidates a queued generation.

## Acceptance

Run `make interop-e2e` with disposable PostgreSQL 17 including pgvector, Valkey and an S3-compatible bucket. Provide `LAMP_TEST_POSTGRES_DSN`, `LAMP_TEST_VALKEY_ADDR`, `LAMP_TEST_S3_ENDPOINT`, `LAMP_TEST_S3_REGION`, `LAMP_TEST_S3_BUCKET`, `LAMP_TEST_S3_ACCESS_KEY` and `LAMP_TEST_S3_SECRET_KEY`. Test database users need schema creation rights.

- [MCP integration](../../gateway/interop_e2e_mcp_test.go) checks disabled and enabled discovery, progress before completion, exact canvas and artifact reads, cancellation and answer recovery after a replica switch.
- [A2A integration](../../gateway/interop_e2e_a2a_test.go) checks an input request, resumption on a second replica, history, cursors, file artifacts, denied callback targets and committed notifications. [Application tests](../../gateway/interop_app_split_test.go) verify participant and app isolation.
- [Outbox tests](../../pkg/outbox/push_postgres_test.go) use PostgreSQL and a controlled TLS receiver to check atomic transitions, signing, replacement and revocation. No external site receives the fixture callback.
- [Studio tests](../../web/tests/interop-browser.cjs) cover the IDE templates and card with both fixture and live BFF data. The split protocol tests use an HTTP model fixture. This suite does not assert interoperability with every released third-party client.
