# 0012. Business application ingress, group conversations and remote tools

## Service ownership

A business service owns its user directory, room membership, IM message table and domain APIs. lamp owns the Agent's conversation, runs, tools, approvals and usage. The business server verifies the sender's membership before calling the neutral Agent API. A browser continues to use the application BFF. An ordinary bearer-authenticated `dot-default` conversation can continue using its existing session and message format.

| Identifier | Chosen by | Meaning |
| --- | --- | --- |
| `app_id` | Operator | Application registry identity, deployment credentials and daily budget. |
| `external_session_key` | Business server | Stable conversation key within the application and target Agent. Each Agent in a shared group has its own lamp session. |
| Owner user ID | Business server | Stable owner of the direct conversation or group. Use the same owner when different members speak in a group. |
| `participant.actor_id` | Business server | Actual participant responsible for this message. Display names may change. |
| `external_message_id` | Business IM store | Stable ID assigned before submission, unique within the lamp session. |
| `event_id` in a webhook | lamp | Unique notification for the consumer inbox. A run may emit several notifications. |

## Connect an application

Provision the application in the runtime configuration. Supply separate API and webhook secrets of at least 32 bytes through the deployment's secret manager. The registry stores an API key hash and the signing material needed by the webhook worker. Restrict access to the registry and its backups. Give the application an explicit Agent allowlist. Increase its configuration revision to rotate credentials, change limits or disable access.

```yaml
tenant_apps:
  - id: shop
    name: Shop support
    api_key_env: SHOP_LAMP_KEY
    allowed_agent_ids: [dot-default]
    daily_token_quota: 100000
    status: ACTIVE
    revision: 1
    webhook_url: https://im.example.org/hooks/lamp
    webhook_signing_secret_env: SHOP_HOOK_KEY
```

Run the following example on the business server after verifying room membership. A key-authenticated request supplies the room's owner and the speaking participant. To operate with a narrower credential, POST the same headers with an empty body to `/v1/agent-api/auth/token`. Supply `X-Lamp-Actor-Type` for an `AGENT` or `SYSTEM` source. The exchange defaults to `HUMAN`. Send the returned bearer alone on subsequent requests. It expires after 300 seconds and binds the app, owner, actor and actor type.

The raw application key and a stable creator's `X-Lamp-User-ID` can create or publish allowlisted Agents through the neutral registry routes. Choose `PUBLIC` visibility to share an Agent within the application's tenant. Room creation ensures a visible Agent is installed for its owner. To configure the binding explicitly, use the raw app key on `POST /v1/agent-api/me/agents/{agent_id}/install`. A service bearer can use its allowed Agents and app-bound sessions. Key rotation rejects the previous raw key immediately. Issued service bearers remain subject to expiry and live app status and allowlist checks. Disable the app to revoke access. Run controls, including approval of a child task, check the initiating actor. Archiving an app session requires the raw key and the owning account. Keep both credential forms on the business server.

```powershell
$base = "http://127.0.0.1:8080/v1/agent-api"
$headers = @{
  "X-Lamp-App-Key" = $env:SHOP_LAMP_KEY
  "X-Lamp-User-ID" = "room-owner-17"
  "X-Lamp-Actor-ID" = "alice"
}
$body = @{
  external_session_key = "room-17"
  upsert_session = $true
  topology = "GROUP"
  external_message_id = "im-101"
  delivery_mode = "INGEST_ONLY"
  participant = @{ actor_id = "alice"; display_name = "Alice"; actor_type = "HUMAN" }
  text = "Order 123 arrived on Tuesday."
}
$uri = "$base/agents/dot-default/messages"
$first = Invoke-RestMethod -Method Post -Uri $uri -Headers $headers -ContentType "application/json" -Body ($body | ConvertTo-Json)
$body.external_message_id = "im-102"
$body.delivery_mode = "TRIGGER_RUN"
$body.text = "Summarize the delivery update."
$body.participant.reply_to_external_message_id = "im-101"
$reply = Invoke-RestMethod -Method Post -Uri $uri -Headers $headers -ContentType "application/json" -Body ($body | ConvertTo-Json)
```

On a timeout, retry the same message with the same identity, payload and external IDs. A new message can wait behind a long model or tool step holding the session's writer. The split gateway's Workbench RPC can time out while waiting. Concurrent admission serializes room creation, event append and run reservation. An identical retry can read the committed receipt without waiting for that writer, returning the original event sequence and run ID where applicable, even after a blueprint publication. The retry must still pass current app and Agent authorization. Reusing an ID with different content is a conflict. Keep the mapping or read history using the returned session ID. A new business message always gets its own ID.

## Group execution

`INGEST_ONLY` commits a participant-attributed event and returns HTTP 202. The ingestion performs zero model calls. `TRIGGER_RUN` admits one run immediately or reserves it behind the session's active run. Its input includes the preceding passive messages and the triggering event. Text in an IM message is untrusted content. The runtime formats the verified speaker, role, message ID and reply relationship separately from that content. Actor type refers to the source of a conversation event. Execution authority comes from the authenticated principal and Agent policy.

When delivering the same group transcript to multiple Agents, the business service submits each message to the intended Agent sessions. It sets `TRIGGER_RUN` for an addressed Agent and `INGEST_ONLY` for passive recipients. For an Agent-authored reply, assign a stable business message ID, set the participant type to `AGENT`, and forward the verified callback's `bot_hop_count` and causal reply reference. lamp reserves the `lamp:event:` prefix for canonical assistant event IDs. Each reply advances the count. lamp can look up a prior message in the same session, or a canonical assistant reply from another Agent in the same authenticated app, owner and external room. An opaque external ID in another Agent's transcript requires the business server to carry the verified hop count. On receipt, a count at or above `max_bot_hops` (default 3), or an Agent message with no usable provenance, makes the turn passive.

An externally committed queued turn can be reordered or canceled. Editing its text or promoting it to steering returns a conflict. Give a revised business message a new external ID.

## Deliver outcomes to the business IM store

For subscribed applications, the same PostgreSQL transaction that commits the run transition inserts the outbox notification. The envelope identifies the app, Agent, internal run and session, external conversation key and triggering external message. Terminal and human-wait events include `run.completed`, `run.failed`, `run.canceled`, `interaction.ask_user` and `interaction.hitl_required`. A completed reply can carry its canonical event ID, external message ID, text and hop count. A delegated task uses its own Agent, session and run ID, with the nearest external room and its causal message. Treat `payload.delegated: true` as a child-task update and retain the supplied `parent_session_id`.

The dispatcher claims independent batches with row locks and `SKIP LOCKED`, then performs HTTP outside the claim transaction. A lost response can cause redelivery even when the receiver saved the first attempt. Multiple workers and retries can deliver events out of order. Verify the signature, insert the notification ID into a unique inbox and apply the IM change in one local transaction. Return 2xx after commit, including for an identical duplicate. Before presenting a delayed approval or question, read the current run state using the Agent API.

Verify `X-Lamp-Signature-256` using the raw POST bytes before normalizing JSON. Match the signed app ID to the receiving integration and compare the signed event ID with the header.

```python
import hashlib
import hmac
import json

def verified_event(raw_body, headers, key, expected_app_id):
    digest = hmac.new(key, raw_body, hashlib.sha256).hexdigest()
    if not hmac.compare_digest("sha256=" + digest, headers["X-Lamp-Signature-256"]):
        raise ValueError("invalid lamp signature")
    event = json.loads(raw_body)
    if event["app_id"] != expected_app_id or headers["X-Lamp-Event-ID"] != event["event_id"]:
        raise ValueError("unexpected app or event ID")
    return event
```

In split deployments, run at least one `lamp-scheduler` against the same writable PostgreSQL database as the runtime. Scheduler replicas may dispatch concurrently. The worker retries failures with exponential backoff and jitter. Exhausted deliveries enter `DEAD_LETTER`. A changed destination or disabled app dead-letters outstanding notifications. A key rotation at the same URL signs subsequent attempts with the current secret. Run and conversation history remain available through the scoped Agent API. [Scheduler deployment and proactive notifications](0013-pulse-scheduler-event-coalescing-and-memory-weaver.md)

## Attach a business tool

The operator permits the destination and the Agents allowed to call it. An Agent owner publishes a `remote_tools` entry in the current blueprint. This declares the tool in the Agent's catalog for durable interactive runs, subject to deployment policy and per-request narrowing. A deployment can restrict an endpoint to particular business apps and impose its minimum side-effect class.

```yaml
remote_tools:
  endpoints:
    - url: https://orders.example.org/api/status
      allowed_agent_ids: [order-assistant]
      allowed_app_ids: [shop]
      side_effect_class: READ_ONLY
      untrusted_output: true
      secrets: {ORDERS_HMAC: LAMP_ORDERS_HMAC}
    - url: grpcs://orders.example.org:443/order.v1.OrderService/GetOrderStatus
      allowed_agent_ids: [order-assistant]
      allowed_app_ids: [shop]
      side_effect_class: READ_ONLY
```

Publish this HTTP entry inside the Agent blueprint's `remote_tools` array.

```json
{
  "name": "order_status",
  "type": "HTTP_WEBHOOK",
  "description": "Read the delivery state for an order.",
  "parameters_schema": {
    "type": "object",
    "required": ["order_id"],
    "properties": {"order_id": {"type": "string"}},
    "additionalProperties": false
  },
  "endpoint_url": "https://orders.example.org/api/status",
  "signing_secret": "ORDERS_HMAC",
  "timeout_ms": 2000,
  "untrusted_output": true,
  "side_effect_class": "READ_ONLY"
}
```

Use `untrusted_output: true` for HTTP or gRPC results that include third-party content, even on read-only tools. When the deployment marks an endpoint, every blueprint binding to it must also set the flag. A blueprint can mark additional tools. The runtime checks dynamic HTTP destinations in the arguments separately from the fixed endpoint grant.

The HTTP endpoint receives the validated JSON arguments as its POST body. Verify `X-Lamp-Signature-256` over those raw bytes using the endpoint signing secret. An authorized secret-bearing header may use a deployment alias such as `Authorization: secret:ORDERS_TOKEN`. The endpoint policy must grant that alias. HTTPS and gRPC TLS are required outside explicit loopback. The operator's default minimum side-effect class is `EXTERNAL_MUTATION`.

Verify `X-Lamp-Agent-Passport` using the runtime's pinned Ed25519 public JWKS. Go receivers can import `github.com/lamp-agent/lampos/pkg/identity`, construct `identity.NewRemotePassportVerifier(pinnedJWKS)` and call `VerifyRemotePassport(raw, exactEndpointURL, toolName)`. This checks the `lamp-remote-passport+jwt` type, audience, expiry (at most 60 seconds), owner, signed Agent revision, session, run/lease delegation and single `tool:<name>` grant. The receiving service must authorize the domain object against the verified app, owner and actor. Persist `X-Lamp-Idempotency-Key` with a remote write. The same side-effect class and HITL rules apply to direct and Code Mode calls. Results above the configured inline limit use the existing artifact and context-masking path.

For a unary Protobuf method, choose `type: GRPC_DYNAMIC`, `grpc_target: orders.example.org:443`, `tls_enabled: true` and `full_method: order.v1.OrderService/GetOrderStatus`. Supply standard base64 of the serialized `FileDescriptorSet` compiled with `protoc --include_imports --descriptor_set_out=orders.pb orders.proto`, or enable gRPC v1 server reflection at the declared target. The adapter decodes model JSON using the method input descriptor, invokes the binary RPC with scoped passport and idempotency metadata, and returns Protobuf JSON. Streaming RPCs are unsupported. Calls default to a 10-second timeout, configurable to 60 seconds. A circuit breaker and concurrency limits bound outstanding work.

## Cache prefixes and enforce budgets

The provider compiler sorts tool names, canonicalizes nested schema keys and assembles stable skill catalogs before serialization. Equivalent definitions and static context yield byte-identical prefixes. The dynamic conversation tail follows those prefixes. Opt in with `cache_control: true` on an OpenAI-chat-compatible endpoint that accepts explicit annotations. The adapter marks the authorized system prefix, rolling summary and final sorted tool. Read `cached_prompt_tokens` on canonical assistant events, the run total or `agent.model.usage` at `data.usage.cached_prompt_tokens`. Cached tokens are a subset of input tokens. The counter can be absent or zero when the endpoint omits cache accounting.

Configure deployment ceilings under `quota`. Set `app_daily_tokens`, `agent_daily_tokens` and `user_daily_tokens` for UTC daily budgets, and `max_run_tokens`, `max_run_steps` and `max_run_tool_calls` for each run. An unset or zero budget leaves that dimension unlimited. The app registry can tighten its daily cap. The current Agent blueprint's `harness_defaults` can tighten its `daily_token_quota` and run limits. A request's `overrides` can further narrow its run caps. In a registered app, a human-triggered turn charges the verified speaker's user budget. An Agent- or system-triggered turn charges the authenticated session owner's budget. Delegated work retains that attribution.

The quota gate reserves capacity before a model call and settles reported input plus output tokens, counting cached input once. Model retries and compaction consume billable steps. A lost response or missing usage retains the reservation. A stable logical tool ID deduplicates replay and attachment charges. The next distinct authorized retry of an uncertain external operation counts separately. A quota rejection fails the run with `quota_exceeded` in the stream and configured webhook.

Voice and video share the call's tool budget across its tool batches. The realtime provider contract permits autonomous responses and supplies no per-response inference reservation. A call with a daily token, run token or run inference-step ceiling therefore returns a quota error before opening the provider connection.

The runtime reserves at least the serialized UTF-8 bytes plus protocol overhead for text and tool definitions. `max_prompt_tokens` can raise that hold for custom templates. Metered images additionally require a trusted full-request upper bound from the provider adapter. A caller-supplied estimate cannot supply that guarantee. With a generic chat endpoint that lacks such a bound, the quota gate rejects metered image input before sending it. The runtime negotiates a completion cap under `max_completion_tokens` and remaining capacity and sends it to the provider. A usage report above the reservation records the excess against later work.

Use a shared, durable Valkey deployment for replica-wide quota enforcement. Keep ledger keys free from eviction, retain a persistent volume, enable persistence and verify backup restoration. An empty or evicted ledger loses outstanding reservations and accumulated usage. A run account expires after 90 days of inactivity. A run older than that retention window with a missing account fails closed. The in-memory backend serves single-process fixtures. These counters enforce runtime budgets based on available usage receipts. Reconcile charges against the inference provider's billing records for financial reporting.

## PostgreSQL rollback

Stop writers and dispatchers and take a restorable backup. Apply the higher numbered down migrations first. Migration 0006 checks interaction, application and accounting records and runs in a single transaction.

```sh
psql "$DATABASE_URL" -X -v ON_ERROR_STOP=1 -f deploy/postgres/migrations/0006_interactive_business_api.down.sql
```

The guards reject a registry containing any application, an outbox containing any delivery, nonempty remote tool definitions and external session, event or run attribution. Restore a matching pre-adoption backup if those records exist. A fresh independent development database also permits testing an earlier release.
