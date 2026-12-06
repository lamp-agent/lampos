# 0011. Interactive Agent API and the consumer application

## Service boundary

A CLI, an enterprise integration and the consumer application can drive the same Agent. The gateway exposes messages, run status, human decisions and a resumable event stream. Runtime owns their execution and checks the current Agent policy. The consumer application (`lamp-app`) turns this protocol into a view for the browser. It owns the presentation prompt, component vocabulary, business clients and view journal.

```mermaid
flowchart LR
    Web[Web workbench] -->|"/bff/v1"| App[lamp-app]
    CLI[CLI or integration] -->|"/v1/agent-api"| Gateway[lamp-gateway]
    App -->|"/v1/agent-api"| Gateway
    App -->|scoped lookup| Business[Configured business service]
    App --> View[Projection store]
    Gateway --> Runtime[lamp-runtime]
    Runtime --> Sessions[Canonical events and runs]
    Runtime --> Hands[lamp-computerd]
```

The public protocols are versioned lamp contracts. A client can submit a message with an idempotency key, keep the returned session and run IDs, and reconnect using the last event ID it applied. The authenticated bearer determines the tenant and user. A session ID, tool call ID or artifact ID is a lookup key and grants no access by itself. [Neutral Agent API](../../api/openapi/v1/agent-api.yaml) · [Consumer BFF API](../../api/openapi/v1/bff.yaml)

## Five interactions

| User intent | Platform behavior |
| --- | --- |
| Answer an Agent question | `ask_user` checkpoints a structured question, options and response constraints. The run parks in `WAITING_USER_INPUT` and releases the worker. The response identifies the interaction and call. The resumed model receives a tool result. |
| Redirect work in progress | Submit a steer with a stable `Idempotency-Key`. The worker finishes its current tool call, then commits the steer as a user event with subtype `STEER` when assembling its next model request. Subscribers receive `agent.steer.applied`. If the run ends first, the pending instruction expires with `agent.steer.expired`. |
| Queue a separate turn | Additional turns for a busy session occupy ordered queue positions. The client can edit, reorder, remove or promote an item into a steer. Promotion requires that its explicit settings already apply to the active run. A run's terminal transition makes the next queued turn eligible. An explicit queue submission to an idle session can start immediately. |
| Decide on a side effect | The waiting run exposes an interaction ID, call ID, proposed arguments and reason for approval. Approve preserves the proposal. Modify-and-approve submits validated replacement arguments. Reject returns the user's feedback to the model as a tool result. The record distinguishes the model proposal from the human decision. |
| Stop a run | Cancel fences the run lease and authorizes cleanup of that run's remote work. A caller can atomically clear its pending session queue with `clear_queue=true`. A tool or external service that accepted an effect before cancellation may already have completed it. |

A run in either human waiting state still occupies its place in the conversation. Each answer binds to an interaction and a tool call. Deployments can add a named tool to the top-level YAML setting `requires_approval`, for example `requires_approval: [computer_install]`. Durable controls use PostgreSQL. The in-process fixture supports local development. Applications should handle authorization loss, terminal runs, stale interaction IDs and queue items that have started before an edit reaches the server.

The BFF view keeps tool status, call IDs and the identifiers of pending approvals. Tool pills can carry a short completion status such as `ERROR` or `REJECTED`. When a user opens an approval, the workbench reads the current proposed arguments and `allowed_decisions` from `GET /bff/v1/runs/{run_id}`. It enables only the decisions available on that interaction. The completed view keeps the decision and its timestamp. Large structured tool results enter the view through an explicit authorized card lookup. That lookup expands offloaded JSON up to 224 KiB. Larger or non-JSON artifacts are represented by scoped metadata.

Ordinary reviews permit `APPROVE`, `MODIFY_AND_APPROVE` and `REJECT`. When `risk_reason` is `uncertain_effect_requires_reconciliation`, an unverifiable remote outcome permits only `REJECT`, with optional feedback from external reconciliation. Attempts to approve or change arguments at this checkpoint return HTTP 409. If platform policy revokes the tool, the former grant cannot authorize new work.

Cancellation has two observable outcomes. A committed `CANCELED` run fences new execution and dispatch with its old lease. A computer job separately reports its own receipt. If the computer host or runtime is unreachable, the physical outcome can remain unconfirmed. A host that detects an interrupted operation with unknown outcome records `INTERRUPTED`. A prior email send or payment may already have reached the external service. Establish its outcome there before retrying.

## Rich output and streaming

The BFF adds presentation instructions in the request's `response_directives` (up to 8,192 UTF-8 bytes, including line breaks). The runtime presents these instructions to the model at user authority for this run. Recovery can reuse them from the run record. The blueprint and shared conversation keep their original contents. Agent identity, mounted skills, model roles, computer access and handoff permissions come from the current blueprint and its effective grants. A CLI can omit the display instructions.

An assistant can refer to a previously produced file with `<lamp-file id="art_901" format="pdf" title="Quarterly report" />`. The lexer waits just long enough to disambiguate a candidate tag prefix. On recognition, the BFF emits a slot skeleton. The completed tag starts a bounded asynchronous lookup while ordinary text continues downstream. For two tags that finish in the opposite order from their appearance, the browser replaces each slot by ID and retains the author's document order. Fenced code preserves literal tag examples. Unknown or broken references can fall back locally without failing the conversation.

| Reference | Source of truth | Browser behavior |
| --- | --- | --- |
| `lamp-media` / `lamp-file` | Owner- and session-scoped artifact metadata. The stored MIME type and size drive the preview. | Resolve a two-minute playback or download link when needed. Keep a stable scoped reference in history. |
| `lamp-card` referring to a tool result | Tool receipt scoped to the session and run. | Display structured data from the receipt, keeping the model response short. |
| `<lamp-item-card id="42"/>` | The configured entity-detail service receives the item ID and the authenticated business actor, room and run. | Show `ui.slot.skeleton` as text streams. Apply `ui.slot.ready` to the same slot when its result arrives. |
| Other registered `lamp-card` types | A deployment-configured business service. The model supplies a type and entity reference. | Render known component props. A timed-out or denied lookup yields a fallback slot. |
| Fenced Markdown code | Assistant message text and fence language. | Present code as text with a copy action. |
| `agent.thinking.delta` | Provider-authorized, user-visible summaries, when available. The Chat Completions adapter accepts the optional string field `delta.reasoning_summary`. | Render a collapsible summary when the provider sends one. Private model reasoning stays outside the transport and view store. |

Rendering and enrichment are read operations. Executing a user-visible action, such as sending a booking request, belongs to an authorized tool with the normal HITL flow. A tag cannot choose an RPC endpoint, supply credentials or execute browser code. The view store holds presentation data and slot state. The run journal and canonical session history remain authoritative for execution and conversation respectively.

For example, a product lookup can return an authorized entity reference and the model can emit `<lamp-card type="entity-detail" ref="sku_42" title="商品详情" />`. The BFF posts `{tenant_id, user_id, session_id, run_id, type, ref}` to its configured endpoint. The business service checks the caller's access to that SKU and returns `{title, description, fields: [{label, value}]}`. Defaults permit 16 active lookups across the application process, eight per enricher and 64 waiting. Each lookup has a three-second deadline. Saturation and lookup errors produce a fallback for the affected slot.

### Publish and display a real file

A tool can return a session artifact ID. An application can also publish an existing file by posting its raw bytes and media type to `/sessions/{session_id}/artifacts`. The endpoint accepts supported media, PDF, ZIP, XLSX and CSV files up to 16 MiB. Repeating the upload with the same owner, session, MIME type and contents returns the same ID. Supply that ID in a tool result or turn when the model needs to reference the artifact.

For example, with an existing PDF at `$pdfPath`, an authorized session ID in `$sessionId`, and a bearer in `$headers.Authorization`, these calls create a file reference and ask the web workbench to display it.

```powershell
$bff = "http://127.0.0.1:8080/bff/v1"
$session = "$bff/sessions/$sessionId"
$file = Invoke-RestMethod -Method Post -Uri "$session/artifacts" -Headers $headers -ContentType application/pdf -InFile $pdfPath
$messageHeaders = @{ Authorization = $headers.Authorization; "Idempotency-Key" = [guid]::NewGuid().ToString() }
$message = @{ text = "请展示本次上传的 PDF。当前会话的 artifact_id 为 $($file.artifact_id)。" } | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri "$session/messages" -Headers $messageHeaders -ContentType "application/json; charset=utf-8" -Body ([Text.Encoding]::UTF8.GetBytes($message))
```

The BFF supplies the rendering instructions. On a matching tag the UI uses `access_path` to request a fresh, authorized URL. A relative content ticket is bound to that file and expires after two minutes. An object-store URL can be opened directly from the browser when the configured endpoint is reachable.

## Reconnect and deployment

Use a cursor only against the stream that issued it. Neutral SSE uses the Agent journal sequence. BFF SSE uses the view sequence. Canonical history has a third sequence. After sign-in or reconnect, the workbench restores `/snapshot` page by page and follows `/stream` from the last covered view cursor. Each compact page can merge adjacent text or public-summary deltas for the same run and step. A merged event's `seq_no` is the last sequence it covers. The live stream and the individual-event replay endpoint `/view` deliver consecutive view sequences.

BFF history omits the raw text of durable assistant messages. The projected `ui.run.completed.data.event_id` locates the corresponding conversation event. Persisted view events include later slot hydration.

An owner can archive a task session with `DELETE /sessions/{session_id}` through either API. Its metadata reports `ARCHIVED` and its existing history and view remain readable by that owner. New turns require an active session. Each Agent's primary session stays active.

Projection follows an authorized browser stream. If every browser disconnects, the Agent can continue executing. The next connection catches up from the committed upstream cursor and resumes pending read-only lookups. A process restart can repeat a read whose result had not yet committed. This is why a business resolver must implement an authorized read.

Use `cmd/lampd` for the combined development fixture. Use `cmd/lamp-app` as a separate application in a split deployment. Give the BFF a trusted gateway origin, a persistent view store and an optional trusted business lookup origin. The browser can use the same-origin BFF for sign-in, conversations, media and desktop/call tickets. Configure the browser's exact external origin at the gateway and preserve SSE flushing and WebSocket upgrades in the ingress.

## 可复用的网页展示提示词

下面是一份可按业务场景替换的请求级提示词。业务新增卡片时，应用还应注册该类型的查询器和前端组件，并约定数据权限、字段和失败展示。

```text
你正在为网页工作台回答用户。先用普通 Markdown 直接回答。
已有工具结果提供了可以展示的引用时，在希望展示该内容的位置写一个自闭合标签。
图片、视频或音频使用 <lamp-media id="实际制品ID" kind="image|video|audio" caption="说明" />。
PDF、CSV、XLSX 或 ZIP 使用 <lamp-file id="实际制品ID" format="pdf|csv|xlsx|zip" title="名称" />。
已注册的业务实体或工具结果使用 <lamp-card type="本次支持的类型" ref="实际引用ID" title="标题" />。
每次只填写一种与结果一致的 kind 或 format。引用必须来自当前会话可访问的结果。
缺少有效引用时说明情况，用文字继续。不要编造 ID、签名链接、业务字段或权限。
代码使用带语言名的 Markdown 围栏。展示标签语法示例时，也放在代码围栏中。
需要用户选择时调用 ask_user。需要执行外部操作时遵循工具审批流程。
```

## 可复用的工程实施提示词

```text
在 lamp 中实现“中立 Agent API → 业务 BFF → Web”。先读取 AGENTS.md、运行时检查点和现有会话鉴权。
网关向任意客户端提供可恢复的会话事件，实现提问与回答、运行中引导、
后续任务排队和提升、人工批准／改参批准／拒绝、取消及可选清空队列。按租户、用户、
会话、运行和具体交互授权，验证重试、断线、并发和工作节点重启。
建立独立 lamp-app，按请求附加展示规则。逐字节解析 Markdown 围栏外的制品／业务标签，
先发稳定槽位，再以限时限并发的只读 RPC 补全组件。后续正文直接发出。持久化可重放视图，
刷新时为获准制品重新解析短期访问地址。Web 只消费 BFF 的组件和控制协议。
用工具调用期间 steer、队列提升及自动派发、三种审批、逐字节标签、逆序 RPC、
跨用户拒绝和浏览器重连做验收。运行 Go 构建、vet、race 和 Web 生产构建。
```
