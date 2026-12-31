# ADR 0022 · Speculative prewarm and mutation-fenced prefetch

Accepted for lamp.

## Decision

Start disposable work when a user pauses typing, a voice or video call detects speech, or a model streams a complete read request. Only normal submission may admit a run. Only formal dispatch may accept a tool result into the conversation. Every shortcut can be discarded without losing progress.

## Draft and speech protocol

The composer waits 350 ms after the last edit. It cancels pending work on edits, blur, send and session changes, and suppresses hints during IME composition or when computer access is disabled. A hint transmits **unsent text** to the authenticated application. Deployments must exclude request bodies from access logging and tracing, including at the reverse proxy. No attachment is needed.

```http
POST /bff/v1/sessions/{session_id}/prewarm
Content-Type: application/json

{"draft_text":"Open the workspace and run the tests","client_timestamp_ms":1796100000000}
```

The neutral route is `POST /v1/agent-api/sessions/{session_id}/prewarm`. Both fields are required. The draft may contain up to 8,192 UTF-8 bytes. A nonnegative client timestamp has no authority over admission or expiry. An accepted or shed hint returns an empty 204. A malformed hint returns 400. A successful response conveys no evidence of session existence or completed work. The browser ignores failures and never waits for a hint before sending.

Gateway authenticates the viewer. Runtime verifies the service caller, the owner, session, business participant when present and current Agent permissions before preparing data. A speech-start signal comes from Realtime for a personal primary and carries no audio, transcript or draft. Runtime and ingress coalesce by tenant and user for 350 ms. Valkey adds a shared expiring admission key across replicas. A failed shared check skips the work. A separate admission bucket protects interactive requests.

### Parallel stages

Runtime detaches accepted work from the short HTTP request. Each stage allows one active operation per owner and at most 16 owners per process. There is no backlog. A stage has a 30-second deadline and stops on Runtime shutdown. A slow boot leaves the other two stages available.

| Stage | Work | Reuse rule |
| --- | --- | --- |
| Window | Run the ordinary authorized recall. Concurrent misses share a fill from the latest canonical summary and its ordered uncovered tail, or from the beginning. | Recheck owner, head and lineage on recall. A cache hit avoids rebuilding the window. Storage round trips still contribute to elapsed time. |
| Memory | For an eligible personal draft of at least eight trimmed characters, compute the local lexical leg of hybrid reciprocal rank fusion. | Require the same memory generation, scope and full query digest. At submission recheck access, read current facts and merge the vector ranking when configured. |
| Computer | Require personal computer policy, effective computer access and an operator specialist or actionable local workspace, code or browser intent. | A signed hold can bring a cold or warm workspace to hot. A real lease or desktop activity takes priority. An abandoned hold expires and the lifecycle sweep releases idle resources. |

The memory cache retains a scoped hash of the complete input and ranked identifiers for at most 30 seconds. The key binds the tenant, user, Agent, session and authorization scope. The entry records the memory generation. Valkey shares the rank across PostgreSQL workers. The local fallback is bounded. An embedding request runs only for a committed query. This preserves the no-charge rule and keeps the unsent draft out of model services. A miss runs ordinary recall. Shared business rooms do not trigger private memory or personal computer work.

Since v1.8, an edit triggers a fresh lexical search. The previous overlap test could treat two questions about different cities as equivalent. With cached IDs replacing the lexical search, the model could receive the booking for the first city alone. The new cache namespace separates the formats during upgrades. Finish updating all Runtime workers before relying on this behavior.

Runtime configuration accepts the following defaults.

```yaml
speculative:
  min_draft_chars: 8
  speculative_hold_ttl: 90s
```

The hold must be a whole number of milliseconds from 1 ms through 5 minutes. Runtime signs `computer:personal:speculative_wake` for the owner, session, Agent revision and exact duration. Computerd rechecks current authority before admitting `POST /v1/hands/sandbox-lease/speculative-wake`. The grant has no command or desktop authority. Repeated hints cannot extend an active hold. A sweep after expiry restores the prior idle tier when no real activity has taken over. The default sweep interval is 30 seconds. The hold is independent of the RPC deadline. A draft may consume infrastructure capacity while it is held. It creates no agent run, canonical event, business notification or user token debit.

## Tool execution

The provider exposes a hint once a streamed tool name and JSON object are complete. A final frame may also complete the arguments. A known `load_skills` barrier suppresses sibling hints and cancels earlier ones. Only the final provider message can authorize formal dispatch.

Runtime checks tool visibility, policy, revision, active lease, explicit `READ_ONLY` classification and the information-flow guard. Speculative web fetches require a trusted destination even on a clean turn. Blocked targets never receive a request. An adapter must also be safe to run without approval, payment, a new desktop or a command. Dynamic business tools and MCP programs are excluded. The built-in read paths include search, guarded fetch, artifact and canvas reads, and eligible local memory reads. An extension such as a file reader must explicitly opt in and account for every writer. The ordinary path retains the authority, quota, receipt and provenance checks when it consumes a result.

An in-process promise joins the speculative and formal reads. It is scoped to the tenant, user, session, Agent policy revision, lineage, run, step, lease epoch, tool, canonical JSON argument digest and mutation generation. A process admits up to 32 workers and 128 entries. A promise expires within 15 seconds and retains at most 256 KiB of valid JSON. Cancellation, adapter errors, changed authority, unknown generation or a different worker cause an ordinary authorized read. A prefetch alone never publishes a receipt. External reads can still consume provider capacity.

## Ordering writes and reads

The authenticated session selects the owner counter. Two sessions share the same personal workspace and can share memory, so a write advances the generation for **all sessions of that owner**. This deliberately sacrifices some hits to protect cross-session readers. Other tenants and users are independent. A separate `memory_gen` protects ranked recall.

1. Fence a write before dispatch. Advance the generation and keep a writer marker while a command, file update or other mutation is outstanding. Canvas, rewind and memory storage changes advance their generations at the storage boundary.
2. Check the generation and absence of writers before reading, after reading and at consumption. A mismatch discards the promise, including a read that started before a concurrent write and finished after it.
3. Close a completed synchronous writer before advancing its durable checkpoint. A stable operation key allows a replacement worker to reconcile a remote job. An unknown outcome keeps reuse disabled until reconciliation. Ordinary reads remain available. Manual desktop control and workspace maintenance also fence reuse.
4. Treat the last successful generation check as the read's ordering point. The guarantee covers changes observed through lamp. An independent website or an untracked external edit cannot participate in this protocol. Avoid opting in adapters with such writers when strict freshness is required.

Apply PostgreSQL migration 0016 before starting the updated Runtime. Keep the generation triggers installed.

## Pressure and observability

Runtime discards optional work above 80% worker utilization or for 30 seconds after a search provider returns 429. Computerd checks host memory and the scheduler uses heartbeat pressure and reservations to skip overloaded nodes. Exactly 80% remains eligible. Search has separate speculative capacity. Committed requests retain their normal capacity and fallback chain.

The span family `lamp.speculative.prewarm.<stage>` carries no draft, URL or argument text. Use `lamp_speculative_prewarm_total{stage,outcome}` to compare ready work, misses and shedding. For window preparation, a hit means a window is ready, including a successful cold fill. `lamp_speculative_tool_Hits_total{tool_name}` counts actual reuse. `lamp_speculative_saved_latency_ms` measures work overlapped with the formal call. It excludes abandoned predictions. Measure end-to-end latency separately on the target network.

## Verification

- [Authenticated draft and abandonment](../../gateway/prewarm_integration_test.go) runs through the BFF, Gateway, Runtime, PostgreSQL, Valkey and a signed computer endpoint with a test carrier.
- [Browser clock tests](../../web/tests/prewarm-browser.cjs) exercise the debounce boundary and cancellation. [Split call acceptance](../../deploy/tests/phase5_call.py) checks speech start before transcription.
- [Promise tests](../../harness/speculative) cover overlap, cancellation, pressure and invalidation. [Runtime tests](../../harness/engine) cover actual dispatch, replay, memory and skill barriers. [Computer lifecycle](../../computer/lifecycle) covers abandonment and active takeover.
