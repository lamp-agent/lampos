# ADR 0002 Unified dynamic harness and dual drivers

Accepted. This decision supersedes the complete-prefix assumption in ADR 0001 for the rolling primary window.

## Kernel and transports

One DynamicHarness owns policy, storage, authorized skills and tools, execution traces and sub-agent dispatch. A text request and an image request each start a TurnDriver inference loop. A call attaches StreamDriver to the same primary identity. The stream driver forwards audio continuously, accepts camera/screen frames only when vision is enabled and invokes the same tools as a turn. An explicit spawn creates a child run. Starting a call alone does not create another agent. Interim transcripts belong to the transport. Final turns enter canonical history once when call synchronization is enabled.

```mermaid
flowchart TD
    Text["Text or image"] --> Turn["TurnDriver"]
    Call["Voice or video"] --> Stream["StreamDriver"]
    Turn --> Kernel["DynamicHarness"]
    Stream --> Kernel
    Kernel --> Store["Scoped session and memory"]
    Kernel --> Tools["Authorized skills and tools"]
    Kernel --> Dispatch["Sub-agent dispatcher"]
    Dispatch --> Worker["Task session and TurnDriver"]
```

## Windows and execution

Group a user message and its assistant/tool activity into a conversational turn. The primary profile retains up to 10 recent turns within 8,000 context tokens. A task worker defaults to 50 turns and 64,000 tokens. Runtime overrides adjust a particular run inside server policy. A compaction summary describes the evicted prefix up to a stored sequence number. The event containing that summary may have a higher sequence than recent messages retained in the window. Recall uses the covered prefix, omits obsolete summary records and preserves the uncovered tail. The UI can page through the full append-only history.

Text and call projections replay final transcripts in canonical commit order. Without provider-supplied ordering metadata, a delayed user transcript can follow the assistant response it prompted. A greeting or other opening message uses the token budget left after the summary and recent turns. Only user messages start a counted turn.

The skill catalog exposes names and reference manifests. Batched loads return instructions and selected documentation. The model can inspect a declared script's source explicitly as a last resort. Mixed skill/operation batches acknowledge every tool call, execute only the loads and defer the other calls until the next model decision. Independent operational calls run concurrently with deterministic result ordering.

Code Mode exposes JSON wrappers for the current authorized operations in a fresh goja instance. The callable wrappers reuse ordinary validation, execution and tracing. A process/VM sandbox owns shell and skill-script execution, files, volumes and interactive computers. Container drivers and the JavaScript interpreter have independent lifecycles.

Code Mode limits the program size, elapsed time, call count, concurrency and returned bytes. goja shares the Go process heap. Deployments that require a hard memory limit per tenant need a separate process or container boundary for untrusted computations.

## Deployment

`cmd/lampd` runs all roles by default. `--roles=gateway,harness` serves the HTTP control plane and text turns; `--roles=realtime` accepts realtime WebSocket connections. Both deployments share authenticated ownership, database state, media access configuration and call-ticket signing material. Use independent OpenAI-compatible network endpoints for inference. The per-user computer can persist independently of either role. The legacy command invokes the same startup implementation.
