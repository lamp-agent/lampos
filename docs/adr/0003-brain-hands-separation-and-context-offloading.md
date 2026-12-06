# ADR 0003 · Service separation and model context

Accepted. This decision supersedes the production topology and storage defaults in ADRs 0001 and 0002. Their provider isolation, immutable session events, Dot invariants and unified driver contracts still apply.

## Placement and ownership

```mermaid
flowchart TD
  U["Web client"] --> G["Agent Gateway"]
  U -->|"Ticketed media connection"| R["Realtime"]
  G -->|"Session and turn RPC"| B["Runtime replicas"]
  R -->|"Recall and spawn RPC"| B
  R --> S["PostgreSQL and Valkey"]
  B --> S
  G -->|"Desktop lease and stream"| H["Hands host"]
  B -->|"Authorized OS tools"| H
  R -->|"Authorized in-call tools"| H
  H --> E["Single-use worker containers"]
  H --> P["Personal desktop and user volume"]
```

| Process | Authority and scaling unit |
| --- | --- |
| Gateway | Maps bearer credentials to tenant and user, charges a per-tenant budget, relays typed model events as SSE, signs upload requests and short-lived desktop/call tickets. Edge replicas can serve the same user. |
| Runtime | Runs discrete turns and workers. An authenticated, versioned HTTP RPC carries typed Go envelopes. Turn responses stream newline-delimited records; a turn completes with an explicit terminal event. The process never needs a Docker socket. |
| Realtime | A live connection owns PCM audio, optional video frames, barge-in and transcript deltas. The same kernel uses the runtime to recall a primary window and spawn background work. Final transcript writes use the shared database admission protocol. A broken media connection must be re-established. |
| Computerd | Owns Docker lifecycle and quotas on one sandbox worker host. Lane 1 maintains warm, single-use headless containers. Lane 2 starts or resumes an owner-specific desktop with a persistent workspace. Hosts have stable placement IDs. |

The authenticated service principal vouches for the owner in internal operations. Use private service networking and TLS (or a mutually authenticated service mesh) between machines. The runtime API, Docker socket, browser debugging port and upstream VNC ports belong on private networks. Gateway forwards a scoped desktop WebSocket to the backend that issued the lease. Separate read-only and interactive upstreams enforce observer and takeover modes.

## Storage and recovery

PostgreSQL 17 stores sessions, events, summaries and artifact metadata. A partial unique index enforces one primary session per Dot. The pgvector extension and a nullable embedding column support subsequent model-specific indexing. The operator selects an embedding dimension and distance metric before introducing a vector index. Valkey 8 serves the existing Redis window protocol. Commit the event and its new head before publishing the cache entry. After expiry, rebuild from summary coverage and the ordered uncovered tail. Advisory session locks use dedicated database connections separate from event writers.

A PostgreSQL dispatch job and its child session are inserted in one transaction. Stable tool call IDs deduplicate repeated submissions. An expired claim is eligible for recovery before execution starts. Expired running jobs are marked interrupted because an external tool might already have taken effect. The per-parent FIFO ordering for queued work is shared across runtime replicas.

Persistent installations store image and artifact bytes in S3-compatible object storage. The gateway signs a scoped image key for one MIME, size and lifetime. The runtime verifies the submitted attachment digest and sniffs its media type before model access. Artifacts carry a content digest and a session-scoped identifier. Object creation precedes metadata publication. An interrupted publication can leave an unreferenced object; bucket lifecycle or an operator reconciliation job can collect it.

Existing deployments migrating from the retired MySQL adapter must export their data and verify identity mappings before importing into PostgreSQL.

## Keeping tool context small

1. Apply the profile, caller overrides and tenant grants, then generate a compact directory for deferred tools above the threshold. Search and skill tool hints can activate a schema for later inference. MCP endpoint configuration and credentials belong to the operator. Local programs for stdio MCP live in a separate worker.
2. Put bulky tool output in the artifact store before adding it to model context. Return size, lines, URI and bounded head/tail previews. Use `read_artifact` for scoped byte-range or search requests. The model cannot choose an S3 bucket or filesystem path.
3. Preserve assistant tool calls and a tool reply for each call ID. Mask old observations only while building model messages. An unloaded or expired skill is projected as a tombstone. A fresh load can request its reference files again. Dynamic skill instructions enter as tool results. Historical records remain available for inspection.
4. Defaults are 12 tools, 8,192 inline bytes, three recent user turns with detailed tool results and six user turns for skill leases. A long sequence of model/tool steps within one user turn does not age a lease. Reprojection leaves the leading system text stable. Cache reuse beyond that prefix depends on the provider, tool definitions and message serialization.

## Operational trade-offs

Dedicated compute hosts add an RPC boundary, owner routing and service credentials in exchange for separate capacity and authority. One worker container serves one lease. Warm capacity trades idle resources for shorter start latency. A desktop retains files in its named volume and can idle-pause. Changing the Hands membership or losing its host requires a deliberate workspace migration or restore. A host-local Docker volume has no automatic cross-host replication.

The WebSocket call transport carries complete media frames. LiveKit is provisioned for future WebRTC integration. The development launcher can serve all agent roles with an explicitly simulated Hands endpoint over loopback.
