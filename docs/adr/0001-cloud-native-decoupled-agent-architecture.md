# ADR 0001 Cloud-native decoupled agent architecture

Accepted in Phase 1. [ADR 0002](0002-unified-dynamic-harness-and-dual-drivers.md) defines the active partial-prefix compaction policy and its separate coverage watermark.

## Decision

Use one Go module and separate domain packages. Deploy the gateway independently of model endpoints. Map six roles to endpoint configurations at startup. A single endpoint can serve multiple roles and share its concurrency budget. The HTTP client enforces an end-to-end deadline including admission wait. A route may select an explicit fallback before starting a request. Replaying a partially emitted stream risks duplicating a tool action. Preserve the failure and let the caller decide whether a new operation is appropriate.

## Session identity and history

Authenticated tenant and subject resolve to a user. In a single transaction bootstrap user, Dot and primary session; use uniqueness plus reread on a concurrent winner. Only task sessions expose manual creation and archive. Freeze lineage after creation and verify the origin references the exact parent. The primary UUID persists across context compaction, provider changes and call reconnection.

Phase 1 stored the canonical event log in MySQL. PostgreSQL 17 now owns that log. An append locks the owner-scoped session row, compares its head, inserts an immutable event and advances the head. For compaction, compute a summary over a consistent prefix outside the transaction, compare the head inside it and retry on conflict. Store the summary event and pointer atomically. Roll the entire observed prefix before using summary-event sequence as the recall boundary. For alternative partial-prefix compaction, persist a separate covered sequence before enabling it.

A cache miss coalesces concurrent reads using an owner/session singleflight key. The leader rechecks Redis, reads the pointer and the tail from one database snapshot, then fills Redis with a mandatory positive TTL. Store the projection head and use a monotonic compare-and-set for replacement. Make the reader check the authoritative head on read-after-write paths. Redis is expendable. Durable event and media IDs survive eviction and restarts.

## Multimodal history

Save media bytes in owner-scoped object storage. Events carry stable S3 references. Issue expiring read access only after authorization. Real-time audio, interim transcripts, screen frames and media signaling travel on ephemeral tracks. Commit final turns to the primary only when sync_call_context is enabled. Use the same flag when seeding a new call. Record a unique call, turn and speaker tuple, and preserve modality. Call-only providers lacking final input transcripts will need a transcription adapter or explicitly reduced continuity capabilities.

## Consequences

A single 4090 can supply a development endpoint without changing the gateway. CPU-only CI uses loopback providers. Calls and workers may target different clusters concurrently. A second inference protocol adds an adapter and contract tests. No engine needs to know where the model runs. Production persistence adapters, real media bridges and sandbox controllers remain separately testable components.
