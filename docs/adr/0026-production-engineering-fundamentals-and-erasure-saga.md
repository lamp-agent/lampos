# ADR 0026 · Production engineering and durable user erasure

**Status** Accepted for the PostgreSQL deployment profile

## Decision

Keep admission and active work separate. Gateway owns public credentials, Runtime owns durable user and session transactions, Scheduler retries maintenance, and Computerd owns local teardown. Each plane must acknowledge completion before the next checkpoint. The [release checklist](../PRODUCTION_READINESS_CHECKLIST.md) covers the operational prerequisites and independent evidence needed in each cell.

## PostgreSQL and liveness

[Migration 0020](../../deploy/postgres/migrations/0020_storage_hygiene_and_erasure.up.sql) follows the extension schema in 0019. It changes table options on `agent_runs`, `outbox_events`, `trigger_firings` and `swarm_groups` in a transaction with a five-second lock timeout. Fill factor 80 leaves space for page-local updates. Both autovacuum scale factors are 0.02. Existing pages adopt the changes as they turn over. Measure dead tuples, HOT ratios, WAL and vacuum age before changing table layout. The migration keeps the queue keys and foreign keys intact. It does not rewrite these live tables into partitions. A partition cutover would require a retention key, a plan for cross-partition uniqueness and separate workload evidence.

The [migration check](../../internal/archtest/migration_lint_test.go) verifies ordered pairs and detects high-risk DDL on the queue tables. Its bootstrap exceptions are tied to specific historical migrations. Review lock duration and execution plans separately for new DDL. The down migration is for disposable rollout rehearsals. Once real erasures exist, preserve the admission tombstones and receipts through recovery.

Use bounded pgx pools with connection lifetime jitter. `cache_describe` and `simple_protocol` work without server-side named prepared statements. Route session advisory locks and LISTEN over a direct connection to the same writable primary. Pool settings, direct DSNs and a query to inspect the four relations are in the checklist.

Valkey liveness keys include owner, run and epoch and expire with the lease. With advisory publication enabled, shorter heartbeat intervals continue to refresh Valkey while SQL renewals can be spaced to roughly two thirds of the lease TTL. The renewal timer is independent of cache latency. A failed SQL renewal cancels work. Every durable write still checks the authoritative epoch and expiry. Operators must budget for failover within the remaining SQL margin.

## Network and process budgets

Each push stream owns a bounded writer and a single I/O loop. Pull streams read from a durable journal in pages and batch complete frames in the subscriber's goroutine. The [ring](../../pkg/stream/bounded.go) holds at most 128 groups and 512 KiB of encoded payload. Adjacent deltas can share a write up to 32 KiB, retaining every event ID. A single oversized source-bounded receipt is written directly on the pull path. A slow socket reaches its own deadline or exhausts its own queue. Readers resume the original authorized journal via `Last-Event-ID` or `after_seq`. Immediate POST responses have no replay journal. A BFF view cursor cannot resume a neutral Agent stream.

Realtime bounds queued frame count and bytes, preserves interruption controls and only merges compatible subtitle updates. Media, tool ordering and acknowledgements keep their own boundaries. The backpressure tests hold five actual sockets unread while fifty readers finish 1,000 ordered events each on both Gateway and BFF. They check completion before stalled writes return and resume after disconnect. This is a causal isolation test. It makes no absolute latency or RSS promise.

The [drain controller](../../pkg/lifecycle/drain.go) stops new admissions, flips readiness to 503 and serves liveness during the window. It spreads reconnections over 128 batches. A retry hint cannot extend a verified stream lifetime or finish a partial event. Edge connections reconnect under fresh authority. Durable workers still drain at a checkpoint or relinquish their lease. `LAMP_DRAIN_WINDOW` overrides the configured window, default one second. Set `LAMP_GOMEMLIMIT_MB` only for a positive soft limit in MiB. Account for kernel buffers and memory outside the Go heap separately.

## Key ownership

Each stored secret gets a fresh random 256-bit data key and authenticated AES-GCM encryption. The [envelope](../../pkg/crypto/envelope/envelope.go) carries the key ID, wrapped data key and ciphertext. Authenticated context binds the record and field. This covers tenant webhook keys, A2A push signing keys and third-party, MCP and webhook credentials stored through the credential repository. Deployment-only secret references stay references. The local KEK ring and KMS adapter implement the same wrapping contract. Provide keys from outside the database. Introduce the new KEK to readers, activate it for writers and use `envelope.RotateBatch` until no rows require the old key. Verify older backups under the applicable retention policy.

An Ed25519 authority signs with one active key. Verifiers select the issuer-bound public key by `kid` and still validate purpose, audience and lifetime. Publish verification keys before switching signing files. The [reload mechanism](../../pkg/identity/rotation.go) refreshes projected files on use, tolerates a short inconsistent projection and fails closed after the last good snapshot ages out. Preserve the old public pin through the longest authorized overlap. Keep a separate public audit archive for long-lived receipt verification.

## Dependency failures

Provider routes preserve the configured endpoint order. A first-token deadline runs through connection establishment, headers, comments, role metadata and silent streams. The default is the smaller of the endpoint timeout and 15 seconds. Retryable failures before output can select another endpoint. A circuit shared by users of that endpoint in one process normally opens after three consecutive qualifying failures in 30 seconds. After a 30-second cooldown it permits a recovery probe. Caller cancellation, public output, tool hints, usage or consumer errors prevent replay. Use equivalent models, data policies and budgets on fallback routes.

Window cache failure permits authorized SQL recall with singleflight, a short cache I/O deadline, eight concurrent fallback reads and a 64/s limiter with burst eight per repository. Observe `lamp_cache_degraded_total`. Overload produces HTTP 503. Hard quota, nonce, lease and admission controls retain their own failure rules. A cache restart cannot grant extra authority.

## Region ownership

Provision a home cell on passwordless user creation or derive it from the registered business app. Nodes advertise their cell. Personal computer placement first filters on an exact region match, then considers pressure, health, local data and capacity. `default` is a literal cell. A user in `sg` waits or receives a placement error if only `ae` has capacity. Keep the home directory, controller host mapping and storage routing stable. Plan any regional relocation as a separately verified migration. Node placement alone cannot constrain external providers, replicas or backups.

## Erasure protocol

The [HTTP contract](../../api/openapi/v1/agent-api.yaml) uses a personal administrator bearer. Enable erasure on the serving roles only after the worker configuration is complete. Each entry in `LAMP_ERASURE_ADMINS` names one exact administrator. An entry with `app_id` grants only that application's route. A normal application key cannot act as the administrator.

| Authorized scope | POST to enqueue or GET to inspect |
| --- | --- |
| Administrator's tenant | `/v1/agent-api/users/{user_id}/erase` |
| Explicit application grant | `/v1/agent-api/apps/{app_id}/users/{user_id}/erase` |

Send an empty request without query parameters. A POST returns 202 and the durable job ID even on retry. GET returns 200 with the next phase, or 404 if no request exists. Self-erasure through the personal administrator path is refused. An admitted target loses access before the worker runs. A previously unseen subject can have uploaded files, so admission also fences subjects with no session.

Gateway sends the authenticated actor to Runtime over a verified workload RPC. Runtime checks the grant again. A transaction serializes bootstrap and erasure, revokes refresh grants, cancels work, fences writers and creates the unique owner job. The [coordinator](../../pkg/compliance/coordinator.go) uses database time, `FOR UPDATE SKIP LOCKED`, a ten-minute claim, a nine-minute phase deadline and epoch-checked updates. No transaction waits for an external acknowledgement. Errors back off per job up to 15 minutes. A stopped worker leaves a reclaimable lease. A delayed acknowledgement from an old epoch cannot advance a new claim.

| Pending phase | Required evidence before advancing |
| --- | --- |
| `SANDBOX` | The owner home controller accepts a Scheduler workload, fences new visits, retires active and warm carriers, local jobs, node data and snapshots, and echoes the same job UUID on retries. An unreachable node holds the job open. |
| `OBJECTS` | After a six-minute drain, sweep owner prefixes for cold archives, artifact blobs and uploaded media, including unregistered objects, versions and delete markers. Verify an empty listing. |
| `CACHE` | Install a temporary write barrier, scan and unlink all owner cache generations including active call rooms and verify a second empty scan. The media watcher stops on the missing room. A short-lived anonymous room ID reservation contains no participant or session data. The separate barrier expires in 15 minutes. |
| `SQL` | Invoke the configured BFF projection contract. Then purge the owner's canonical graph and wrapped credentials, verify no active computer evidence remains and clear the job's cleartext identity in one fenced transaction. Other owners' references to a shared Agent can retain an archived identifier with scrubbed content. |
| `RECEIPT` | Sign a versioned random job UUID and UTC completion time using the Scheduler audit purpose. Commit the JWS with `COMPLETED`. Repeated requests return the same persisted evidence. |

Runtime registers a storage fingerprint in PostgreSQL. Scheduler verifies its object and Valkey settings before claiming work. Missing or mismatched bindings stop progress. Configure `LAMP_ERASURE_BFF` as `primary`, `separate` or explicitly `none` without a BFF. A separate projection database needs the app-owned deletion contract. A configured BFF must use PostgreSQL. Configure the same Hands host IDs on all roles. A configuration fingerprint cannot prove the account behind a DNS alias. Verify backend identity in the deployment.

Direct PUTs are valid for five minutes. The object gateway must limit total PUT completion to 45 seconds, leaving 15 seconds for skew and admission within the six-minute drain. Prevent routes around this bound. Object locks and unresolved storage errors keep the job pending. User records and per-record wrapped keys disappear from live storage. The signed payload contains no subject, tenant, object key or owner hash. A separate deterministic digest remains pseudonymous operational state for deduplication and write prevention. Protect it as sensitive metadata.

## Verification and limits

Run `make production-e2e` against the disposable services specified in the checklist. [The five-plane test](../../gateway/erasure_planes_test.go) enters through signed, separate Gateway and Runtime HTTP servers, exercises a real controller and HTTP node with a mock VM driver, PostgreSQL, BFF, Valkey and an S3-compatible bucket, and verifies the final signature. It advances only the fixture's pending timestamps, injects a lost node acknowledgement, forces a stale claim and rejects a wrong signer. Separate tests exercise the actual Scheduler loop and worker configuration. Core stream, harness, scheduler and tunnel tests enforce goroutine cleanup with goleak.

The receipt attests to the configured live planes. Offline backups, archived WAL, third-party exports, user-owned paired files, shared immutable packages and downstream copies require their own retention and restore controls. Replay the deletion ledger before opening recovered data to traffic. Keep legal retention decisions, operator evidence and policy sign-off outside the automatic receipt.
