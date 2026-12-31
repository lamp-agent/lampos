# LampOS Production Readiness Checklist

Use this checklist before promoting a deployment cell to production. Record the release revision, image digests, region, and links to redacted verification logs (omit DSNs, secrets, credentials, and user identifiers).

See [service ownership](ARCHITECTURE.md) and [the engineering decision](adr/0026-production-engineering-fundamentals-and-erasure-saga.md).

## Automated release gates

Run from the repository root with the Go toolchain declared in `go.mod`. Use an isolated PostgreSQL 17 database, Valkey 8 database and S3-compatible test bucket. The integration fixtures create and delete data. Never point them at production or at a shared development database.

- [ ] Supply `LAMP_TEST_POSTGRES_DSN`, `LAMP_TEST_VALKEY_ADDR`, `LAMP_TEST_S3_ENDPOINT`, `LAMP_TEST_S3_REGION`, `LAMP_TEST_S3_BUCKET`, `LAMP_TEST_S3_ACCESS_KEY` and `LAMP_TEST_S3_SECRET_KEY` through the test runner. Use a fresh schema and bucket for repeat runs. Retain the verbose test report. A skipped integration test or an empty test selection requires a rerun with the missing fixture.
- [ ] Run the build, import rules, migration checks, vet and race suite. Check for unintended module changes. `make cross-build` compiles all packages and links the commands with CGO disabled for Windows amd64 and for Linux and macOS on amd64 and arm64. Run race tests natively with CGO enabled.

```sh
go mod tidy
go build ./cmd/... ./...
make build-all
make cross-build
go vet ./...
go test -count=1 ./internal/archtest
go test -race -count=1 -v ./...
make production-e2e
```

- [ ] Confirm the following tests actually ran. Rerun isolated suites with `-p 1` when they use the same disposable services. Investigate a goroutine leak at the owning close or cancellation path.

```sh
# Quota reservations and settlement across a simulated clock step on a disposable Valkey
go test -race -count=1 -v ./harness/quota -run '^TestValkeyQuotaDeadlineAfterClockStep$'

# Pool limits, direct connections, ordered migration pairs and DDL guard
go test -race -count=1 -v ./pkg/pgpool ./internal/archtest

# Stalled subscribers on both public stream paths and drain probes
go test -race -count=1 -v ./gateway ./app ./pkg/lifecycle -run 'SSEStalledSubscribers|TestDrainProbes|TestHTTPProbesWhileStepDrains'

# Queue budgets, shutdown, model adapters and tunnel cleanup
go test -race -count=1 ./pkg/stream ./pkg/lifecycle ./providers/... ./realtime ./computer/edge/transport

# Live key overlap, removal, concurrent signing and archived evidence
go test -race -count=1 -v ./pkg/identity

# Record encryption and scoped PostgreSQL secrets
go test -race -count=1 -p 1 -v ./pkg/crypto/envelope ./pkg/outbox ./gateway -run 'TestRecordKeys|TestPostgresScopedEnvelopeCredentials|TestPostgresA2APushAtomicSignedDelivery|TestTenantAppPostgresEncryptedWebhook'

# Hanging primary, cache interruption and SQL lease authority
go test -race -count=1 -p 1 -v ./gateway ./harness/durable -run 'TestFirstTokenFailoverCompletesAuthenticatedTurn|TestSplitPostgresTurnSurvivesValkeyDisconnect|TestAdvisoryLivenessReducesWritesButCannotOutvoteSQL'

# Regional placement, node teardown and owner isolation
go test -race -count=1 -p 1 -v ./computer/scheduler ./computer/hands ./computer/node ./computer/cluster

# Erasure from admission to a verified receipt and residual checks
go test -race -count=1 -p 1 -v ./gateway ./scheduler ./pkg/compliance ./app -run 'Erasure|TestPurgeSQL'
```

## Deployment checks requiring an operator

### PostgreSQL and lease liveness

- [ ] Verify `version=44` and `min_binary_version=43` on the writable primary. Retire 0042 processes before migration. Wait for all Gateway, Runtime and Scheduler replicas to support 0044 before enabling calendar preparation or workflow alerts. Check the [rollback guards](UPGRADE_0044.md#roll-back-to-0043) before any downgrade.
- [ ] Initialize a clean database in order through [0044](../deploy/postgres/migrations/0044_calendar_prep.up.sql). Migration 0019 belongs to extension packages, 0020 to storage hygiene, 0021 to run telemetry, 0022 to the platform specialist registry, 0023 to the startup schema check, 0024 to synthetic drill isolation, 0025 to indexed recall and stream retention, 0026 to device-declared mount capabilities, 0027 to cognitive memory, 0028 to multi-generation evolution campaigns, 0029 to organizations, OIDC identities and the personal OAuth vault, 0030 to owner-scoped MCP registrations, 0031 to durable memory deletion, 0032 to owner MCP grant generations, 0033 to provider-bound MCP consent, 0034 to explicit personal trigger sources, 0035 to developer apps, 0036 to evaluation suites, 0037 to business canaries, 0038 to evaluation jobs, 0039 to event evaluation cases, 0040 to business briefing reviews, 0041 to briefing content verdicts, 0042 to session fences, the proactive inbox and memory evidence, 0043 to business canary settlement and 0044 to calendar preparation. Rehearse the [upgrade](UPGRADE_0044.md) against a snapshot before accepting deletion requests. Rolling back 0030 drops the registrations. Rolling back 0029 drops the organization, identity and OAuth tables. Rollback to 0027 requires every saved candidate ordinal to fit the old range of 1–3. Rollback to 0026 also requires every core block to fit the old 400-byte limit. Keep the five-second migration lock timeout. Investigate blockers before retrying. This schema expects encrypted secrets on first use. Rehearse recovery from a snapshot on a separate primary and enforce erasure tombstones before opening restored traffic.
- [ ] Inspect the four rows below. All must show `fillfactor=80` and both vacuum and analyze scale factors of `0.02`. Track changes in HOT updates, dead tuples, vacuum frequency and WAL under representative load. The settings influence future writes. Indexed column updates can still require index changes.

```sql
SELECT s.relname, c.reloptions, s.n_tup_upd, s.n_tup_hot_upd,
       s.n_dead_tup, s.last_autovacuum, s.last_autoanalyze
FROM pg_stat_user_tables s JOIN pg_class c ON c.oid = s.relid
WHERE s.relname IN ('agent_runs','outbox_events','trigger_firings','swarm_groups')
ORDER BY s.relname;
```

- [ ] Budget every pool across steady replicas and rolling surge, plus direct advisory locks, listeners, migrations and an administrative reserve. Set `LAMP_PGPOOL_MAX_CONNS` per role. Defaults are 32 for the main service pools, 16 for BFF and standalone edge registry, and 12 for evolved. `LAMP_PGPOOL_MIN_CONNS` defaults to the smaller of 2 and the maximum. `LAMP_PGPOOL_MAX_CONN_LIFETIME` and `LAMP_PGPOOL_MAX_CONN_LIFETIME_JITTER` default to `30m` and `5m`.
- [ ] Exercise PgBouncer transaction pooling with `LAMP_PGPOOL_QUERY_EXEC_MODE=cache_describe` (default) or `simple_protocol`. For session locks and LISTEN, route `LAMP_POSTGRES_DIRECT_DSN` to the same writable primary as `LAMP_POSTGRES_DSN`. Do the same for `LAMP_CLUSTER_PG_DIRECT_DSN` and `LAMP_CLUSTER_PG_DSN`. Without overrides each pair uses the ordinary DSN. Test writer serialization and notification delivery across replicas.
- [ ] Point `LAMP_TEST_PGBOUNCER_DSN` at a disposable transaction pool with one server slot, no reserve slots and `max_prepared_statements=0`. Run `go test -race -count=1 -v ./pkg/pgpool -run TestPgBouncerTransactionHandoff` and confirm both query modes reuse the same backend across two open clients.
- [ ] Drop advisory Valkey heartbeat writes under test load. Verify that a live worker still renews its SQL fence and that a stale epoch cannot write after takeover. A Valkey key never grants a lease. Compare SQL renewal frequency, takeover time and WAL before reducing the lease margin.

### Streaming, memory and shutdown

- [ ] For 0025 on a populated primary, apply the up file with `psql -X -v ON_ERROR_STOP=1 -f` and autocommit enabled. The embedding backfill commits every 512 rows. Indexes build concurrently. An interrupted run can resume by rerunning the file while the schema watermark is 24.
- [ ] Set the stream replay retention period before pruning. Export each journal's complete prefix (`recorded_at < cutoff`) in a repeatable-read snapshot, recording the cutoff and `pg_current_snapshot()` from that same transaction. Verify the archive is durable, access-controlled and covered by the deployment's erasure and restore policy. For an incremental export, include transactions that committed after the previous export even when their rows have older timestamps.
- [ ] After verifying that export, update its row in `stream_archive_watermarks` with the confirmed `archived_before_at` and `archive_snapshot`. Use `SELECT lamp_prune_archived_streams($1, $2)` in short read-committed transactions, with a retention cutoff and a total batch budget of 1–10,000 rows. Locked rows can defer work to a later batch. Check `last_pruned_at` and cumulative `pruned_rows`.
- [ ] Rehearse replay after pruning. Archived turn starts, tool starts and thinking deltas on terminal runs retain their exact cursor positions in per-session bitmaps. Call notifications on idle sessions can be reconstructed from their canonical receipts. Keep the verified export for historical payload access. Schema 24 requires complete journal rows, so the down migration rejects a database with committed pruning.
- [ ] At the ingress, disable SSE buffering and verify idle timeouts with a real client. Load-test 50 reading connections plus 5 stalled sockets across 1,000 deltas to verify ordered delivery, bounded queues, reliable `Last-Event-ID` replay, and p95 latency / peak RSS within your cell budget.
- [ ] Budget for up to 128 groups of complete SSE frames and 512 KiB of queued payload per stream ring, plus in-flight writes, encoders, TLS and kernel buffers. Adjacent delta writes may batch up to 32 KiB while preserving event boundaries. Set `LAMP_GOMEMLIMIT_MB` to a positive MiB value with room for non-Go memory, or keep the native Go setting. Load-test the soft limit against the actual container cap. Each process admits up to 4096 concurrent stream hops, 256 per authenticated tenant and 128 per authenticated owner. Mission Control also caps an owner at 16 open streams. Set positive overrides with `LAMP_STREAM_MAX_PROCESS`, `LAMP_STREAM_MAX_TENANT` and `LAMP_STREAM_MAX_OWNER`. Go runtime memory usage plus outstanding reservations at 75% of GOMEMLIMIT gives new SSE rings a 64 KiB byte budget. Admission reserves room for a writer or media frames and rejects a request exceeding 90% with HTTP 429 and Retry-After. A transparent relay reserves process capacity and its authenticating upstream charges the tenant. Each replica enforces its local limits.
- [ ] Send SIGTERM to a canary. Check `/readyz` returns 503 immediately, `/healthz` remains 200 during drain and new admissions stop. Inspect staggered SSE retry hints and Edge reconnects. Resume with fresh authorization and the correct stream's `Last-Event-ID` or `after_seq`. Keep BFF, Agent stream and history cursors separate.
- [ ] Set `LAMP_DRAIN_WINDOW` to a positive Go duration. It overrides supported top-level `drain_window` settings and defaults to `1s`. Allow at least the larger of the drain window and `durable.drain_step_timeout`, then 10 seconds for HTTP cleanup plus measured telemetry and storage shutdown time. Verify a long run resumes at its last committed boundary without an extra crash takeover.

### Signing and stored secrets

- [ ] Mount a public `LAMP_IDENTITY_JWKS_FILE` and a private, read-only `LAMP_<ROLE>_SIGNING_KEY_FILE` for each signing service. The latter contains only `{"kid":"runtime-v2","seed":"<32 random bytes in unpadded base64url>"}` with that service's own values. Never combine it with the role's `_ED25519_SEED` or `_KEY_ID`. Public-only consumers need only the public file. Publish replacements atomically.
- [ ] Add a unique new `kid` and public key with its service issuer to every verifier first. Wait for volume propagation and exercise each replica before switching signing files. Projected sources refresh on use at one-second intervals. A malformed pair leaves the previous snapshot usable for up to 30 seconds after its last successful load. Repair the files immediately if a reload warning appears. Beyond that limit signing and verification fail closed.
- [ ] Verify both old and new tokens, then remove expired pins after the longest issued credential lifetime plus skew and propagation margin. For an emergency revocation, remove the pin and confirm rejection on every replica. Update separately pinned paired devices before changing their signer. Archive public Scheduler audit keys independently of active RPC trust.
- [ ] Inject `LAMP_ENVELOPE_KEYS` into services reading or writing encrypted records, including Runtime and Scheduler. The local wrapper expects `{"active":"v2","keys":{"v1":"<base64>","v2":"<base64>"}}` with independent 32-byte random KEKs. Grant key access through the deployment's secret manager. Keep KEKs out of the database and separate from signing keys.
- [ ] Distribute both KEKs to readers before activating the new writer key. Verify decryption with the expected record scope and rejection with a wrong key. Use `envelope.RotateBatch` to rewrap persisted data keys in bounded batches and verify that the old KEK is no longer needed. Test recovery of retained backups separately. Never print decrypted values. Configured secret references remain subject to rotation at their external source.

### Models and cache

- [ ] Configure ordered endpoints for each role that requires failover, for example `providers.routes` with `dot.chat: [primary, secondary]`. Ensure matching capabilities, residency and cost controls. Embedding routes must share a vector space and dimensions. Under `providers.endpoints.<name>`, chat `first_token_timeout` defaults to the smaller of 15 seconds and `timeout`. Defaults for `failure_threshold`, `failure_window` and `circuit_cooldown` are 3, `30s` and `30s`.
- [ ] Stall a primary before its first usable fragment. Confirm the secondary completes the turn, repeat to trip the process-local circuit and verify a recovery probe after cooldown. Check that partial output, a tool hint, usage, caller cancellation or a consumer error prevents replay.
- [ ] Set `LAMP_VALKEY_URL` consistently. During a controlled outage verify authorized session reads still work from PostgreSQL within budget. Observe `lamp_cache_degraded_total` by outcome and SQL saturation. Check the `fallback`, `limited`, `write` and `heartbeat` counters separately. Default fallback limits per repository are eight concurrent reads and 64 requests per second with a burst of eight. Excess work should receive 503 with `cache_fallback_limited`. Check that controls requiring authoritative Valkey state still reject unsafe work.

### Region and erasure

- [ ] Verify each PostgreSQL primary serves one storage cell before enabling erasure. The first enabled Runtime registers an immutable SHA-256 digest in `erasure_storage_binding` covering the S3 origin, path prefix, region, and bucket plus the Valkey address, database, and TLS mode. Credentials rotate independently, and Scheduler holds erasure phases until bindings match. Confirm DNS routing and target cloud account bindings alongside the storage digest.
- [ ] Set `passwordless_bootstrap[].data_region`, `tenant_apps[].data_region`, `node.data_region` and `control.pool.data_region` explicitly. The implicit cell is `default`. Provision separate node identities for each region. With only an `ae` node available, an `sg` owner must wait or fail placement. Audit storage, backups, provider routes and telemetry destinations separately from compute placement.
- [ ] Enable `LAMP_ERASURE_ENABLED=true` on Gateway, Runtime, Scheduler and every BFF after all stores are reachable. Supply the same `LAMP_ERASURE_ADMINS` JSON array of `{"tenant_id":"…","user_id":"…"}` entries to Gateway and Runtime. Use same-tenant personal administrators. Give business controllers a separate entry with an explicit `app_id` for each application. Verify rejection of another tenant, a different app and an unprivileged caller.
- [ ] Give Scheduler its own workload signer. Set `LAMP_ERASURE_COMPUTER_URLS` to a single Computerd origin or a host mapping such as `idA=https://a.example,idB=https://b.example`. Match the host IDs and origins in Gateway’s `hands.hosts` exactly so the worker reaches the owner’s home host. Use `disabled` only in cells without a computer deployment. Ensure the cluster controller reads the authoritative owner database.
- [ ] Match Runtime’s object storage through `LAMP_S3_ENDPOINT`, `LAMP_S3_BUCKET`, `LAMP_S3_REGION` (default `us-east-1`), `LAMP_S3_ACCESS_KEY`, `LAMP_S3_SECRET_KEY` and optional `LAMP_S3_SESSION_TOKEN`. Verify listing and deleting objects, all versions and delete markers. Account for replication, retention locks and incomplete multipart uploads before sign-off.
- [ ] Match Gateway’s object endpoint, path prefix, bucket and region to Runtime’s. Use the same canonical endpoint name even with split DNS. Confirm that a mismatched upload configuration returns 503 before issuing a grant or publishing an image and that a corrected configuration succeeds. Erasure-enabled uploads never fall back to the local media directory.
- [ ] Enforce a **45-second total PUT deadline** at the object gateway for public presigned uploads, including completion at the storage backend. Test a slow PUT begun just before the five-minute grant expires. An idle timeout alone is insufficient. Keep combined clock skew and admission latency below the remaining 15 seconds of the six-minute drain. Block direct access that bypasses this deadline. Runtime artifact publications have a separate four-minute deadline.
- [ ] Give Scheduler access to the Valkey primary (or Valkey Cluster masters via `EraseCacheUniversal`) with `SCAN` and `UNLINK` privileges so erasure sweeps cover every shard.
- [ ] Set the same `LAMP_ERASURE_BFF` mode on Scheduler and each BFF. For `primary`, point `LAMP_POSTGRES_DSN` at the shared primary and omit `LAMP_APP_POSTGRES_DSN` or give it the identical value within that process. For `separate`, point `LAMP_APP_POSTGRES_DSN` at the same projection database on both services. Use role-specific database grants. Start the BFF first to initialize its schema and verify Scheduler can execute `lamp_app.erase_owner(text)`. Erasure-enabled BFFs reject local bbolt. Use Scheduler mode `none` only without a BFF, app DSN or app schema. Inventory existing development files separately.
- [ ] Use only a disposable owner for the drill. Send an empty authenticated `POST /v1/agent-api/users/{user_id}/erase`. Repeat and verify both 202 responses identify the same job. Poll the same path with GET and check for 200. Allow the six-minute delay before the object sweep for five-minute upload grants and one minute of transfer margin. Verify that actual transfers finish within this budget. Confirm recovery after interrupting a worker and withholding one storage dependency. Check claim expiry and retry timestamps before intervening. Never advance a stuck phase by editing SQL.
- [ ] Follow `SANDBOX → OBJECTS → CACHE → SQL → RECEIPT → COMPLETED`. Verify no carrier, warm reservation, local owner cache, object version, view, session window, personal row or wrapped user DEK remains. Check another owner's data survives. Use `identity.NewWorkloadVerifier(identity.App, archivedPublicJWKS)` and its `VerifyErasureReceipt` method to verify the final `erasure_receipt` against pinned Scheduler public keys. Compare the signed job UUID and UTC completion time to the audit row. Confirm the completed row has cleared subject and tenant fields.
- [ ] Record the retained digest tombstones and audit evidence in the retention inventory. Document separate handling of backups, replicated stores, shared immutable skill bundles, external processors and independently managed exports. Rehearse tombstone enforcement on restore. The signed receipt attests to the configured live planes only. Escalate any uncovered copy before closing the request.

## Official platform specialists

- [ ] On a fresh schema, verify that all five specialists and their exact skill digests are available through an authenticated catalog read. From a tenant blueprint, mount a floating and a fixed reference, then delegate. Verify receipts include the resolved revision. Reject direct install, direct session creation, tenant publication and a revoked parent grant.
- [ ] Run `make specialists-e2e` with a disposable PostgreSQL primary, a separate PostgreSQL evaluation database, Valkey and S3. Check the typed summary, authorized artifact retrieval, failed contract validation and isolation across owners.
- [ ] Record the suite digest, Agent revision and score source with benchmark evidence. The default five-track baseline uses offline reference answers. Run the configured model separately for a deployment measurement. A missing measurement stays unscored.
- [ ] Configure the exact authenticated tenant and user pairs in `LAMP_SPECIALIST_ADMINS` for the participating gateway, runtime and evolution services. Verify that a business app cannot trigger a platform campaign and a regular creator cannot publish a platform release. Exercise an explicit administrator trigger for one named specialist and check the targeted slice, independent gates and revision-bound candidate badge. [ADR 0028](adr/0028-builtin-gold-specialists-and-benchmark-flywheel.md)

## Release decision

- [ ] Attach the redacted test report and deployment measurements. Record unresolved checks with an owner and due date. Stop the rollout on an unverified critical plane, a failed isolation check, a leak or an unexplained data mismatch. Restore the previous verified service configuration only if it understands the current schema, key set and erasure fences.

## Observability

- [ ] Validate OTLP authentication and release tags with synthetic data. Keep production content capture at NONE unless an approved diagnostic scope, end time and collector retention policy are in place.
- [ ] Mount a private absolute `LAMP_AUDIT_DIR`, forward segments and chain tips to independent immutable storage, test recovery and alert on audit write failures.
- [ ] Keep profiling disabled by default. Use separate loopback ports and tokens per process. Restrict metrics scrapes and protect profile downloads as sensitive data.
- [ ] Configure per-endpoint prices, inspect unpriced calls and calibrate the cost multiplier with a known swarm. Run `make observability-e2e` against disposable infrastructure.

## Incident controls and synthetic traffic

- [ ] Verify operator access, shared Valkey reachability and the effective DEFCON revision from each deployed role. Rehearse read-only admission and staged recovery.
- [ ] Use distinct drill verification keys and reserved synthetic owners. Check receipt counts against tool and callback network counters. Verify retirement, erasure and object lifecycle on a disposable drill namespace. [Incident runbook](RUNBOOK_INCIDENT_AND_DEGRADATION.md)
