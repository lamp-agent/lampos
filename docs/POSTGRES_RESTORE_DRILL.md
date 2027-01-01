# LampOS PostgreSQL restore drill

A successful PostgreSQL restore can bring back an erased account. This drill backs up three owners in two tenants, completes a deletion after the backup, restores into a different PostgreSQL primary and exercises the recovery gate before starting workers or opening the API. It also measures the loss of one ordinary post-backup turn.

## Run on a disposable host

Use Linux, Python 3.11+, the repository Go toolchain and a local Docker engine on a Unix socket. Cache the Go modules, `pgvector/pgvector:pg17`, `valkey/valkey:8-alpine` and the [MinIO fixture image](../deploy/minio/Dockerfile) for an offline run. The [fixture](../deploy/tests/golden_services.py) tags MinIO with the first 16 hex characters of its Dockerfile SHA-256 digest. Run from the repository root.

```sh
python3 deploy/tests/test_postgres_restore.py
python3 deploy/tests/postgres_restore.py > restore.jsonl
```

Allow at least 12 minutes plus build, startup, dump and restore time. The [Scheduler coordinator](../pkg/compliance/coordinator.go) waits six minutes before each object sweep so outstanding upload capabilities can expire. Both the original deletion and its replay honor this delay. Each deletion has an eight-minute observation budget.

The [runner](../deploy/tests/postgres_restore.py) creates both database containers and an empty restore database from `template0`. It drops inherited LampOS, PostgreSQL and telemetry environment settings, builds temporary binaries, generates service keys and uses loopback authentication. The local model streams fixed text. No inference subscription or existing database is required. The archive, owner mapping and signed receipts stay in process memory. On normal exit or a handled termination the fixture removes its containers, volumes, binaries, keys and logs. Run on a private host because the backup contains complete synthetic user data.

## Read the evidence

Require exit code zero and a final `summary` record with `passed=true`. The JSON Lines protocol is `lamp-postgres-restore-v1`. A partial file is an incomplete exercise. Compare timing on equivalent hosts and retain the exact code revision and image digests with each report.

Each erasure's `elapsed_ms` uses the runner's monotonic clock from the start of observation. Polling can miss short intermediate steps. PostgreSQL schedules and enforces the grace period using its own clock. On a virtualized host these clocks can drift apart. The summary includes builds and cleanup.

| Stage | Checks |
| --- | --- |
| `backup` | Three authenticated owners each use a primary session and a task. Two owners share a subject in different tenants. The Gateway creates tasks. The BFF submits messages, follows runs and consumes the session streams. Read each independent IM timeline to catch up all 12 BFF views before measuring the custom archive size and dump time. |
| `source_erasure` | Complete a seventh turn, then request a different owner's erasure through the admin API. The old credential loses access immediately. Wait for Scheduler to finish all live planes and compare its receipt with the admin response. |
| `restored_offline` | Restore in one transaction with fail-fast error handling. Check distinct PostgreSQL system identifiers, writable PostgreSQL 17 with pgvector, canonical heads and event sequences, terminal runs, BFF views and an ordered row digest. The old backup still contains the deleted owner's data and no deletion record. Traffic remains closed. Restore timing includes empty database creation and excludes container startup. |
| `fenced_offline` | Reject a wrong owner digest and a wrong completion time before any write. Validate the exported evidence, call the real erasure admission twice, require one job, reject access and probe the SQL bootstrap trigger. |
| `target_erasure` | Only Scheduler runs against the target. The fixture requires terminal work, no triggers and no outbox events. Wait for deletion through the normal coordinator. |
| `ready_to_serve` | Verify a new signed receipt for the same digest. Check the SQL owner is gone, registration remains blocked and the BFF has removed the four retired views and retained its tombstone. Four backed-up sessions and four completed runs remain. |
| `verified` | Restart the full stack. Compare the surviving [public histories, runs and projections](../deploy/tests/postgres_restore_api.py). Retry each original request without another inference. Reject cross-owner, cross-tenant and retired-owner reads. Confirm the post-backup run is absent and a fresh turn advances the restored head exactly once. |

## Apply the gate to a recovery plan

1. Keep a protected deletion ledger outside the backup failure domain. Retain admission tombstones, outstanding requests, verified job-to-owner-digest mappings, receipts and their historical Scheduler public keys. Reconcile the full interval between the recovery point and cutover, including overlapping requests. Stop if coverage or authority is uncertain.
2. Restore with application traffic, workers, outgoing delivery and access to stale caches disabled. Verify the selected snapshot or WAL recovery point and the destination storage bindings. Reapply deployment roles, ownership and permissions separately. This fixture omits ownership and grants from the logical restore.
3. Validate the ledger independently. The [receipt](../pkg/identity/erasure.go) attests to the job identifier and completion time. Its signature excludes the owner digest. The drill trusts a direct export from its own isolated primary and checks it against a known synthetic identity. The [offline test helper](../pkg/compliance/postgres_restore_test.go) only accepts this one fixed owner and a generated loopback database. Production recovery needs its own authenticated ledger, replay tooling and authorization.
4. Reapply fences before executing any recovered work. Reconcile pending external effects separately. Use the normal erasure workflow to remove restored copies before re-enabling access. Preserve original evidence alongside the new replay evidence. Verify all live planes, authorized reads, denial probes and retry behavior before cutover.

This is a logical SQL recovery inside one storage cell. Both stacks use the same dedicated MinIO and Valkey endpoints to preserve the [immutable binding](../pkg/compliance/binding.go). The short-lived cache windows expire during the grace periods. The drill has no computer workspaces and does not exercise object restoration, separate BFF databases, active run takeover, WAL replay, regional failover or an unavailable deletion ledger. One intentionally lost turn demonstrates the backup boundary. Set production recovery time and data loss objectives using separate deployment-scale tests.

See the [production checklist](PRODUCTION_READINESS_CHECKLIST.md), [erasure design](adr/0026-production-engineering-fundamentals-and-erasure-saga.md) and [Runtime crash exercise](RUNTIME_CAPACITY.md).
