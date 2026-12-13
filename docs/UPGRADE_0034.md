# LampOS database upgrade from 0030 to 0034

> Historical procedure for a 0034 binary. For the current release, use
> [the 0040 upgrade guide](UPGRADE_0040.md). Keep writers stopped when
> continuing from 0034 to 0040.

**Plan a maintenance window with all writers stopped.** These files upgrade
an existing PostgreSQL 17 database with pgvector. On a new database apply
all up migrations from 0001. The Compose initialization script runs only
on a fresh data directory. Recreating containers leaves an existing
database at its old version.

The 0034 startup gate requires version 34, 18
sentinel tables and seven sentinel columns in the current schema. Gateway
checks both its normal and direct pools in [service.go](../gateway/service.go).
The gate does not evict a connected process. An old writer can still omit
a tombstone or an authorization binding after the DDL commits. The
[checkpoint reader-first sequence](RUN_CHECKPOINTS.md) applies only when
the database is compatible with both binaries.

## Rehearse before allocating downtime

From the repository root, use Go 1.24+, Python 3 and a local Docker Linux
engine. Run all three tools on the same host with access to Docker's
published loopback port.

```sh
go test ./internal/archtest -run 'TestPostgres(MigrationSafety|ComposeInitializesEveryMigration|DDLGuard)$'
python3 deploy/tests/upgrade_0034.py
```

The [script](../deploy/tests/upgrade_0034.py) creates a temporary pgvector
PG17 instance on a random loopback port and removes it on exit. It ignores
caller-supplied database settings. The [regression](../gateway/schema_upgrade_test.go)
executes actual migration pairs, tests startup rejection at each intermediate
version, checks a falsely advanced version against missing sentinels, and
exercises both empty and populated databases. For each down file it holds
a late write open until PostgreSQL reports a lock conflict, commits the
write and checks the refusal and unchanged schema. The [memory fixture](../gateway/memory_migration_test.go)
checks duplicate closure, graph invalidation, corrections and entity keys.
The approval check uses the vault's authorization gate on a synthetic legacy
checkpoint. It does not execute any external tool.

Also rehearse the files below on an isolated, access-controlled restore
of representative data with outbound jobs disabled. Measure lock waits,
WAL, free space, replication delay, restore duration and the 0031 backfill.
A five-second lock timeout bounds each lock wait. It does not bound scans,
trigger work or the full migration duration.

## Freeze and capture the recovery point

1. Stop admission of new runs, model calls, subscriptions, OAuth starts,
   callbacks and webhook deliveries. Buffer upstream events with stable
   IDs where possible. Pause scheduled admissions and autonomous work.
   Suspend deployments, autoscaling and restart automation for the old
   release. Let accepted operations finish under their original lease.
2. Inventory pending approvals before stopping the control plane. Resolve
   or cancel affected connector and personal MCP proposals through the
   owner's normal controls. Reconcile any accepted remote operation
   against its original receipt before retrying. Preserve operation IDs.
   An existing approval is never permission to select another account.
   Close outstanding OAuth flows and require fresh authorization after
   cutover. Do not replay callbacks or manufacture checkpoint bindings.
3. Finish or reconcile owner erasure jobs and retain signed receipts
   and digest tombstones. The 0031 backfill excludes owners currently
   erasing. Keep those owners fenced until erasure completes. Drain live
   calls, queues and active requests. Stop old Gateway, Runtime, Realtime,
   Scheduler, App, Computerd, evolved workers, combined `lampd`, migration
   jobs and any other clients of this database. Check both direct and
   pooled connections for writers. Keep the old fleet stopped throughout.
4. Take a consistent restorable database snapshot, record the WAL recovery
   point and retain object versions, deployment configuration, application
   signing identities and encryption key versions separately under existing
   access controls. Test the restore before proceeding. Preserve independent
   records of erasures, revocations and irreversible external effects for
   reconciliation. Do not restore stale cache entries into the new fleet.

Use a dedicated migration connection to the writable primary. Configure
the correct database and search path using libpq service configuration
and protected authentication. Run this inventory before the window and
again after the freeze. It prints aggregate counts, never checkpoint bodies.

```sql
SELECT current_database(), current_schema(), pg_is_in_recovery();
SELECT version FROM lamp_schema_version WHERE id=1;
SELECT extversion FROM pg_extension WHERE extname='vector';
SELECT status, count(*), count(*) FILTER (WHERE lease_owner IS NOT NULL) AS leased
FROM agent_runs
WHERE status IN ('QUEUED','RUNNING','WAITING_APPROVAL','WAITING_USER_INPUT',
                 'WAITING_REMOTE_JOB','WAITING_TIMER','WAITING_SUBAGENTS')
GROUP BY status;
SELECT count(*) AS erasing_owners FROM users WHERE erasing;
SELECT count(*) AS legacy_delete_candidates
FROM memories WHERE superseded_at IS NOT NULL AND superseded_by_id IS NULL
AND retraction_reason IS NULL;
```

The starting version must be 30 and the primary must be writable. Review
each active lease and outstanding effect. The candidate count excludes
merged duplicates and includes erasing owners. It is an estimate only.

## Apply the four files in order

Use the same maintenance connection settings for each invocation. From
the repository root in a POSIX shell with `PGSERVICE` set, run the following
once after the freeze. Each file owns its transaction.

```sh
set -eu
: "${PGSERVICE:?select the verified writable migration service}"
for migration in \
  0031_memory_forget \
  0032_owner_mcp_generation \
  0033_mcp_oauth \
  0034_personal_trigger_snapshots
do
  psql -X -v ON_ERROR_STOP=1 -f "deploy/postgres/migrations/$migration.up.sql"
done
psql -X -v ON_ERROR_STOP=1 -Atc 'SELECT version FROM lamp_schema_version WHERE id=1'
```

Stop on any failure. Confirm the committed watermark and investigate the
cause before resuming at the first unapplied file. A failed 0033 does not
roll back a committed 0031 or 0032. Never set the version row manually.
The `NOT VALID` constraints apply to new writes. Schedule separate
`VALIDATE CONSTRAINT` scans with their own lock and load budget.

| Migration | Changes to existing data and required action |
| --- | --- |
| [0031](../deploy/postgres/migrations/0031_memory_forget.up.sql) | Retired facts without a replacement or retraction reason and their recursively merged duplicates receive `forgotten_at`. The trigger closes linked edges and matching unlinked evidence in the same scope and increments the owner's forget generation. Corrections retain their lineage. Some recoverable C++ or C# entity keys change. The new vector table starts empty and fills on later evidence updates. |
| [0032](../deploy/postgres/migrations/0032_owner_mcp_generation.up.sql) | Existing server preferences have a null generation. Ask the owner to reconfirm the approved installation through the MCP catalog. Changing endpoint or Agent grants without a fresh generation clears the registration. |
| [0033](../deploy/postgres/migrations/0033_mcp_oauth.up.sql) | SaaS connections retain their provider and account label with a null MCP binding. A personal MCP connection uses its own `mcp.<name>` provider, empty label and binding. The owner authorizes the configured client and resource separately. |
| [0034](../deploy/postgres/migrations/0034_personal_trigger_snapshots.up.sql) | Existing triggers retain a null snapshot. Owners explicitly choose a connection for a supported personal cron snapshot. A stored connection reference cannot authorize access by itself. |

## Verify before reopening

1. Confirm version 34. Run the new release's `lampd doctor` with the
   deployed configuration and check the database migration pin on each
   connection path. Bring up only 0034-compatible services with
   `LAMP_RUN_CHECKPOINT_WRITE_VERSION=1`. The new reader understands v0
   checkpoints. Provision a separate `LAMP_REASONING_KEYS` ring to enable
   encrypted continuations. Keep traffic and scheduled dispatch gated.
2. Check readiness and a controlled BFF turn. Test a deleted fact against
   normal, historical and graph recall, a correction against authorized
   history, and an old MCP preference before and after owner consent.
   Verify a legacy connector proposal cannot execute. The
   [vault](../gateway/oauth_vault_store.go) rejects missing or changed
   account-set fingerprints. [Runtime](../harness/engine/run_steps.go)
   captures them on a new eligible turn. Reissue affected work only
   after reconciliation, with fresh owner intent and approval.
3. Restore admission gradually. Reconcile queued firings, signed deliveries,
   authorizations and erasure work before resuming background workers.
   Monitor errors, claim backlog, locks, replica lag and object access.

## Rollback decision

Prefer a forward fix. Run this preflight at version 34 **before** any down
file. Resolve blockers in the running 0034 release through authorized
owner controls. Then freeze and drain again and repeat the preflight.
Each down file takes `SHARE ROW EXCLUSIVE` locks on the tables checked
by its data guard before reading them. The locks protect only that
transaction. Every successful down file commits separately. Inspect v1 and
future checkpoints even if the SQL guards pass. A v0-only worker cannot
resume them safely.

```sql
SELECT count(*) AS active_snapshots FROM triggers
 WHERE status='ACTIVE' AND snapshot IS NOT NULL;
SELECT status, count(*) FROM user_oauth_connections
 WHERE mcp_binding IS NOT NULL GROUP BY status;
SELECT count(*) AS armed_mcp_preferences FROM owner_mcp_servers
 WHERE generation IS NOT NULL;
SELECT (SELECT count(*) FROM memories WHERE forgotten_at IS NOT NULL) AS forgotten,
       (SELECT count(*) FROM memory_edges WHERE forgotten_at IS NOT NULL) AS forgotten_edges,
       (SELECT count(*) FROM users WHERE memory_forget_gen<>0) AS changed_owners,
       (SELECT count(*) FROM memory_entity_vectors) AS vectors,
       (SELECT count(*) FROM memory_entities WHERE cardinality(normalized_aliases)>0) AS aliases;
SELECT count(*) AS versioned_runs FROM agent_runs WHERE checkpoint ? 'checkpoint_version';
```

- [0034 down](../deploy/postgres/migrations/0034_personal_trigger_snapshots.down.sql)
  refuses active snapshots. Cancel or detach them using owner-authorized
  trigger controls and reconcile any admitted firings first. Dropping the
  column also discards canceled and completed snapshot configuration.
- [0033 down](../deploy/postgres/migrations/0033_mcp_oauth.down.sql)
  refuses active MCP connections. Revoke them through
  `DELETE /v1/connectors/{connection_id}` and address any remaining
  provider-side grants. The migration deletes revoked MCP rows, including
  their revocation identifiers. Keep pending callbacks blocked.
- [0032 down](../deploy/postgres/migrations/0032_owner_mcp_generation.down.sql)
  refuses any non-null installation generation. Have each owner remove
  active installations through
  `DELETE /v1/agent-api/mcp/catalog/{server_id}/install` before the
  maintenance window. A later installation requires new owner confirmation.
  Removing the installation and revoking OAuth are separate checks.
- [0031 down](../deploy/postgres/migrations/0031_memory_forget.down.sql)
  refuses forgotten rows or edges, nonzero generations, vectors or aliases.
  **Historical deletes can make rollback impossible immediately after
  migration, before any new user write.** Never clear these markers to force
  a downgrade. Repaired entity names are not reversed.

Only an empty disposable database is covered by the lossless down rehearsal
in reverse order 0034, 0033, 0032, 0031. After real writes, restoration
loses subsequent commits and can resurrect deleted facts or revoked grants.
Keep any restore isolated. Reapply erasure fences, forgotten-evidence
protection, revocations and external-effect reconciliation before serving.
A restored 0030 database may need to be migrated forward again before
reopening. Follow [ADR 0026](adr/0026-production-engineering-fundamentals-and-erasure-saga.md)
for owner erasure recovery.
