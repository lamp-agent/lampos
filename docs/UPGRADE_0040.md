# LampOS PostgreSQL upgrade to 0040

> Historical procedure for release 0040. Use the [0041 upgrade guide](UPGRADE_0041.md)
> for the current release. Keep writers stopped between migrations.

**Plan a maintenance window.** Use PostgreSQL 17 with pgvector. Stop writers
before applying migrations and start matching binaries together. The
[startup check](../pkg/lifecycle/schema.go) requires version 40, the local
review table, its indexes, both deletion cascades and the event receipt
columns, index and deferred run reference. It cannot stop processes already running.
Changing a [checkpoint setting](RUN_CHECKPOINTS.md) does not change the
database version a binary accepts.

## What changes

[Migration 0040](../deploy/postgres/migrations/0040_business_briefing_reviews.up.sql)
adds `evolution_briefing_reviews`. It starts empty. The scheduler records
eligible new runs when admitting them. A 0039 run has no enrollment and
does not acquire one during upgrade. Existing campaigns and published suites
keep their original identifiers and revisions.

Each enrollment binds a run, business app and Agent version, optionally a
campaign. A review records both decisions (`publish` or `suppress`) and
a timestamp together. Only a mismatch may have a consumption timestamp.
This table contains no event payload, chat body or reviewer comments.
Deleting a run removes its enrollment. Deleting a campaign removes reviews
linked to that campaign while preserving the runs owned by other principals.
Keep the [erasure procedure](PRODUCTION_READINESS_CHECKLIST.md) in force
when restoring a snapshot.

### Existing event receipts

The migration also adds `run_id` and `batch_size` to `trigger_event_buffer`.
A linked event must be consumed, have its payload cleared and belong to a
batch of 1–32 events. The deferred run reference lets the scheduler finish
the receipt and insert the run in either order within one transaction.
The [owner purge](../pkg/compliance/purge.go) already removes the event
buffer and firing receipts before deleting the runs.

On a 0039 database the migration links only complete managed batches. It
matches the app, owner, session, participant and firing slot to the ordered
sequence numbers and external event IDs in the run input. A canceled
subscription can have both earlier successful firings and discarded events.
The migration leaves discarded, pending, ambiguous and incomplete batches
unlinked. It never recreates payloads or grants review eligibility to old runs.

## Rehearse

The optional `include_review` lookup uses the existing 0040 tables. Upgrade
Scheduler before Gateway and enable this request option in the business
server last. An older Gateway can reject the field. A newer Gateway returns
503 if Scheduler cannot supply the requested completed-batch state. Disable
the option before downgrading either service and hide the review action
until the full path is available again. Omitted options preserve the old
response shape.

Use Go 1.24+, Python 3 and Docker on Linux. Run the following from the
repository root. The two Python scripts create disposable PostgreSQL instances.

```sh
go test -count=1 ./pkg/lifecycle ./internal/archtest \
  -run 'Test(SchemaPinsFollowDeploymentMigrations|PostgresMigrationSafety|PostgresComposeInitializesEveryMigration|PostgresDDLGuard)$'
python3 deploy/tests/infra_migrations.py
python3 deploy/tests/upgrade_schema.py
```

The [0039 rehearsal](../gateway/schema_briefing_upgrade_test.go) checks
review constraints, both deletion paths, incomplete schemas and rollback
under concurrent writes. The [0038 rehearsal](../gateway/schema_event_upgrade_test.go)
continues to test event grouping. Repeat the upgrade against an isolated
snapshot with outbound work disabled. Measure lock waits, WAL volume, free
space and recovery time. The partial index build scans the event buffer.
Only proven historical managed admissions receive row updates. The five-second
lock timeout limits lock waits and leaves total migration time unbounded.
The `trigger_buffer_batch` check starts as `NOT VALID` and applies immediately
to writes. Validate it later under a separate scan budget.

```sql
ALTER TABLE trigger_event_buffer VALIDATE CONSTRAINT trigger_buffer_batch;
```

## Apply the upgrade

1. On a fresh database apply all [up migrations](../deploy/postgres/migrations)
   in order. The [Compose initializer](../deploy/compose/init-postgres.sh)
   runs only on an empty data directory.
2. For an existing database, [freeze writers and capture a recovery point](UPGRADE_0034.md#freeze-and-capture-the-recovery-point).
   Disable automatic restarts. For releases 0030–0033, review the
   [0034 migration notes](UPGRADE_0034.md#apply-the-four-files-in-order)
   on memory backfill and existing grants. The loop below includes those steps.
   Select the migration administrator's protected libpq service and
   confirm the database, schema, writable primary and extension.

```sh
set -eu
: "${PGSERVICE:?select the verified writable migration service}"
psql -X -v ON_ERROR_STOP=1 -c 'SELECT current_database(), current_schema(), pg_is_in_recovery()'
psql -X -v ON_ERROR_STOP=1 -c "SELECT extversion FROM pg_extension WHERE extname='vector'"
psql -X -v ON_ERROR_STOP=1 -c 'SELECT version FROM lamp_schema_version WHERE id=1'
```

3. From the repository root, apply only missing migrations. A database at
   0039 needs only 0040. Each file owns its transaction with a five-second
   lock timeout. If a step fails, check the committed version and resolve
   the blocker before retrying. Never edit the version row by hand.

```sh
set -eu
: "${PGSERVICE:?select the verified writable migration service}"
version=$(psql -X -v ON_ERROR_STOP=1 -Atc 'SELECT version FROM lamp_schema_version WHERE id=1')
case "$version" in
  30|31|32|33|34|35|36|37|38|39|40) ;;
  *) echo "Unexpected starting schema" >&2; exit 1 ;;
esac
for migration in \
  0031_memory_forget \
  0032_owner_mcp_generation \
  0033_mcp_oauth \
  0034_personal_trigger_snapshots \
  0035_developer_apps \
  0036_agent_suite_versions \
  0037_business_canary \
  0038_agent_eval_jobs \
  0039_agent_suite_events \
  0040_business_briefing_reviews
do
  step=${migration%%_*}
  [ "$step" -gt "$version" ] || continue
  psql -X -v ON_ERROR_STOP=1 -f "deploy/postgres/migrations/$migration.up.sql"
done
test "$(psql -X -v ON_ERROR_STOP=1 -Atc 'SELECT version FROM lamp_schema_version WHERE id=1')" = 40
```

4. Run this release's `lampd doctor --config <config.yaml>` with the deployed
   configuration. Verify direct and pooled connections, service readiness,
   existing campaign assignments, pending approvals and jobs before reopening
   ingress. Exercise the first review in an isolated environment since a
   saved review blocks downgrade.

## Rollback limits

Prefer a forward fix. [Downgrade to 0039](../deploy/postgres/migrations/0040_business_briefing_reviews.down.sql)
drops unreviewed enrollments and the two new event linkage columns. Existing
event IDs, payload hashes and firing receipts remain. It refuses to discard **any reviewed decision**,
including a correct or already consumed one. It also refuses to interrupt
an active business campaign whose pinned suite contains an event, even if
a newer suite contains only text. Check both counts before scheduling a
rollback and repeat after stopping the fleet.

```sql
SELECT count(*) AS reviewed FROM evolution_briefing_reviews WHERE reviewed_at IS NOT NULL;
SELECT count(*) AS active_business_event_campaigns
FROM evolution_campaigns c
JOIN evolution_agent_suites s
  ON s.user_id=c.user_id AND s.agent_id=c.agent_id AND s.version=c.suite_version
WHERE c.business_app_id IS NOT NULL
  AND c.status IN ('QUEUED','RUNNING','PENDING_APPROVAL','CANARY_ACTIVE')
  AND EXISTS (SELECT FROM jsonb_array_elements(s.cases) AS e(item)
              WHERE nullif(item->>'event_payload','') IS NOT NULL);
```

If reviews exist, keep the newer release. Do not delete evidence to pass
this check. Resolve active campaigns through authorized controls before
the freeze. If both counts are zero and the loss of pending enrollments is
acceptable, run the down migration under the same write freeze. Verify
version 39 and deploy the matching binaries. Earlier versions have
[additional rollback limits](UPGRADE_0039.md#rollback-limits).
