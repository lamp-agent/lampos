# LampOS PostgreSQL upgrade to 0039

> Historical procedure for release 0039. Use the [0041 upgrade guide](UPGRADE_0041.md)
> for the current release. Keep writers stopped between migrations.

**Schedule a maintenance window.** Use PostgreSQL 17 with pgvector. Stop all
writers during the upgrade. The [startup check](../pkg/lifecycle/schema.go)
requires version 39 and its local schema objects. A process already running
can keep using the old rules.

## What changes

The [migration](../deploy/postgres/migrations/0039_agent_suite_events.up.sql)
updates the publication check for immutable creator suites. It preserves
existing digests, campaign pins and eligibility decisions. The check groups
new cases by normalized prompt and follow-up turns plus the exact canonical
`event_payload` string supplied by the API. Two different events can now
supply independent inputs for the same instruction. Changing the expected
answer or suppression decision alone keeps both cases in one group.

The same release introduces managed business event subscriptions. An
analysis-only run starts with a v2 checkpoint so a v1 worker will skip it.
An old Scheduler can still claim a trigger and cancel it. Deploy matching
Runtime, Scheduler, Gateway and evaluation workers together.

## Rehearse

From the repository root with Go 1.24+, Python 3 and Docker on Linux, run
the following against disposable local infrastructure.

```sh
go test -count=1 ./pkg/lifecycle ./internal/archtest \
  -run 'Test(SchemaPinsFollowDeploymentMigrations|PostgresMigrationSafety|PostgresComposeInitializesEveryMigration|PostgresDDLGuard)$'
python3 deploy/tests/infra_migrations.py
python3 deploy/tests/upgrade_schema.py
```

The [0038 rehearsal](../gateway/schema_event_upgrade_test.go) checks that
the Go and SQL grouping rules agree and exercises downgrade guards against
concurrent writes. Also rehearse with an isolated snapshot of representative
data and outbound work disabled. Measure lock waits and restore time.
Each migration uses a five-second lock timeout.

## Apply the upgrade

1. For a fresh database, apply every [up migration](../deploy/postgres/migrations)
   in order. Both Compose initializers do this only for an empty data directory.
2. For an existing database, [freeze writers and capture a recovery point](UPGRADE_0034.md#freeze-and-capture-the-recovery-point).
   Disable automatic restarts. Keep the database, object store, encryption
   keys and independent erasure and revocation records together. For a 0030
   database, follow the [0034 guide](UPGRADE_0034.md) through its four
   committed migrations. Keep the fleet stopped.
3. Select the migration administrator's protected libpq service on the
   writable primary. Verify the target schema, extension and committed version.

```sh
set -eu
: "${PGSERVICE:?select the verified writable migration service}"
psql -X -v ON_ERROR_STOP=1 -c 'SELECT current_database(), current_schema(), pg_is_in_recovery()'
psql -X -v ON_ERROR_STOP=1 -c "SELECT extversion FROM pg_extension WHERE extname='vector'"
psql -X -v ON_ERROR_STOP=1 -c 'SELECT version FROM lamp_schema_version WHERE id=1'
```

4. For versions 0034 through 0038, apply only the missing files from the
   repository root. A database at 0038 needs only the last file. Each file
   owns its transaction. On failure, inspect the committed version and fix
   the cause before resuming. Never edit the version row manually.

```sh
set -eu
: "${PGSERVICE:?select the verified writable migration service}"
version=$(psql -X -v ON_ERROR_STOP=1 -Atc 'SELECT version FROM lamp_schema_version WHERE id=1')
case "$version" in
  34|35|36|37|38|39) ;;
  *) echo "Unexpected starting schema" >&2; exit 1 ;;
esac
for migration in \
  0035_developer_apps \
  0036_agent_suite_versions \
  0037_business_canary \
  0038_agent_eval_jobs \
  0039_agent_suite_events
do
  step=${migration%%_*}
  [ "$step" -gt "$version" ] || continue
  psql -X -v ON_ERROR_STOP=1 -f "deploy/postgres/migrations/$migration.up.sql"
done
test "$(psql -X -v ON_ERROR_STOP=1 -Atc 'SELECT version FROM lamp_schema_version WHERE id=1')" = 39
```

5. Run this release's `lampd doctor --config <config.yaml>` with the real
   deployment configuration. Check pooled and direct connections. Start
   matching binaries, verify readiness and inspect existing tenant apps,
   campaign assignments, pending approvals and evaluations before reopening
   traffic. Run the first event suite in a disposable environment.

## Rollback limits

Prefer a forward fix. A [downgrade](../deploy/postgres/migrations/0039_agent_suite_events.down.sql)
locks suite publication, trigger and run writes. It refuses to proceed while
any of the following counts is nonzero.

```sql
SELECT count(*) AS event_suite_versions FROM evolution_agent_suites s
WHERE EXISTS (SELECT FROM jsonb_array_elements(s.cases) c(item)
              WHERE nullif(item->>'event_payload','') IS NOT NULL);
SELECT count(*) AS active_managed_triggers FROM triggers t
JOIN tenant_apps a ON t.tenant_id='app.'||a.id
WHERE a.developer_managed AND t.status='ACTIVE';
SELECT count(*) AS unfinished_briefings FROM agent_runs
WHERE status NOT IN ('CANCELED','COMPLETED','COMPLETED_SUPPRESSED','FAILED','QUARANTINED_POISON_PILL')
  AND (checkpoint @> '{"checkpoint_version":2}' OR input @> '{"analysis_only":true}');
```

Any saved version containing an event case blocks rollback, even after a
later text-only version replaces it. Keep the newer release in this case.
Do not delete evidence or edit a published suite to clear the guard.
Cancel managed subscriptions and drain outstanding work through authorized
controls before the write freeze. Recheck the counts after stopping the fleet.
After a reviewed rollback, verify version 38 and use matching binaries.

See the [previous rollback limits](UPGRADE_0038.md#rollback-limits) before
considering an earlier release. Restoring a snapshot loses later writes.
Keep restored data isolated until erasures, revoked credentials and external
effects are reconciled under the [production checklist](PRODUCTION_READINESS_CHECKLIST.md).
