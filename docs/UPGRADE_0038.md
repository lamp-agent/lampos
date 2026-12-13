# LampOS PostgreSQL upgrade to 0038

> Historical procedure for release 0038. Follow the [0040 upgrade guide](UPGRADE_0040.md)
> for the current release. Keep writers stopped between versions.

**Schedule a maintenance window.** This release uses PostgreSQL 17 with
pgvector. The [startup gate](../pkg/lifecycle/schema.go) checks version 38
and required structures in the current schema. It cannot stop old processes
that have already connected. Do not mix 0034 and 0038 writers.

| Starting point | Procedure |
| --- | --- |
| New database | Apply all [up migrations](../deploy/postgres/migrations) in lexical order. Both Compose profiles do this only for a fresh PostgreSQL data directory. |
| 0030 | Follow the [0030 to 0034 procedure](UPGRADE_0034.md) through the four committed files. Keep the fleet stopped at 0034 and continue below. Skip that guide's 0034 restart instructions. |
| 0034 | Rehearse and apply the four files below. Keep the database, object store, application signing identities and encryption key versions together. |
| Interrupted migration | Confirm which transactions committed, review the failure and resume with the next unapplied file. Never edit the version row or rerun initialization on an existing volume. |
| 0038 | Verify the release and service readiness. No further DDL is needed. |

## Rehearse

Run these commands from the checkout with Go 1.24+, Python 3 and a local
Docker Linux engine. Docker and the test process must share access to the
published loopback port.

```sh
go test -count=1 ./pkg/lifecycle ./internal/archtest \
  -run 'Test(SchemaPinsFollowDeploymentMigrations|PostgresMigrationSafety|PostgresComposeInitializesEveryMigration|PostgresDDLGuard)$'
python3 deploy/tests/infra_migrations.py
python3 deploy/tests/upgrade_schema.py
```

The [rehearsal](../deploy/tests/upgrade_schema.py) creates a disposable
PostgreSQL 17 instance. The [tests](../gateway/schema_upgrade_test.go)
run both upgrade legs, verify release rejection at intermediate versions,
check the new gate against partial migrations and exercise rollback guards
behind concurrent writes. The 0034 fixture includes an existing tenant app,
pending approval, personal canary and active Google snapshot. The test
round trip back to 0034 happens before creating any new 0038 data.
No production database connection or external provider is used.

For the combined service check, install the Python dependencies pinned in
[the delivery CI job](../.github/workflows/ci.yml) and run
`python3 deploy/tests/compose_workbench.py`. It builds the images and runs
`lampd doctor` with separate database handles. A direct connection pointed
at a deliberately partial restore must fail with `schema_mismatch` even
when a complete `public` schema follows it in the search path.

Also rehearse on an access-controlled restore of representative data with
all outbound work disabled. Measure lock waits, WAL, disk space, replica
lag, index build time and restore duration. The five-second lock timeout
applies to each wait. It does not bound total execution time.

## Upgrade a 0034 database

1. [Freeze writers and capture a recovery point](UPGRADE_0034.md#freeze-and-capture-the-recovery-point).
   Keep autoscaling and automatic restarts off. Reconcile outstanding
   approvals, deliveries and asynchronous effects. Preserve independent
   erasure and revocation records.
2. Select the migration administrator's protected libpq service on the
   **writable primary**. Confirm the target database, schema and extension
   before applying anything.

```sh
set -eu
: "${PGSERVICE:?select the verified writable migration service}"
psql -X -v ON_ERROR_STOP=1 -c 'SELECT current_database(), current_schema(), pg_is_in_recovery()'
psql -X -v ON_ERROR_STOP=1 -c "SELECT extversion FROM pg_extension WHERE extname='vector'"
psql -X -v ON_ERROR_STOP=1 -c 'SELECT version FROM lamp_schema_version WHERE id=1'
```

3. After confirming version 34 and the target schema, run the following
   once from the repository root. Each migration owns its transaction.
   Stop on any error and check the committed watermark before retrying.

```sh
set -eu
: "${PGSERVICE:?select the verified writable migration service}"
for migration in \
  0035_developer_apps \
  0036_agent_suite_versions \
  0037_business_canary \
  0038_agent_eval_jobs
do
  psql -X -v ON_ERROR_STOP=1 -f "deploy/postgres/migrations/$migration.up.sql"
done
test "$(psql -X -v ON_ERROR_STOP=1 -Atc 'SELECT version FROM lamp_schema_version WHERE id=1')" = 38
```

4. Run the 0038 release's `lampd doctor --config <config.yaml>` with the actual deployment config.
   Check both pooled and direct database connections. Start only matching
   binaries. Before reopening traffic, check readiness, sign in through
   the BFF and verify a completed run. Confirm prior tenant app grants,
   scheduled snapshot bindings, campaign assignments and pending approvals.
   Resolve any unbound approval with fresh owner authorization.

## Rollback limits

Prefer a forward fix. Freeze writers again and reconcile accepted work
before considering any rollback. Each down migration commits separately.
Inspect these conditions **before** the first down file. Run the following
in the verified current schema. Check the number of completed evaluations
as well as active jobs.

```sql
SELECT count(*) AS developer_apps FROM tenant_apps WHERE developer_managed;
SELECT count(*) AS saved_suite_versions FROM evolution_agent_suites;
SELECT count(*) AS attributed_runs FROM evolution_business_runs;
SELECT count(*) AS business_campaigns FROM evolution_campaigns WHERE business_app_id IS NOT NULL;
SELECT status, count(*) FROM agent_eval_jobs GROUP BY status;
```

| Migration | Compatibility and rollback |
| --- | --- |
| [0035](../deploy/postgres/migrations/0035_developer_apps.up.sql) | Existing operator apps keep their policy. Business canary opt-in requires a newly provisioned app. Any developer-managed app blocks downgrade, even when disabled. The old schema cannot represent developer authorization or retired key fingerprints. |
| [0036](../deploy/postgres/migrations/0036_agent_suite_versions.up.sql) | Existing campaigns retain a null suite pin. Canary enrollment for a pinned suite requires at least two distinct conversations. Saved suites are protected against truncation and block downgrade. |
| [0037](../deploy/postgres/migrations/0037_business_canary.up.sql) | Personal canaries keep their existing assignment and start with zero business feedback. Any business run attribution or campaign with a business app blocks downgrade. |
| [0038](../deploy/postgres/migrations/0038_agent_eval_jobs.up.sql) | Queued or running evaluations block downgrade. The down migration drops the table, including completed results and operation IDs. |

Only reverse the migration order in an isolated rehearsal or after a
separate recovery review. Restoring an older snapshot loses later writes.
Keep restored data isolated until erasures, revoked credentials and
external side effects have been reconciled. Follow the
[production checklist](PRODUCTION_READINESS_CHECKLIST.md).
