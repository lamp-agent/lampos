# LampOS PostgreSQL upgrade to 0041

**Schedule a maintenance window for the whole fleet.** PostgreSQL 17 with
pgvector is required. The [startup check](../pkg/lifecycle/schema.go)
requires version 41, the optional text column, validated review checks
and the replacement pending-error index in the current schema. Running
processes do not recheck the version on every write. Drain them before
migrating. A [checkpoint setting](RUN_CHECKPOINTS.md) cannot make a 0040
binary compatible with this database.

## What changes

[Migration 0041](../deploy/postgres/migrations/0041_briefing_content_verdict.up.sql)
adds `evolution_briefing_reviews.content_verdict`. A review can record
`correct` or `incorrect` only when both the observed and expected decisions
are `publish`. A missing verdict means content accuracy is unknown.
Existing reviews preserve their decisions and timestamps with a null
verdict. No content, comments or identities are copied into the new column.

The pending queue now includes both decision mismatches and incorrect
content. Either can acquire a consumption timestamp. A correct publish
decision with unknown or correct content cannot. Review erasure continues
to follow the [0040 ownership rules](UPGRADE_0040.md#what-changes).

## Rehearse

Run these from the repository root on Linux with Go 1.24+, Python 3 and
Docker. Both Python commands use disposable PostgreSQL instances.

```sh
go test -count=1 ./pkg/lifecycle ./internal/archtest \
  -run 'Test(SchemaPinsFollowDeploymentMigrations|PostgresMigrationSafety|PostgresComposeInitializesEveryMigration|PostgresDDLGuard)$'
python3 deploy/tests/infra_migrations.py
python3 deploy/tests/upgrade_schema.py
```

The [0040 rehearsal](../gateway/schema_briefing_content_upgrade_test.go)
checks old reviews, invalid writes, a reversible round trip and rollback
racing a new review or campaign. Also rehearse on a recent isolated
snapshot with outbound work disabled. The constraint checks and partial
index build scan the review table under an exclusive lock. Budget time
and disk for these scans and the rollback checks. The five-second lock
timeout bounds lock acquisition only.

## Apply the upgrade

1. For a fresh deployment, apply all [up migrations](../deploy/postgres/migrations)
   in lexical order. The [Compose initializer](../deploy/compose/init-postgres.sh)
   runs only on empty data directories. Skip to step 4 after initialization.
2. For an existing deployment, [freeze writers and capture a recovery point](UPGRADE_0034.md#freeze-and-capture-the-recovery-point).
   Disable automatic restarts. Select the migration administrator's protected
   libpq service. Confirm the database, target schema, writable primary and
   installed extension before proceeding.

```sh
set -eu
: "${PGSERVICE:?select the verified writable migration service}"
psql -X -v ON_ERROR_STOP=1 -c 'SELECT current_database(), current_schema(), pg_is_in_recovery()'
psql -X -v ON_ERROR_STOP=1 -c "SELECT extversion FROM pg_extension WHERE extname='vector'"
psql -X -v ON_ERROR_STOP=1 -c 'SELECT version FROM lamp_schema_version WHERE id=1'
```

3. For versions 0030–0039, follow the [0040 instructions](UPGRADE_0040.md#apply-the-upgrade)
   through step 3 only. Keep writers stopped. From version 0040 run the
   transaction below. If it fails, check the committed version and resolve
   the cause before retrying. Never edit the version row manually.

```sh
set -eu
: "${PGSERVICE:?select the verified writable migration service}"
test "$(psql -X -v ON_ERROR_STOP=1 -Atc 'SELECT version FROM lamp_schema_version WHERE id=1')" = 40
psql -X -v ON_ERROR_STOP=1 -f deploy/postgres/migrations/0041_briefing_content_verdict.up.sql
test "$(psql -X -v ON_ERROR_STOP=1 -Atc 'SELECT version FROM lamp_schema_version WHERE id=1')" = 41
```

4. Run `lampd doctor --config <config.yaml>` with this release and your
   deployment configuration. Start matching services together. Check direct
   and pooled connections, readiness and outstanding campaign assignments.
   Verify that older [business reviews](BUSINESS_CANARY.md) still have
   unknown content accuracy. Enable clients that send verdicts only after
   the whole fleet is ready.

## Rollback limits

Prefer a forward fix. The [down migration](../deploy/postgres/migrations/0041_briefing_content_verdict.down.sql)
refuses to discard **any** verdict, including a correct or consumed one.
It also blocks on a campaign with either content policy marker, even if
the campaign finished or erasure removed its source review. Check both
counts before scheduling rollback and again under the write freeze.

```sql
SELECT count(*) AS content_reviews
FROM evolution_briefing_reviews WHERE content_verdict IS NOT NULL;
SELECT count(*) AS content_campaigns FROM evolution_campaigns
WHERE policy->>'_briefing_gate'='training_content_v4'
   OR (policy->'_business_feedback_reasons') ? 'incorrect_briefing';
```

If either count is nonzero, keep 0041. Preserve the evidence. If both
counts are zero, disable clients that use content verdicts, stop the fleet
and run the down migration with the same migration service and
`ON_ERROR_STOP=1`. It rechecks the counts under lock and restores the
decision-only constraints and index. Verify version 40 before starting
matching 0040 binaries. Earlier versions have [additional rollback limits](UPGRADE_0040.md#rollback-limits).
Enforce the [erasure procedure](PRODUCTION_READINESS_CHECKLIST.md) before
reopening traffic after any snapshot restore.
