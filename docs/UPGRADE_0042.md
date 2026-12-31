# LampOS PostgreSQL upgrade to 0042

LampOS v1.3 and v1.4 both use schema 0042. The v1.4 business outcome receipt uses the existing run journal. Upgrade the application readers and workers before enabling state checks, even when the database is already current.

## Inspect the writable database

Use the same database and schema search path as the services. Run the following query without changing the database.

```sql
SELECT current_schema(), version, to_jsonb(s)->>'min_binary_version' AS minimum
FROM lamp_schema_version AS s WHERE id = 1;
```

- **0042** with a minimum of 41 is the expected result. Skip the SQL migration.
- **0041** needs the forward migration below.
- For an older schema, follow the [previous upgrade guide](UPGRADE_0041.md) first. A fresh Compose volume applies the complete ordered migration set.
- If the version is newer, use the matching release instructions. Keep the existing version row intact.

## Upgrade from 0041

1. Back up the primary and verify recovery on an isolated copy. Drain writers before changing the session coordination mechanism. Stop workers that only understand the earlier locking protocol.
2. From the repository root, with `psql` configured for the intended writable database, apply [0042](../deploy/postgres/migrations/0042_sota_fences_inbox_and_evidence.up.sql) once.

```sh
psql -X -v ON_ERROR_STOP=1 -f deploy/postgres/migrations/0042_sota_fences_inbox_and_evidence.up.sql
```

3. Recheck the version, then verify readiness. The [startup check](../pkg/lifecycle/schema.go) requires the session writer fences, proactive inbox and memory evidence tables. An old binary must support the compatibility window and the active checkpoint format. The minimum version by itself cannot guarantee interoperability.
4. Upgrade all readers, execution workers and rollout verifiers before publishing suites with `state_check`. Confirm that the business server can [report the final disposition](BUSINESS_CANARY.md#verify-business-outcomes) for both arms. Finish or stop affected campaigns and drain their evaluation jobs before any application downgrade.

## Recovery

Prefer an application rollback that understands the current schema and persisted evidence. An application rollback does not require removing 0042. If a database rollback is necessary, stop all writers, take a verified backup and inspect the protected records.

```sql
SELECT (SELECT count(*) FROM proactive_inbox_items) AS inbox_items,
       (SELECT count(*) FROM memory_evidence_anchors) AS memory_evidence,
       (SELECT count(*) FROM session_write_fences WHERE expires_at > clock_timestamp()) AS active_writers;
```

If any count is positive, keep the schema and investigate. The [down migration](../deploy/postgres/migrations/0042_sota_fences_inbox_and_evidence.down.sql) refuses to discard inbox items or evidence. Preserve them. Do not run it during a rolling deployment.

To rehearse upgrades, rollback guards and the schema compatibility checks with an isolated PostgreSQL 17 instance, run `python3 deploy/tests/upgrade_schema.py` from a checkout with Go and Docker available.
