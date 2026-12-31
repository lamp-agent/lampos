# LampOS PostgreSQL upgrade to 0045

[Migration 0045](../deploy/postgres/migrations/0045_evolution_history_index.up.sql)
adds an index on owner, Agent, creation time and campaign ID. A creator can
page through a busy Agent's [evolution history](BOUNDED_OPTIMIZATION.md)
without sorting all previous campaigns. Existing rows keep their values.

## Roll forward

1. Back up the writable primary. Finish the [0044 rollout](UPGRADE_0044.md)
   and retire every 0043 process before continuing. Run only one migration
   operator. Connect to the application schema on the writable primary with
   the migration owner. Verify `current_schema()`, then check the version row.

   ```sql
   SELECT version,min_binary_version FROM lamp_schema_version WHERE id=1;
   ```

   Expect `44,43`. Schedule enough free space for an index and its build.
   Check long transactions first. They can delay a concurrent build.
2. From the repository root, with `PGHOST`, `PGDATABASE` and the migration
   role already configured, run the following command. Keep autocommit on.
   The file opens its own transactions around the concurrent statement.

   ```sh
   psql -X -v ON_ERROR_STOP=1 -f deploy/postgres/migrations/0045_evolution_history_index.up.sql
   ```

3. Confirm `45,44` on the primary. Version 0044 can still read and update
   existing campaigns. Finish or return outstanding offline jobs, drain
   old workers, then update Runtime, Gateway, Evolved and the review UI.
   Only start new guidance edits when all participants understand them.
4. Check the creator's history view against a known campaign. In a fresh
   test environment, `python3 deploy/tests/upgrade_schema.py` exercises
   upgrade, downgrade, retry and a prepared 0044 statement.

## Resume after interruption

Read the version row again. If it still says `44,43`, inspect the build
from a new connection in the same application schema.

```sql
SELECT i.indisready,i.indisvalid,pg_get_indexdef(i.indexrelid)
FROM pg_index i
WHERE i.indexrelid=to_regclass(format('%I.evolution_creator_history',current_schema()));
```

Check `pg_stat_progress_create_index` before retrying. A completed build
is reused. A missing index is built on retry. If PostgreSQL left an invalid
index, verify the owner, relation, keys and build status before removing
only that unfinished index with a schema-qualified `DROP INDEX CONCURRENTLY`.
Investigate a different same-name object separately. The migration checks
the shape, ordering, readiness and validity before advancing the watermark.
The 0045 startup check verifies these again. Never advance the version by hand.

## Roll back to 0044

Stop admissions for new campaigns. Finish or withdraw any pending guidance
edits with the 0045 workers, then drain all 0045 processes. Keep published
versions and receipts. Run the [down migration](../deploy/postgres/migrations/0045_evolution_history_index.down.sql)
with the same migration role during a quiet period. It drops only the local
history index and restores `44,43` in one transaction. It requires a brief
exclusive table lock. If the five-second lock timeout fires, resolve the
blocker before retrying. Verify the version row before resuming 0044 traffic.
