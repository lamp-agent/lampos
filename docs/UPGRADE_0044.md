# LampOS PostgreSQL upgrade to 0044

[Migration 0044](../deploy/postgres/migrations/0044_calendar_prep.up.sql) lets
Lumi compare the last two complete calendar reads and propose preparation
time after a meeting moves. It adds a nullable `triggers.calendar_observation`
JSONB column and extends the personal snapshot constraint. Existing Gmail
and Calendar schedules need no backfill. A new preparation subscription
requires two distinct connection IDs. The first complete read establishes
a baseline. A background read cannot book time.

## Roll out

1. Back up the PostgreSQL 17 primary with pgvector and rehearse on an
   isolated copy. For a fresh database apply the [up migrations](../deploy/postgres/migrations)
   in order. For an existing deployment, finish [0043](UPGRADE_0043.md)
   first and retire every process older than 0043. The startup check
   cannot fence a process that is already running.
2. Check the single watermark row on the writable primary. Expect
   `43, 42` before the migration and `44, 43` afterwards.

   ```sql
   SELECT version, min_binary_version FROM lamp_schema_version WHERE id = 1;
   ```

   Apply `0044_calendar_prep.up.sql` once. The table change requires a brief
   exclusive lock on `triggers` with a five-second lock timeout. On timeout,
   check blockers and the watermark before retrying. The new check applies
   to all new and changed rows without scanning existing schedules.
3. Existing 0043 readers and writers can keep using their schedules on
   schema 0044. Upgrade every Runtime, then Scheduler, then Gateway and the
   integrated `lampd` hosts. Follow the independent [checkpoint rollout](RUN_CHECKPOINTS.md).
   Keep new calendar subscriptions and workflow alerts disabled until the
   previous fleet has stopped. Older workers do not understand those jobs.
4. Confirm `pulse_calendar_prep` and verify a [private preparation proposal](LUMI_CALENDAR.md)
   before inviting users. Enable [GitHub Actions failure alerts](CONNECTOR_EVENTS.md#get-a-private-github-actions-failure-alert)
   separately. Each binding needs a signed stream. No OAuth permission is
   required for that feed.

## Roll back to 0043

1. Stop new enrollment and disable workflow deliveries. Cancel every
   `google_calendar_prep` subscription, including paused ones, with
   `DELETE /v1/agent-api/triggers/{trigger_id}` and the current quoted
   `If-Match` revision. Let running scans, approvals and alerts finish on
   0044. Drain buffered workflow events or cancel their stream. Record
   and reconcile any `UNCERTAIN` booking in the owner's calendar before
   retrying. Downgrading cannot undo an external event.
2. Stop all writers and 0044 processes. Run the [down migration](../deploy/postgres/migrations/0044_calendar_prep.down.sql).
   It locks the trigger, event buffer, inbox and run tables and refuses
   an active subscription, unfinished calendar work or undrained workflow
   delivery. Resolve a refusal on 0044 and retry. Avoid manual watermark edits.
3. Check for `43, 42` before starting the 0043 fleet. Completed receipts,
   dismissed proposals and unrelated schedules remain. The downgrade
   expires pending calendar proposals, clears canceled preparation bindings
   and drops observation baselines. The older client cannot display the
   newer booking outcome. After reapplying 0044, create fresh subscriptions
   to resume monitoring.

## Rehearse

Run `python3 deploy/tests/upgrade_schema.py` on Linux with Docker, Go and
Python 3. It creates disposable PostgreSQL 17 with pgvector, checks both
[accepted binary versions](../pkg/lifecycle/schema_compat_test.go) and
requires the [calendar migration test](../gateway/schema_calendar_upgrade_test.go)
to pass. The test holds a prepared 0043 schedule update across upgrade,
rollback and reapplication and checks concurrent writers against the guards.
