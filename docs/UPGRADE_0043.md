# LampOS PostgreSQL upgrade to 0043

Use PostgreSQL 17 with pgvector. [Migration 0043](../deploy/postgres/migrations/0043_business_canary_drain.up.sql)
adds a cutoff for business canaries whose suite checks application state.
It raises `min_binary_version` to 42. Only 0042 and 0043 can start on
the upgraded schema. A 0043 process
requires the [new columns, functions, triggers and lease constraint](../pkg/lifecycle/schema.go)
before it can start.

## What changes for an active trial

The watchdog stops admitting turns and briefing reviews once the settled
samples on both sides pass all required rollout gates and only outstanding
work prevents promotion. A statistical trial still needs sufficient
evidence. Mixed suites still need the required briefing populations.
Personal trials and business suites without a state check keep their
existing enrollment rules.

During settlement the campaign remains `CANARY_ACTIVE`. The creator sees
`trial.enrollment_closed_at` and `trial.deadline` on the campaign.
An existing deadline measured from the start of the canary stays fixed.
If `max_canary_days` is zero, the settlement deadline is 24 hours after
closure. A trial that never reaches the evidence gates has no automatic
deadline with this setting. Set a positive value to bound the whole trial.

Keep sending results for enrolled turns using their original run IDs and
actors. The watchdog evaluates the entire cohort again, including late
failures and feedback. A duplicate or unintended candidate effect vetoes
promotion even with other results outstanding. A missed deadline rolls
back the candidate. The cutoff never moves if late evidence weakens the
result.

The watchdog checks uncontended Agents first. If admissions repeatedly
hold shared locks, each sweep can queue for one overdue state-checked
Agent, rotating among skipped entries. PostgreSQL limits that lock
statement to 50 milliseconds or the existing shorter timeout. This
limit applies only to acquiring the Agent definition. A long-running
writer may still delay a decision until a later sweep.

New work in a candidate room uses the baseline while the trial settles.
An enrolled turn already running or queued keeps its assignment subject
to current authorization and rollback. Baseline work admitted during
settlement keeps its version through promotion. The room's original pin
remains available for verifying older receipts. A new room opened during
settlement keeps its baseline pin. Reporting a trial outcome for an
unenrolled turn returns HTTP 409. Eligible new baseline briefings can
still receive ordinary reviews outside the trial.

## Deploy

1. Rehearse on a recent isolated copy and verify the backup. For a new
   deployment apply the [up migrations](../deploy/postgres/migrations)
   in lexical order. Retire 0041 processes before this migration.
   For an existing deployment verify version 42 in
   `lamp_schema_version` before applying 0043. The migration sets a
   five-second lock timeout. Allow for the partial index build on
   `evolution_campaigns`. The nullable run column requires no backfill.
2. Apply the migration once to the writable primary and check that
   `SELECT version FROM lamp_schema_version WHERE id=1` returns 43.
   Roll out Runtime, Gateway and Scheduler before the new watchdog.
   Upgrade all instances of integrated `lampd` before starting a new
   state-checked business canary. A stale candidate grant is rejected,
   and a legacy worker cannot claim a baseline turn in a candidate room.
   Retry affected admissions with the original message ID through an
   updated Runtime.
3. Check the public campaign and report any outstanding business results
   before the deadline. Verify fresh traffic continues on the baseline
   while the trial settles. The [creator scenario](../deploy/tests/creator_outcomes.py)
   exercises both a successful final receipt and a late duplicate.

## Rehearse and roll back

On Linux with Docker, Python 3 and Go, run `python3 deploy/tests/upgrade_schema.py`
to rehearse the [upgrade and guarded rollback](../gateway/schema_drain_upgrade_test.go)
on disposable PostgreSQL. The [storage tests](../evolution/storage/business_drain_test.go)
also exercise turn order, stale claims, takeover and expiry with
`LAMP_TEST_POSTGRES_DSN` set to a test database.

Before downgrading, finish or roll back every draining trial and let
outstanding baseline turns complete. Stop writers and 0043 services.
The [down migration](../deploy/postgres/migrations/0043_business_canary_drain.down.sql)
refuses to proceed with either condition outstanding. It takes exclusive
locks on `agent_runs` and `evolution_campaigns` and drops cutoff timestamps
and lease markers. It retains run history, business receipts and campaign
decisions. Verify version 42 and `min_binary_version = 41` before
restarting the previous release.
