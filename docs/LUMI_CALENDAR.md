# Lumi calendar preparation

A meeting moves from 16:00 to 15:40. Lumi can propose a private block from 15:25 to 15:40. You can dismiss it or approve that exact interval. The background worker cannot book the slot. An approval queues a foreground run, and only a successful calendar readback confirms the block.

## Set up two connections

Use a personal account, a top-level personal session and PostgreSQL with [migration 0044](UPGRADE_0044.md). Upgrade Gateway, Runtime and Scheduler together before enabling the subscription. Check that the deployment advertises `pulse_calendar_prep`. The official Google OAuth and Calendar endpoints, the owner inbox and current checkpoint format are required.

[Connect the same Google account](CONNECTOR_EVENTS.md) twice under distinct account labels. Use `GET /v1/connectors` to find the connection UUIDs. Inspect the granted scopes after consent.

| Field | Suggested label | Exact Google OAuth scopes |
| --- | --- | --- |
| `connection_id` | Calendar watch | `https://www.googleapis.com/auth/calendar.readonly` |
| `prep_connection_id` | Calendar preparation | `https://www.googleapis.com/auth/calendar.readonly` and `https://www.googleapis.com/auth/calendar.events.owned` |

The foreground grant also accepts `https://www.googleapis.com/auth/calendar.events` in place of `calendar.events.owned`. Additional scopes disqualify either grant. The read scope lets the worker verify the primary calendar identity. Rotating a connection changes its UUID. Update the subscription after reconnecting.

The Agent and deployment must allow `gcal_list_events` and `gcal_create_event`, and the Agent's Google connector scopes must cover the two grants. An explicit additional tool approval policy for either operation disables this workflow. The [Lumi registration example](../examples/lumi/register.py) uses synthetic cases and grants no calendar access. Publish an appropriately scoped personal Agent version before using the live workflow.

## Check access before saving

Open **Automations → Create trigger**, select the installed Agent and its
personal session, then choose **Calendar · Meeting changes**. When two Agents
share the name Lumi, use the ID beside the name to distinguish them.

- If the option is missing, ask the workspace administrator to verify
  `pulse_calendar_prep`, the Google integration and the approval inbox.
- If an account is missing, open **Connections** and check the labels,
  exact scopes and connection status above. Refresh the account list after
  reconnecting. LampOS checks the primary calendar identity during execution.
- If the selected Agent lacks a tool or Google scope, choose a compatible
  Agent or ask its creator to review `tool_policy.allowed_tools`,
  `tool_policy.always_loaded_tools` and `tool_policy.connector_scopes.google`
  on the published Agent version. Saving a schedule never grants a tool
  or a new OAuth scope. For example,
  an Agent limited to `calendar.events.owned` needs a **Calendar · Preparation
  (owned)** connection. Selecting a broader grant does not enable it.
- If the published policy cannot be read, the editor reports an unverified
  check. A creator account is not required to use an installed Agent.
  Runtime checks the effective session policy on every run.

## Subscribe

Using the owner's authenticated Gateway connection, send `POST /v1/agent-api/triggers`. Replace the sample session, Agent and connection IDs. This example checks every five minutes.

```json
{
  "session_id": "6471e47b-3e39-40d9-8fda-ea9b900f534f",
  "agent_id": "calendar-helper",
  "operation_id": "b5adfef6-9183-42c8-9c0e-cd3d46a13fc4",
  "kind": "CRON",
  "cron": "*/5 * * * *",
  "timezone": "UTC",
  "instruction": "Check for meeting changes and propose preparation time.",
  "snapshot": {
    "kind": "google_calendar_prep",
    "connection_id": "c4a0c236-f01b-42e0-9a8a-e83b0347c981",
    "prep_connection_id": "22dc5fcc-a91e-4a81-a78a-9382b98d31e5"
  }
}
```

Choose a fresh `operation_id` for each subscription. If a create response
is lost, retry the same body and ID. With the original session and both
connections still authorized, this returns the existing trigger without
creating another one or restarting a paused schedule.

Saving checks the session's assigned Agent version against the current
publication and the two selected grants. This step uses local authorization
records and never contacts Google. Review the grants on `403`. On `409`,
refresh the Agent and check for a reused operation ID. A stale `If-Match`
returns `412`, so fetch the trigger again before editing it. On `503`, retry
once the service recovers. Every run checks the current permissions again.

The instruction labels the task. Fixed code controls the threshold, calendar, write target and duration. The first complete scan establishes a baseline. A new trigger revision or a change in primary calendar identity starts a new baseline. Use `PUT /v1/agent-api/triggers/{trigger_id}` with the current `If-Match` to update it.

- Each successful scan covers the next 24 hours, with up to five pages of 100 events. A failed or incomplete scan leaves the previous baseline intact.
- Lumi compares the start times in consecutive complete scans. It distinguishes recurring instances by series and original start. It proposes a block for a confirmed, busy, timed meeting that moves by at least 15 minutes and still has time for preparation. A newly visible event initializes its own baseline. All-day and tentative events do not produce proposals.
- A busy slot suppresses a proposal and invalidates an outstanding one on the next complete scan. All-day conflicts use the primary calendar’s local dates. The owner sees a proposal in the inbox only. Repeated delivery of the same target time for the same calendar occurrence cannot add another proposal. A later move or disappearance expires the old pending proposal at the next successful scan. Preparation must begin in the future.
- The scan stores opaque identifiers and times. It excludes meeting titles, notes and attendees from the proposal and from model input. Neither the scan nor the approved action calls a model. No invitation is sent.

## Resume after a connection change

A revoked or replaced grant immediately invalidates pending proposals. At the next due check, Scheduler suspends the subscription before creating a run and increments its revision. A suspended trigger remains editable with `status: ACTIVE`, `pause_reason: CONNECTION_UNAVAILABLE` and no `next_fire_at`. Network failures during a calendar read leave the account binding unchanged.

1. Read `GET /v1/agent-api/triggers/{trigger_id}` and the current connection IDs.
2. Send the complete subscription spec with `PUT /v1/agent-api/triggers/{trigger_id}` and the new quoted `If-Match` revision. Keep the same snapshot kind and select a valid pair of connections. Omitting the snapshot or changing templates while suspended returns HTTP 409. A stale revision returns 412.
3. Confirm that `next_fire_at` is present and `pause_reason` has cleared. The first successful read establishes a fresh baseline. To stop instead, use `DELETE` with the current `If-Match`.

## Approve and verify

Read `GET /v1/agent-api/inbox?status=PENDING_APPROVAL` and look for `action_kind: calendar_prep`. Check `target_account_label` and the times in `draft_payload`. Times are UTC. A negative shift means the meeting moved earlier.

```json
{
  "previous_start": "2027-04-19T16:00:00Z",
  "start": "2027-04-19T15:40:00Z",
  "prep_start": "2027-04-19T15:25:00Z",
  "prep_end": "2027-04-19T15:40:00Z",
  "shift_minutes": -20
}
```

After the owner accepts the preview, send `POST /v1/agent-api/inbox/{item_id}/approve` with an `Idempotency-Key` and `{"expected_action_hash":"<action_hash>"}`. Reuse the same key and hash after a lost response. HTTP 202 returns `execution_run_id`. An expired proposal or a changed hash returns 409. To decline, send `POST /v1/agent-api/inbox/{item_id}/dismiss`. This also mutes later moves of that same occurrence for the owner. It does not silence other occurrences in a recurring series.

Read the matching item from `GET /v1/agent-api/inbox?status=APPROVED`. Check `execution_status` even when the run completed.

| Execution status | Meaning |
| --- | --- |
| `QUEUED` | The foreground run is queued or in progress. Wait for the final check. |
| `VERIFIED` | A separate GET confirmed the private event, its identity marker, exact interval and absence of guests or reminders. |
| `STALE` | The time expired, the meeting changed, another event blocked the slot, or the primary calendars differed. No write was attempted. |
| `FAILED` | Execution stopped before reserving the write. Check the trigger, both connections and the Agent's deployment permissions. |
| `UNCERTAIN` | The worker reserved the write but a definitive readback is unavailable. Check the run and calendar before taking any further action. |

The worker checks the live trigger revision, owner, Agent, both grants and the run lease. It compares the foreground primary calendar identity with the background scan before reading meeting details. It checks the meeting and the availability of the slot again before creating a private event with a stable ID. Calendar checks and event insertion are separate requests, so another appointment can still arrive between them. The worker records the write attempt before dispatch. Recovery can read the event by ID without repeating the POST. A subsequent meeting change never deletes or moves a block that was already created.

## Understand the last 30 days

When `proactive_inbox_metrics` is available, call `GET /v1/agent-api/inbox/metrics` with the owner's credentials. It takes no parameters. The response covers all items created from `window_start` through `as_of`, a rolling 720 hours, across all pages. It includes only active personal sessions and Agents the owner can currently access. Removing an Agent or archiving a session can change past counts.

| Measure | How to read it |
| --- | --- |
| `proposed` | One count per action in the inbox. It equals `pending + approved + dismissed + expired`. A retry of the same approval still counts once. |
| `info_only` | Reports, including reports the owner dismissed. These do not enter either rate. |
| `adoption_rate` | `approved / (approved + dismissed)`. Only an explicit decision counts. Expiration and silence do not count as a refusal. |
| `calendar_approved` | Approved calendar proposals, split into `queued`, `verified`, `stale`, `uncertain` and `failed`. An approved ordinary task has no calendar receipt and stays outside these counts. |
| `conflicts` | A subset of `stale`. The meeting was still at the approved time, but the final check found another event in the preparation slot. This excludes clashes detected before approval and old receipts with no specific reason. |
| `verified_rate` | `verified / (calendar_approved - queued)`. This is the share of finished calendar approvals with confirmed creation. Uncertain and stale outcomes stay in the denominator. |

Rates are fractions from 0 to 1, or `null` when no qualifying cases exist. A user who approved three proposals and declined one has an adoption rate of 0.75, even if two other proposals expired. The inbox alone cannot reveal meetings the system missed, so the live response omits a miss rate.

## Reproduce locally

Set `LAMP_TEST_POSTGRES_DSN` to a disposable PostgreSQL 17 database with pgvector installed in `public`. The [HTTP acceptance test](../gateway/calendar_prep_test.go) isolates its schema, replaces Google with an in-process transport and runs the real Gateway, scheduler and durable worker. It requires no Google account or paid model.

```sh
go test -race -count=1 -v -run '^Test(CalendarPrep|InboxMetrics|ProactiveInboxSplitGateway)' ./gateway ./gateway/connectors ./api/pulse
```

Check for `PASS` on `TestCalendarPrepThroughAgentAPI`. With no database it skips. The `calendar_reference` line compares proposals returned by the authenticated inbox with [12 expected changes](../gateway/inbox_metrics_test.go) in a synthetic calendar. Each before-and-after pair can match once. The report shows missing, duplicate or unexpected proposals, and computes `miss_rate = missing / expected` for that fixture only. It uses no personal calendar data.
