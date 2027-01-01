# LampOS business canaries

A developer can use conversation ratings and briefing reviews to trigger a
fresh evaluation of their own suite. The scheduler counts eligible signals
by published revision. The offline worker receives the pinned suite and a
snapshot of the counts. Customer messages, live event payloads, tool output,
participant IDs and room IDs stay out of the training cases and the
architect's feedback input.

Use the [PostgreSQL deployment](UPGRADE_0045.md) with a scheduler, a Runtime
and `lamp-evolved`. The app backend uses the Gateway under `/v1/agent-api`.
The creator can use the same prefix with a personal bearer token or the
authenticated `/bff/v1` routes in Evolution Lab.

## Enable one audience

1. Create an Agent under the creator account. Register its business app
   with `POST /developer/apps` and set `canary_enabled` to `true` at creation.
   The backend keeps the app key and submits its SHA-256 hex digest as
   `api_key_sha256`. Only one active developer app per Agent can opt in.
   Other apps keep using published behavior.
2. Publish a version with `POST /agents/{agent_id}/eval-suites`. Include
   at least two distinct inputs. Conversations use the prompt and ordered
   follow-ups. [Synthetic event cases](CREATOR_EVAL.md#测试该不该提醒)
   use the instruction and normalized event object. Changing labels, IDs or
   graders on identical inputs provides no independent holdout.
   A suite with `diagnostic_only: true` cannot enter a canary.
3. Configure `PUT /agents/{agent_id}/evolution/policy`. Start with
   `SUGGEST_ONLY` to require creator approval of the winning revision.
   `AUTO_CANARY` authorizes automatic activation after the same offline gates.
   Both modes allow the watchdog to promote or roll back an active trial.

An example policy for an initial monitored deployment follows.

```json
{
  "enabled": true,
  "mode": "SUGGEST_ONLY",
  "allowed_targets": ["PROMPT"],
  "signal_threshold": 3,
  "canary_traffic_pct": 10,
  "min_canary_runs": 20,
  "max_canary_days": 7,
  "max_friction_rate_delta": 0.05,
  "max_token_growth_pct": 10,
  "max_latency_growth_pct": 10
}
```

The campaign freezes the app ID, baseline and suite version at creation.
For a manual launch, send `POST /agents/{agent_id}/evolution/trigger` with
an `Idempotency-Key`, `suite_version` and `suite_sha256`. Review the
candidate scorecards at `GET /agents/{agent_id}/evolution/campaigns`.
Approve a pending winner with
`POST /agents/{agent_id}/evolution/{campaign_id}/approve`. Replacing the
suite or changing the policy retires work tied to the previous configuration.
See [how offline iterations use evidence](RSI_ITERATION.md).

## Collect live evidence

The app backend authenticates its end user, then sends
`POST /agents/{agent_id}/messages` with `X-Lamp-App-Key` and
`X-Lamp-User-ID`. Reuse the same external message ID on retries. In a
shared room preserve the actor's ID and type on the message and feedback
requests using `X-Lamp-Actor-ID` and `X-Lamp-Actor-Type`.

### Submit one vote per run

After the initiating participant selects a reason, submit it on the run
whose reply they reviewed. For example, a customer who saw the wrong
lookup can select a tool error.

```http
POST /v1/agent-api/runs/{run_id}/feedback
X-Lamp-App-Key: <backend app key>
X-Lamp-User-ID: <same end user>
Content-Type: application/json

{"rating":"negative","reason":"wrong_tool"}
```

The [feedback contract](../api/feedback.go) accepts one optional reason.

| Value | Participant's assessment |
| --- | --- |
| `incorrect_answer` | The answer was wrong. |
| `wrong_tool` | The Agent chose the wrong tool or called one unnecessarily. |
| `missed_context` | The Agent overlooked relevant context. |
| `incomplete_task` | The Agent left the task unfinished. |
| `slow_response` | The reply took too long. |

Send `{"rating":"negative"}` if the participant gives no category. Omit
`reason` entirely. Empty strings, JSON null, free text and extra fields
are invalid. The [first accepted vote](../harness/store/contracts/friction_feedback.go)
fixes the category, including an unclassified vote. HTTP 204 covers the
first submission, a retry with the same reason and a retry without a
reason. HTTP 409 means the caller tried to change or add a reason. The
original vote remains in effect.

Acceptance records an event in the run journal. A vote may arrive before
completion. The scheduler waits for an eligible terminal outcome and
rechecks authorization. A canceled run never contributes an outcome.
No response code promises a new campaign or immediate rollback.

### Review one briefing per batch

An existing DIRECT room can receive an `EVENT_STREAM` subscription for a
HUMAN participant who has already sent a message there. The business server
ingests event objects and handles IM delivery. A single analysis run can
cover several coalesced events. It may publish one briefing or stay silent.

For an enrolled run, ask the original subscription participant whether the
batch **should** have produced a briefing. The business server submits that
expectation with the same customer and actor identity. Use the actual
`run_id` even when the run produced no message. A missed alert is reviewable
only after the service has confirmed suppression. Never infer suppression
from a delivery delay or an empty IM inbox.

Keep the trigger ID and the accepted external event ID. Look up the
batch as the original HUMAN participant with the same app key and user
headers. The lookup takes no payload, adapter or revision.

```http
POST /v1/agent-api/triggers/{trigger_id}/event-status
X-Lamp-App-Key: <backend app key>
X-Lamp-User-ID: <same end user>
Content-Type: application/json

{"external_event_id":"shipment-48-update-3","include_review":true}
```

| Status lookup | Action |
| --- | --- |
| `BUFFERED` | Wait for coalescing. The run ID and batch size are absent. |
| `CANCELED` without a run ID | The event was discarded before dispatch. No review is possible. |
| Run status with `run_id` and `batch_size` | Group events by run ID. A batch can receive one review once the run reaches `COMPLETED` or `COMPLETED_SUPPRESSED` and meets the enrollment rules. |

For example, two events may both return the following result.

```json
{
  "status": "COMPLETED_SUPPRESSED",
  "run_id": "a27fa21c-d0ab-41cb-a3f8-c6baa6da5547",
  "batch_size": 2,
  "review_state": "OPEN"
}
```

Only `include_review: true` on a completed publication or suppression
returns `review_state`. Omitting the option keeps the original receipt.
Wait for all local references in the batch before showing one prompt.

| State | Action |
| --- | --- |
| `OPEN` | Ask the subscriber. Submission rechecks the window and the original decision. |
| `REVIEWED` | Stop asking. Retry the same choice if the submission response was lost. |
| `CLOSED` | The baseline changed or the original canary ended before review. |
| `INELIGIBLE` | No enrollment is available under the current policy. |

The lookup omits the vote, cohort, payload and customer identity. A failed
lookup gives no answer. Retry transient failures with a deadline. See the
[sample inbox](../examples/business-server/README.md) for a separate
business-owned review cursor that also works when the Agent stays silent.

Use the [Python](../sdk/python/lampos_sdk/business.py) or
[TypeScript](../sdk/typescript/src/business.ts) business client on the
server. Pass the expectation the human selected.

| Operation | Python | TypeScript |
| --- | --- | --- |
| Lookup with eligibility | `client.get_event_status(trigger_id, external_event_id=event_id, include_review=True)` | `await client.getEventStatus(triggerId, eventId, {includeReview: true})` |
| Review | `client.review_briefing(run_id, expected_decision=expected)` | `await client.reviewBriefing(runId, expected)` |

| Human expectation | Body for `POST /runs/{run_id}/briefing-review` | Mismatch if the Agent chose otherwise |
| --- | --- | --- |
| Send a briefing | `{"expected_decision":"publish"}` | `false_negative` |
| Stay silent | `{"expected_decision":"suppress"}` | `false_positive` |

The [first review](../harness/store/pgstore/briefing_review.go) requires the
current baseline or the original active canary. It and identical retries
return 204 while access remains authorized. A changed decision, unfinished
run or first review after the trial closes can return 409. The service
derives any mismatch from the committed outcome.
When publication was warranted and the participant actually received the
notice, ask them to check the exact message. For a wrong item ID, submit
`{"expected_decision":"publish","content_verdict":"incorrect"}`. Use
`correct` for an accurate message. You may complete an earlier decision by
sending the same decision with the verdict while its review window is
open. Each verdict is immutable. Replaying the decision alone preserves
the verdict. `REVIEWED` acknowledges the decision and does not imply that
the body was checked. Keep that distinction in your IM store.

For a [working example](../examples/business-server/README.md), see how
the business server checks the local message ID and room before sending
the verdict. An incorrect body contributes `incorrect_briefing` even
though the decision remains a true positive.

All three labels are reserved for aggregate counts. The ordinary `/feedback`
endpoint continues to accept only the five optional reasons above.

[Enrollment](../scheduler/briefing_review.go) occurs at admission under
current app and Agent grants. It requires business canary opt-in and an
eligible suite that contains event cases. Neither a new subscription nor a
later suite publication can enroll an older run. See the
[authenticated request example](RSI_ITERATION.md#review-a-live-briefing-decision).

### Read trial progress

| Event | Effect |
| --- | --- |
| New external room during the trial | A stable bucket derived from the user subject and session UUID selects the baseline or candidate. The traffic percentage applies to rooms. |
| Existing unassigned room | Its first eligible turn during the trial pins the baseline. A still-valid older pin keeps its version. |
| Live top-level human turn | Admission records the app, campaign and actual version. A completed or failed run contributes once to that arm. Canceled turns, passive messages, bot chains, delegated tasks and offline trials contribute zero. |
| Business campaign | The creator sees `trial.business_traffic: true` and conversation counts `baseline_runs` and `candidate_runs` without customer session IDs. A business campaign rejects `start-trial`, including a manually triggered campaign bound to a business app. |
| Business campaign with event cases | `trial.briefings` reports separate baseline and candidate counts. Reviews affect only this trial. They cannot also trigger a future campaign. |
| Personal campaign | During an unexpired active canary the creator may request `POST /agents/{agent_id}/evolution/{campaign_id}/start-trial`. It creates or reuses two assigned tasks, one per arm. It leaves the primary session in place and sends no model request. |

The counts measure **runs**. Repeated turns in a single room are
correlated. A 10% room allocation does not imply 10% of requests or an
independent sample of users. Set a deadline suitable for the expected flow
of new rooms. With `max_canary_days` omitted, a low-traffic trial can remain
open indefinitely.

## Read the feedback snapshot

The creator can inspect a campaign's fixed reason counts alongside the
live trial progress. This example uses synthetic counts from the browser
fixture. Unclassified ratings contribute to the total.

![Example feedback breakdown and trial progress](assets/business-feedback.png)

The [business scheduler](../scheduler/business_evolution.go) checks the
active app binding, policy and creator installation. The latest published
suite must qualify for a canary and cover the kind of signal being admitted.
Only runs served by the **current published revision** of that Agent in
that app qualify. An older room pin cannot transfer a vote to a newer
release. A candidate's reviews cannot trigger a new evaluation of the
restored baseline.

| Signal | Required coverage in the latest suite |
| --- | --- |
| Negative conversation rating, with or without a reason | At least one conversation case |
| Unnecessary briefing (`false_positive`) | At least one event case expecting silence |
| Wrong text on a warranted publication (`incorrect_briefing`) | At least one event case expecting publication |
| Missed briefing (`false_negative`) | At least one event case expecting publication |

An event-only suite therefore cannot start a campaign from conversation
ratings. A correct decision alone supplies no negative signal.

When `signal_threshold` is met and no campaign is open, the scheduler
consumes up to 64 eligible votes in the same transaction that creates the
campaign. It waits at least 24 hours between automatic admissions for that
Agent and app. Only votes recorded after the preceding automatic admission
are eligible for the next batch.

For example, three accepted votes in the admitted batch might produce this
fragment of a campaign response.

```json
{
  "business_feedback_count": 3,
  "business_feedback_reasons": {"incorrect_answer": 1, "wrong_tool": 1}
}
```

The third vote has no category. Each classified vote contributes to one
bucket. With briefing mismatches the map can include `false_positive`,
`false_negative` or `incorrect_briefing` alongside conversation reasons. The response omits
`business_feedback_reasons` when all votes are unclassified. Manual
campaigns have a zero count and no reason map. The
[checkpoint](../evolution/storage/postgres.go) preserves the original
batch through retries and worker takeover. Later votes never revise it.
Use the live trial counters above to track exposure during rollout.

**Admission and reproduction are separate checks.** The example above
selects `training_checks_v2` for a new automatic campaign. The baseline
must fail both a final-answer check and a tool fixture in the creator's
training conversations. They can occur on the same case. For each
category the candidate must pass all three trials on a case that showed
that failure. Because the batch includes `incorrect_answer`, final-answer
failures also cannot increase on any training conversation. A tool-only
fix with an unchanged wrong answer cannot satisfy this batch.

A verified `incorrect_briefing` selects `training_content_v4`. The
baseline must publish a wrong answer to an event that calls for a
notification. The candidate must pass the same case on all three trials.
Silence cannot repair a wrong message. No other training or held-out event
can acquire more content failures. Mixed batches keep all other checks.

Without a content error, a reviewed decision mismatch selects
[`training_repairs_v3`](RSI_ITERATION.md#reproduce-a-reviewed-error).
Mixed batches retain all required conversation checks. For each briefing
direction, the candidate must pass all three trials on a training case
where the baseline made that decision error. A newly published alert
with the wrong body fails that case. Slow responses and unclassified
votes add no reproduction requirement.

If any required conversation category is missing, the
campaign stops before synthesis with `business_feedback_not_reproduced`.
If only briefing evidence is missing, it stops with
`briefing_feedback_not_reproduced`. Check `diagnosis_summary` and
publish new synthetic cases. The original votes stay consumed.

Follow the [0043 settlement rollout](UPGRADE_0043.md) and [0044 calendar upgrade](UPGRADE_0044.md) before [building the history index](UPGRADE_0045.md). Upgrade all campaign
readers, workers and rollout verifiers before restarting the scheduler. Existing campaigns keep their original rules.

## Verify business outcomes

One [state check](../sdk/README.md#check-the-final-state-and-count-side-effects)
in the pinned suite enables this gate for **every enrolled human conversation
run in both arms** of a business canary. This includes ordinary questions
in mixed suites. Personal trials and suites without a state check keep the
previous rules. Deploy compatible readers and workers before publishing
these cases. The application receipts stay in the run journal.

Reconcile the order, inventory and notification records on the application
server. Use the same app key, user and initiating human actor to send
`POST /v1/agent-api/runs/{run_id}/business-outcome` during the active trial.
Send only the disposition, for example `{"outcome":"duplicate"}`. Keep the
underlying records in your own service. The application attests to a result.
LampOS has no direct access to the application's records.

| Run | Required handling |
| --- | --- |
| Completed | Report `succeeded`, `failed`, `duplicate`, `unintended` or `human_handoff`. |
| Canceled after claim, or interrupted with tool intent, dispatch or call evidence | Reconcile even if the run produced no reply. Only the four non-success values are accepted. |
| Failed or quarantined without tool evidence | Counted as failed automatically. |
| Canceled before the first claim without tool activity | Excluded. |

Wait for a definitive result. A new receipt or an authorized identical
retry returns 204. A conflicting disposition or a first report outside
the eligible trial returns 409. An authorized identical retry can still
succeed after the campaign closes. [See the HTTP contract](../api/openapi/v1/agent-api.yaml).

`trial.outcomes.baseline` and `trial.outcomes.candidate` each contain
the five counts plus `pending`. Only `succeeded` counts as autonomous success.
Compare the non-success rate over settled runs under the normal sample
and regression rules. Pending results in either arm and zero confirmed
candidate successes prevent promotion. A candidate `duplicate` or
`unintended` triggers rollback on the next watchdog decision regardless of
sample size or outstanding results. Rollback cannot reverse external effects.

### Finish a trial under continuous traffic

When both groups meet the sample, quality and review requirements and
only outstanding results prevent promotion, the watchdog closes enrollment.
The campaign remains `CANARY_ACTIVE`. Check `trial.enrollment_closed_at`.
New requests in every room go to the baseline outside the experiment.
Already enrolled work keeps its version and can still change the decision.
Send the original run IDs and keep the app authorized.

Use `trial.deadline` to plan reconciliation. A positive `max_canary_days`
bounds the whole trial from its start. A value of zero gives a closed
cohort 24 hours to settle and leaves enrollment itself unbounded.
At expiry an undecided trial rolls back. A late result can prevent
promotion but cannot reopen enrollment.

Run [the independent order ledger](../examples/order-ledger/README.md)
with `make order-ledger-e2e` to check inventory, refunds and notifications
after an interrupted request. The [continuous traffic test](../deploy/tests/creator_outcomes.py)
checks both promotion and rollback after a delay in reporting.

## Compare negative ratings during a trial

In Evolution Lab, open **Live negative ratings**. The creator's campaign
response includes `trial.feedback` while a business canary is active.
Both `baseline` and `candidate` contain six counts. Divide each by the
corresponding `trial.baseline_runs` or `trial.candidate_runs`. An arm with
no eligible runs has no measured rate. A run without a rating contributes
only to the denominator. A retry of a rating adds no observation.

| Example with 100 eligible runs per version | Baseline | Candidate |
| --- | ---: | ---: |
| All negative ratings | 20 | 20 |
| `slow_response` | 20 | 0 |
| `wrong_tool` | 0 | 20 |

With a five percentage point margin and the default nonstatistical rule,
this candidate rolls back. The increase in wrong-tool ratings alone
exceeds the margin. The campaign's `reason` names `wrong_tool`. Each
observed reason gets the same comparison independently, including
`incorrect_answer`, `incomplete_task` and `missed_context`. A slow-response
vote measures the participant's assessment. It cannot replace a measured
latency objective.

Unclassified votes contribute to overall friction and appear under
`unclassified`. A missing label has no separate behavioral threshold.
The watchdog also counts other sources of friction, so the sum of these
ratings can be smaller than the number of runs with friction.
An omitted feedback object on an older server means counts are unavailable.
Personal comparisons omit it. The campaign's fixed admission counts remain
unchanged when a new rating arrives.

## Decisions and recovery

The [scheduler](../scheduler/evolution.go) projects only eligible receipts
into outcomes. Business traffic creates no personal friction signals.
The [watchdog](../evolution/storage/rollout.go) reads outcomes and pending
receipts in one database snapshot. A committed vote that is still waiting
for projection defers promotion. Concurrent watchers serialize on the
Agent and campaign. A vote committed after a promotion cannot undo it.

The default [decision rule](../evolution/rollout) requires enough samples
in **both** arms for every required comparison and no increase in friction
rate, failure rate or any observed reason's rate. A regression beyond the configured margin can trigger
rollback once both arms have observations. The optional `statistical_gate`
also requires statistical evidence.

The statistical test uses only the rates measured in each population.
For briefings these are execution failure, missed alerts among expected
alerts, false alarms among expected silences and incorrect content among
reviewed true positives. An unused metric is
excluded. With a zero margin, even an observed tie at zero on a required
rate can leave the trial undecided. Set `max_canary_days` to bound the
observation period.

* Conversation suites use ordinary conversation outcomes.
* Event suites compare each required human expectation separately.
  `min_canary_runs` applies per required group per arm. Unreviewed batches
  block promotion. Execution failures are compared separately. Existing
  conversation risks can still veto promotion without a minimum conversation
  sample.
* Mixed suites must pass both sets of checks. See the
  [briefing denominators and example](RSI_ITERATION.md#inspect-a-business-trial).

Both arms need a verdict on every true positive. Subtract `content_correct`
and `content_incorrect` from `true_positives` to find outstanding copies.
Absent counters mean zero. A decision without a verdict stays outside the
content denominator. It does not increase `pending`. If either arm reports
a wrong message, compare the two error rates using the configured sample
minimum and tolerance. For a suite requiring publication, a positive
statistical margin requires evidence from both arms even if nobody
reported an error. A missed notification cannot increase the sample
size for this check. With the statistical gate off or a zero margin,
two error-free arms require at least `min_canary_runs` assessed candidate
messages in addition to the ordinary decision checks. Legacy clients
that never submit verdicts can stall a trial. Set a finite deadline.

Expiration without a decision rolls back the candidate. Only a verified
winning revision can be promoted.

* **Promotion** changes the published version for new rooms. Existing
  assignments survive under current permissions.
* **Rollback** fences the revoked version. A creator can use
  `POST /agents/{agent_id}/evolution/{campaign_id}/rollback` during a canary.
* **Revocation** uses `DELETE /developer/apps/{app_id}` with the current
  revision's `If-Match`. The binding becomes permanently disabled. The
  watchdog retires open campaigns and a replacement app inherits neither
  assignments nor votes. Rotating a key preserves the binding.

## Verify

Run `make platform-e2e` for the [public creator and business
flow](../deploy/tests/creator_platform.py). Its [feedback checks](../deploy/tests/creator_feedback.py)
compare classified and unclassified votes, retries, account isolation and
the aggregate seen by the architect. The same flow covers
[event lookup](../deploy/tests/creator_events.py) and
[briefing reviews](../deploy/tests/creator_briefings.py). For the concurrent scheduler,
vote, promotion and revocation cases, set `LAMP_TEST_POSTGRES_DSN` to a
disposable PostgreSQL 17 database with pgvector and run the following.

```sh
go test -race -count=1 ./scheduler ./evolution/storage ./evolution/rollout ./evolution/mutator ./harness/store \
  -run 'Test(BusinessVotes|BusinessConcurrent|BusinessCanary|BusinessFeedback|NegativeFeedback|PromotionRetires|CreatorCanCompare|CreatorTrial|BriefingDecision)'
```

The tests use deterministic model fixtures. They exercise release and
isolation behavior and do not establish production model quality.
