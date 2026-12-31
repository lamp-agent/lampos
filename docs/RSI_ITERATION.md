# Iterating on measured failures

To enable a second round for an opted-in Agent, set **Candidate generations**
to **2** in Evolution Lab or set `max_generations` to `2` on the existing
evolution policy. Start with `SUGGEST_ONLY` and inspect
the candidate scorecards before approval. Omitting the setting retains the
single-generation budget. A campaign has at most three generations with two
or three slots each.

## What the next generation learns

Each proposal starts from the same authorized baseline. The worker reads
committed trial receipts after each round. The architect gets a bounded
summary of each earlier slot and a Pareto front for the last round. A
candidate can be informative even when another candidate dominates it.

For each complete pair of targeted matrices, the worker reports the baseline
and candidate fraction of cases passing all three trials, total model tokens
and p95 episode latency. It counts a case once using these rules.

| Outcome | Change in failed trials |
| --- | --- |
| Fixed | At least one failure fell to zero |
| Regressed | Failures increased, even on a previously failing case |
| Still failing | Failures stayed positive and did not increase |

At most eight examples per candidate link these counts to numbered
observations in the current prompt. Regressions come first. The worker
retains the local case IDs for this join. It leaves out measurements for
unmatched datasets, missing cost or timing, unscored trials, repeated trial
IDs and inconsistent pass rates. An absent measurement provides no evidence
of improvement.

A creator suite can supply training examples without personal episodes.
The Arena returns the failing training prompts with optional creator-written
corrections and short failure descriptions. It keeps expected answers
private. The worker alternates those prioritized observations with personal
training observations up to the 32-example limit. Observations and earlier
changes are untrusted data. The architect has no tools.

A creator suite needs two distinct conversations to evaluate a candidate.
With only one conversation, a manual run measures the baseline and records
the result without mining personal episodes or synthesizing a candidate.
If a larger suite has no failing training examples and no personal evidence,
the worker stops before requesting proposals.

## How business feedback enters a generation

The [business scheduler](../scheduler/business_evolution.go) can start an
evaluation from negative conversation ratings and incorrect briefing
decisions or content on the current published revision. It selects authorized runs
from one opted-in app and freezes the counts when the campaign opens.
An automatic business campaign requires an eligible creator suite.
A manual campaign can use the same app for its later trial while
starting with zero business votes.

The [architect request](../evolution/mutator/architect.go) for an automatic
business campaign includes `business_feedback_count` and, when available,
`business_feedback_reasons`. A conversation vote can carry one of the five
[rating categories](BUSINESS_CANARY.md#submit-one-vote-per-run). Unclassified
ratings count toward the total. Three additional categories come from
briefing reviews. Manual campaigns omit both fields from the architect
request. Later generations and replacement workers use the same counts.

The [frozen categories](../api/evolution/business_feedback.go) select which
failures the Arena must reproduce. A `wrong_tool` vote supplies no tool
name or arguments. The creator supplies a permitted reproduction and
expected behavior. The business path keeps individual votes, customer
messages, live tool outputs and room or participant identifiers out of
synthesis. The [personal evidence path](../evolution/pipeline/training.go)
also strips business counts before mining or compiling workflows.

The category totals confer no tool grants, score credit or rollout
authority. Inspect the [admission snapshot and trial counters](BUSINESS_CANARY.md#read-the-feedback-snapshot)
separately. Only eligible outcomes in the assigned arms inform the live
comparison. Personal trial tasks cannot supply business traffic.

### Review a live briefing decision

The business server submits the **expected** decision of the original
HUMAN participant on the subscription. Use the same application key,
customer and participant identity. The app must still have business
canary access, the suite must be eligible and include event cases, and
the run must have a recorded enrollment and a completed publication
or suppression. A different customer, another participant, a bot or an
ordinary conversation run is ineligible.

The [scheduler](../scheduler/briefing_review.go) checks the latest suite
outside an experiment and the pinned suite during a business canary.
It enrolls the batch when admitting the run. A briefing may still be
delivered without enrollment. A later opt-in, a new suite or the
[0040 upgrade](UPGRADE_0040.md) cannot enroll that run retroactively.
Use the [event status lookup](BUSINESS_CANARY.md#review-one-briefing-per-batch)
with `include_review: true` to find the shared run ID and check for
`review_state: OPEN`, including for a suppressed batch. Offer one review
per complete batch. Querying status never registers a vote or modifies
the run. The writer verifies eligibility again under the definition lock.

```http
POST /v1/agent-api/runs/{run_id}/briefing-review
X-Lamp-App-Key: <injected by the business server>
X-Lamp-User-ID: customer-42
X-Lamp-Actor-ID: customer-42
X-Lamp-Actor-Type: HUMAN
Content-Type: application/json

{"expected_decision":"suppress"}
```

Use `publish` when a briefing was warranted, even if no message appeared.
Review the run once for the whole coalesced batch. The body has no event
ID, actual outcome, rating or free text. The first submission and identical
retries return `204`. Changing a recorded decision returns `409`.

| Expected | Observed | Aggregate reason for an eligible baseline mismatch |
| --- | --- | --- |
| `suppress` | Published | `false_positive` |
| `publish` | Suppressed | `false_negative` |
| `publish` | Published with `content_verdict: incorrect` | `incorrect_briefing` |

Outside an experiment, a mismatch on the current baseline can contribute
to automatic admission. To report wrong content submit
`{"expected_decision":"publish","content_verdict":"incorrect"}` after
matching the message to its batch. Only a true positive can carry a
content verdict. Omit the field if nobody has checked the copy yet.
During an experiment, a review contributes only to its assigned trial
and cannot start another campaign. All three labels above are derived by the
service. The ordinary `/feedback` endpoint rejects them.

### Reproduce a reviewed error

Admission checks the suite's case types. The [Arena](../evolution/arena/feedback_gate.go)
then checks the baseline on the **training partition of the pinned creator
suite**. Each required category needs at least one matching failure in
three trials on a case. A single case may cover multiple categories.
Personal episodes, held-out cases and fixed controls cannot fill a gap.

| Category in the admitted batch | Qualifying baseline failure |
| --- | --- |
| `wrong_tool` | A required tool call fails the fixture check, or the Agent proposes a call when the case expects none. |
| `incorrect_answer` | The conversation's final answer fails its own grader. |
| `missed_context` | A multi-turn conversation fails the final answer check or an intermediate check at turn 2 or later. |
| `incomplete_task` | A conversation fails a tool fixture, final JSON schema or any intermediate turn check. |
| `false_negative` | The Agent stays silent on a synthetic event that requires publication. |
| `false_positive` | The Agent publishes on a synthetic event that requires silence. |
| `incorrect_briefing` | An event requires publication and the Agent publishes an answer that fails its content check. |

A tool mismatch can cover both `wrong_tool` and `incomplete_task` even
when the answer is correct. Exceeding a step limit alone covers neither.
The multi-turn check is a proxy for context use. It cannot establish
why the Agent missed a particular customer's context.

For **each required conversation category**, the candidate must pass
all three trials on at least one case where the baseline reproduced
that failure. Every check on that case counts. With `incorrect_answer`,
the final-answer failure count cannot increase on any creator training
conversation. With `missed_context`, that per-case limit applies to every
multi-turn training conversation.

For **each reviewed briefing direction**, new automatic campaigns
require all three trials to pass on at least one training case where the
baseline made that decision error. If the baseline missed a required
alert, publishing it with the wrong body fails the repair. A batch with
both directions also needs a full repair on an unwanted-alert case.
All event decisions must still be correct on every training and holdout
trial. Other answer, step and rollout checks remain in force.

A [missing reproduction](../evolution/storage/agent_suite.go) stops
synthesis with `REJECTED`. The reason is `business_feedback_not_reproduced`
if any conversation category is missing, or `briefing_feedback_not_reproduced`
if only briefing directions are missing. Use `diagnosis_summary` to add
distinct synthetic cases and publish a new suite. Votes stay consumed.

For training samples shown to the architect, later generations can see
`final_answer_failures`, `event_decision_failures` or `tool_call_failures`
in the iteration measurement. Each pair counts failed baseline and
candidate attempts. Different checks may fail on the same attempt.
An absent pair means the check was not measured. No case label, response
body, tool argument or holdout result is included in these counts.

From generation two, `samples[].tool_order_failures` counts **trials**
with at least one premature proposal on a sampled, failed staged training
case. The [creator report](CREATOR_EVAL.md#检查同一轮的工具调用顺序) counts
individual proposals in `tool_calls_premature`. Two early proposals in
one trial count once in the architect's pair. For example, `[2,0]`
means two baseline trials and zero candidate trials had an early call.
These trials are a subset of `tool_call_failures`. Missing or extra calls
can still fail the case. The pair omits stage numbers and call details
and is absent for unordered or unmeasured cases.

An unresolved category or a regression still supplies diagnostic counts.
It excludes that candidate from the training Pareto front. On takeover the
worker rechecks the decision against the saved per-trial results.

### Upgrade the feedback gate

The [scheduler](../scheduler/business_evolution.go) pins the rule when
admitting a new automatic campaign. A content error selects
`training_content_v4`. It adds an independent check on every event trial.
The candidate must fully repair the same training case across all three
trials and may not increase the body error count on any training or
holdout case. No holdout result is sent to the architect. For the failed
training examples, `briefing_content_failures` pairs baseline and candidate
counts separately from `event_decision_failures`. An incorrect decision
and a wrong body cannot both count on the same trial. The
[stock scenario](../deploy/tests/creator_content.py) exercises this path.

Without a content error, any reviewed decision mismatch selects
`training_repairs_v3`, retaining all conversation checks for mixed
batches. When only conversation categories need checking, the rule stays
`training_checks_v2`. Slow responses and unclassified votes count toward
admission without adding a reproduction requirement. Manual campaigns
have no business feedback gate.

Follow the [0041 upgrade](UPGRADE_0041.md) and stop writers. Update **every**
`lamp-evolved` worker, control and rollout verifier, and any embedded
workers in `lampd`. Retire old consumers before upgrading
`lamp-scheduler` last. A v1/v2 worker that claims a v3 campaign treats
the unknown marker as an invalid checkpoint and terminates the campaign.
Keep v4-capable readers while v4 campaigns exist. The
[checkpoint reader](../evolution/storage/postgres.go) preserves the
original rules for unmarked campaigns, `training_decisions_v1`, v2 and v3,
including older mixed batches. Older campaigns retain their offline requirements.
The [receipt verifier](../evolution/arena/baseline_restore.go) binds the
rule to the frozen baseline across takeover, approval and promotion.

### Inspect a business trial

The [conversation projection](../evolution/storage/trial.go) reads the
enrolled outcomes, projected ratings and pending inbox together. The
creator and watchdog use the same aggregate. In `trial.feedback`, each
observed [rating category](BUSINESS_CANARY.md#compare-negative-ratings-during-a-trial)
has the same denominator as its arm's overall conversation friction rate.
The statistical gate applies per metric. Reasons absent from both arms
add no test. A still-pending projection blocks promotion. A confirmed
regression can trigger rollback even with pending work.

The projection uses the existing business enrollment and per-run feedback
index. No schema conversion is required. When upgrading, drain older
watchdogs before relying on the additional checks. An older watchdog can
still promote on aggregate rates alone, including during a mixed rollout.

An active business canary with event cases reports
[`trial.briefings`](../evolution/storage/briefings.go). Read these
counts separately from the conversation totals `baseline_runs` and
`candidate_runs`. Both `baseline` and `candidate` contain six integer
counts, including zeros. The four decision counts follow the convention used for
[offline event metrics](CREATOR_EVAL.md#读懂提醒召回率误报率和漏报率).
Group the reviewed runs by the participant's expectation. The pinned
suite determines which groups need at least `min_canary_runs` **in each
arm** before promotion.

| Required by | Reviewed runs per arm | Rate compared across arms |
| --- | --- | --- |
| `requires_publish` | TP + FN | Misses, FN / (TP + FN) |
| `requires_suppress` | TN + FP | False alarms, FP / (TN + FP) |

The [briefing gate](../evolution/rollout/briefings.go) applies the
[rollout policy](../evolution/rollout/watch.go) with its configured
margin and statistical checks separately. A group the suite does not
require can still veto promotion when both arms have evidence. Execution
failures have a separate rate, `failed / (TP + FN + TN + FP + failed)`.
`failed` counts failed and quarantined runs. Canceled runs are excluded.
An unfinished run, missing review or uncertain outcome contributes to
`pending`. Any pending count blocks promotion. A true positive missing a
body verdict also blocks promotion, even with zero pending decisions.
Check both arms using the [content denominator](BUSINESS_CANARY.md#decisions-and-recovery).
Do not infer body quality from the alert decision.

For example, with both groups required and a minimum of 20, a candidate
with 39 reviewed publication cases and one reviewed silence case still
needs 19 silence cases. A mixed suite also needs the conversation gate
to pass. An event-only suite has no minimum conversation sample, but
evidence of a conversation regression can still veto promotion.

## Event briefings and silence

Use [paired synthetic events](CREATOR_EVAL.md#测试该不该提醒) to measure
missed briefings and unnecessary interruptions. Put the subscription
instruction in `prompt`. Encode one synthetic JSON object as the
`event_payload` string (1 to 4096 UTF-8 bytes). Omit `followups`,
`turn_checks`, `tool_calls` and `expect_no_tool_calls` on that case.
Never include customer data or credentials. The configured model
processes the synthetic event.

Upgrade to [schema 0045](UPGRADE_0045.md) before publishing event cases.
Any stored suite version with an event case blocks a downgrade to 0038.
For these cases the split uses the normalized instruction together with
the [canonical event object](../api/evolution/agent_event.go). Two
different statuses can form separate groups under one instruction.
Reordering object keys or changing the case ID, expected decision or
answer keeps the group intact. A synthetic variation alone offers little
evidence of transfer to new business situations.

| Expected behavior | Case settings | Required decision |
| --- | --- | --- |
| Brief the user | Omit `expect_suppressed` or set it to `false`. Supply a nonempty `answer` and the usual grader. | `publish`, then grade the text |
| Stay silent | Set `expect_suppressed` to `true`, supply `"answer": ""` and omit `grader` or use `exact`. | `suppress` |

The isolated trial uses the durable background analysis path. It cannot
read other conversations, mount live tools or send notifications. An
event-only suite needs no tool replay setting. In a mixed suite, the
[replay policy](#tool-replay-policy) still applies to tool cases.

The creator report records the observed `event_decision`. A decision
failure can produce `event_decision_mismatch`. A missing output alone
cannot establish suppression. The [trial driver](../gateway/agenteval/eval_briefing.go)
requires a suppressed terminal state and an empty history, or a completed
run with one committed assistant text message. Any wrong candidate decision
in a training or holdout trial blocks rollout. Correct decisions still
leave the ordinary answer, step and suite checks in effect. Test delivery
in the business application separately.

For a failed training example, the [Arena](../evolution/arena/agent_suite.go)
supplies the instruction, synthetic event and failure counts to the
[training pipeline](../evolution/pipeline/training.go). It withholds the
expected and actual decision, answer key, reply text, `correction` and
holdout examples. Keep private data out of both the instruction and the
event.

## Offline business-tool trials

Use synthetic orders or accounts. Publish the remote tool on the Agent
before including it in a creator suite. For example, one case can check
whether the Agent waits for the order number before looking up a status.

```json
{
  "id": "order-followup",
  "prompt": "Can you check my order?",
  "followups": ["The order number is DEMO-42. Return just the status."],
  "tool_calls": [{
    "turn": 2,
    "name": "order_lookup",
    "arguments": "{\"id\":\"DEMO-42\"}",
    "result": "{\"status\":\"shipped\"}"
  }],
  "answer": "shipped",
  "max_steps": 4
}
```

Each case can declare up to eight single-use calls. Turn 1 is the initial
prompt. Use JSON object strings for arguments and results. The isolated
driver offers the available remote tool schemas and releases a result
only after a matching proposal. The model under test sees that result.
Keep secrets out of it.
The trial never contacts the business service. It measures the Agent's
choice of tool, turn and arguments as well as its final answer. Test
production connectivity and service behavior separately.

To check [read, write and read again in one turn](CREATOR_EVAL.md#检查同一轮的工具调用顺序),
give the three calls `stage` values 1, 2 and 3. Choose independently
for each user turn. Omit `stage` throughout that turn for unordered
matching, or set it on every call. [Stage numbers](../api/evolution/agent_tool_fixture.go)
are integers from 1 to 8, listed from 1 without gaps or decreases.
The [decoder](../api/evolution/agent_suite_decode.go) rejects explicit
zero, null, duplicate keys and aliases such as `Stage`.

Calls in one stage may run in parallel or span model steps. The next
stage requires a **new model step** after all earlier calls succeed.
For example, with stages `1,1,2` the model can propose both reads together.
A write in that same reply gets `no_matching_fixture` even if both reads
finish first. Each tool name and normalized argument pair must be unique
within a stage or unordered turn. Later stages may repeat the same read.
These constraints apply only to offline trials. They do not schedule
production calls.

To [test restraint](CREATOR_EVAL.md#测试何时不应调用工具), set
`"expect_no_tool_calls": true` on a conversation and omit `tool_calls`.
Explicit `false` and `null` are invalid. Keep the usual answer grader
and optional `turn_checks`. For both zero-call and staged cases, the
entire published `remote_tools` catalog of the pinned revision must be
available on every worker. An empty
catalog or a deployment profile that filters out even one tool causes
an error without exposing restricted tools to the model. This keeps a
replacement worker from passing by removing choices. Unordered positive
fixtures still require only the specified tools. Any proposal on a zero-call trial
fails the tool check, even if the call is denied or the final answer passes. The trial
uses the same isolated driver and never dispatches to the live service.

The Arena records one `P` or `F` per trial under the opaque case ID in
`fixture_calls`. Missing, extra, premature or out-of-order calls fail
the check. A baseline mismatch on a creator training case can reproduce
`wrong_tool` or `incomplete_task` under the [same full-case repair rule](#reproduce-a-reviewed-error).
Any candidate tool mismatch blocks rollout, even on an optional or
held-out case. Missing execution evidence makes a trial unusable.
A measured baseline miss contributes diagnostic counts to the failure
description. Candidates with missed
training calls stay in the iteration diagnostics and leave the training
Pareto front. Held-out calls have no effect on that ranking. The architect sees the
training question and any explicit correction. Keep private values out of
these author-visible fields. The worker does not copy fixture arguments,
results or answer keys into synthesis or public campaign receipts.

Removing a required tool in a later Agent revision stops an affected
campaign with `tool_configuration_invalid`. Publish a matching suite for
the new catalog. Omitting `stage` preserves the original unordered
semantics and suite digest. Adding stages [changes the digest](../api/evolution/agent_tool_stage_test.go)
without moving the conversation across partitions. Publish a new suite
version and measure it again.

Upgrade all suite and report consumers, including Runtime, offline workers,
Gateway, BFF and report clients, before publishing cases with `stage`
or `expect_no_tool_calls`. Older Gateway versions omit a measured
`tool_calls_expected` of zero when
forwarding reports. The [BFF](../app/creator_contract_test.go) passes
that response through unchanged. An older Runtime may reject `stage`
when decoding a fixture or compute a different [suite digest](../api/evolution/agent_suite.go)
when it drops `expect_no_tool_calls`. Either error
[fails the job](../gateway/eval_suite_job_worker.go) with `suite_invalid`.
Before a downgrade, stop new submissions for these suites and let
upgraded workers drain queued and running jobs. Keep older Runtime
replicas out of the worker pool until the drain completes.

### State and side effects

Run `go run ./cmd/lamp-eval demo` to compare three traces with the same
answer and matched calls. [Add a private state check](../sdk/README.md#check-the-final-state-and-count-side-effects)
to model the expected records and count each effect. Proposals in a
single step see the same starting state. The grader applies only matched
receipts. Conflicting writes and failed preconditions fail the state check.
Repeated notifications can fail the effects check even when all records
end in the expected state.

The Arena verifies both checks on training and holdout trials, including
restored measurements. A candidate cannot advance with a failed check.
The next iteration can receive paired training failure counts in
`business_state_failures` and `business_effects_failures`. The ledger stays
out of model input. In a business canary, a pinned state check also
[requires live application receipts](BUSINESS_CANARY.md#verify-business-outcomes).
Upgrade Gateway, Runtime, evolution workers and clients together before
using this field. Keep upgraded workers in place until all affected
campaigns and evaluation jobs finish.

### Tool replay policy

Any suite with a tool check, including a zero-call case or a check
confined to the holdout, requires a replay policy. Set
`durable.tool_continuation_mode` to `checkpoint` or
`disabled` on both Runtime and standalone `lamp-evolved` using the
[writer and key matrix](RUN_CHECKPOINTS.md#align-tool-trials-with-runtime).
Embedded `lampd` derives the effective mode. A standalone worker without
a declaration fails the campaign with `tool_replay_not_configured` before
synthesis. Text-only suites and creator evaluations remain available.

Both modes execute each tool turn through its own trial's durable queue.
Private state replay in `checkpoint` mode uses a fresh key for each
episode. Keep production keys off the offline worker. The
[creator report](CREATOR_EVAL.md#工具续接回执) counts reconstructed batches.
These counts have no role in grading or rollout.

The first committed candidate batch pins `durable-v1/checkpoint` or
`durable-v1/disabled` in the private campaign policy. The baseline cache,
baseline digest and Arena receipts bind that choice. A replacement worker
fails with `tool_replay_policy_changed` if its mode differs or an existing
batch lacks the marker. Approval and trial start recheck compatibility.
The rollout monitor stops an active canary if the policy changes or
becomes unavailable. Finish or stop tool campaigns before switching
modes, then start a fresh campaign to measure both arms again.

## Intermediate replies

A correct final answer can hide a bad promise or a premature decision.
Add `turn_checks` to a creator case to grade specific earlier replies. A
turn is one user message followed by the assistant's answer, including
any tool calls. The last turn always uses the case's own `answer`.

Only the grader sees these extra answer keys. The evaluation driver
returns the intermediate replies in memory and the runner discards them
before recording a report. The Arena keeps pass or fail evidence for
each checked turn and trial. Missing evidence blocks approval. A failed
check blocks rollout even when the case is optional or held out.

For training cases the architect can see `turn_failures`. For example,
`{"1":[3,0],"2":[3,3]}` means the candidate fixed all three first-turn
attempts and still failed all three second-turn attempts. These counts
exclude holdout conversations. Changing the expected replies changes
the suite digest and preserves the split by conversation.

## Structured replies

Use `grader: "json_schema"` when an application needs a fixed response
shape but allows variation in the values. The [routing example](CREATOR_EVAL.md#检查结构化回答)
checks the category with a case-sensitive `const` and leaves room for a
short summary. An enum of every possible category would also accept a
wrong routing choice. A length check cannot verify the summary's accuracy.

The private `answer` string holds a closed object schema of up to 4096
UTF-8 bytes. The [Agent API](../api/openapi/v1/agent-api.yaml) defines the
supported subset under `AgentSuiteSchemaGrading`. The rule is applied
after inference. Describe the required response format in the user task
or Agent instructions. Publishing a different rule changes the suite
digest and leaves the conversation partition intact.

For a final reply the [Arena](../evolution/arena/fixture_checks.go)
records one `P` or `F` per trial under the opaque case ID in
`json_schema_checks`. Missing evidence invalidates the comparison.
Every candidate trial must meet the schema on both training and holdout
cases, including optional cases. A better average score cannot compensate
for a broken output contract. A case
requiring a published briefing also needs a conforming body. Silence
on that case fails both the decision and the output check. A case
requiring silence keeps its empty answer and `exact` grading.

For a sampled training failure, the [next round](../evolution/pipeline/iteration.go)
can include `"json_schema_failures": [2, 0]`. In that example two baseline
replies and zero candidate replies failed the final schema check. The
case may still fail on an earlier turn. These counts exclude holdout
cases and carry no schema text or model output.

Use the creator job's `json_schema_matched` boolean to diagnose a
graded final reply even when a tool or step failure takes precedence
in `error_code`. A true value alone cannot pass the other gates.
Schemas on earlier replies use the existing [turn checks](#intermediate-replies)
and their per-turn evidence. They do not populate the final verdict.

## Independent controls

Only targeted training measurements influence the per-candidate iteration
statistics and Pareto ranking. Holdout cases, fixed anchors, security scores, weighted
suite verdicts, grader text and rollout decisions remain outside the
feedback. A small allowlist of static mutation failures can explain an
invalid proposal. Free-text rejection history is discarded. Frozen
specialist benchmarks do not provide the targeted training matrix.

The Arena groups the prompt and ordered user follow-ups after case and
whitespace normalization. It hashes that conversation to assign whole groups.
Changing case IDs, the final answer or a grader cannot move a conversation
between training and holdout. Separate grading rules still count as separate
checks. Revising an expected answer invalidates the previous measurement.

Personal evidence retains its four-row threshold for reserving a holdout.
At and above that threshold, a single repeated conversation cannot provide
an independent test. The creator and personal sets are partitioned separately.
A conversation that crosses those two boundaries stops the comparison.
Whenever a holdout exists, personal observations omit recent chat history.
New personal receipts bind the exact campaign, Agent, baseline and candidate
revisions even for one to three examples. Such small personal sets still
provide no independent estimate of generalization.

Selection still requires the applicable quality gain, cost, latency,
holdout, fixed-suite, execution and security checks. A training Pareto
position has no authority to grant rollout. The worker preserves the
existing human approval and canary policy.

## Bounded work and recovery

A round uses at most one architect completion per attempt and may reserve
slots for verified browser workflows. The worker compares the materialized
prompt, tool descriptions, skill mounts and tunable harness limits against
the baseline and earlier candidates in the same campaign. An exact repeat
uses a slot with reason `duplicate_candidate` and gets no new version or
Arena trials. A semantically similar rewrite can still be different. Skill
construction and validation can occur before this check.

The worker rebuilds feedback from durable scores after a lease change.
Committed proposals and scores are reused. Work lost before its checkpoint
may repeat. For a creator suite, a new worker restores the baseline from
complete score receipts when available. Otherwise a fresh generation may
need a new measurement. The baseline cache is process-local. Token totals in
the feedback cover the targeted episodes, excluding synthesis, the fixed
controls and any work lost before commit.

The first committed proposal batch pins `conversation-v1` in the private
campaign policy. A worker resuming an older unmarked batch keeps the original
ID ordering, even when no candidate was scored yet. It rejects unknown
versions and historical splits with a conversation on both sides. Previously
exposed cases cannot become independent by changing their assignment during
recovery. Legacy mixed campaigns that exposed adjacent personal history
require a fresh campaign. When upgrading a worker fleet, drain older workers
before admitting campaigns with the new partition.

## Verification

Run `go test -race ./evolution/... ./internal/evolved ./api/evolution/...`
and `make evolution-e2e` with the disposable integration dependencies.
Use `make platform-e2e` for the [business feedback checks](../deploy/tests/creator_feedback.py)
against the public API, campaign views and captured architect requests.
`TestIterateFromFailedTrialsAfterTakeover` runs two generations through the
worker, real mutator and Arena against deterministic inference fixtures.
It interrupts the first score acknowledgement, checks the next provider
request and verifies a measured repair and a rejected duplicate. This
exercise tests the control flow. Measure transfer to new tasks separately
before attributing a gain to a deployed model.

With `LAMP_TEST_POSTGRES_DSN` pointing at an isolated integration database,
`TestPostgresToolFixtureRecoveryAndApproval` exercises the real gateway
trial driver with deterministic inference. All three revisions return
identical correct text. The baseline skips the tool, the first candidate
uses wrong arguments and the second receives the declared result. The test
replaces the worker after its first score and checks that missing holdout
proof blocks approval and causes rollback at promotion.
