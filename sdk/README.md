# LampOS SDKs

Use [TypeScript](typescript) or [Python](python) with the public Gateway. `LamposClient` handles personal sessions and creator actions. `LamposBusinessClient` is for trusted backends. The clients consume the neutral Agent API event stream. The browser BFF has a separate API and cursor.

See the [business integration guide](../examples/business-sdk) for developer and operator credentials, idempotent messages, group participants, signed callbacks and a runnable local inbox.

## Correcting personal memories

Use the personal client to find an active entry by source title. The result
includes an opaque revision for the version you reviewed. For example, after
confirming the selected item belongs to the right project, a Python client can
save a change and check its source history.

```python
matches = client.list_memories(source_title="Project roadmap")["items"]
item, = matches
updated = client.correct_memory(item["id"], item["revision"], "Launch moves to May.")
history = client.list_memories(source_title="Project roadmap", history=True)
```

TypeScript uses `listMemories({ sourceTitle: "Project roadmap" })` and
`correctMemory(item.id, item.revision, fact)`. On HTTP 409, reload the entry
before deciding whether to retry. The previous sources stay with the previous
version. To forget a specific corrected version, use
`forget_memory(old_id, history=True)` or `forgetMemory(oldId, { history: true })`.
Calling either method without the history option targets an active version.

## Business PaaS capabilities

`LamposBusinessClient` supports the full authenticated `/v1/agent-api/...` surface with `X-Lamp-App-Key` + `X-Lamp-User-ID` (or a service bearer token):

- **Multimodal & artifacts**: `upload_attachment` / `uploadAttachment`, `upload_artifact` / `uploadArtifact`, `get_artifact` / `getArtifact`, `get_artifact_access` / `getArtifactAccess`, and `download_artifact` / `downloadArtifact` (validates signed download URLs against the Gateway origin and refuses redirects). `send_agent_message` and `send_message` accept optional `attachment_ids` / `attachmentIds` and `canvas_selection` / `canvasSelection`.
- **Collaborative canvas**: `get_canvas` / `getCanvas`, `update_canvas` / `updateCanvas` (sends `If-Match: "{expected_revision}"` and `expected_revision`), and `list_canvas_revisions` / `listCanvasRevisions`.
- **Scoped user memory**: `get_core_memory` / `getCoreMemory`, `update_core_memory` / `updateCoreMemory`, `list_memories` / `listMemories`, `create_memory` / `createMemory` (defaults `scope` to `AGENT_SCOPED` when `agent_id` is set and `USER_GLOBAL` otherwise; accepts `FACT`, `SEMANTIC`, or `PROCEDURAL`), `delete_memory` / `deleteMemory`, and `list_memory_evidence` / `listMemoryEvidence`.
- **Event triggers**: `create_event_trigger` / `createEventTrigger` accepts optional `context_mode` / `contextMode` (`ISOLATED` or `SESSION_MEMORY`).
- **Session-bound calls**: `start_call` / `startCall` (normalizes `voice`/`audio` to `VOICE_ONLY` and `video` to `VIDEO_CALL`) and `end_call` / `endCall`.
- **Plan, steer, queue, HITL, previews & sandbox**: `get_session_plan` / `getSessionPlan`, `steer_session` / `steerSession` (auto-generates a UUID `Idempotency-Key` when omitted), `list_queue` / `listQueue`, `decide_hitl` / `decideHitl`, `open_preview` / `openPreview`, `computer_status` / `computerStatus`, `start_computer` / `startComputer`, `stop_computer` / `stopComputer`, `pause_computer` / `pauseComputer`, `view_computer` / `viewComputer`, `takeover_computer` / `takeoverComputer`, and `release_computer_lease` / `releaseComputerLease`.

## Create, test and call a private Agent

The [order desk walkthrough](../examples/business-sdk/creator_loop.py) uses a real Gateway and synthetic customer data. It needs Python 3.10+, your personal creator bearer, PostgreSQL, Runtime, Scheduler and the evolution service. Use a disposable workspace. It creates a new private Agent on each invocation and can incur model charges.

Set `LAMP_GATEWAY` to your trusted Gateway origin, without a path. Supply `LAMP_CREATOR_TOKEN` from your secret manager. Keep both the personal bearer and developer key out of browser code and shell history. Run from the repository root.

```sh
python -m pip install ./sdk/python
python examples/business-sdk/creator_loop.py --suggest
```

1. The script creates a private order desk Agent with no tools and tests it against three creator-authored cases. One case has a second turn. The script prints case statuses and estimated model costs when available. It stops if the evaluation fails or includes execution errors.
2. A temporary developer app sends a synthetic parcel question. The script reads the final answer from SSE and confirms the run status. To rate it negatively, enter one of the [five reason codes](#give-feedback-without-copying-conversations) or type `yes` for an unclassified vote. Press Enter to skip. The script revokes the app after the turn.
3. With `--suggest`, the creator enables prompt-only `SUGGEST_ONLY` evolution and requests a campaign pinned to that exact suite. Without it, the walkthrough ends after revocation. Either way the private Agent, evaluation and session records remain. The script never approves a candidate.

The walkthrough intentionally separates a customer rating from the creator's manual request. For a no-account test on disposable infrastructure, [verify the creator workflow](#verify-the-creator-workflow). The [TypeScript guide](typescript/README.md#publish-and-evaluate-a-private-agent) shows the corresponding calls.

### Grade structured handoffs

With the same creator settings, run `python examples/business-sdk/creator_loop.py --structured`. It creates a separate private support Agent and runs the [four two-turn tickets](../examples/business-sdk/support_router.json) used in the platform integration test. The first reply must be a draft. Each final reply must choose the expected queue and supply a short title. The title can vary between runs.

Read `json_schema_matched` for the final record and `failed_turns` for earlier replies. Either can fail independently. Only the example backend decides how to [preview the result](../examples/business-sdk/README.md#preview-a-structured-ticket). Add `--suggest` to request a prompt-only campaign using this exact suite. The evolution service may stop without proposing changes if the baseline has no eligible training failures.

### Read the campaign correctly

| Field | How to use it |
| --- | --- |
| `suite.diagnostic_only` | True means only one distinct conversation is available. Baseline grading still works. To compare a candidate, vary the prompt, follow-up sequence or synthetic event content. Changing only the case ID, grader, expected action or formatting of the same event does not create a holdout. |
| `campaign.agent_suite` | Optional immutable reference to the chosen suite, including `diagnostic_only`. Verify the version and digest before acting. A successful diagnostic ends with `REJECTED`, reason `creator_suite_requires_two_distinct_conversations`, a `diagnosis_summary` and no candidate. |
| `campaign.business_feedback_count` | A snapshot of eligible negative ratings, briefing decision errors and incorrect briefs consumed at admission, from 0 to 64. The walkthrough's manual campaign reports zero even when you submitted feedback. This value cannot tell you the total ratings or pending backlog. |
| `campaign.business_feedback_reasons` | Optional category counts for that same snapshot. Subtract their sum from `business_feedback_count` for the unclassified count. For example, a total of 3 with `{"incorrect_answer": 1, "missed_context": 1}` includes one unclassified vote. An absent map means all votes were unclassified. |

To use live feedback, a creator must deliberately provision a persistent developer app with `canary_enabled=True` in Python or `{ canaryEnabled: true }` in TypeScript. This also opts eligible traffic into future approved rollouts. Only one active app per Agent may opt in. Keep the key in a backend secret store. Never use a browser credential here.

With an enabled policy and an eligible suite, Scheduler can open a campaign when distinct eligible runs on the current revision reach `signal_threshold` negative ratings, briefing decision errors or incorrect briefs (default 3). A repeated review on the same run counts once. A business-feedback campaign requires no active campaign and a 24-hour interval since the prior feedback-driven admission for that app and Agent. The scheduler consumes at most 64 qualifying signals. The learning material comes from the creator's suite. Customer messages do not become evaluation prompts. To observe this path, poll `list_evolution_campaigns` or `listEvolutionCampaigns` without sending a manual trigger.

## Confirm a call handoff

Use the signed-in owner's `LamposClient` and two existing personal
sessions. The source is a final user turn in active primary history.
The proposed task is separate from the transcript. The target must
still be installed and accessible. See [Call handoffs](../docs/CALL_HANDOFF.md).

Preview the task in Python.

```python
preview = client.preview_call_handoff({
    "source_session_id": event["session_id"], "source_event_id": event["id"],
    "source_seq_no": event["seq_no"], "session_id": target_session_id,
    "text": "Prepare three questions for the sales review.",
})
```

The TypeScript request uses the same field names.

```ts
const preview = await client.previewCallHandoff({
  source_session_id: event.session_id, source_event_id: event.id,
  source_seq_no: event.seq_no, session_id: targetSessionId,
  text: "Prepare three questions for the sales review.",
});
```

Show `source_transcript`, `text`, the destination session, `agent_id` and
`agent_version`. Omit `edge_read` to keep device access off. If the owner
selected a file, include its exact `device_id`, `mount_id` and relative
`path` under `edge_read` in the preview and display all three. Keep the
preview and its `action_hash` together. Stop here if the owner declines.

Only the approval handler should submit the reviewed preview with the
hash from that same decision. Do not replace it with a fresh preview.

```python
admitted = client.confirm_call_handoff(preview, expected_action_hash=approved_hash)
latest = client.get_call_handoff(admitted["run_id"], expected_action_hash=approved_hash)
```

```ts
const admitted = await client.confirmCallHandoff(preview, approvedHash);
const latest = await client.getCallHandoff(admitted.run_id, { expectedActionHash: approvedHash });
```

On a lost response, repeating the identical confirmation returns the same
run. For `COMPLETED`, match both `result_seq_no` and `result_event_id` to
the assistant's event in the target history. Check any promised file separately.

## Download an authorized file

Use the personal client with the trusted Gateway origin. Pass the session
and artifact IDs from the selected file. If you have its original size or
SHA-256, pin them as an additional check.

```python
file = client.download_artifact(session_id, artifact_id,
                                expected_sha256=known_digest, expected_size=known_size)
```

```ts
const file = await client.downloadArtifact(sessionId, artifactId, {
  expectedSha256: knownDigest, expectedSize: knownSize,
});
```

For a saved call, pass the full history event and the `uri` of the
selected entry in its `media` list to `client.download_call_media(event, uri)`
or `await client.downloadCallMedia(event, uri)`. The SDK binds the request
to that session, call, turn, role and event sequence.

Both downloads reject redirects and verify the file name, type, byte
count and SHA-256 before returning `file.data` in memory. No file is
written automatically. Each client allows two concurrent transfers. The
limits are 128 MiB for a conversation file and 6 MiB for a call recording
or frame. Lower the limit with `max_bytes` or `maxBytes`. TypeScript also
accepts an `AbortSignal` in `signal`. Start a new download after an interruption.
See [File delivery](../docs/FILE_DELIVERY.md) for supported formats.

## Review calendar changes

Use a personal `LamposClient` and a top-level personal session. Check for
`pulse_calendar_prep` and [connect the same primary calendar twice](../docs/LUMI_CALENDAR.md).
Only the read-only connection runs in the background. The second connection is for
a specific preparation block after the owner reviews and approves it.

Both clients accept the same JSON schedule. Supply the session, Agent and connection IDs
from your deployment. Keep `operation_id` stable when retrying creation.

```python
spec = {
    "session_id": session_id, "agent_id": agent_id, "operation_id": "calendar-prep-v1",
    "kind": "CRON", "cron": "*/15 * * * *", "timezone": "UTC",
    "instruction": "Check meeting changes.",
    "snapshot": {
        "kind": "google_calendar_prep",
        "connection_id": read_id, "prep_connection_id": approval_id,
    },
}
trigger = client.create_calendar_prep_trigger(spec)
pending = client.list_inbox(status="PENDING_APPROVAL")["items"]
```

```ts
import { isCalendarPrepItem } from "@lampos/sdk";

const trigger = await client.createCalendarPrepTrigger(spec);
const { items: pending } = await client.listInbox({ status: "PENDING_APPROVAL" });
const proposals = pending.filter(isCalendarPrepItem);
```

The first scan establishes the baseline. For a `calendar_prep` item, show the account label
and the proposed UTC interval in `draft_payload`. After confirmation, pass the reviewed
`item_id` and `action_hash` to `approve_inbox_item` or `approveInboxItem`. Reuse the same
idempotency key for retries. Look up the approved item again. `VERIFIED` confirms the
block exists. Check the calendar before acting on an `UNCERTAIN` result.

Use `get_calendar_prep_trigger` or `getCalendarPrepTrigger` to check the schedule.
If `pause_reason` is `CONNECTION_UNAVAILABLE`, the trigger stays `ACTIVE` without a next
fire time. Reconnect, update the IDs in the original spec and call `replace_calendar_prep_trigger`
or `replaceCalendarPrepTrigger` with the latest revision. To stop, use
`cancel_calendar_prep_trigger` or `cancelCalendarPrepTrigger` with that trigger's current revision.

### Read personal inbox metrics

When `proactive_inbox_metrics` is available, call `client.get_inbox_metrics()` in Python
or `await client.getInboxMetrics()` in TypeScript. The response counts items created
in the last 720 hours across all accessible personal sessions, including earlier inbox pages.

`adoption_rate` divides approvals by explicit decisions. It excludes reports, pending
proposals and expirations. `verified_rate` divides verified calendar actions by
`calendar_approved - queued`. Stale, uncertain and failed outcomes count in that denominator.
`conflicts` is part of `stale`. Both rates range from 0 to 1. Show an empty rate as
“No samples” when the API returns `null`.

## Subscribe to business events

Use the [Python](python/README.md#subscribe-to-business-events) or [TypeScript](typescript/README.md#subscribe-to-business-events) business client on your server. For example, your order service can push delivery updates to a customer's Agent and check later for a brief about a delay. This requires PostgreSQL, Scheduler, Runtime and a persistent developer app. Keep the app key on the backend.

1. Use the same app, bound Agent and authenticated `HUMAN` participant who already sent a message in a `DIRECT` room. Take `session_id` from that message receipt. Save a unique `operation_id` before creating an `EVENT_STREAM`. Retry the same operation with the same specification.
2. Save the trigger's `id` and `revision`. Send ordinary JSON objects from your backend. Treat the payload as untrusted data, keep credentials out of it and set the instruction separately. The full event request must fit in 64 KiB. Managed streams do not accept webhook signatures, adapters or snapshots.
3. Supply a stable `external_event_id` per event and pin `trigger_revision`. The 202 receipt acknowledges buffering or deduplication. Reuse the same serialized payload on retries, preferably through the same SDK. A reused ID with different content conflicts (409). If the revision changed (412), check the subscription before deciding whether to retry.
4. Scheduler can batch events. The Agent can produce a brief or remain silent. Managed events have no conversation history, tools or external writes. Read committed messages marked `proactive: true` in session history and handle delivery to your customer. `personal_pulse` specifically marks personal briefings. Advance your history cursor using the last processed `seq_no`, including ordinary events.
5. To change a managed subscription, cancel it using the reviewed revision and create another with a fresh operation ID. The SDK checks the trigger type and sends your revision in `If-Match`. Cancellation discards pending buffered events.

### Review one event batch

Use the same managed app key and original human participant to look up an event by trigger ID and `external_event_id`. The [Python](python/README.md#review-a-briefing) and [TypeScript](typescript/README.md#review-a-briefing) clients return a `BusinessEventStatus`. Poll with backoff and a deadline.

Request `include_review=True` in Python or `{ includeReview: true }` in TypeScript to decide whether to show a review control. The default request omits this option. When requested, `COMPLETED` and `COMPLETED_SUPPRESSED` batches include a `review_state`. All other statuses omit it. The lookup never returns the human's expected decision.

| Review state | Action in the business backend |
| --- | --- |
| `OPEN` | Offer one review for the batch. The server rechecks eligibility at submission. |
| `REVIEWED` | The decision is recorded. Keep track of any outstanding content assessment in the business backend. |
| `CLOSED` | The review window has ended. |
| `INELIGIBLE` | The batch does not qualify for a review. |

Treat a missing requested state on a completed batch as a protocol error. Both SDKs return `invalid_response` for inconsistent receipts, including an unexpected review state, an unknown run status or a batch size outside 1–32. Update the Gateway before enabling this option on older deployments.

- `BUFFERED` has no run yet. `CANCELED` without a run means the events were discarded before dispatch. After dispatch, `run_id` and `batch_size` accompany the run status, including cancellation. Several receipts can refer to one run.
- The operator must opt the developer app into business canaries and publish an eligible event suite. For an enrolled run ending in `COMPLETED` or `COMPLETED_SUPPRESSED`, collect the human's judgment for the **whole batch**. Submit `publish` if the Agent should have alerted, or `suppress` if it should have stayed quiet. Never infer the expected decision from the actual outcome. Deduplicate reviews by run ID. A retry with the same judgment returns 204. A change conflicts with 409.
- If the human expected a publication and the Agent published one, ask whether its content was `correct` or `incorrect`. Submit `content_verdict` with the decision or add it once while authorized. Retry with the same decision and verdict or with the same decision alone. Both preserve the verdict. Changing it conflicts with 409. A verdict with expected silence is invalid (400). A verdict on an actually suppressed run conflicts with 409. The review state stays `REVIEWED` after content assessment.
- The Gateway derives `false_positive` for an unwanted brief, `false_negative` for a missed alert and `incorrect_briefing` for a needed brief with wrong content. Outside a trial these signals can contribute to automatic campaign admission. Use `BUSINESS_FEEDBACK_REASONS` or `businessFeedbackReasons` for aggregate reporting. The five ordinary rating choices remain unchanged.
- For each briefing error category that triggered an automatic campaign, the candidate must fix a matching training case. A false positive requires a baseline publication when silence was expected. A false negative requires baseline silence when publication was expected. For `incorrect_briefing`, the baseline must publish an expected brief and fail its content check. The candidate must pass the entire same case in all three attempts, including publication and the content check when required.
- During a business canary the review belongs only to that trial. Optional `campaign.trial.briefings` reports separate `baseline` and `candidate` counts. Each arm separates `pending` reviews and `failed` executions from the four reviewed outcomes. Canceled runs are excluded. `requires_publish` and `requires_suppress` identify which expectations need evidence in both arms. These are live reviews, separate from synthetic evaluation metrics.
- For each arm, compute pending content reviews as `true_positives - content_correct - content_incorrect`, treating omitted content counts as zero. Any unassessed true positive blocks promotion. The content error rate is reviewed separately from missed alerts and unwanted publications.

## Verify both clients

Use the repository Go toolchain, Node.js 24 for the built-in WebSocket client and Python 3.12 in a virtual environment. Run the following from the repository root.

```sh
npm ci --prefix sdk/typescript
python -m pip install -r sdk/requirements-test.txt
python sdk/test_contracts.py
```

The suite validates shared request and response examples against OpenAPI. It compares every Agent API route with the public Gateway, including authorization schemes, parameters, bodies, responses and unique operation IDs. Then it builds a disposable `lampd` and runs both client suites. Supply `--lampd /path/to/lampd` to test an existing local build. All services bind to loopback and use temporary storage. No external model account, API key, SQL service or browser is required.

Each client exercises login, refresh, run admission, an interactive question, edited canvas approval, stream resumption, a timeline branch, stale revision rejection, conversation rewind, memory search and connector discovery. A local WebSocket call sends synthetic PCM to the scripted voice provider. Each client reads the saved recording, confirms a task from its final transcript and checks the resulting assistant event. It also verifies a multi-part CSV download and denial for another owner.

The suite creates and publishes an Agent, signs in as an external participant, appends passive group context, verifies duplicate and conflicting messages, reads the answer, submits feedback and authenticates a retried webhook. The local receiver returns 503 on the first attempt. All model traffic stays on loopback.

For faster offline checks, run `npm test` in `sdk/typescript` or `python -m unittest discover -s tests` in `sdk/python`. These skip the live Gateway checks.

To test a Gateway upgrade with the released v1.3.0 Python and TypeScript clients, run `python sdk/test_compatibility.py` with the release tag available locally. See the [SDK compatibility matrix](../docs/SDK_COMPATIBILITY.md) for prerequisites, covered operations and upgrade order.

## Verify the creator workflow

On Linux, provide disposable PostgreSQL with the required extensions and database creation privileges, Valkey and a local `psql` client. Set `LAMP_TEST_POSTGRES_DSN` and `LAMP_TEST_VALKEY_ADDR` as for the repository's evolution tests. If PostgreSQL runs in Docker, `LAMP_TEST_PG_CONTAINER` can select the container's `psql` instead. Install the SDK test dependencies above and run from the repository root.

```sh
python sdk/test_creator_stack.py
```

The test uses the repository's [five-process fixture](../deploy/tests/phase19_setup.py), a temporary database and a local inference endpoint. Both clients publish a private Agent, reject stale revisions, publish and replay a versioned evaluation suite and check non-owner access. The test checks grades, token totals and estimated costs under a fixed test tariff. It also checks that private grading and correction markers stay out of the tested model's requests and cancels a second job twice. Both clients create, call, rotate and revoke a developer application, configure suggestion-only evolution and check that the admitted campaign references the exact suite.

The Python walkthrough runs end to end. A separate opt-in test submits two classified votes and one unclassified vote on three runs. It checks that retries count once, a conflicting category returns 409, malformed categories return 400 and the campaign records the expected counts at a threshold of three. Promotion and rollback have their own evolution gates.

## Version and retry rules

- Reading a specific Agent version checks the current revision. A stale read returns 409. Publishing sends the expected revision in `If-Match`. A stale publication or app mutation returns 412.
- Suite publication starts at expected version zero. Save a lowercase UUID per logical suite publication, evaluation job and evolution trigger. Reuse each UUID only for retries of its original request. Jobs pin the published Agent version and suite digest. Check `passed`, `failed`, `errors` and each case even when the job is `COMPLETED`.
- Use a suite reference with an evolution trigger to reject intervening publications. Without an explicit reference the platform selects the latest eligible suite. A `trial.business_traffic` campaign uses actual human business runs. Do not invoke `start-trial` for those campaigns. When `trial.enrollment_closed_at` appears, new requests run on the baseline outside the trial. Continue reporting earlier results until the decision. See [settlement and deadlines](../docs/BUSINESS_CANARY.md#finish-a-trial-under-continuous-traffic).
- Creator credentials stay separate from runtime app credentials. The SDK generates app keys locally and transmits their SHA-256 digests. Secret values are available only on the newly created or rotated grant. Never log, serialize or embed the grant in a browser bundle.

## Recover an evaluation job

Persist the Agent ID, published Agent version, suite version and SHA-256 digest, and operation UUID **before** calling `creator.start_eval_job` or `creator.startEvalJob`. Save the returned `job_id`. After a timeout without a receipt, submit the identical request with the saved operation UUID. Changing its inputs can return 409. If a receipt exists, resume with `get_eval_job` or `getEvalJob`. The list endpoint only includes summaries of the most recent 50 jobs.

| Observation | Action |
| --- | --- |
| `QUEUED` or `RUNNING` | Poll the same job with backoff up to a deadline. An expired client deadline leaves the server job active. Case results represent the committed prefix. |
| `COMPLETED` | Require `completed == total` and inspect all grades. `FAILED` on a case means the answer failed a check. `ERROR` denotes a trial error such as `quota_exceeded`. Check limits before a new run. Missing token fields mean usage was unavailable. |
| Job `FAILED` | Inspect `failure_code`. For `agent_changed`, fetch the current Agent, review the changed version and choose whether to start a new job with a fresh UUID. Never silently change the baseline. |
| Cancellation | Call `cancel_eval_job` or `cancelEvalJob` with the job ID. Repeated cancellation of a canceled job succeeds. A 409 can mean completion won the race. Read the final status. |

### Compare inference settings

The creator job detail returns an optional `reasoning_effort` on each `EvalCaseResult`. The field describes the explicit setting shared by successful requests to one model. Both SDKs expose `EvalReasoningEffort` with values `none`, `minimal`, `low`, `medium`, `high` and `xhigh`. Read it with `row.get("reasoning_effort")` in Python or `row.reasoning_effort` in TypeScript. It is a result field and cannot override model routing.

With a known model and no explicit effort, the response can include `model` alone. Older services can omit the setting too. An omitted effort is unknown, whereas the string `none` is an explicit setting. An unknown model or a change of model or effort within one case leaves both fields absent. The [comparison CLI](../examples/business-sdk/README.md#compare-two-published-revisions) rejects missing model IDs, changed efforts and one-sided effort reporting. It flags cases with no effort reported on either side.

## Give feedback without copying conversations

Use the initiating participant's authenticated `LamposClient` or `LamposBusinessClient` after an explicit negative rating. Both clients record one vote per run. If the user skips the rating, make no call. If they rate negatively without choosing a category, call `negative_feedback(run_id)` or `negativeFeedback(runId)`. To submit a category, use `negative_feedback(run_id, reason="missed_context")` or `await client.negativeFeedback(runId, "missed_context")`.

| User selection | Exact reason code |
| --- | --- |
| The answer was incorrect | `incorrect_answer` |
| The Agent chose the wrong tool | `wrong_tool` |
| The Agent missed earlier context | `missed_context` |
| The task was left unfinished | `incomplete_task` |
| The response took too long | `slow_response` |

Use the exported `FEEDBACK_REASONS` tuple in Python or `feedbackReasons` array in TypeScript to populate a picker. The SDK rejects empty strings, free text and explicit `None` or `null` before sending. The Gateway rejects those wire values with HTTP 400.

**The first accepted rating fixes the category.** After a timeout, retry the same run with the original reason and identity. Repeating or omitting that reason returns HTTP 204 without changing the vote. Changing it, including adding a reason to an unclassified vote, returns HTTP 409. Treat that as a conflict and keep the original rating. See [campaign counts](#read-the-campaign-correctly) for how eligible ratings contribute to an automatic campaign.

Keep transcripts, customer data and credentials out of evaluation fixtures. A creator can publish a sanitized, reproducible prompt and a separate reference answer in a new suite revision.

The optional `EvalCase.correction` is a creator-authored hint of up to 1,024 UTF-8 bytes. For example, “Preserve the requested capitalization” is enough. It changes the suite digest. The tested Agent receives the prompt and any follow-up turns. During evolution, a failed training case can contribute its correction to the mutation model. Held-out cases and the `answer` field stay out of this training input. Never put the answer or sensitive data in the correction. Treat case output as untrusted text, including when reviewing a failed run.

## Grade business events

Before enabling a live subscription, use a creator evaluation suite to check both missed alerts and unwanted interruptions. The following two `EvalCase` objects use the same instruction with different synthetic events. Use the array as the cases argument to `publish_eval_suite` or `publishEvalSuite`. No live subscription or delivery is needed.

```json
[
  {
    "id": "late", "prompt": "Report the order ID only if delivery is delayed. Otherwise stay silent.",
    "event_payload": "{\"order\":\"R-78\",\"state\":\"DELAYED\"}", "answer": "R-78"
  },
  {
    "id": "on-time", "prompt": "Report the order ID only if delivery is delayed. Otherwise stay silent.",
    "event_payload": "{\"order\":\"R-79\",\"state\":\"ON_TIME\"}", "expect_suppressed": true, "answer": ""
  }
]
```

- Put the fixed instruction in `prompt`. Encode the untrusted event in `event_payload` as a JSON object **string** of 1–4,096 UTF-8 bytes. The server rejects duplicate keys, invalid Unicode, nesting beyond 32 levels and normalized payloads exceeding the same limit. Keep sensitive data out of the examples. The model receives the payload during evaluation.
- Omit `followups`, `turn_checks`, `tool_calls` and `expect_no_tool_calls` on event cases. The default expectation is publication with the usual answer grader. Set `expect_suppressed: true` to require silence, pass `answer: ""` and either omit `grader` or set it to `exact`.
- On the completed job, `event_decision` records the observed `publish` or `suppress` action. A missing field does not establish silence. The wrong action can report `event_decision_mismatch`. A published brief can still fail its text check. The [comparison report](../examples/business-sdk#compare-two-published-revisions) measures these separately.

### Compare event metrics

Job creation, idempotent replay and detail reads can return `event_metrics` for suites with event cases. List summaries, ordinary suites and older servers omit it. Use a detail read for each revision before comparing.

| Expected | Published | Suppressed |
| --- | --- | --- |
| Alert | `true_positives` | `false_negatives` (missed alerts) |
| Silence | `false_positives` (unwanted alerts) | `true_negatives` |

The four counts plus `pending`, `errors` and `unknown` sum to the number of event cases, `total`. Pending includes unfinished cases on a stopped job. Errors indicate failed execution. Unknown covers missing or contradictory decision evidence. Only the four measured outcomes enter the rates, including a correct decision with incorrect wording. Recall and miss rate divide correct and missed alerts by expected alerts. False-positive rate divides unwanted alerts by expected silences. A zero denominator yields explicit `null`.

Call `compare_event_metrics(baseline, candidate)` in Python or `compareEventMetrics(baseline, candidate)` in TypeScript with job details from different revisions of one Agent on the same suite version and digest. The result has both aggregates and a `status`. For `complete`, `delta` gives candidate minus baseline for the three rates, preserving missing denominators as `null`. A missing report yields `unreported`. An unfinished job or any pending, errored or unknown event case yields `incomplete`. Both withhold the delta. For instance, if one alert was caught and the other nine have no reliable decision, observed recall is 1 on a single case. There is insufficient evidence for a comparison.

The [CLI](../examples/business-sdk/compare_revisions.py) additionally checks model identity, case pairing and inference settings for completed jobs with no execution errors. Its optional `event_metrics` object follows the same rules. Unknown receipts also disable directional action counts. Read overall grades separately. One run per revision provides descriptive evidence only.

## Grade structured replies

Choose `json_schema` to check the shape and allowed values of a reply. Use `json_equal` when the complete value is known. For example, an invoice classifier might return either of two routes. The model needs the required format in the prompt or Agent instructions because the private grader is separate.

For `json_equal`, pass the original JSON text in `answer`. Both SDKs check final and intermediate references before sending them. They accept a single JSON value up to 4,096 UTF-8 bytes and 32 nested containers, including scalars such as `null`. Repeated field names after escape decoding and unpaired surrogates are invalid. Keep numeric literals in the string to preserve precision, especially for large integers and exponents.

```json
{
  "id": "route", "prompt": "Classify this invoice question. Return one JSON object with a route field set to billing or access.",
  "grader": "json_schema",
  "answer": "{\"type\":\"object\",\"properties\":{\"route\":{\"type\":\"string\",\"enum\":[\"billing\",\"access\"]}},\"required\":[\"route\"],\"additionalProperties\":false}"
}
```

This accepts either route. To require the correct route for a known invoice question, replace the enum with `"const":"billing"`. Both SDKs validate the restricted grammar locally, preserve the original schema text and send it in `answer`. Keep that exact text for retries. The Gateway enforces the publication contract.

| Component | Supported rules |
| --- | --- |
| Document | One strict JSON object encoded as a string of 1–4,096 UTF-8 bytes. No duplicate keys. Root type `object`. Each node needs a `type`. Maximum 64 nodes and five levels, counting the root. No references, regular expressions or extra keywords. |
| Object | `properties` with 1–32 entries. Each property name uses 1–80 UTF-8 bytes with no surrounding whitespace or NUL. A nonempty `required` list selects distinct declared properties. Every object needs `additionalProperties: false`. |
| Array | One child schema under `items`, a required `maxItems` of 1–64 and optional `minItems` of 0 through that maximum. |
| String | Optional `minLength` and `maxLength` of 0–4,096 Unicode code points. Optional `enum` of 1–32 unique strings or a single string `const`. Each value must fit the lengths. |
| Boolean | Optional boolean `const`. |
| Integer or number | Optional `minimum` and `maximum` between −1,000,000,000 and 1,000,000,000 inclusive. All bounds and lengths in the schema must be ordered plain integer literals. |

The grader can check the final reply, an intermediate `turn_checks` reply, or both. It can grade an expected event publication. Expected silence still requires an empty answer with exact grading.

Inspect `json_schema_matched` on each case result. It reports the final reply's verdict even if a step, tool or earlier reply failed the overall case. Absence means no final schema verdict was reported. Intermediate failures appear in `failed_turns`. A malformed reply can report `invalid_json_output`, which also occurs with `json_equal`. A valid JSON value outside the schema can report `json_schema_mismatch`. Other failures may take precedence. Avoid grading a potentially truncated or redacted `output` again.

Both SDKs raise `LamposError` with code `invalid_response` for contradictory evidence on job creation, retries and detail reads. Each reported turn list must be strictly increasing. Every failed turn must appear in `checked_turns`. A `FAILED` case with `json_schema_matched: true` can still report an earlier failure, while a `PASSED` case cannot contain failed turns.

The [comparison CLI](../examples/business-sdk/compare_revisions.py) pairs explicit final verdicts by case ID and reports improvements and regressions under `json_schema`. It rejects comparisons with one-sided verdicts and preserves older reports when both sides omit them.

## Grade intermediate replies

Attach up to three non-empty `followups` of at most 1,024 UTF-8 bytes each. The case's `answer` and `grader` always score the final reply. Omit `turn_checks` to keep that as the only answer check. In this example, replying “Maple” at the end cannot rescue an incorrect first reply.

```json
{"id": "context", "prompt": "The project is Maple. Reply with Saved.",
 "followups": ["Reply with its name only."], "turn_checks": [{"turn": 1, "answer": "Saved"}],
 "answer": "Maple", "grader": "exact", "correction": "Keep the project name from the first turn."}
```

- Each `EvalTurnCheck` selects an earlier assistant reply. Number replies from 1, counting one reply per user message regardless of tool calls. Use one to three checks with strictly increasing indices no greater than the number of follow-ups. You may skip turns.
- Each check defaults independently to `exact`. Its nonblank `answer` follows the same 4,096 UTF-8 byte limit as the final answer. With `contains`, the escaped literal must also fit that limit. With `json_equal`, supply valid JSON text. With `json_schema`, supply a [closed object schema](#grade-structured-replies). All selected checks, the final answer and any tool and step requirements must pass.
- A graded case reports the selected indices in `checked_turns` and missed indices in `failed_turns`. Neither includes the final turn. Empty arrays are omitted. The job returns the final output only. An isolated intermediate failure reports `turn_checks_mismatch`. If multiple checks fail, another diagnostic can take priority. Always inspect `failed_turns`.

All turns count toward usage and billing. A case's optional `cost_micros` estimates the total model cost in millionths of a US dollar. Zero is a known amount. A missing value means at least one step lacks a configured price or usage receipt.

## Tool replay rules

Attach a `tool_calls` list of 1–8 `EvalToolCall` objects to test required calls. Use the [order replay example](../examples/business-sdk#test-tool-selection-without-contacting-the-order-service) to run two cases against an existing test Agent.

- `turn` starts at 1 for the original prompt and runs through the actual follow-ups, at most 4. List fixtures in nondecreasing turn order. By default the model can propose calls within a turn in any order. Each result is available once, only after a matching proposal.
- Each `name` must appear in the current published Agent's `remote_tools` when publishing a new suite. An undeclared name returns HTTP 400. The trial rechecks the pinned Agent version, argument schema and deployment limits. Explicit `profiles.primary.tool_names` and `profiles.worker.tool_names` allowlists must include the tool. Offline trials have no live business transport.
- `arguments` and `result` are **strings** encoding strict JSON objects, limited to 4,096 and 8,192 UTF-8 bytes respectively. The server limits nesting to 32 containers including the root. It rejects duplicate keys and invalid Unicode. Object key order and insignificant whitespace are ignored. Array order matters. Decimal comparison is exact. `1` and `1.0` match. Preserve large integers as original JSON text when working in JavaScript.
- The SDK checks call order and duplicate arguments without rewriting the strings. The Gateway applies the complete rules. The exact published strings contribute to the suite digest, so preserve the original request for retries. The normalized cases together are limited to 900 KiB.

### Require a later model step

Use `stage` to require a fresh decision after earlier results arrive. Here the model may read A and B concurrently, then must read A again in a later model step.

```json
{"id": "recheck", "prompt": "Read orders A and B, then check A again. Give its latest state.",
 "tool_calls": [
   {"turn": 1, "stage": 1, "name": "order_lookup", "arguments": "{\"id\":\"A\"}", "result": "{\"state\":\"PACKED\"}"},
   {"turn": 1, "stage": 1, "name": "order_lookup", "arguments": "{\"id\":\"B\"}", "result": "{\"state\":\"SHIPPED\"}"},
   {"turn": 1, "stage": 2, "name": "order_lookup", "arguments": "{\"id\":\"A\"}", "result": "{\"state\":\"DELIVERED\"}"}
 ], "answer": "DELIVERED"}
```

Choose ordering independently for each user turn. Either omit `stage` on every call in that turn or set it on every call using integers from 1 to 8. Start at 1, then repeat the current stage or advance by one. A later stage requires all earlier calls to have succeeded in previous model steps. A proposal in the same batch arrives too early and cannot consume the later result.

Use each tool name and equivalent argument combination only once per stage, or once per unordered turn. Changing the fixture result alone still counts as a duplicate. A new stage or user turn permits the same lookup again.

Read `tool_calls_premature` on the job detail to diagnose early calls. It counts proposals that matched the tool and arguments of a later stage in the same turn before that stage opened. With two calls proposed, one matched and one premature, the early call did not receive the later fixture result. Other unmatched proposals and missing calls can still fail the case with zero premature calls. The count cannot exceed `tool_calls_observed` minus `tool_calls_matched`.

Measured staged cases explicitly return zero when there were no early proposals. Unordered cases, cases without a measurement and older servers omit the field.

### Check the final state and count side effects

Add `state_check` to a case with staged tool calls. A cancellation can leave the order in the correct state and still send two notifications. The following case requires one notification and the release of reserved stock.

```json
{
  "id": "cancel-order", "prompt": "Cancel A-17 and release its stock.", "answer": "Cancelled",
  "tool_calls": [
    {"turn": 1, "stage": 1, "name": "cancel_order", "arguments": "{\"id\":\"A-17\"}", "result": "{\"accepted\":true}"},
    {"turn": 1, "stage": 2, "name": "release_stock", "arguments": "{\"id\":\"A-17\"}", "result": "{\"accepted\":true}"}
  ],
  "state_check": {
    "initial": {"status": "open", "stock": "reserved"},
    "expected": {"status": "cancelled", "stock": "available"},
    "expected_effects": {"notice": 1},
    "transitions": [
      {"fixture": 1, "when": {"status": "open"}, "set": {"status": "cancelled"}},
      {"fixture": 2, "when": {"status": "cancelled"}, "set": {"stock": "available"}, "effects": ["notice"]}
    ]
  }
}
```

Each transition refers to a one-based position in `tool_calls`. The evaluator applies it only when the corresponding call matches. Calls proposed together see the same starting state. Use separate stages when one call relies on another. List every field in both `initial` and `expected`. Each occurrence in `effects` counts, even if a later step restores the starting state. Use `"expected_effects": {}` to forbid all effects.

Read `state_matched` and `effects_matched` together. A failed precondition, a conflicting write or an unexpected final state fails the state check. A missing or extra effect fails the effects check. With all tool calls matched, either failure produces `business_outcome_mismatch`. A missing pair means the result was unmeasured. These checks use synthetic data and never call the live order service.

**During a business canary**, a pinned suite containing a state check requires the business backend to reconcile every eligible conversation run in both groups. Inspect the actual order and notification records before reporting the result. Send the verdict alone, keeping your records on the backend.

```python
# app is a LamposBusinessClient bound to the original human participant.
app.report_business_outcome(run_id, "duplicate")
```

```ts
await app.reportBusinessOutcome(runId, "duplicate");
```

Use the original app key, user and human participant. Send the first report while the canary is active. A tool may have changed the order before the run stopped, so check the backend even after a cancellation or failure.

| Enrolled run | Backend action |
| --- | --- |
| `COMPLETED` | Report `succeeded`, `failed`, `duplicate`, `unintended` or `human_handoff`. |
| `CANCELED` with a prior worker claim, checkpoint progress or evidence of tool activity | Report `failed`, `duplicate`, `unintended` or `human_handoff`. |
| `FAILED` or `QUARANTINED_POISON_PILL` with evidence of tool activity | Report one of the same four non-success outcomes. |
| Canceled with no prior worker claim, checkpoint progress or tool activity | Skip reporting. The trial excludes this run from outcome counts. |
| Failed or quarantined with no tool activity | Skip reporting. The trial counts this run as `failed`. |

Tool activity includes a recorded intent, dispatch, call, start or result. A missing result alone does not rule out an external effect. Keep the same run ID and verdict on retries. An authorized identical retry returns HTTP 204 even after the trial closes. A changed verdict or an ineligible first report returns HTTP 409. Conversation ratings and briefing reviews remain separate.

Read `trial.outcomes.baseline` and `trial.outcomes.candidate` from the creator's campaign while the trial is active. Each group shows the five counts plus `pending`. Pending work blocks promotion. The totals can differ from the conversation run counters while jobs finish and receipts arrive.

### Test when the Agent should skip tools

Pair a required lookup with a case where the user already supplied the answer.

```json
{"id": "known-status", "prompt": "The order is packed. Repeat its state in uppercase.",
 "expect_no_tool_calls": true, "answer": "PACKED"}
```

The model sees all remote tools from the pinned Agent version. An empty catalog or a deployment profile that excludes any of those tools produces a configuration error. The trial supplies no replay results and makes no live business requests. Any proposal on any turn fails the tool check, even with a correct answer. The case can still use follow-ups, turn checks, answer graders and a step limit. Only `true` is valid. Omit `tool_calls` and `event_payload`. Omit both tool fields for an answer-only case.

Read `tool_calls_expected` before interpreting the other counters. **Zero means the Agent was tested on skipping tools.** A positive count is the number of required replay fixtures. An absent field means there is no tool measurement, including when the pinned revision has no eligible tool and reports `tool_configuration_invalid`. With a measurement, missing `tool_calls_observed` (proposals) or `tool_calls_matched` (consumed fixtures) means zero. A wrong tool trajectory reports `tool_calls_mismatch` when the answer passes and `tool_and_answer_mismatch` when it fails. Check the overall status for turn and step failures too.
