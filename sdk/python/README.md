# lampos-sdk

The LampOS Gateway SDK supports Python 3.10+ and uses only the standard library at runtime. Responses remain JSON dictionaries. The package includes type information in `lampos_sdk.types`.

For backends, see the [business integration guide](../../examples/business-sdk) for `LamposBusinessClient`, external rooms, service bearers and `verify_business_webhook`.

## Quickstart

From the repository root, start the local development fixture.

```sh
go run ./cmd/lampd --config deploy/configs/lamp.loopback.yaml --roles=all
```

In another terminal run `python -m pip install ./sdk/python`, then run this example.

```python
from contextlib import closing
from uuid import uuid4
from lampos_sdk import LamposClient

client = LamposClient("http://127.0.0.1:8080")
client.login_passwordless(handle="alice")
session = client.me()["primary_session"]
key = str(uuid4())
receipt = client.send_message(session["id"], "Hello, Lumi", idempotency_key=key)
with closing(client.stream_run(receipt)) as events:
    for event in events:
        if event.event == "agent.message.delta":
            print(event.data.get("text", ""), end="", flush=True)
        if event.event.startswith("agent.interaction."):
            break
```

Handle-only login is exclusive to the local fixture. For a deployed Gateway pass an issued bearer using `access_token`, or supply an authorized `bootstrap_token` with exactly one login selector. Use one client per account. When a refresh token is available, the client serializes rotation on 401 and retries once.

## Interactions and recovery

Use `stream_session(session["id"])` to follow all runs or `stream_run(receipt)` to follow one until its terminal event. Save each SSE `event.id` after applying the event. To resume after disconnect, pass `last_event_id=saved_id`. History sequence numbers and BFF cursors belong to separate streams. A closed connection does not establish that a run succeeded. Check `get_run` for its current status.

Read the proposed action or question with `client.get_run(receipt["run_id"])`. Use the exact pending run, interaction and call IDs from the displayed proposal. Never approve a later proposal using an earlier review.

```python
# Run only after the user has reviewed the displayed proposal and chosen Reject.
client.approve_hitl(receipt["run_id"], displayed["interaction_id"], "REJECT",
                    call_id=displayed["call_id"], feedback="Wrong document")

# In a separate ask_user interaction, forward the user's chosen option IDs.
client.respond_to_question(receipt["run_id"], question["interaction_id"],
                           call_id=question["call_id"], selected_option_ids=chosen_ids)
```

## Continue from a saved call

With the same `LamposClient`, select a committed user event from
`client.get_session_events(session["id"])`. Use `preview_call_handoff`
to review the transcript, proposed task and any optional file read.
Only after approval call `confirm_call_handoff(preview, expected_action_hash=approved_hash)`.
Read progress with `get_call_handoff(run_id)`.

For a selected recording or frame, `client.download_call_media(event, uri)`
verifies the attachment before returning it. For other files,
`client.download_artifact(session_id, artifact_id, expected_sha256=known_digest)`
also checks the original digest. The verified `DownloadedFile.data`
is a `bytes` object. Saving it is a separate choice.

## Subscribe to business events

Use a persistent app and the same human participant who sent the initial message. Pass the receipt's `session_id` and the app's bound Agent to this backend function. Save a stable operation ID for this subscription before calling it. See the [business event lifecycle](../README.md#subscribe-to-business-events).

```python
from lampos_sdk import LamposBusinessClient

def watch_delivery(shop: LamposBusinessClient, agent_id: str, session_id: str, operation_id: str):
    return shop.create_event_trigger(
        agent_id, session_id=session_id, operation_id=operation_id,
        instruction="Summarize delivery delays in one sentence. Otherwise stay silent.",
        coalesce_window_ms=30_000, max_batch_size=10,
    )

def report_delay(shop, subscription, event_id):
    return shop.push_event(
        subscription["id"], {"order": "R-78", "state": "DELAYED"},
        external_event_id=event_id, trigger_revision=subscription["revision"],
    )

def read_briefs(shop, session_id, cursor):
    page = shop.get_session_events(session_id, after_seq=cursor)
    return [row for row in page if row.get("proactive")], page[-1]["seq_no"] if page else cursor
```

Persist the returned subscription. Retry a delivery update with the same event ID and payload. The receipt's `duplicate` flag tells you whether it was already accepted. Check for briefs later and save the cursor after processing the page.

To inspect subscriptions, call `shop.list_event_triggers(agent_id, session_id=session_id)`. Pass the last trigger ID as `after` for the next page. Review `shop.get_event_trigger(trigger_id)` before unsubscribing with `shop.cancel_event_trigger(trigger_id, revision=reviewed_revision)`.

### Review a briefing

Use a managed app key and the original human participant. The following helpers resolve a receipt and submit a separate human decision for an eligible run. Follow the [batch review rules](../README.md#review-one-event-batch).

```python
def find_batch(shop, subscription, receipt):
    return shop.get_event_status(subscription["id"], external_event_id=receipt["external_event_id"],
                                 include_review=True)

def review_batch(shop, batch, expected):
    if batch.get("review_state") != "OPEN":
        raise ValueError("This batch is not open for review")
    shop.review_briefing(batch["run_id"], expected_decision=expected)

def review_content(shop, batch, verdict):
    if batch["status"] != "COMPLETED" or batch.get("review_state") not in ("OPEN", "REVIEWED"):
        raise ValueError("A published briefing is required")
    shop.review_briefing(batch["run_id"], expected_decision="publish", content_verdict=verdict)
```

Call `review_content` only when the human expected publication. Pass `"correct"` or `"incorrect"` with the initial decision or in a later authorized review. `REVIEWED` records the decision and stays unchanged after content assessment. Retrying the decision alone preserves an existing verdict.

Ask whether the whole batch should have prompted a brief. Pass `"publish"` or `"suppress"` only after review. Several events can share a run. To inspect recent activity, call `shop.list_session_runs(session_id, limit=50)`. The optional `status` filter supports `WAITING_USER_INPUT` and `WAITING_APPROVAL`. Omit it for all states. Use the receipt lookup to identify an exact batch.

## Record a negative rating

Use the authenticated client that started the run. The example below is for the personal quickstart. In a business backend, present the same options to the authenticated participant and submit their choice through that participant's `LamposBusinessClient`.

```python
from lampos_sdk import FEEDBACK_REASONS

print("To rate negatively, enter a category or type yes without one. Enter skips.")
print(", ".join(FEEDBACK_REASONS))
choice = input()
if choice in FEEDBACK_REASONS:
    client.negative_feedback(receipt["run_id"], reason=choice)
elif choice == "yes":
    client.negative_feedback(receipt["run_id"])
```

The optional `reason` takes a `FeedbackReason` literal. Omit it for an unclassified rating. Explicit `None`, empty strings and unsupported values raise `ValueError`. The first accepted reason is fixed. Repeating the vote with a different reason raises `LamposError` with `status == 409`. See the [five choices and retry rules](../README.md#give-feedback-without-copying-conversations).

## Review the global inbox

Use the owner's personal client. Omit `status` to include reports and past decisions. Show the owner the draft, prompt, connector and account before asking for approval.

```python
from uuid import uuid4

pending = client.list_inbox(status="PENDING_APPROVAL", limit=10)
for proposal in pending["items"]:
    print(proposal["title"], proposal["summary"], proposal["urgency"])
    print(proposal.get("target_connector"), proposal.get("target_account_label"))
    print(proposal.get("foreground_prompt"), proposal["draft_payload"])
    choice = input("Approve and run, dismiss or skip? ")
    if choice == "approve" and proposal.get("action_hash"):
        key = str(uuid4())
        result = client.approve_inbox_item(proposal["item_id"], proposal["action_hash"], idempotency_key=key)
        print(result["execution_run_id"])
    elif choice == "dismiss":
        client.dismiss_inbox_item(proposal["item_id"])
```

Keep the item ID, reviewed hash and key together for retries. If the response is lost, the same request recovers the foreground run. On HTTP 409, refresh the inbox before asking for another decision.

## Search Memory Bank

```python
page = client.list_memories(
    query="Aurora", history=True,
    window={"axis": "valid", "from": "2026-01-01T00:00:00Z", "until": "2026-01-08T00:00:00Z"},
)
previous = [item for item in page["items"] if "superseded_at" in item]
```

Use `valid` for facts in effect during the period, `recorded` for ingestion time and `evidence` for conversation time. Check `page["evidence_time_available"]` before interpreting empty evidence results. Each window spans at most 366 days and excludes its end. Omit `history` for current facts. Deleted memories stay hidden.

## Attach a source

Use a current memory ID and the URI and SHA-256 digest from the source artifact. For a PDF, provide the one-based page number and an optional quote.

```python
anchor = client.create_memory_evidence({
    "memory_id": memory_id, "artifact_uri": artifact_uri, "content_sha256": sha256,
    "modality": "document_page", "mime_type": "application/pdf", "title": "Launch plan",
    "page_number": 3, "quote_excerpt": "Launch in April",
})
sources = client.list_memory_evidence(memory_id)["items"]
answers = client.list_memory_uses(memory_id)["items"]
```

Each answer points to a session and an `answer_seq` where the final model
request included this version. To inspect a previous version after a
correction, use `client.list_memory_uses(previous_id, history=True)`. A
forgotten version returns HTTP 404.

For `image_region`, pass normalized `bbox_json` coordinates as `[x, y, width, height]`. For `audio_video_span`, supply `start_ms` and `end_ms`. An `artifact_chunk` needs only the source reference, digest, memory ID and modality. Forgetting the memory hides its sources.

## Publish and evaluate a private Agent

Use a personal creator session. Suite and evaluation endpoints require a PostgreSQL deployment with the evolution service. Persist operation IDs alongside their requests before retrying.

```python
from uuid import uuid4

creator = client.creator
agent = "support-guide"
snapshot = creator.create_agent(agent, {"system_prompt": "Answer the support request in one sentence."})
suite_op, job_op = str(uuid4()), str(uuid4())
suite = creator.publish_eval_suite(agent, [
    {"id": "ack", "prompt": "Reply with Ready", "answer": "Ready", "grader": "exact",
     "correction": "Preserve the requested capitalization.", "must_pass": True},
    {"id": "waiting", "prompt": "Reply with Waiting", "answer": "Waiting"},
], expected_version=0, operation_id=suite_op)
job = creator.start_eval_job(agent, agent_version=snapshot["version"]["version"], suite=suite, operation_id=job_op)
progress = creator.get_eval_job(agent, job["job_id"])
```

Poll with a deadline until completion, failure or cancellation. Use `creator.cancel_eval_job` for unwanted work. Check case grades before changing the evolution policy. To opt in to proposal review, call `creator.set_evolution_policy(agent, {"enabled": True, "mode": "SUGGEST_ONLY", "allowed_targets": ["PROMPT"]})`, then `client.trigger_evolution(agent, suite=suite, idempotency_key=operation_id)` with a new stable UUID. See [version and retry rules](../README.md).

See [job recovery](../README.md#recover-an-evaluation-job) for lost receipts, conflicts and partial results. Follow [the feedback rules](../README.md#give-feedback-without-copying-conversations) before sharing a correction.

Run the [complete order desk example](../README.md#create-test-and-call-a-private-agent) for developer app creation, a customer call, feedback and revocation. Check `suite["diagnostic_only"]` before requesting a candidate. A manual campaign reports `campaign["business_feedback_count"] == 0`. [Automatic admission](../README.md#read-the-campaign-correctly) counts eligible feedback separately.

Read each campaign's frozen breakdown using the creator's personal client.

```python
for campaign in client.list_evolution_campaigns(agent):
    reasons = campaign.get("business_feedback_reasons", {})
    unclassified = campaign["business_feedback_count"] - sum(reasons.values())
    print(campaign["campaign_id"], reasons, "unclassified", unclassified)
```

During an active business canary, read `campaign.get("trial", {}).get("feedback")` for live negative conversation ratings. Each of `baseline` and `candidate` reports all five reasons plus `unclassified` for votes without a reason. Divide each count by that arm's `baseline_runs` or `candidate_runs` only when the denominator is positive. An absent report means unavailable. A measured zero means no votes in that category. Briefing reviews remain in `trial["briefings"]`.

For a published business tool, add a synthetic `EvalToolCall` fixture. Both JSON objects are passed as strings. See the [order lookup suite](../../examples/business-sdk#test-tool-selection-without-contacting-the-order-service) and [matching rules](../README.md#tool-replay-rules).

```python
from lampos_sdk import EvalCase, EvalToolCall, EvalTurnCheck

lookup: EvalToolCall = {"turn": 1, "name": "order_lookup",
                        "arguments": '{"id":"R-78"}', "result": '{"state":"DELAYED"}'}
state: EvalTurnCheck = {"turn": 1, "answer": "DELAYED"}
case: EvalCase = {"id": "delayed", "prompt": "Look up R-78 and return only its state.",
                  "tool_calls": [lookup], "turn_checks": [state],
                  "followups": ["Now return just the order ID."], "answer": "R-78"}
known: EvalCase = {"id": "known", "prompt": "My order is packed. Repeat its state in uppercase.",
                   "expect_no_tool_calls": True, "answer": "PACKED"}
```

The [second case](../README.md#test-when-the-agent-should-skip-tools) offers tools and fails on any proposal. Check `row.get("tool_calls_expected") == 0` to identify a measured no-call case. An absent count means no measurement.

For [ordered lookups](../README.md#require-a-later-model-step), use `"stage": 1` on the first group of calls and `"stage": 2` on calls that must wait for the first group to finish. Omit the field throughout a turn to accept any order.
Read `row.get("tool_calls_premature")` to count exact later-stage proposals made too early. A measured zero is distinct from `None`.

Read `row.get("failed_turns", [])` on a graded case to see if the first reply missed the [intermediate check](../README.md#grade-intermediate-replies). The final reply has its own reference.

Test an event before subscribing by including the following case alongside a [positive alert case](../README.md#grade-business-events) in the creator suite. The fixture uses an encoded string. A live call to `push_event` takes a dictionary.

```python
import json

quiet: EvalCase = {
    "id": "on-time", "prompt": "Report the order ID only if delivery is delayed. Otherwise stay silent.",
    "event_payload": json.dumps({"order": "R-79", "state": "ON_TIME"}),
    "expect_suppressed": True, "answer": "",
}
```

On a completed evaluation, inspect `row.get("event_decision")` and `row["status"]` together. A publication can fail because the text is wrong.

Use two job details to [compare event metrics](../README.md#compare-event-metrics). An incomplete comparison preserves the available counts and returns `None` for the rate changes.

```python
from lampos_sdk import compare_event_metrics

def compare_alerts(creator, agent_id, old_job_id, new_job_id):
    baseline = creator.get_eval_job(agent_id, old_job_id)
    candidate = creator.get_eval_job(agent_id, new_job_id)
    return compare_event_metrics(baseline, candidate)
```

### Grade structured replies

Pass the [restricted schema](../README.md#grade-structured-replies) as an encoded `answer` string. This example checks both assistant replies in the same case.

```python
import json
from lampos_sdk import EvalCase, EvalGrader

grader: EvalGrader = "json_schema"
answer = json.dumps({
    "type": "object", "properties": {"count": {"type": "integer", "minimum": 0}},
    "required": ["count"], "additionalProperties": False,
})
count_case: EvalCase = {
    "id": "order-count", "prompt": "Return the order count as JSON with one integer field named count.",
    "turn_checks": [{"turn": 1, "grader": grader, "answer": answer}],
    "followups": ["Add one order and use the same JSON format."], "grader": grader, "answer": answer,
}
```

This checks the format and nonnegative range. Use a known value with `json_equal` to test the exact count. Read `row.get("json_schema_matched")` for the final reply. Check `is False` to distinguish failure from missing evidence.

## Wire contract notes

- Supply `modified_args` only with `MODIFY_AND_APPROVE`. Only `REJECT` accepts the `feedback` argument on an approval decision. Decisions and cancellation return the current run.
- Use `attachment_ids`, `canvas_selection`, `response_directives`, `mode` or `overrides` for message options. The Gateway rejects arbitrary metadata.
- `steer_session`, `approve_inbox_item` and `trigger_evolution` generate an idempotency key. To handle application-level retries, create it once and reuse `idempotency_key=key` with the same input. An evolution key must be a lowercase UUID. Campaign fields include `campaign_id` and `rollout_status`.
- `start_call()` requests a voice call on the primary session. Use `start_call(mode="VIDEO_CALL", transport="auto")` for video with negotiated transport. Omit `sync_call_context` to inherit the server setting. Keep the resulting access ticket private.
- `connector_catalog()` distinguishes configured providers from supported ones. Each connection has `id` and `account_label`.
- `fork_session` returns the original `session_id` and a separate `child_session_id`. Use `preview_rewind` and pass `expected_revision` and `expected_head_seq_no` to a subsequent write. After an uncertain result, use `get_timeline_operation` with the original operation ID.

See [the shared SDK tests](../README.md) to run the local conformance suite.
