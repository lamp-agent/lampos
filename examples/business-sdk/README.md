# Connect an application to LampOS

Use a backend you control. Authenticate the end user and verify membership in the requested conversation before selecting the LampOS owner, actor or Agent. Keep application keys, signing keys and service tokens on that backend. All examples call the public Gateway origin directly.

Starting from scratch? [Run the order desk walkthrough](../../sdk/README.md#create-test-and-call-a-private-agent). It creates a private Agent, checks its answers against a small evaluation suite, calls it as an external customer, accepts an optional rating and can request a suggested revision.

## Preview a structured ticket

Follow the [SDK setup](../../sdk/README.md#create-test-and-call-a-private-agent), then run the support variant with the same creator account.

```sh
python examples/business-sdk/creator_loop.py --structured
```

The [shared suite](support_router.json) uses two checks per ticket. A draft must report exactly `{"state":"draft"}`. A final record has a case-specific queue (`billing` or `sales`) and a title of 1–60 Unicode code points. The suite catches a bad route even when the title reads well. Length alone cannot establish the truth or relevance of the title.

The command evaluates eight turns, then sends a separate synthetic card dispute through a temporary application. It can incur provider charges. The SDK receives the Agent's text over the neutral run stream. The example's `handoff_card` validates that text again before building its own preview. Duplicate fields, an unknown queue, extra properties or a blank title produce `manual_review`. It never submits tickets or initiates refunds. Your backend can retain the preview in its own message store.

Check `json_schema_matched` and the graded turn numbers before comparing two versions. The [comparison tool](compare_revisions.py) checks that both reports measured the same final schemas on the same pinned suite. A repair to a draft can fix a whole case without changing the final record.

## Test tool selection without contacting the order service

The [order replay suite](order_replay.json) checks three calls across two customer turns and a separate delayed order. A model that guesses the right answer while skipping a lookup fails the case. The client talks to the Gateway and the worker still calls its configured inference service. The tool replay itself stays local. It never sends these calls to the published HTTP or gRPC destination.

Use a **dedicated private test Agent** with an operator-approved `remote_tools` entry named `order_lookup`. Its input schema must accept `{"id":"A-17"}` and the deployment profile must permit the tool. The fixture supplies no endpoints, credentials or new permissions. The unmodified order desk walkthrough uses a tool-free Agent, so use a different Agent for this suite.

Set `LAMP_GATEWAY`, `LAMP_CREATOR_TOKEN` and `ORDER_TEST_AGENT` in your trusted backend. From the repository root with the Python SDK installed, publish the first suite and start a job. This example uses expected suite version zero to avoid replacing an existing suite.

```python
import json
import os
from pathlib import Path
from uuid import uuid4
from lampos_sdk import LamposClient

creator = LamposClient(os.environ["LAMP_GATEWAY"], access_token=os.environ["LAMP_CREATOR_TOKEN"]).creator
agent = os.environ["ORDER_TEST_AGENT"]
version = creator.get_agent(agent)["version"]["version"]
cases = json.loads(Path("examples/business-sdk/order_replay.json").read_text(encoding="utf8"))
publish_id, job_id = str(uuid4()), str(uuid4())
suite = creator.publish_eval_suite(agent, cases, expected_version=0, operation_id=publish_id)
job = creator.start_eval_job(agent, agent_version=version, suite=suite, operation_id=job_id)
print(job["job_id"])
```

Save the operation UUIDs before dispatch for [retry and recovery](../../sdk/README.md#recover-an-evaluation-job). When `get_eval_job` reports completion, inspect the per-case grades. For the first case, a correct run reports three expected, observed and matched calls. The two lookups in the first turn may arrive in either order. A lookup for C-42 in that turn is too early. It receives no C-42 data.

The first case also [checks the intermediate reply](../../sdk/README.md#grade-intermediate-replies). It must contain `B-23`, the shipped order. An Agent that answers only `A-17` first and then correctly answers `DELIVERED` still fails, even with all three lookups matched. The job records `checked_turns: [1]` and `failed_turns: [1]` for that failure. Only the final reply is included in `output`.

### Check that a lookup waits for its prerequisite

Insert this case after loading `cases` above. The first lookup reveals the replacement ID. The model must wait for that result before proposing the second lookup.

```python
cases.append({
    "id": "replacement-state",
    "prompt": "Use order_lookup on D-45. Then look up the replacement ID returned by "
              "that call and reply with only the replacement's state.",
    "tool_calls": [
        {"turn": 1, "stage": 1, "name": "order_lookup",
         "arguments": '{"id":"D-45"}', "result": '{"replacement_id":"F-81"}'},
        {"turn": 1, "stage": 2, "name": "order_lookup",
         "arguments": '{"id":"F-81"}', "result": '{"state":"SHIPPED"}'},
    ],
    "answer": "SHIPPED",
    "grader": "exact",
})
```

Within a turn, either omit `stage` on every fixture or start at 1 and use consecutive stages. Independent calls can share a stage. A later stage opens on a subsequent model step once all calls in the current stage match. Proposing both lookups in one batch counts the exact F-81 proposal as premature, even if D-45 appears first. A guessed ID that matches no fixture can still fail the case without increasing the premature count.

### Check when the Agent should leave tools alone

To test whether the Agent respects a request to use only the supplied information, insert this case immediately after loading `cases` in the Python example above. The same Agent must have a nonempty, authorized tool catalog. The model sees available tools. Any proposal on either turn fails the tool check, even if the final text is correct. No proposal reaches the order service.

```python
cases.append({
    "id": "quoted-status",
    "prompt": "My receipt says A-17 is PACKED. Use only this receipt throughout. "
              "Do not look anything up. Reply with just the order ID.",
    "followups": ["Now repeat only the state printed on my receipt."],
    "turn_checks": [{"turn": 1, "answer": "A-17", "grader": "exact"}],
    "answer": "PACKED",
    "grader": "exact",
    "expect_no_tool_calls": True,
})
```

In JSON use `"expect_no_tool_calls": true`. Omit `tool_calls` entirely, including empty arrays. Reserve this option for conversational cases. For ordinary cases, omit the option. Explicit `false` and `null` are invalid.

A measured case of this kind reports `"tool_calls_expected": 0`. One unexpected proposal yields `"tool_calls_observed": 1`. An absent expectation gives no evidence that restraint was tested. The same failure codes apply to required and forbidden calls.

| Result | Meaning |
| --- | --- |
| `tool_calls_mismatch` | The proposed calls missed the fixture constraints. Check the turn, name, arguments and counts. |
| `tool_and_answer_mismatch` | Both tool use and the answer check failed. |
| `turn_checks_mismatch` | An intermediate reply missed its reference. Inspect `failed_turns` even if another failure takes priority. |
| `tool_configuration_invalid` | Trial error. Check the pinned revision's published tools, argument schema and deployment profile before running a new job. |

Use synthetic values throughout. Fixture results can enter model context after a match. Do not paste customer data, credentials or production tool responses into a suite. See [the exact matching rules](../../sdk/README.md#tool-replay-rules).

## Compare two published revisions

Keep the ID of a completed baseline evaluation **before** publishing a new revision. Run the new revision against the same immutable suite and save that job ID too. Both evaluation jobs must belong to the same Agent. The current-version precondition on job creation prevents reconstructing an older baseline after the fact.

Set `LAMP_GATEWAY` to your trusted Gateway origin and supply the Agent owner's `LAMP_CREATOR_TOKEN` from a secret store. Use HTTPS except for loopback testing. From a checkout with Python 3.10+, run the [comparison CLI](compare_revisions.py) with the Agent ID followed by baseline and candidate job UUIDs.

```sh
python examples/business-sdk/compare_revisions.py "$AGENT_ID" "$BASELINE_JOB_ID" "$CANDIDATE_JOB_ID"
```

The CLI uses the checkout's official Python SDK to issue two authorized job-detail GETs. It never submits jobs, changes an Agent, fetches suite prompts or triggers evolution. On success stdout contains one JSON object with aggregates and the suite version and digest. It omits case IDs, prompts, answers, model names, participant data, job IDs and credentials. Job detail responses can contain private text in memory. Run this only on a trusted host.

| Report field | Interpretation |
| --- | --- |
| `fixed`, `regressed`, `unchanged` | Counts of paired cases changing from fail to pass, pass to fail, or keeping their grade. The three integers sum to `total`. Case order is immaterial. |
| `reasoning_effort` | `matched_pairs` counts cases where both versions reported the same explicit effort. `unreported_pairs` counts cases where neither version reported one. These counts sum to `total`. The report withholds individual settings. |
| `baseline`, `candidate` | Each contains the Agent version, passed and failed case counts, `pass_rate` from 0 to 1, `p95_ms` and `total_steps`. P95 is the nearest rank at ceiling of 0.95 times the number of cases, including failures. |
| `input_tokens`, `cached_tokens`, `output_tokens` | Totals per revision. Cached tokens are part of input. A missing measurement on any case makes that meter's total `null`. |
| `event_decisions` | For [event cases](../../sdk/README.md#grade-business-events), both jobs must report a decision on the same cases. Each revision counts `publish`, `suppress` and failures explicitly marked `event_decision_mismatch` (`mismatched`). Top-level `total`, `publish_to_suppress`, `suppress_to_publish` and `unchanged` describe paired decisions. The grade can improve with no change in decision if the brief becomes more accurate. |
| `tool_calls_expected`, `tool_calls_observed`, `tool_calls_matched` | Totals of required calls, proposals and successful matches across measured cases. Explicit zero expected calls means every proposal is forbidden. Only omitted observations and matches count as zero. Expectations must match for each pair, including the distinction between zero and absent. |
| `tool_calls_premature` | Per revision, sum proposals matching the exact tool and arguments of a later, unopened stage. Any turn with staged fixtures makes the case staged. The Gateway reports measured zero explicitly and omits this field for unstaged cases. The count cannot exceed observed proposals minus matches. |
| `staged_tool_calls` | Both jobs must report the counter on the same case IDs. Within that set, `fixed` means a positive count fell to zero and `regressed` means a zero count became positive. The remaining cases are `unchanged`, including cases with fewer but still some early proposals. The three counts sum to `total`. With no measurements, the report omits both staged fields. |
| `state_matched`, `effects_matched` | Each revision counts matches for [final state and side effects](../../sdk/README.md#check-the-final-state-and-count-side-effects) separately. A canceled order can still send duplicate notifications. |
| `business_state`, `business_effects` | Each object counts `total`, `fixed`, `regressed` and `unchanged` for its own verdict. Both jobs must measure both verdicts on the same cases. If neither job measured any, the report omits all four fields. |
| `no_tool_calls_checked`, `no_tool_calls_violated` | Per revision, count cases with an explicit zero expectation and those with at least one proposal. Multiple proposals in one case count as one violation. These fields are omitted when no case measured restraint. |
| `no_tool_calls` | Across the paired zero-expectation cases, `fixed` counts transitions from any proposals to none, `regressed` counts the reverse, and `unchanged` counts the rest. They sum to `total`. A case can regress here while both versions fail the answer check. |
| `checked_turn_count`, `failed_turn_count` | Optional totals per revision for intermediate replies. The checked indices must match within each paired case. The final reply is excluded. |
| `turn_checks` | For suites with intermediate checks, a separate top-level object counts `total`, `fixed`, `regressed` and `unchanged` per case and turn. An intermediate reply can improve while the whole case still fails. No turn indices or text are printed. |
| `json_schema_checked`, `json_schema_matched` | Per revision, count explicit [final schema verdicts](../../sdk/README.md#grade-structured-replies) and matches. A final reply can match while earlier replies, tool use or step limits fail. An error code alone does not establish a schema verdict. |
| `json_schema` | The top-level object counts `total`, `fixed`, `regressed` and `unchanged` for paired final verdicts. Both jobs must report them for the same case IDs. Older jobs without verdicts omit these fields. |
| `cost_micros`, `cost_per_success_micros` | Estimated cost of **all** cases in millionths of a US dollar and that same total divided by passes. Incomplete pricing yields `null`. With no passes the ratio is `null`. A reported zero price stays zero. |

A read failure exits with code 1. Invalid arguments or incomparable jobs exit nonzero. Diagnostics use stderr and no partial report is emitted. The tool requires different Agent versions, identical suite version and digest, consistent complete counts, one final grade per matching case ID and matching, non-empty model identifiers for each pair. A trial `ERROR` invalidates the comparison. A graded `FAILED` case remains in the denominator even when its `error_code` describes a missed check such as `answer_mismatch`.

The CLI checks [reasoning effort](../../sdk/README.md#compare-inference-settings) per case. A change from `low` to `high` invalidates the comparison even under the same model ID. A missing setting on one side also invalidates it, including when the other side declares `none`. When both sides omit the setting, older jobs remain readable and the report flags those pairs as unverified. Avoid attributing those differences to the Agent revision alone.

This compares a single observation per case per revision. Identical reported model IDs and effort cannot establish identical provider builds, routing, sampling or cache state. With fewer than 20 cases P95 equals the slowest case. Use repeated independent runs under controlled conditions to investigate variability. This report supplies neither statistical significance nor rollout approval.

Run `python -B -m unittest discover -s examples/business-sdk -p test_compare_revisions.py -v` for the offline checks.

## Choose the credential

| Capability | Developer application | Deployment-configured tenant application |
| --- | --- | --- |
| Provisioning | Personal Agent creator, one published Agent | Operator, explicit Agent allowlist |
| Result delivery | Run status, session history and SSE | Same, plus optional signed callbacks |
| Credentials | App key, rotated by revision | App key with optional short-lived service bearer |
| Identity | One customer per direct room, or one stable room owner and an authenticated participant per message | Same |

For a developer application, sign in as the Agent creator and call `client.creator.create_app("Shop", agent_id)` or `await client.creator.createApp("Shop", agentId)`. Store the returned `grant.app_key` or `grant.appKey` in your backend's secret store immediately. Only a SHA-256 digest leaves the SDK. Listing applications returns metadata. If the response is lost, list the applications, identify the correct record and rotate using its current revision. Rotation invalidates the previous key. Revocation disables the application permanently.

For signed callbacks, an operator can add this section to the Runtime configuration. Generate two independent random secrets of at least 32 bytes each. Supply their values through the named environment variables. For this local example the receiver shares the dispatcher's network namespace. Use an approved HTTPS destination when running on separate hosts.

```yaml
tenant_apps:
  - id: shop
    name: Shop
    api_key_env: SHOP_APP_KEY
    allowed_agent_ids: [dot-default]
    webhook_url: http://127.0.0.1:8765/callbacks
    webhook_signing_secret_env: SHOP_WEBHOOK_SECRET
```

## Send one external message

Set `LAMP_GATEWAY` to the Gateway origin and `SHOP_APP_KEY` to the backend credential. Use the bound Agent ID for a developer application. Replace the example message identifier with the stable upstream message ID. A retry must preserve all original fields.

```python
import os
from contextlib import closing
from lampos_sdk import LamposBusinessClient

shop = LamposBusinessClient(os.environ["LAMP_GATEWAY"], app_key=os.environ["SHOP_APP_KEY"],
                            user_id="customer-7")
receipt = shop.send_agent_message("dot-default", "Where is my order?",
    external_session_key="customer-7:orders", external_message_id="support-106")
if receipt["delivery_mode"] == "TRIGGER_RUN":
    with closing(shop.stream_run(receipt)) as stream:
        for event in stream:
            if event.event == "agent.run.completed":
                print(event.data.get("text", ""))
            if event.event.startswith("agent.interaction."):
                break
    current = shop.get_run(receipt["run_id"])
```

```js
import { LamposBusinessClient } from "@lampos/sdk";

const shop = new LamposBusinessClient({
  baseUrl: process.env.LAMP_GATEWAY, appKey: process.env.SHOP_APP_KEY, userId: "customer-7",
});
const receipt = await shop.sendAgentMessage("dot-default", "Where is my order?", {
  externalSessionKey: "customer-7:orders", externalMessageId: "support-106",
});
if (receipt.delivery_mode === "TRIGGER_RUN") {
  for await (const event of shop.streamRun(receipt, { signal: AbortSignal.timeout(30000) })) {
    if (event.event === "agent.run.completed") console.log(event.data.text);
    if (event.event.startsWith("agent.interaction.")) break;
  }
  const current = await shop.getRun(receipt.run_id);
}
```

The Gateway binds the room by app, Agent and external session key. Include the customer or an unambiguous upstream room namespace in that key. Once bound, use `send_message` or `sendMessage` with the returned `session_id` and a fresh external message ID. The SDK relies on `external_message_id` for deduplication. Matching retries return the original receipt with `duplicate: true`. Changed content for the same identity fails with HTTP 409. Do not resubmit using a new ID after a timeout.

For a group, set `topology` to `GROUP`. Keep the owner stable, construct a client for the verified actor and specify their display name and actor type. Choose `INGEST_ONLY` to record passive messages. Preserve bot hop counts and reply IDs across integrations. The effective receipt can be passive even when a run was requested. A passive receipt has no run ID. Use the reserved `lamp:event:` prefix only when referencing a platform-authored message in a reply. Incoming external message IDs cannot use that prefix.

Use `get_session` / `getSession` to check the authenticated viewer. A configured tenant backend can call `exchange_token` / `exchangeToken`, then create a fresh client using only the resulting access token. To preserve the same participant body, pass the same actor ID, type and display name. A bearer never carries separate app headers. Re-exchange after expiry. Developer-managed keys cannot use this exchange.

Persist each SSE event ID after handling its content. Resume with `last_event_id` / `lastEventId`. The receipt's `seq_no` belongs to canonical history, read through `get_session_events` / `getSessionEvents`. A stream can end before completion. Recheck the run, and use the exact interaction and call ID for any human answer. Developer applications support question replies. Their keys cannot approve tool actions.

## Rate a specific reply

When the user rates a displayed answer, have the backend resolve that answer to the original external message and saved run receipt. Recheck room membership and the initiating participant. For the message above, `shop.get_run(run_id)` in Python or `await shop.getRun(runId)` in TypeScript should return the saved session ID and `trigger_external_message_id` equal to `support-106`. The [business server's feedback handler](../business-server/server.py) demonstrates this lookup without accepting a run ID from the browser.

| Customer action | Python | TypeScript |
| --- | --- | --- |
| Skips rating | No call | No call |
| Rates negatively without a category | `shop.negative_feedback(run_id)` | `await shop.negativeFeedback(runId)` |
| Selects “wrong tool” | `shop.negative_feedback(run_id, reason="wrong_tool")` | `await shop.negativeFeedback(runId, "wrong_tool")` |

Send only the [selected reason code](../../sdk/README.md#give-feedback-without-copying-conversations). For an uncertain response, retry the original request under the same participant. The first accepted vote fixes the category. HTTP 409 means the new choice conflicts with it. An omitted reason never clears or overwrites a previous one.

To try this flow locally, run [the order desk walkthrough](creator_loop.py) and enter `incorrect_answer`, `yes` for an unclassified vote, or press Enter to skip. Its temporary app is revoked after the call. The optional manual campaign reports zero consumed business ratings. See [automatic admission](../../sdk/README.md#read-the-campaign-correctly) for persistent, opted-in applications.

## Receive signed callbacks

After installing `sdk/python`, set `SHOP_APP_ID=shop`, `SHOP_INBOX` to a private local database file outside your checkout and `SHOP_WEBHOOK_SECRET` to the configured signing secret. Run `python examples/business-sdk/receiver.py` before starting the local dispatcher. The [receiver](receiver.py) binds to loopback. It verifies the exact POST bytes, inserts the envelope once in SQLite and acknowledges duplicates. Its inbox contains private conversation data. Use a shared durable store and an explicit retention policy for replicated consumers.

In Node, pass the exact bytes before JSON middleware runs. Reject missing or repeated signature and event ID headers. Configure the expected app ID and signing key independently of the incoming JSON.

```js
import { verifyBusinessWebhook } from "@lampos/sdk";

const event = await verifyBusinessWebhook(rawRequestBytes, {
  signature: headers.get("X-Lamp-Signature-256"),
  eventId: headers.get("X-Lamp-Event-ID"),
  appId: "shop", secret: process.env.SHOP_WEBHOOK_SECRET,
});
// Commit a unique (event.app_id, event.event_id) inbox entry before replying 204.
```

The delivery ID is distinct from the canonical assistant event ID in `payload.event_id`. Associate the callback with the original run, room and message. Never forward delegated task output directly into the room. Route interactive questions, approval requests and proactive messages separately. A non-2xx response schedules a retry. Keep the same durable deduplication key through all attempts.

Run `python sdk/test_contracts.py` to exercise both SDKs against a real local Gateway with signed redelivery. The [creator test](../../sdk/README.md) additionally covers PostgreSQL application rotation and revocation.
