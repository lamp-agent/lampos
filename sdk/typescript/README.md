# @lampos/sdk

The ESM client for the LampOS Gateway uses the built-in Fetch API and has no runtime dependencies. It supports Node.js 20+ and modern browsers. Use `LamposBusinessClient` and `verifyBusinessWebhook` only on trusted servers. See the [business integration guide](../../examples/business-sdk).

## Quickstart

From the repository root, start the development fixture on loopback.

```sh
go run ./cmd/lampd --config deploy/configs/lamp.loopback.yaml --roles=all
```

In another terminal, run `npm ci --prefix sdk/typescript` and `npm run build --prefix sdk/typescript`. Save this example as a local `.mjs` file in the repository root. Applications with the package installed can import from `"@lampos/sdk"`.

```js
import { LamposClient } from "./sdk/typescript/dist/index.js";

const client = new LamposClient({ baseUrl: "http://127.0.0.1:8080" });
await client.loginPasswordless({ handle: "alice" });
const { primary_session: session } = await client.me();
const key = crypto.randomUUID();
const receipt = await client.sendMessage(session.id, "Hello, Lumi", { idempotencyKey: key });
for await (const event of client.streamRun(receipt, { signal: AbortSignal.timeout(30_000) })) {
  if (event.event === "agent.message.delta") process.stdout.write(String(event.data.text ?? ""));
  if (event.event.startsWith("agent.interaction.")) break;
}
```

Handle-only login is exclusive to the local fixture. For a deployed Gateway pass an issued bearer using `accessToken`, or supply an authorized `bootstrapToken` with exactly one login selector. Use one client per account. When a refresh token is available, simultaneous 401 responses share one rotation. The client retries each request once.

## Interactions and recovery

Use `streamSession(session.id)` to follow all runs or `streamRun(receipt)` to follow one until its terminal event. Save each SSE `event.id` after applying the event. To resume after disconnect, pass `{ lastEventId: savedId }`. History sequence numbers and BFF cursors belong to separate streams. A closed connection does not establish that a run succeeded. Check `getRun` for its current status.

Read the proposed action or question with `getRun(receipt.run_id)`. Use the exact pending run, interaction and call IDs from the displayed proposal. Never approve a later proposal using an earlier review.

```js
// Run only after the user has reviewed the displayed proposal and chosen Reject.
await client.approveHitl(receipt.run_id, displayed.interaction_id, "REJECT", {
  callId: displayed.call_id, feedback: "Wrong document",
});

// In a separate ask_user interaction, forward the user's chosen option IDs.
await client.respondToQuestion(receipt.run_id, question.interaction_id, {
  callId: question.call_id, selectedOptionIds: chosenIds,
});
```

## Continue from a saved call

With the same `LamposClient`, select a committed user event from
`await client.getSessionEvents(session.id)`. Use `previewCallHandoff`
to review the transcript, proposed task and any optional file read.
Only after approval call `await client.confirmCallHandoff(preview, approvedHash)`.
Read progress with `await client.getCallHandoff(runId)`.

For a selected recording or frame, `await client.downloadCallMedia(event, uri)`
verifies the attachment before returning it. For other files,
`await client.downloadArtifact(sessionId, artifactId, { expectedSha256: knownDigest })`
also checks the original digest. The verified `DownloadedFile.data`
is a `Uint8Array`. Saving it is a separate choice.

## Subscribe to business events

Use a persistent app and the same human participant who sent the initial message. Pass the receipt's `session_id` and the app's bound Agent to this backend function. Save a stable operation ID for this subscription before calling it. See the [business event lifecycle](../README.md#subscribe-to-business-events).

```ts
import type { BusinessEventTrigger, LamposBusinessClient as ShopClient } from "@lampos/sdk";

function watchDelivery(shop: ShopClient, agentId: string, sessionId: string, operationId: string) {
  return shop.createEventTrigger(agentId, {
    sessionId, operationId,
    instruction: "Summarize delivery delays in one sentence. Otherwise stay silent.",
    coalesceWindowMs: 30_000, maxBatchSize: 10,
  });
}

function reportDelay(shop: ShopClient, subscription: BusinessEventTrigger, eventId: string) {
  return shop.pushEvent(subscription.id, { order: "R-78", state: "DELAYED" }, {
    externalEventId: eventId, triggerRevision: subscription.revision,
  });
}

async function readBriefs(shop: ShopClient, sessionId: string, cursor: number) {
  const page = await shop.getSessionEvents(sessionId, { afterSeq: cursor });
  return { briefs: page.filter(row => row.proactive), cursor: page.at(-1)?.seq_no ?? cursor };
}
```

Persist the returned subscription. Retry a delivery update with the same event ID and payload. The receipt's `duplicate` flag tells you whether it was already accepted. Check for briefs later and save the cursor after processing the page.

To inspect subscriptions, call `await shop.listEventTriggers(agentId, { sessionId })`. Pass the last trigger ID as `after` for the next page. Review `await shop.getEventTrigger(triggerId)` before unsubscribing with `await shop.cancelEventTrigger(triggerId, { revision: reviewedRevision })`.

### Review a briefing

Use a managed app key and the original human participant. The following helpers resolve a receipt and submit a separate human decision for an eligible run. Follow the [batch review rules](../README.md#review-one-event-batch).

```ts
import type { BriefingContentVerdict, BusinessEventReceipt, BusinessEventStatus, EvalEventDecision } from "@lampos/sdk";

function findBatch(shop: ShopClient, subscription: BusinessEventTrigger, receipt: BusinessEventReceipt) {
  return shop.getEventStatus(subscription.id, receipt.external_event_id, { includeReview: true });
}

function reviewBatch(shop: ShopClient, batch: BusinessEventStatus, expected: EvalEventDecision) {
  if (!batch.run_id || batch.review_state !== "OPEN") {
    throw new Error("This batch is not open for review");
  }
  return shop.reviewBriefing(batch.run_id, expected);
}

function reviewContent(shop: ShopClient, batch: BusinessEventStatus, verdict: BriefingContentVerdict) {
  if (!batch.run_id || batch.status !== "COMPLETED" ||
      (batch.review_state !== "OPEN" && batch.review_state !== "REVIEWED")) {
    throw new Error("A published briefing is required");
  }
  return shop.reviewBriefing(batch.run_id, "publish", verdict);
}
```

Call `reviewContent` only when the human expected publication. Pass `"correct"` or `"incorrect"` with the initial decision or in a later authorized review. `REVIEWED` records the decision and stays unchanged after content assessment. Retrying the decision alone preserves an existing verdict.

Ask whether the whole batch should have prompted a brief. Pass `"publish"` or `"suppress"` only after review. Several events can share a run. To inspect recent activity, call `await shop.listSessionRuns(sessionId, { limit: 50 })`. The optional `status` filter supports `WAITING_USER_INPUT` and `WAITING_APPROVAL`. Omit it for all states. Use the receipt lookup to identify an exact batch.

## Review the global inbox

Use the owner's personal client. Omit `status` to include reports and past decisions. Have your `review` function show the owner the draft, prompt, connector and account, then return their decision.

```ts
const pending = await client.listInbox({ status: "PENDING_APPROVAL", limit: 10 });
for (const proposal of pending.items) {
  const choice = await review(proposal);
  if (choice === "approve" && proposal.action_hash) {
    const idempotencyKey = crypto.randomUUID();
    const result = await client.approveInboxItem(proposal.item_id, proposal.action_hash, { idempotencyKey });
    console.log(result.execution_run_id);
  } else if (choice === "dismiss") {
    await client.dismissInboxItem(proposal.item_id);
  }
}
```

Keep the item ID, reviewed hash and key together for retries. If the response is lost, the same request recovers the foreground run. On HTTP 409, refresh the inbox before asking for another decision.

## Search Memory Bank

```ts
const page = await client.listMemories({
  query: "Aurora", history: true,
  window: { axis: "valid", from: "2026-01-01T00:00:00Z", until: "2026-01-08T00:00:00Z" },
});
const previous = page.items.filter(item => item.superseded_at);
```

Use `valid` for facts in effect during the period, `recorded` for ingestion time and `evidence` for conversation time. Check `page.evidence_time_available` before interpreting empty evidence results. Each window spans at most 366 days and excludes its end. Omit `history` for current facts. Deleted memories stay hidden.

## Attach a source

Use a current memory ID and the URI and SHA-256 digest from the source artifact. For a PDF, provide the one-based page number and an optional quote.

```ts
const anchor = await client.createMemoryEvidence({
  memory_id: memoryId, artifact_uri: artifactUri, content_sha256: sha256,
  modality: "document_page", mime_type: "application/pdf", title: "Launch plan",
  page_number: 3, quote_excerpt: "Launch in April",
});
const sources = (await client.listMemoryEvidence(memoryId)).items;
const answers = (await client.listMemoryUses(memoryId)).items;
```

Each answer points to a session and an `answer_seq` where the final model
request included this version. To inspect a previous version after a
correction, use `client.listMemoryUses(previousId, { history: true })`. A
forgotten version returns HTTP 404.

For `image_region`, pass normalized `bbox_json` coordinates as `[x, y, width, height]`. For `audio_video_span`, supply `start_ms` and `end_ms`. An `artifact_chunk` needs only the source reference, digest, memory ID and modality. Forgetting the memory hides its sources.

## Publish and evaluate a private Agent

Use a personal creator session. Suite and evaluation endpoints require a PostgreSQL deployment with the evolution service. Persist operation IDs alongside their requests before retrying.

```ts
const creator = client.creator;
const agent = "support-guide";
const snapshot = await creator.createAgent(agent, { system_prompt: "Answer the support request in one sentence." });
const suiteOp = crypto.randomUUID(), jobOp = crypto.randomUUID();
const suite = await creator.publishEvalSuite(agent, [
  { id: "ack", prompt: "Reply with Ready", answer: "Ready", grader: "exact",
    correction: "Preserve the requested capitalization.", must_pass: true },
  { id: "waiting", prompt: "Reply with Waiting", answer: "Waiting" },
], { expectedVersion: 0, operationId: suiteOp });
const job = await creator.startEvalJob(agent, { agentVersion: snapshot.version.version, suite, operationId: jobOp });
const progress = await creator.getEvalJob(agent, job.job_id);
```

Poll with a deadline until completion, failure or cancellation. Use `creator.cancelEvalJob` for unwanted work. Check case grades before changing the evolution policy. To opt in to proposal review, call `await creator.setEvolutionPolicy(agent, { enabled: true, mode: "SUGGEST_ONLY", allowed_targets: ["PROMPT"] })`, then `await client.triggerEvolution(agent, { suite, idempotencyKey: operationId })` with a new stable UUID. See [version and retry rules](../README.md).

See [job recovery](../README.md#recover-an-evaluation-job) for lost receipts, conflicts and partial results. Follow [the feedback rules](../README.md#give-feedback-without-copying-conversations) before sharing a correction.

After reviewing the grades, call the Agent from a trusted backend. This disposable sample revokes its key after a synthetic turn. Implement `rate` with your authenticated user's explicit decision. Return `"skip"` to submit nothing, `"negative"` to submit an unclassified vote, or one of the [five reason codes](../README.md#give-feedback-without-copying-conversations).

```ts
import { businessFeedbackReasons, feedbackReasons, LamposBusinessClient, type FeedbackReason } from "@lampos/sdk";

type Rate = (answer: string, choices: readonly FeedbackReason[]) => Promise<"negative" | "skip" | FeedbackReason>;

async function sampleOrder(gateway: string, rate: Rate) {
  const grant = await creator.createApp("Order desk sample", agent);
  try {
    const shop = new LamposBusinessClient({ baseUrl: gateway, appKey: grant.appKey, userId: "sample-customer" });
    const receipt = await shop.sendAgentMessage(agent, "Reply with Ready", {
      externalSessionKey: "sample-customer:order-48", externalMessageId: "message-1",
    });
    if (receipt.delivery_mode !== "TRIGGER_RUN") return;
    for await (const event of shop.streamRun(receipt, { signal: AbortSignal.timeout(30000) })) {
      if (event.event.startsWith("agent.interaction.")) break;
      if (event.event === "agent.run.completed" && typeof event.data.text === "string") {
        const choice = await rate(event.data.text, feedbackReasons);
        if (choice === "negative") await shop.negativeFeedback(receipt.run_id);
        else if (choice !== "skip") await shop.negativeFeedback(receipt.run_id, choice);
      }
    }
    return await shop.getRun(receipt.run_id);
  } finally {
    await creator.revokeApp(grant.app.app_id, grant.app.revision);
  }
}
```

Both `LamposClient` and `LamposBusinessClient` accept `negativeFeedback(runId, reason?)`. Passing `null`, an empty string or free text rejects the promise with `TypeError`. The first accepted vote fixes the category. A changed reason rejects with `LamposError` and `status === 409`.

Check `suite.diagnostic_only` before requesting a candidate. The chosen suite reference also appears on `campaign.agent_suite`. Manual triggers report `campaign.business_feedback_count === 0`. Use the creator's personal client to read the [automatic campaign counts](../README.md#read-the-campaign-correctly).

```ts
for (const campaign of await client.listEvolutionCampaigns(agent)) {
  const reasons = campaign.business_feedback_reasons ?? {};
  const classified = businessFeedbackReasons.reduce((sum, key) => sum + (reasons[key] ?? 0), 0);
  console.log(campaign.campaign_id, reasons, "unclassified", campaign.business_feedback_count - classified);
}
```

During an active business canary, read `campaign.trial?.feedback` for live negative conversation ratings. Each of `baseline` and `candidate` reports all five reasons plus `unclassified` for votes without a reason. Divide each count by that arm's `baseline_runs` or `candidate_runs` only when the denominator is positive. An absent report means unavailable. A measured zero means no votes in that category. Briefing reviews remain in `trial.briefings`.

For a published business tool, pass each fixture's arguments and result as JSON object strings. See the [order lookup suite](../../examples/business-sdk#test-tool-selection-without-contacting-the-order-service) and [matching rules](../README.md#tool-replay-rules).

```ts
import type { EvalCase, EvalToolCall, EvalTurnCheck } from "@lampos/sdk";

const lookup: EvalToolCall = {
  turn: 1, name: "order_lookup", arguments: JSON.stringify({ id: "R-78" }), result: JSON.stringify({ state: "DELAYED" }),
};
const state: EvalTurnCheck = { turn: 1, answer: "DELAYED" };
const delayed: EvalCase = {
  id: "delayed", prompt: "Look up R-78 and return only its state.", tool_calls: [lookup],
  turn_checks: [state], followups: ["Now return just the order ID."], answer: "R-78",
};
const known: EvalCase = {
  id: "known", prompt: "My order is packed. Repeat its state in uppercase.",
  expect_no_tool_calls: true, answer: "PACKED",
};
```

The [second case](../README.md#test-when-the-agent-should-skip-tools) offers tools and fails on any proposal. Check `row.tool_calls_expected === 0` to identify a measured no-call case. An absent count means no measurement.

For [ordered lookups](../README.md#require-a-later-model-step), use `stage: 1` on the first group of calls and `stage: 2` on calls that must wait for the first group to finish. Omit the field throughout a turn to accept any order.
Read `row.tool_calls_premature` to count exact later-stage proposals made too early. A measured zero is distinct from `undefined`.

Read `row.failed_turns ?? []` on a graded case to see if the first reply missed the [intermediate check](../README.md#grade-intermediate-replies). The final reply has its own reference.

Test an event before subscribing by including the following case alongside a [positive alert case](../README.md#grade-business-events) in the creator suite. The fixture uses an encoded string. A live call to `pushEvent` takes an object.

```ts
const quiet: EvalCase = {
  id: "on-time", prompt: "Report the order ID only if delivery is delayed. Otherwise stay silent.",
  event_payload: JSON.stringify({ order: "R-79", state: "ON_TIME" }),
  expect_suppressed: true, answer: "",
};
```

On a completed evaluation, inspect `row.event_decision` and `row.status` together. A publication can fail because the text is wrong.

Use two job details to [compare event metrics](../README.md#compare-event-metrics). An incomplete comparison preserves the available counts and returns `null` for the rate changes.

```ts
import { compareEventMetrics, type CreatorAPI } from "@lampos/sdk";

async function compareAlerts(owner: CreatorAPI, agentId: string, oldJobId: string, newJobId: string) {
  const baseline = await owner.getEvalJob(agentId, oldJobId);
  const candidate = await owner.getEvalJob(agentId, newJobId);
  return compareEventMetrics(baseline, candidate);
}
```

### Grade structured replies

Pass the [restricted schema](../README.md#grade-structured-replies) as an encoded `answer` string. This example checks both assistant replies in the same case.

```ts
import type { EvalGrader } from "@lampos/sdk";

const grader: EvalGrader = "json_schema";
const answer = JSON.stringify({
  type: "object", properties: { count: { type: "integer", minimum: 0 } },
  required: ["count"], additionalProperties: false,
});
const countCase: EvalCase = {
  id: "order-count", prompt: "Return the order count as JSON with one integer field named count.",
  turn_checks: [{ turn: 1, grader, answer }],
  followups: ["Add one order and use the same JSON format."], grader, answer,
};
```

This checks the format and nonnegative range. Use a known value with `json_equal` to test the exact count. Read `row.json_schema_matched` for the final reply. Check `=== false` to distinguish failure from missing evidence.

## Wire contract notes

- Supply `modifiedArgs` only with `MODIFY_AND_APPROVE`. Only `REJECT` accepts the `feedback` option on an approval decision. Decisions and cancellation return the current `RunRecord`.
- Use `attachmentIds`, `canvasSelection`, `responseDirectives`, `mode` or `overrides` for message options. The Gateway rejects arbitrary metadata.
- `steerSession`, `approveInboxItem` and `triggerEvolution` generate an idempotency key. To handle application-level retries, create it once and reuse `{ idempotencyKey: key }` with the same input. An evolution key must be a lowercase UUID. Campaign fields include `campaign_id` and `rollout_status`.
- `startCall()` requests a voice call on the primary session. Use `{ mode: "VIDEO_CALL", transport: "auto" }` for video with negotiated transport. Omit `syncCallContext` to inherit the server setting. Keep the resulting access ticket private.
- `connectorCatalog()` distinguishes configured providers from supported ones. Each connection has `id` and `account_label`.
- `forkSession` returns the original `session_id` and a separate `child_session_id`. Use `previewRewind` and pass `expectedRevision` and `expectedHeadSeqNo` to a subsequent write. After an uncertain result, use `getTimelineOperation` with the original operation ID.

See [the shared SDK tests](../README.md) to run the local conformance suite.
