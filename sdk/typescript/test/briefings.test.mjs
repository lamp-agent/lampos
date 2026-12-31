import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import {
  businessFeedbackReasons, businessOutcomes, compareEventMetrics, feedbackReasons, LamposBusinessClient, LamposClient,
} from "../dist/index.js";

const fixture = JSON.parse(readFileSync(new URL("../../contracts.json", import.meta.url), "utf8"));
const { eventAssessments: requests, eventGraded: base, eventQueued: queued } = fixture;
const metrics = base.event_metrics;
const next = { agent_version: 3, job_id: fixture.key };
const baseUrl = "https://example.test";
const malformed = { status: 502, code: "invalid_response" };
const clientFor = row => new LamposClient({ baseUrl, fetchImpl: async () => Response.json(row) });

test("creator history opts into aggregate pages with an exclusive UUID cursor", async () => {
  const row = { ...fixture.campaigns[0], history: { candidates: [] } };
  delete row.trial;
  const calls = [];
  const client = new LamposClient({ baseUrl, accessToken: "creator", fetchImpl: async (input) => {
    calls.push(new URL(String(input)).search);
    return Response.json([row]);
  }});
  const options = { historyDays: 30, before: row.campaign_id };
  assert.deepEqual(await client.listEvolutionCampaigns("writer", options), [row]);
  for (const bad of [{ historyDays: 0 }, { historyDays: 31 }, { historyDays: 1.5 },
    { before: row.campaign_id }, { historyDays: 30, before: "unknown" }]) {
    await assert.rejects(client.listEvolutionCampaigns("writer", bad), TypeError);
  }
  assert.deepEqual(calls, ["?history_days=30&before=" + row.campaign_id]);
});

test("job details include event metrics on creation, idempotent replay and polling only", async () => {
  const { body } = requests[0];
  const options = { agentVersion: body.agent_version, operationId: body.operation_id,
    suite: { version: body.suite_version, sha256: body.suite_sha256 } };
  const { cases, event_metrics, ...summary } = base;
  const replies = [queued, base];
  const { creator } = new LamposClient({ baseUrl, async fetchImpl(url, init) {
    if (init.method === "POST") {
      assert.deepEqual(JSON.parse(init.body), body);
      return Response.json(replies.shift(), { status: 202 });
    }
    return Response.json(url.endsWith(base.job_id) ? base : { items: [summary] });
  } });
  assert.deepEqual(await creator.startEvalJob("writer", options), queued);
  assert.deepEqual(await creator.startEvalJob("writer", options), base);
  assert.deepEqual(await creator.getEvalJob("writer", base.job_id), base);
  assert.deepEqual(await creator.listEvalJobs("writer"), [summary]);
  await assert.rejects(clientFor({ items: [base] }).creator.listEvalJobs("writer"), malformed);
});

test("invalid partitions, decisions or rates cannot appear as usable metrics", async () => {
  for (const event_metrics of [null, [], ...[
    { unknown: undefined }, { total: 6 }, { pending: true }, { errors: -1 }, { unknown: 0.5 },
    { recall: 0 }, { miss_rate: null }, { false_positive_rate: 1.1 },
    { false_positives: 2, true_negatives: 0, false_positive_rate: 1 },
  ].map(changes => ({ ...metrics, ...changes }))]) {
    const { creator } = clientFor({ ...base, event_metrics });
    await assert.rejects(creator.getEvalJob("writer", base.job_id), malformed);
  }
});

test("decision metrics include a correct publication with incorrect wording", () => {
  const candidate = structuredClone({ ...base, ...next });
  candidate.cases[3] = { ...candidate.cases[0], id: "late" };
  Object.assign(candidate.event_metrics, { true_positives: 2, false_negatives: 1, recall: 2 / 3, miss_rate: 1 / 3 });
  const result = compareEventMetrics(base, candidate);
  assert.equal(result.status, "complete");
  assert.equal(result.baseline.true_positives, 1);
  assert.deepEqual(result.delta, { recall: 1 / 3, miss_rate: -1 / 3, false_positive_rate: 0 });
  for (const change of [{ agent_id: "other" }, { agent_version: 2 }, { suite_sha256: "f".repeat(64) }, { suite_version: 9 }]) {
    assert.throws(() => compareEventMetrics(base, { ...candidate, ...change }), TypeError);
  }
});

test("legacy, unknown, pending and errored observations do not yield rate changes", () => {
  const { event_metrics, ...legacy } = base;
  assert.deepEqual(compareEventMetrics(base, { ...legacy, ...next }),
    { status: "unreported", baseline: metrics, candidate: null, delta: null });
  for (const reason of ["queued", "missing", "contradiction", "error"]) {
    const row = structuredClone({ ...base, ...next });
    Object.assign(row.event_metrics, { unknown: 1, true_positives: 0, recall: 0, miss_rate: 1 });
    if (reason === "queued") {
      Object.assign(row, queued, next);
      delete row.cases;
    } else if (reason === "missing") {
      delete row.cases[0].event_decision;
    } else if (reason === "error") {
      Object.assign(row.cases[0], { status: "ERROR", error_code: "quota_exceeded" });
      Object.assign(row, { errors: 1, failed: 3 });
      Object.assign(row.event_metrics, { unknown: 0, errors: 1 });
    } else row.cases[0].error_code = "event_decision_mismatch";
    const result = compareEventMetrics(base, row);
    assert.equal(result.status, "incomplete");
    assert.equal(result.delta, null);
  }
  const quiet = { ...base, total: 1, completed: 1, passed: 1, failed: 0, cases: [base.cases[2]],
    event_metrics: { ...queued.event_metrics, total: 1, pending: 0, true_negatives: 1, false_positive_rate: 0 } };
  assert.deepEqual(compareEventMetrics(quiet, { ...quiet, ...next }).delta, { recall: null, miss_rate: null, false_positive_rate: 0 });
});

test("business outcome binds the actor and accepts only final verdicts", async () => {
  assert.deepEqual(businessOutcomes, fixture.businessOutcomes);
  const auth = { baseUrl, appKey: "fixture-key-".repeat(3), userId: "owner" };
  const replies = [204, 204, 409, 200];
  const sent = [];
  const app = new LamposBusinessClient({ ...auth, async fetchImpl(url, init) {
    assert.equal(url, baseUrl + "/v1/agent-api/runs/" + fixture.run + "/business-outcome");
    assert.equal(init.method, "POST");
    assert.equal(init.headers.get("X-Lamp-Actor-ID"), "owner");
    sent.push(JSON.parse(init.body));
    return new Response(null, { status: replies.shift() });
  } });
  for (const value of ["", null, "pending", "incorrect_answer", "PASSED", {}, false]) {
    await assert.rejects(app.reportBusinessOutcome(fixture.run, value), TypeError);
  }
  for (const opts of [{ baseUrl, accessToken: "fixture" }, { ...auth, actorType: "AGENT" }]) {
    const actor = new LamposBusinessClient({ ...opts, fetchImpl() { assert.fail(); } });
    await assert.rejects(actor.reportBusinessOutcome(fixture.run, "failed"), TypeError);
  }
  assert.equal(sent.length, 0);
  await app.reportBusinessOutcome(fixture.run, "duplicate");
  await app.reportBusinessOutcome(fixture.run, "duplicate");
  await assert.rejects(app.reportBusinessOutcome(fixture.run, "succeeded"), { status: 409 });
  await assert.rejects(app.reportBusinessOutcome(fixture.run, "succeeded"), malformed);
  assert.deepEqual(sent, ["duplicate", "duplicate", "succeeded", "succeeded"].map(outcome => ({ outcome })));
});

test("business outcome counts require both arms and distinguish pending work", async () => {
  const [campaign] = fixture.campaigns;
  const outcomes = fixture.trialOutcomes;
  const trial = { ...campaign.trial, outcomes };
  const row = { ...campaign, trial };
  assert.deepEqual(await clientFor([row]).listEvolutionCampaigns("writer"), [row]);
  const invalid = [null, { baseline: outcomes.baseline }, { ...outcomes, extra: {} }];
  for (const side of ["baseline", "candidate"]) {
    for (const pending of [-1, 0.5, true, null]) invalid.push({ ...outcomes, [side]: { ...outcomes[side], pending } });
    const { succeeded, ...rest } = outcomes[side];
    invalid.push({ ...outcomes, [side]: rest });
  }
  for (const bad of [{ ...row, rollout_status: "PROMOTED" }, { ...row, trial: { ...trial, business_traffic: false } },
      ...invalid.map(value => ({ ...row, trial: { ...trial, outcomes: value } }))]) {
    await assert.rejects(clientFor([bad]).listEvolutionCampaigns("writer"), malformed);
  }
});

test("a closed cohort retains its business results and decision deadline", async () => {
  const [campaign] = fixture.campaigns;
  const trial = { ...campaign.trial, outcomes: fixture.trialOutcomes, ...fixture.trialCutoff };
  const row = { ...campaign, trial };
  assert.deepEqual(await clientFor([row]).listEvolutionCampaigns("writer"), [row]);
  const { deadline, ...withoutDeadline } = trial;
  const { outcomes, ...withoutResults } = trial;
  for (const bad of [withoutResults, withoutDeadline, { ...trial, business_traffic: false },
      { ...trial, deadline: null }, { ...trial, enrollment_closed_at: "2026-01-01T00:00:00" },
      { ...trial, enrollment_closed_at: "2026-02-30T12:00:00Z" }]) {
    await assert.rejects(clientFor([{ ...campaign, trial: bad }]).listEvolutionCampaigns("writer"), malformed);
  }
});

test("one reviewed decision per authorized human run, distinct from feedback labels", async () => {
  const derived = ["false_positive", "false_negative", "incorrect_briefing"];
  assert.deepEqual(businessFeedbackReasons, [...feedbackReasons, ...derived]);
  const cases = [requests[2], requests[2], requests[3]];
  const auth = { baseUrl, appKey: "fixture-key-".repeat(3), userId: "owner" };
  const app = new LamposBusinessClient({ ...auth, async fetchImpl(url, init) {
    const request = cases.shift();
    assert.equal(url, baseUrl + "/v1/agent-api" + request.path.replace("{run_id}", fixture.run));
    assert.equal(init.method, "POST");
    assert.equal(init.headers.get("X-Lamp-Actor-ID"), "owner");
    assert.deepEqual(JSON.parse(init.body), request.body);
    return cases.length ? new Response(null, { status: 204 }) : Response.json({}, { status: 409 });
  } });
  const personal = new LamposClient({ baseUrl, fetchImpl() { assert.fail(); } });
  for (const reason of derived) {
    await assert.rejects(app.negativeFeedback(fixture.run, reason), TypeError);
    await assert.rejects(personal.negativeFeedback(fixture.run, reason), TypeError);
  }
  for (const fields of fixture.invalidBriefingReviews) {
    await assert.rejects(app.reviewBriefing(fixture.run, fields.expected_decision, fields.content_verdict), TypeError);
  }
  for (const value of ["", null, [], "PUBLISH", "wrong_tool", "false_positive"]) {
    await assert.rejects(app.reviewBriefing(fixture.run, value), TypeError);
  }
  for (const opts of [{ baseUrl, accessToken: "fixture" }, { ...auth, actorType: "AGENT" }]) {
    const actor = new LamposBusinessClient({ ...opts, fetchImpl() { assert.fail(); } });
    await assert.rejects(actor.reviewBriefing(fixture.run, "publish"), TypeError);
    await assert.rejects(actor.getEventStatus(fixture.eventTrigger.id, "event"), TypeError);
  }
  assert.equal(cases.length, 3);
  await app.reviewBriefing(fixture.run, "publish");
  await app.reviewBriefing(fixture.run, "publish");
  await assert.rejects(app.reviewBriefing(fixture.run, "suppress"), { status: 409 });
  assert.equal(cases.length, 0);
});

test("a content verdict can follow a decision and retries preserve both", async () => {
  const auth = { baseUrl, appKey: "fixture-key-".repeat(3), userId: "owner" };
  for (const [recorded, changed] of [[4, 5], [5, 4]]) {
    const sent = [];
    const app = new LamposBusinessClient({ ...auth, async fetchImpl(url, init) {
      sent.push(JSON.parse(init.body));
      return sent.length < 5 ? new Response(null, { status: 204 }) : Response.json({}, { status: 409 });
    } });
    await app.reviewBriefing(fixture.run, "publish");
    for (let i = 0; i < 2; i++) await app.reviewBriefing(fixture.run, "publish", requests[recorded].body.content_verdict);
    await app.reviewBriefing(fixture.run, "publish");
    await assert.rejects(app.reviewBriefing(fixture.run, "publish", requests[changed].body.content_verdict), { status: 409 });
    assert.deepEqual(sent, [2, recorded, recorded, 2, changed].map(i => requests[i].body));
  }
  // Only the Gateway can verify whether the run actually published.
  const suppressed = new LamposBusinessClient({ ...auth, fetchImpl: async () => Response.json({}, { status: 409 }) });
  await assert.rejects(suppressed.reviewBriefing(fixture.run, "publish", "incorrect"), { status: 409 });
});

test("trial content counts cover only true positives", async () => {
  for (const side of ["baseline", "candidate"]) {
    for (const [valid, cases] of [[true, fixture.validBriefingContentCounts], [false, fixture.invalidBriefingContentCounts]]) {
      for (const fields of cases) {
        const row = structuredClone(fixture.campaigns[0]);
        row.business_feedback_reasons.incorrect_briefing = 1;
        Object.assign(row.trial.briefings[side], fields);
        const client = new LamposClient({ baseUrl, fetchImpl: async () => Response.json([row]) });
        if (valid) assert.deepEqual(await client.listEvolutionCampaigns("writer"), [row]);
        else await assert.rejects(client.listEvolutionCampaigns("writer"), { status: 502, code: "invalid_response" });
      }
    }
  }
});

test("lookup finds one suppressed run shared by two events", async () => {
  const trigger = fixture.eventTrigger.id;
  const checks = [...fixture.batchLookups];
  const app = new LamposBusinessClient({ baseUrl, appKey: "fixture-key-".repeat(3), userId: "owner",
    async fetchImpl(url, init) {
      const entry = checks.shift();
      const path = entry.path.replace("{trigger_id}", trigger).replace("{session_id}", fixture.session);
      assert.equal(url, baseUrl + "/v1/agent-api" + path + (entry.query ?? ""));
      assert.equal(init.method ?? "GET", entry.method ?? "POST");
      assert.equal(init.headers.get("X-Lamp-Actor-ID"), "owner");
      assert.deepEqual(init.body ? JSON.parse(init.body) : undefined, entry.body);
      return Response.json(fixture[entry.response]);
    },
  });
  const states = [];
  for (const entry of fixture.batchLookups.slice(0, -1)) {
    states.push(await app.getEventStatus(trigger, entry.body.external_event_id));
    assert.deepEqual(states.at(-1), fixture[entry.response]);
  }
  const runs = await app.listSessionRuns(fixture.session);
  assert.equal(runs[0].origin, "PROACTIVE_EVENT_BATCH");
  assert.equal(runs[0].id, states[1].run_id);
  assert.equal(states[1].run_id, states[2].run_id);
  assert.equal(checks.length, 0);
});

test("review state is opt-in and actor-bound", async () => {
  const trigger = fixture.eventTrigger.id;
  const auth = { baseUrl, appKey: "fixture-key-".repeat(3), userId: "owner" };
  for (const entry of fixture.eventReviewLookups) {
    const row = fixture[entry.response];
    const app = new LamposBusinessClient({ ...auth, async fetchImpl(url, init) {
      assert.equal(url, baseUrl + "/v1/agent-api" + entry.path.replace("{trigger_id}", trigger));
      assert.equal(init.headers.get("X-Lamp-Actor-ID"), "owner");
      assert.deepEqual(JSON.parse(init.body), entry.body);
      return Response.json(row);
    } });
    assert.deepEqual(await app.getEventStatus(trigger, entry.body.external_event_id, { includeReview: true }), row);
  }
  const legacy = new LamposBusinessClient({ ...auth, async fetchImpl(_, init) {
    assert.deepEqual(JSON.parse(init.body), { external_event_id: "event" });
    return Response.json(fixture.eventBatch);
  } });
  await legacy.getEventStatus(trigger, "event", { includeReview: false });
  const app = new LamposBusinessClient({ ...auth, fetchImpl: () => assert.fail("Unexpected request") });
  for (const options of [null, true, [], { include_review: true }, { includeReview: null },
    { includeReview: 1 }, { includeReview: "false" }, { includeReview: true, expectedDecision: "publish" }]) {
    await assert.rejects(app.getEventStatus(trigger, "event", options), TypeError);
  }
});

test("review state required only for requested completed batches", async () => {
  function lookup(row, includeReview = true) {
    const app = new LamposBusinessClient({ baseUrl, appKey: "fixture-key-".repeat(3), userId: "owner",
      fetchImpl: async () => Response.json(row) });
    return app.getEventStatus(fixture.eventTrigger.id, "event", { includeReview });
  }
  for (const status of fixture.eventRunStatuses) {
    const row = { ...fixture.eventBatch, status, batch_size: 32 };
    assert.deepEqual(await lookup(row, false), row);
    if (["COMPLETED", "COMPLETED_SUPPRESSED"].includes(status)) {
      await assert.rejects(lookup(row), malformed);
      for (const review_state of fixture.eventReviewStates) {
        const graded = { ...row, review_state };
        assert.deepEqual(await lookup(graded), graded);
        await assert.rejects(lookup(graded, false), malformed);
      }
      for (const review_state of [null, false, 1, [], "publish", "UNKNOWN"]) {
        await assert.rejects(lookup({ ...row, review_state }), malformed);
      }
      await assert.rejects(lookup({ ...row, review_state: "OPEN", expected_decision: "publish" }), malformed);
    } else {
      assert.deepEqual(await lookup(row), row);
      await assert.rejects(lookup({ ...row, review_state: "OPEN" }), malformed);
    }
  }
  for (const row of [fixture.eventBuffered, fixture.eventCanceled]) {
    assert.deepEqual(await lookup(row), row);
    await assert.rejects(lookup({ ...row, review_state: "OPEN" }), malformed);
  }
  await assert.rejects(lookup({ ...fixture.eventReviewOpen, batch_size: 33 }), malformed);
  await assert.rejects(lookup({ ...fixture.eventBatch, status: "FUTURE_STATUS" }), malformed);
});

test("lookup never guesses a run ID from a partial or unrelated result", async () => {
  const batch = fixture.eventBatch;
  const trigger = fixture.eventTrigger.id;
  const auth = { baseUrl, appKey: "fixture-key-".repeat(3), userId: "owner" };
  const appFor = data => new LamposBusinessClient({ ...auth, fetchImpl: async () => Response.json(data) });
  for (const value of [null, {}, { status: "COMPLETED" }, { status: "CANCELED", batch_size: 1 },
    { ...batch, status: "BUFFERED" }, { ...batch, batch_size: 0 }, { ...batch, run_id: "invalid" },
    { ...batch, batch_size: true }, { ...batch, payload: {} }]) {
    await assert.rejects(appFor(value).getEventStatus(trigger, "shipment"), malformed);
  }
  const canceled = { ...batch, status: "CANCELED" };
  assert.deepEqual(await appFor(canceled).getEventStatus(trigger, "shipment"), canceled);
  const app = new LamposBusinessClient({ ...auth, async fetchImpl(url) {
    assert.ok(url.endsWith("/runs?limit=5&status=WAITING_APPROVAL"));
    return Response.json([]);
  } });
  for (const limit of [false, 0, 201]) await assert.rejects(app.listSessionRuns(fixture.session, { limit }), TypeError);
  await assert.rejects(app.listSessionRuns(fixture.session, { status: "COMPLETED" }), TypeError);
  await assert.rejects(app.getEventStatus(trigger, ""), TypeError);
  assert.deepEqual(await app.listSessionRuns(fixture.session, { status: "WAITING_APPROVAL", limit: 5 }), []);
  await assert.rejects(appFor(fixture.eventRuns).listSessionRuns(fixture.key), malformed);
});

test("missing briefing arm counters are not measured zeros", async () => {
  const [campaign] = fixture.campaigns;
  const stats = campaign.trial.briefings;
  for (const briefings of [null, {}, { ...stats, requires_publish: 1 }, { ...stats, candidate: {} },
    { ...stats, requires_publish: false, requires_suppress: false },
    { ...stats, baseline: { ...stats.baseline, pending: -1 } }, { ...stats, candidate: { ...stats.candidate, failed: false } }]) {
    const row = { ...campaign, trial: { ...campaign.trial, briefings } };
    await assert.rejects(clientFor([row]).listEvolutionCampaigns("writer"), malformed);
  }
});
