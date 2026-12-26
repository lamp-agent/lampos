import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import test from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { LamposBusinessClient, LamposClient } from "../dist/index.js";

const stack = process.env.SDK_CREATOR_GATEWAY;
const baseUrl = stack || process.env.LAMP_SDK_GATEWAY;
const fixtures = JSON.parse(readFileSync(new URL("../../contracts.json", import.meta.url), "utf8"));

test("state checks preserve repeated effects and reject invalid transitions before transport", async () => {
  const item = fixtures.stateCase;
  const check = item.state_check;
  const sent = [];
  const { creator } = new LamposClient({ baseUrl: "https://example.test", async fetchImpl(url, init) {
    sent.push(JSON.parse(init.body).cases);
    return Response.json(fixtures.suite, { status: 201 });
  } });
  const publish = rows => creator.publishEvalSuite("writer", rows, { expectedVersion: 0, operationId: randomUUID() });
  const invalid = fixtures.invalidStateOverrides.map(bad => ({ state_check: { ...check, ...bad } }));
  invalid.push({ tool_calls: item.tool_calls.map(({ stage, ...call }) => call) }, { state_check: null },
    { state_check: { ...check, expected: { status: "x", stock: "返".repeat(86) } } });
  for (const change of invalid) await assert.rejects(publish([{ ...item, ...change }]), TypeError, JSON.stringify(change));
  assert.equal(sent.length, 0);
  const variant = { ...check, expected_effects: {}, transitions: [{ fixture: 1, effects: ["a", "a"] }] };
  const cases = [item, { ...item, id: "duplicate", state_check: variant }];
  await publish(cases);
  assert.deepEqual(sent, [cases]);
});

test("tool stages are per turn and preserve exact JSON", async () => {
  const cases = [...fixtures.toolStageCases];
  const [base] = cases;
  const [first] = base.tool_calls;
  const { stage, ...unordered } = first;
  const scenario = calls => ({ ...base, id: "scenario-" + cases.length, followups: ["Next"], tool_calls: calls });
  cases.push(scenario([first, { ...unordered, turn: 2 }]));
  cases.push(scenario([unordered, { ...first, turn: 2 }]));
  cases.push(scenario(Array.from({ length: 8 }, (_, i) => ({ ...first, stage: i + 1 }))));
  cases.push(scenario(fixtures.distinctToolArguments.map(raw => ({ ...first, arguments: raw }))));
  const invalid = fixtures.invalidToolStages.map(sequence => sequence.map((fields, i) =>
    ({ ...unordered, arguments: JSON.stringify({ id: i }), ...fields })));
  for (const [left, right] of fixtures.equivalentToolArguments) {
    for (const template of [first, unordered]) {
      invalid.push([{ ...template, arguments: left }, { ...template, arguments: right, result: "{}" }]);
    }
    cases.push(scenario([{ ...first, arguments: left }, { ...first, arguments: right, stage: 2 }]));
  }
  const suite = { ...fixtures.suite, case_count: cases.length, diagnostic_only: false };
  const requests = [];
  const { creator } = new LamposClient({
    baseUrl: "https://example.test",
    async fetchImpl(url, init) {
      requests.push(JSON.parse(init.body).cases);
      return Response.json(suite, { status: 201 });
    },
  });
  const publish = rows => creator.publishEvalSuite("writer", rows, { expectedVersion: 0, operationId: randomUUID() });
  for (const calls of invalid) await assert.rejects(publish([scenario(calls)]), TypeError, JSON.stringify(calls));
  assert.equal(requests.length, 0);
  assert.deepEqual(await publish(cases), suite);
  assert.deepEqual(requests, [cases]);
});

test("creator preserves tool restraint and rejects conflicts before transport", async () => {
  const cases = fixtures.toolRestraintCases;
  const suite = { ...fixtures.suite, case_count: cases.length, diagnostic_only: false };
  const requests = [];
  const { creator } = new LamposClient({
    baseUrl: "https://example.test",
    async fetchImpl(url, init) {
      requests.push(JSON.parse(init.body).cases);
      return Response.json(suite, { status: 201 });
    },
  });
  const publish = rows => creator.publishEvalSuite("writer", rows, { expectedVersion: 0, operationId: randomUUID() });
  for (const options of fixtures.invalidToolRestraintOptions) {
    await assert.rejects(publish([{ ...cases[1], ...options }]), TypeError);
  }
  assert.equal(requests.length, 0);
  assert.deepEqual(await publish(cases), suite);
  assert.deepEqual(requests, [cases]);
});

test("one review covers both silent events without adding an IM message", {
  skip: !stack, timeout: 60000,
}, async () => {
  const { creator } = new LamposClient({ baseUrl, accessToken: process.env.SDK_CREATOR_BEARER });
  const agent = "shipment-review-ts";
  const prompt = "TS shipment review. Notify only for an hour or more of delay.";
  await creator.createAgent(agent, { system_prompt: "Summarize delivery changes." });
  const cases = [5, 60, 20, 90].map(minutes => ({
    id: "delay-" + minutes, prompt, event_payload: JSON.stringify({ minutes }),
    grader: "exact", answer: minutes < 60 ? "" : "delayed", ...(minutes < 60 ? { expect_suppressed: true } : {}),
  }));
  await creator.publishEvalSuite(agent, cases, { expectedVersion: 0, operationId: randomUUID() });
  await creator.setEvolutionPolicy(agent, { enabled: true, mode: "SUGGEST_ONLY", allowed_targets: ["PROMPT"] });
  const grant = await creator.createApp("Shipment reviews", agent, { canaryEnabled: true });
  try {
    const customer = userId => new LamposBusinessClient({ baseUrl, appKey: grant.appKey, userId });
    const app = customer("buyer-ts");
    const receipt = await app.sendAgentMessage(agent, "Confirm.", {
      externalSessionKey: "deliveries-ts", externalMessageId: randomUUID(),
    });
    let last;
    for await (last of app.streamRun(receipt, { signal: AbortSignal.timeout(20000) })) {}
    assert.equal(last.event, "agent.run.completed");
    const history = await app.getSessionEvents(receipt.session_id);
    const trigger = await app.createEventTrigger(agent, {
      sessionId: receipt.session_id, instruction: prompt, operationId: randomUUID(),
      maxBatchSize: 2, coalesceWindowMs: 60000,
    });
    const lookup = id => app.getEventStatus(trigger.id, id, { includeReview: true });
    const push = id => app.pushEvent(trigger.id, { minutes: 5 }, {
      externalEventId: id, triggerRevision: trigger.revision,
    });
    await push("first");
    assert.deepEqual(await lookup("first"), { status: "BUFFERED" });
    await push("second");
    let batch = await lookup("first");
    for (let n = 0; n < 100 && batch.status !== "COMPLETED_SUPPRESSED"; n++) {
      await sleep(150);
      batch = await lookup("first");
    }
    assert.equal(batch.status, "COMPLETED_SUPPRESSED");
    assert.equal(batch.batch_size, 2);
    assert.equal(batch.review_state, "OPEN");
    assert.deepEqual(await lookup("second"), batch);
    assert.deepEqual(await app.getEventStatus(trigger.id, "first"),
      { status: batch.status, run_id: batch.run_id, batch_size: 2 });
    await assert.rejects(customer("someone-else").getEventStatus(trigger.id, "first", { includeReview: true }),
      err => [403, 404].includes(err.status));
    await assert.rejects(app.reviewBriefing(batch.run_id, "publish", "incorrect"), { status: 409 });
    assert.deepEqual(await lookup("first"), batch);
    await app.reviewBriefing(batch.run_id, "suppress");
    await app.reviewBriefing(batch.run_id, "suppress");
    await assert.rejects(app.reviewBriefing(batch.run_id, "publish"), { status: 409 });
    assert.deepEqual(await lookup("second"), { ...batch, review_state: "REVIEWED" });
    assert.deepEqual(await app.getSessionEvents(receipt.session_id), history);
  } finally {
    await creator.revokeApp(grant.app.app_id, grant.app.revision);
  }
});

test("creator preserves event payload text and reads observed decisions", async () => {
  const prompt = "Report delayed orders only.";
  const cases = [
    { id: "delay", prompt, event_payload: '{ "order":9007199254740993, "delayed":true }', grader: "contains", answer: "delayed" },
    { id: "quiet", prompt, event_payload: "{}", expect_suppressed: true, answer: "", grader: "exact" },
    { id: "ordinary", prompt: "Ready?", expect_suppressed: false, answer: "Ready" },
  ];
  const suite = { version: 1, sha256: "c".repeat(64), case_count: 3, diagnostic_only: false, created_at: "2026-10-06T00:00:00Z" };
  const rows = [
    { id: "delay", status: "PASSED", event_decision: "publish", output: "delayed", steps: 1, elapsed_ms: 10 },
    { id: "quiet", status: "FAILED", event_decision: "publish", output: "update",
      error_code: "event_decision_mismatch", steps: 1, elapsed_ms: 10 },
    { id: "ordinary", status: "PASSED", steps: 1, elapsed_ms: 10 },
  ];
  const job = { job_id: randomUUID(), agent_id: "writer", agent_version: 1, status: "COMPLETED",
    suite_version: 1, suite_sha256: suite.sha256, total: 3, completed: 3, passed: 2, failed: 1, errors: 0,
    cases: rows, created_at: suite.created_at, updated_at: suite.created_at };
  const { creator } = new LamposClient({
    baseUrl: "https://example.test", accessToken: "creator-fixture",
    async fetchImpl(url, init) {
      if (init.method === "POST") {
        assert.ok(url.endsWith("/agents/writer/eval-suites"));
        assert.deepEqual(JSON.parse(init.body).cases, cases);
        return Response.json(suite, { status: 201 });
      }
      assert.ok(url.endsWith("/agents/writer/eval-jobs/" + job.job_id));
      return Response.json(job);
    },
  });
  assert.deepEqual(await creator.publishEvalSuite("writer", cases, { expectedVersion: 0, operationId: randomUUID() }), suite);
  assert.deepEqual((await creator.getEvalJob("writer", job.job_id)).cases, rows);
});

test("creator rejects invalid event cases before transport", async () => {
  const { creator } = new LamposClient({ baseUrl: "https://example.test", fetchImpl() { assert.fail(); } });
  const item = { id: "delivery", prompt: "Report delays.", answer: "Delayed" };
  const quiet = { event_payload: "{}", expect_suppressed: true, answer: "" };
  for (const options of [
    { expect_suppressed: true }, { expect_suppressed: null }, { expect_suppressed: 1 },
    { ...quiet, answer: " " }, { ...quiet, grader: "contains" }, { ...quiet, grader: "json_equal" },
    { ...quiet, expect_suppressed: false }, { ...quiet, followups: ["Next"] }, { ...quiet, turn_checks: [] },
    { ...quiet, tool_calls: [] }, { event_payload: "{}", grader: "json_equal" },
    ...["", "null", "true", "[]", "1", {}, null, "{", '{"state":NaN}', JSON.stringify({ id: "界".repeat(1363) })]
      .map(event_payload => ({ event_payload })),
  ]) {
    await assert.rejects(creator.publishEvalSuite("writer", [{ ...item, ...options }],
      { expectedVersion: 0, operationId: randomUUID() }), TypeError);
  }
});

test("creator rejects invalid turn checks before sending a request", async () => {
  const { creator } = new LamposClient({ baseUrl: "https://example.test", fetchImpl() { assert.fail(); } });
  const first = { turn: 1, answer: "Ready" };
  const second = { ...first, turn: 2 };
  const item = { id: "check", prompt: "Hi", followups: ["Continue", "Finish"], answer: "Done" };
  for (const turn_checks of [
    [], null, [first, first], [second, first], [first, second, second, second], [null], [{ turn: 1 }],
    [{ ...first, misc: 4 }], [{ ...first, turn: 3 }], [{ ...first, turn: true }], [{ ...first, turn: 0 }],
    [{ ...first, answer: " " }], [{ ...first, answer: "NUL\0" }], [{ ...first, answer: "界".repeat(1366) }],
    [{ ...first, grader: "regex" }], [{ ...first, grader: "json_equal", answer: "NaN" }],
    [{ ...first, grader: "contains", answer: "*".repeat(2049) }],
  ]) {
    await assert.rejects(creator.publishEvalSuite("writer", [{ ...item, turn_checks }],
      { expectedVersion: 0, operationId: randomUUID() }), TypeError);
  }
});

test("creator rejects invalid local tool fixtures", async () => {
  const { creator } = new LamposClient({ baseUrl: "https://example.test", fetchImpl() { assert.fail(); } });
  const call = { turn: 1, name: "order_lookup", arguments: "{}", result: "{}" };
  for (const tool_calls of [
    [], Array(9).fill(call), [{ ...call, turn: 2 }, call], [call, { ...call, result: '{"changed":true}' }],
    [{ ...call, turn: true }], [{ ...call, turn: 3 }], [{ ...call, name: "orders.read" }],
    [{ ...call, result: "[]" }], [{ ...call, arguments: {} }], [{ ...call, result: '{"bad":' }],
    [{ ...call, result: '{"bad":NaN}' }],
    [{ ...call, arguments: JSON.stringify({ id: "界".repeat(1400) }) }],
    [{ ...call, result: JSON.stringify({ id: "界".repeat(2800) }) }],
  ]) {
    await assert.rejects(creator.publishEvalSuite("writer",
      [{id: "a", prompt: "Hi", followups: ["More"], answer: "OK", tool_calls}],
      { expectedVersion: 0, operationId: randomUUID() }), TypeError);
  }
});

test("support desk preserves schema verdicts independently of intermediate drafts", {
  skip: !stack, timeout: 60000,
}, async () => {
  const { creator } = new LamposClient({ baseUrl, accessToken: process.env.SDK_CREATOR_BEARER });
  const agent = "sdk-router-ts";
  await creator.createAgent(agent, { system_prompt: "Triage customer tickets. Return JSON." });
  const cases = JSON.parse(readFileSync(new URL("../../../examples/business-sdk/support_router.json", import.meta.url), "utf8"));
  const suite = await creator.publishEvalSuite(agent, cases, { expectedVersion: 0, operationId: randomUUID() });
  const saved = await creator.getEvalSuite(agent, suite.version);
  assert.deepEqual(saved.cases, cases);
  const args = { suite, agentVersion: 1, operationId: randomUUID() };
  let job = await creator.startEvalJob(agent, args);
  for (let i = 0; i < 200 && ["QUEUED", "RUNNING"].includes(job.status); i++) {
    await sleep(200);
    job = await creator.getEvalJob(agent, job.job_id);
  }
  assert.equal(job.status, "COMPLETED");
  assert.equal(job.passed, 2);
  assert.equal(job.failed, 2);
  assert.deepEqual(job.cases.map(row => row.json_schema_matched), [true, false, true, true]);
  assert.equal(job.cases[1].error_code, "json_schema_mismatch");
  assert.deepEqual(job.cases[3].failed_turns, [1]);
  assert.equal(job.cases[3].error_code, "turn_checks_mismatch");
  assert.deepEqual((await creator.startEvalJob(agent, args)).cases, job.cases);
});

test("published remote tool definitions run with local order fixtures", {
  skip: !stack || !process.env.SDK_REPLAY_ENDPOINT, timeout: 60000,
}, async () => {
  const { creator } = new LamposClient({ baseUrl, accessToken: process.env.SDK_CREATOR_BEARER });
  const agent = "sdk-tools-ts";
  await creator.createAgent(agent, {
    system_prompt: "Check each order with order_lookup.",
    remote_tools: [{
      name: "order_lookup", type: "HTTP_WEBHOOK", description: "Read an order by ID.",
      parameters_schema: { type: "object", properties: { id: { type: "string" } }, required: ["id"], additionalProperties: false },
      endpoint_url: process.env.SDK_REPLAY_ENDPOINT, signing_secret: "ORDERS_HMAC", side_effect_class: "READ_ONLY",
    }],
  });
  const cases = JSON.parse(readFileSync(new URL("../../../examples/business-sdk/order_replay.json", import.meta.url), "utf8"));
  cases.push(...fixtures.toolRestraintCases, ...fixtures.toolStageCases);
  const audit = fixtures.auditStateCheck;
  cases[4] = { ...cases[4], state_check: audit };
  const repeated = { ...audit.transitions[2], effects: ["audit_record", "audit_record"] };
  cases.push({ ...cases[4], id: "duplicate-audit", state_check: {
    ...audit, transitions: [...audit.transitions.slice(0, 2), repeated],
  } });
  const suite = await creator.publishEvalSuite(agent, cases, { expectedVersion: 0, operationId: randomUUID() });
  const saved = await creator.getEvalSuite(agent, suite.version);
  assert.deepEqual(saved.cases[0].tool_calls, cases[0].tool_calls);
  assert.deepEqual(saved.cases[0].turn_checks, cases[0].turn_checks);
  for (const item of saved.cases.slice(2, 4)) {
    assert.equal(item.expect_no_tool_calls, true);
    assert.equal(item.tool_calls, undefined);
  }
  assert.deepEqual(saved.cases[4].tool_calls, cases[4].tool_calls);
  assert.deepEqual(saved.cases[4].state_check, audit);
  let job = await creator.startEvalJob(agent, { suite, agentVersion: 1, operationId: randomUUID() });
  for (let i = 0; i < 200 && ["QUEUED", "RUNNING"].includes(job.status); i++) {
    await sleep(200);
    job = await creator.getEvalJob(agent, job.job_id);
  }
  assert.equal(job.status, "COMPLETED");
  assert.deepEqual(job.cases[0].checked_turns, [1]);
  assert.equal(job.cases[0].failed_turns, undefined);
  assert.equal(job.cases[1].checked_turns, undefined);
  assert.deepEqual(job.cases[2].checked_turns, [1]);
  assert.equal(job.cases[3].error_code, "tool_calls_mismatch");
  assert.equal(job.cases[5].error_code, "tool_calls_mismatch");
  assert.deepEqual(job.cases.map(row => row.tool_calls_premature), [undefined, undefined, undefined, undefined, 0, 1, 0]);
  assert.deepEqual([job.cases[4].state_matched, job.cases[4].effects_matched], [true, true]);
  assert.deepEqual([job.cases[6].state_matched, job.cases[6].effects_matched], [true, false]);
  assert.equal(job.cases[6].error_code, "business_outcome_mismatch");
  assert.equal(job.cases[6].output, job.cases[4].output);
  assert.doesNotMatch(JSON.stringify(job), /audit_record/);
  assert.deepEqual(job.cases.map(row => [row.status, row.tool_calls_expected, row.tool_calls_observed, row.tool_calls_matched]),
    [["PASSED", 3, 3, 3], ["PASSED", 1, 1, 1], ["PASSED", 0, undefined, undefined], ["FAILED", 0, 1, undefined],
     ["PASSED", 3, 3, 3], ["FAILED", 2, 2, 1], ["FAILED", 3, 3, 3]]);
});

test("creator refuses incomplete evaluation preconditions", async () => {
  const client = new LamposClient({ baseUrl: "https://example.test" });
  for (const suite of [{ version: 0, sha256: "a".repeat(64) }, { version: 1 }, {}]) {
    await assert.rejects(client.triggerEvolution("writer", { suite }), TypeError);
  }
  await assert.rejects(client.creator.publishAgent("writer", {}, 0), TypeError);
  await assert.rejects(client.creator.publishEvalSuite("writer", [], { expectedVersion: 0, operationId: "bad" }), TypeError);
});

test("creator publication and, on PostgreSQL, evaluation, app rotation and pinned RSI", {
  skip: !baseUrl, timeout: 90000,
}, async () => {
  const client = new LamposClient({ baseUrl, accessToken: process.env.SDK_CREATOR_BEARER });
  if (!stack) await client.loginPasswordless({ handle: "sdk-creator-ts" });
  const c = client.creator;
  const agent = "sdk-creator-ts";
  const created = await c.createAgent(agent, { system_prompt: "Answer briefly." });
  assert.equal(created.version.version, 1);
  const published = await c.publishAgent(agent, { system_prompt: "Answer concisely." }, 1);
  const current = (await c.getAgent(agent, 2)).version;
  assert.equal(current.version, published.version);
  assert.equal(current.system_prompt, published.system_prompt);
  await assert.rejects(c.getAgent(agent, 1), { status: 409 });
  await assert.rejects(c.publishAgent(agent, { system_prompt: "Old version." }, 1), { status: 412 });
  if (!stack) return;

  const cases = [
    { id: "ready", prompt: "Confirm.", followups: ["Confirm the previous turn."], answer: "Confirmed.", must_pass: true },
    { id: "format", prompt: "Give a short title.", answer: "Oracle marker", correction: "Creator marker for shorter titles", priority: 3 },
  ];
  const publish = { operationId: randomUUID(), expectedVersion: 0 };
  const suite = await c.publishEvalSuite(agent, cases, publish);
  assert.equal(suite.diagnostic_only, false);
  assert.deepEqual(await c.publishEvalSuite(agent, cases, publish), suite);
  assert.deepEqual(await c.listEvalSuites(agent), [suite]);
  const detail = await c.getEvalSuite(agent, suite.version);
  assert.equal(detail.diagnostic_only, false);
  const stored = detail.cases;
  assert.deepEqual(stored[0].followups, cases[0].followups);
  assert.equal(stored[1].correction, cases[1].correction);
  await assert.rejects(c.publishEvalSuite(agent, [cases[0]], publish), { status: 409 });
  const other = new LamposClient({ baseUrl, accessToken: process.env.SDK_OTHER_BEARER });
  await assert.rejects(other.creator.getEvalSuite(agent, 1), err => [403, 404].includes(err.status));
  const run = { agentVersion: 2, suite, operationId: randomUUID() };
  let job = await c.startEvalJob(agent, run);
  assert.equal((await c.startEvalJob(agent, run)).job_id, job.job_id);
  for (let i = 0; i < 200 && ["QUEUED", "RUNNING"].includes(job.status); i++) {
    await sleep(200);
    job = await c.getEvalJob(agent, job.job_id);
  }
  assert.deepEqual([job.status, job.passed, job.failed, job.errors], ["COMPLETED", 1, 1, 0]);
  assert.deepEqual(job.cases.map(row => row.status), ["PASSED", "FAILED"]);
  const answer = job.cases[0];
  assert.deepEqual([answer.steps, answer.input_tokens, answer.output_tokens], [2, 240, 20]);
  assert.deepEqual(job.cases.map(row => row.cost_micros), [300, 150]);
  assert(!JSON.stringify(job).includes("Creator marker"));
  assert.equal((await c.listEvalJobs(agent))[0].job_id, job.job_id);
  const discard = await c.startEvalJob(agent, { ...run, operationId: randomUUID() });
  await c.cancelEvalJob(agent, discard.job_id);
  await c.cancelEvalJob(agent, discard.job_id);
  assert.equal((await c.getEvalJob(agent, discard.job_id)).status, "CANCELED");

  const grant = await c.createApp("TypeScript shop", agent);
  const { app } = grant;
  assert(!JSON.stringify(grant).includes(grant.appKey));
  assert((await c.listApps()).some(item => item.app_id === app.app_id));
  const customer = appKey => new LamposBusinessClient({ baseUrl, appKey, userId: "customer-ts" });
  const first = customer(grant.appKey);
  const receipt = await first.sendAgentMessage(agent, "Confirm.", { externalSessionKey: "customer-ts:case", externalMessageId: "message-1" });
  let last;
  for await (last of first.streamRun(receipt, { signal: AbortSignal.timeout(20000) })) {}
  assert.equal(last.event, "agent.run.completed");
  const rotated = await c.rotateApp(app.app_id, app.revision);
  await assert.rejects(first.getRun(receipt.run_id), { status: 401 });
  const second = customer(rotated.appKey);
  assert.equal((await second.getRun(receipt.run_id)).status, "COMPLETED");
  assert.equal((await second.getSessionEvents(receipt.session_id))[0].id, receipt.event_id);
  await second.negativeFeedback(receipt.run_id, "wrong_tool");
  await second.negativeFeedback(receipt.run_id, "wrong_tool");
  await second.negativeFeedback(receipt.run_id);
  await assert.rejects(second.negativeFeedback(receipt.run_id, "slow_response"), { status: 409 });
  await assert.rejects(c.revokeApp(app.app_id, app.revision), { status: 412 });
  await c.revokeApp(app.app_id, rotated.app.revision);
  await assert.rejects(second.getSession(receipt.session_id), { status: 401 });

  const policy = await c.setEvolutionPolicy(agent, { enabled: true, mode: "SUGGEST_ONLY", allowed_targets: ["PROMPT"] });
  assert.deepEqual(await c.getEvolutionPolicy(agent), policy);
  const campaign = await client.triggerEvolution(agent, { suite });
  for (const key of ["version", "sha256", "case_count", "diagnostic_only"]) assert.equal(campaign.agent_suite[key], suite[key]);
  assert.equal(campaign.business_feedback_count, 0);
  assert.deepEqual(campaign.business_feedback_reasons ?? {}, {});
  assert.equal((await client.listEvolutionCampaigns(agent))[0].campaign_id, campaign.campaign_id);
  const diagnostic = await c.publishEvalSuite(agent, [cases[0]], { expectedVersion: 1, operationId: randomUUID() });
  assert.equal(diagnostic.diagnostic_only, true);
  const row = await client.triggerEvolution(agent, { suite: diagnostic });
  assert.equal(row.agent_suite.diagnostic_only, true);
  assert.equal(row.business_feedback_count, 0);
});
