import test from "node:test";
import "./call-handoff.mjs";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { feedbackReasons, isCalendarPrepItem, LamposBusinessClient, LamposClient, LamposError } from "../dist/index.js";

const fixture = JSON.parse(readFileSync(new URL("../../contracts.json", import.meta.url), "utf8"));

test("personal calendar preparation uses two connections and quoted revisions", async () => {
  const { spec, metadata } = fixture.calendarPrep;
  const trigger = { ...spec, ...metadata }, path = "/triggers/" + metadata.id;
  const edited = { ...spec, cron: "*/10 * * * *" }, replacement = { ...trigger, ...edited, revision: 2 };
  const calls = [
    ["POST", "/triggers", null, spec, 201, trigger],
    ["GET", path, null, undefined, 200, trigger],
    ["PUT", path, '"1"', edited, 200, replacement],
    ["DELETE", path, '"2"', undefined, 204, null],
  ];
  const client = new LamposClient({
    baseUrl: "http://localhost", accessToken: "fixture",
    async fetchImpl(url, init) {
      const [method, route, revision, body, status, reply] = calls.shift();
      assert.equal(url, "http://localhost/v1/agent-api" + route);
      assert.equal(init.method, method);
      assert.equal(init.headers.get("Authorization"), "Bearer fixture");
      assert.equal(init.headers.get("If-Match"), revision);
      assert.deepEqual(init.body && JSON.parse(init.body), body);
      return new Response(reply && JSON.stringify(reply), { status });
    },
  });
  assert.deepEqual(await client.createCalendarPrepTrigger(spec), trigger);
  assert.deepEqual(await client.getCalendarPrepTrigger(trigger.id), trigger);
  assert.deepEqual(await client.replaceCalendarPrepTrigger(trigger.id, edited, { revision: 1 }), replacement);
  await client.cancelCalendarPrepTrigger(trigger.id, { revision: 2 });
  assert.equal(calls.length, 0);
});

test("paused calendar checks use the current revision to reconnect", async () => {
  const { spec, metadata } = fixture.calendarPrep;
  const { next_fire_at, ...rest } = metadata;
  const paused = { ...spec, ...rest, revision: 2, pause_reason: "CONNECTION_UNAVAILABLE" };
  const updated = { ...spec, snapshot: { ...spec.snapshot, prep_connection_id: fixture.session } };
  const active = { ...metadata, ...updated, revision: 3 };
  let reply = paused;
  const client = new LamposClient({ baseUrl: "http://localhost", accessToken: "fixture",
    async fetchImpl(url, init) {
      if (init.method === "PUT") {
        assert.equal(init.headers.get("If-Match"), '"2"');
        assert.deepEqual(JSON.parse(init.body), updated);
        return Response.json(active);
      }
      return Response.json(reply);
    } });
  const current = await client.getCalendarPrepTrigger(paused.id);
  assert.deepEqual(current, paused);
  assert.deepEqual(await client.replaceCalendarPrepTrigger(current.id, updated, { revision: current.revision }), active);
  for (const bad of [{ next_fire_at }, { status: "CANCELED" }, { pause_reason: "OTHER" }]) {
    reply = { ...paused, ...bad };
    await assert.rejects(client.getCalendarPrepTrigger(paused.id), { status: 502, code: "invalid_response" });
  }
});

test("calendar preparation refuses unbound requests and mismatched receipts", async () => {
  const { spec, metadata } = fixture.calendarPrep;
  const snap = spec.snapshot;
  let reply, calls = 0;
  const client = new LamposClient({ baseUrl: "http://localhost", accessToken: "fixture",
    async fetchImpl() { calls++; return Response.json(reply, { status: 201 }); } });
  for (const bad of [
    { kind: "EVENT_STREAM" }, { snapshot: null }, { cron: "bad" }, { fire_at: "now" },
    { pause_reason: "CONNECTION_UNAVAILABLE" },
    { snapshot: { ...snap, prep_connection_id: snap.connection_id.toUpperCase() } },
    { snapshot: { ...snap, kind: "google_calendar_next_24h" } },
    { snapshot: { ...snap, prep_connection_id: null } }, { snapshot: { ...snap, url: "custom" } },
  ]) await assert.rejects(client.createCalendarPrepTrigger({ ...spec, ...bad }), TypeError);
  await assert.rejects(client.cancelCalendarPrepTrigger(metadata.id, { revision: 0 }), TypeError);
  assert.equal(calls, 0);
  for (const field of [{ snapshot: { ...snap, connection_id: fixture.session } }, { signed_events: true },
    { session_id: fixture.session }, { agent_id: "other" }, { revision: 0 }]) {
    reply = { ...spec, ...metadata, ...field };
    await assert.rejects(client.createCalendarPrepTrigger(spec), { status: 502, code: "invalid_response" });
  }
});

test("calendar approval and verification are separate, including uncertain writes", async () => {
  const { pending, execution_run_id, statuses, invalidDrafts } = fixture.calendarPrep;
  assert.ok(isCalendarPrepItem(pending));
  assert.equal(isCalendarPrepItem({ ...pending, action_kind: "connector_action" }), false);
  const approved = { ...pending, approval_run_id: execution_run_id, status: "APPROVED" };
  let reply = { items: [pending] };
  const client = new LamposClient({ baseUrl: "http://localhost", accessToken: "fixture",
    async fetchImpl(url, init) {
      if (init.method !== "POST") return Response.json(reply);
      assert.equal(url, "http://localhost/v1/agent-api/inbox/" + pending.item_id + "/approve");
      assert.equal(init.headers.get("Idempotency-Key"), "approve");
      assert.deepEqual(JSON.parse(init.body), { expected_action_hash: pending.action_hash });
      return Response.json(reply, { status: 202 });
    } });
  assert.deepEqual((await client.listInbox({ status: "PENDING_APPROVAL" })).items, [pending]);
  const later = { ...pending, draft_payload: { ...pending.draft_payload, previous_start: "2026-04-03T09:45:00Z", shift_minutes: 30 } };
  delete later.target_account_label;
  reply = { items: [later] };
  assert.deepEqual((await client.listInbox()).items, [later]);
  const approve = () => client.approveInboxItem(pending.item_id, pending.action_hash, { idempotencyKey: "approve" });
  for (const execution_status of statuses) {
    reply = { item: { ...approved, execution_status }, session_id: pending.session_id, execution_run_id };
    assert.deepEqual(await approve(), reply);
  }
  reply = { ...reply, item: approved };
  await assert.rejects(approve(), { status: 502, code: "invalid_response" });
  const invalid = invalidDrafts.map(bad => ({ ...pending, draft_payload: { ...pending.draft_payload, ...bad } }));
  for (const row of [approved, { ...approved, execution_status: "DONE" }, { ...pending, execution_status: "VERIFIED" },
    { ...pending, source_run_id: "" }, { ...pending, target_connector: "gmail" }, ...invalid]) {
    assert.equal(isCalendarPrepItem(row), false);
    reply = { items: [row] };
    await assert.rejects(client.listInbox(), { status: 502, code: "invalid_response" });
  }
});

test("inbox metrics separate missing observations from zero rates", async () => {
  const { emptyInboxMetrics: empty, inboxMetricsSamples, inboxMetrics, invalidInboxMetrics } = fixture;
  let row;
  const client = new LamposClient({ baseUrl: "http://localhost", accessToken: "fixture",
    async fetchImpl() { return Response.json(row); } });
  for (const delta of [{}, ...inboxMetricsSamples]) {
    row = { ...empty, ...delta };
    assert.deepEqual(await client.getInboxMetrics(), row);
  }
  const invalid = invalidInboxMetrics.map(value => ({ ...inboxMetrics, ...value }));
  for (const key in inboxMetrics) {
    const { [key]: omitted, ...rest } = inboxMetrics;
    invalid.push(rest);
  }
  for (row of [...invalid, { ...empty, adoption_rate: 0 }, { ...empty, verified_rate: 0 }]) {
    await assert.rejects(client.getInboxMetrics(), { status: 502, code: "invalid_response" });
  }
});

test("requests match the shared OpenAPI contract cases", async () => {
  const { session, run, key, campaign } = fixture;
  const cases = [...fixture.requests];
  const replies = { ...fixture, trial: { ...campaign, rollout_status: "CANARY_ACTIVE", trial: fixture.trial } };
  const client = new LamposClient({
    baseUrl: "http://localhost",
    accessToken: "fixture",
    async fetchImpl(url, init) {
      const next = cases.shift();
      const prefix = next.path.startsWith("/v1/") ? "" : "/v1/agent-api";
      const expected = next.path.replace("{session_id}", session).replace("{run_id}", run)
        .replace("{agent_id}", "writer").replace("{operation_id}", "restore").replace("{campaign_id}", key)
        .replace("{job_id}", fixture.job.job_id).replace("{item_id}", next.item_id)
        .replace("{memory_id}", next.memory_id);
      assert.equal(url, "http://localhost" + prefix + expected + (next.query ?? ""));
      assert.equal(init.method ?? "GET", next.method ?? "POST");
      assert.equal(init.headers.get("Authorization"), "Bearer fixture");
      assert.equal(init.headers.get("Idempotency-Key"), next.key ?? null);
      assert.deepEqual(init.body ? JSON.parse(init.body) : undefined, next.body);
      if (next.status === 204) return new Response(null, { status: 204 });
      return Response.json(replies[next.response] ?? {});
    },
  });
  assert.equal((await client.me()).loopback_chat, true);
  await client.sendMessage(session, "Hi", {
    mode: "queue", idempotencyKey: "turn-1", responseDirectives: "Brief", attachmentIds: ["a"], overrides: { max_steps: 2 },
  });
  await client.sendAgentMessage("writer", "Hi", { sessionId: session });
  await client.approveHitl(run, "review", "MODIFY_AND_APPROVE", { callId: "invoke", modifiedArgs: { limit: 5 } });
  await client.approveHitl(run, "review", "REJECT", { callId: "invoke", feedback: "Wrong document" });
  await client.respondToQuestion(run, "question", { callId: "ask", selectedOptionIds: ["one"], freeformText: "Additional context" });
  await client.negativeFeedback(run, "missed_context");
  await client.negativeFeedback(run);
  await client.steerSession(session, "Shorter", { idempotencyKey: "steer-1" });
  await client.cancelRun(run, { clearQueue: true });
  await client.forkSession(session, { operationId: "fork", seqNo: 5, expectedRevision: 0, expectedHeadSeqNo: 5, forkWorkspace: false });
  await client.previewRewind(session, { mode: "CONVERSATION_ONLY", targetSeqNo: 3 });
  await client.rewindSession(session, { operationId: "restore", mode: "CONVERSATION_ONLY", targetSeqNo: 3, expectedRevision: 1, expectedHeadSeqNo: 5 });
  await client.getTimelineOperation(session, "restore");
  await client.startCall();
  await client.startCall({ mode: "video", transport: "auto", binaryAudio: true, syncCallContext: false });
  assert.equal((await client.triggerEvolution("writer", { idempotencyKey: key })).campaign_id, key);
  assert.deepEqual(await client.listEvolutionCampaigns("writer"), fixture.campaigns);
  assert.equal((await client.decideEvolution("writer", key, "start-trial")).trial.candidate_runs, 0);
  assert.equal((await client.listConnectors())[0].account_label, "work");
  const page = await client.listMemories({
    query: "Project 蓝", kind: "SEMANTIC", history: true, limit: 5,
    window: { axis: "evidence", from: "2026-01-01T00:00:00Z", until: "2026-01-08T00:00:00Z" },
  });
  assert.deepEqual(page, fixture.memories);
  const inbox = await client.listInbox({ status: "PENDING_APPROVAL", limit: 10 });
  assert.deepEqual(inbox, fixture.inbox);
  assert.deepEqual(await client.getInboxMetrics(), fixture.inboxMetrics);
  const [proposal] = inbox.items;
  const receipt = await client.approveInboxItem(proposal.item_id, proposal.action_hash, { idempotencyKey: "approve-1" });
  assert.equal(receipt.execution_run_id, receipt.item.approval_run_id);
  assert.equal(receipt.execution_run_id, run);
  const dismissed = await client.dismissInboxItem(fixture.dismissedItem.item.item_id);
  assert.equal(dismissed.item.status, "DISMISSED");
  assert.equal(dismissed.execution_run_id, undefined);
  const { evidence_id, created_at, ...source } = fixture.pageAnchor;
  const anchor = await client.createMemoryEvidence(source);
  assert.deepEqual(anchor, fixture.pageAnchor);
  assert.deepEqual(await client.listMemoryEvidence(anchor.memory_id), fixture.evidencePage);
  const corrected = await client.correctMemory(anchor.memory_id, "a".repeat(64), fixture.correctedMemory.fact);
  assert.deepEqual(corrected, fixture.correctedMemory);
  assert.deepEqual(await client.listMemoryUses(anchor.memory_id, { history: true }), fixture.memoryUses);
  await client.forgetMemory(anchor.memory_id, { history: true });
  const suite = await client.creator.publishEvalSuite("writer", [
    { id: "context", prompt: "Remember project 42.", followups: ["Use project_name to reply with its name only."],
      turn_checks: [{ turn: 1, answer: "Acknowledged." }],
      tool_calls: [{ turn: 2, name: "project_name", arguments: '{"id":"42"}', result: '{"name":"Maple"}' }],
      answer: "Maple", correction: "Preserve capitalization." },
  ], { expectedVersion: 0, operationId: "60000000-0000-4000-8000-000000000006" });
  const job = await client.creator.startEvalJob("writer", {
    agentVersion: 2, suite, operationId: "70000000-0000-4000-8000-000000000007",
  });
  const graded = await client.creator.getEvalJob("writer", job.job_id);
  assert.equal(graded.cases[0].cost_micros, 0);
  assert.equal(graded.cases[0].reasoning_effort, "high");
  assert.equal(graded.cases[0].continuation_mode, "checkpoint");
  assert.equal(graded.cases[0].replayed_batches, 0);
  assert.equal(graded.cases[0].tool_calls_matched, 1);
  assert.deepEqual(graded.cases[0].checked_turns, [1]);
  assert.deepEqual(graded.cases[0].failed_turns, [1]);
  assert.equal(graded.cases[0].error_code, "turn_checks_mismatch");
  const pinned = await client.triggerEvolution("writer", { suite, idempotencyKey: "90000000-0000-4000-8000-000000000009" });
  assert.deepEqual(pinned.agent_suite, suite);
  assert.equal(pinned.agent_suite.diagnostic_only, true);
  assert.equal(pinned.business_feedback_count, 0);
  assert.equal(cases.length, 0);
});

test("approval preserves the key and hash on refresh and surfaces conflicts", async () => {
  const requests = [];
  const client = new LamposClient({
    baseUrl: "http://localhost", accessToken: "old", refreshToken: "rotate",
    async fetchImpl(url, init) {
      if (url.endsWith("/refresh")) {
        return Response.json({ access_token: "new", refresh_token: "next", expires_in: 60, token_type: "Bearer" });
      }
      requests.push(init);
      return new Response(null, { status: requests.length === 1 ? 401 : 409 });
    },
  });
  const [item] = fixture.inbox.items;
  await assert.rejects(client.approveInboxItem(item.item_id, item.action_hash), { status: 409 });
  assert.equal(requests.length, 2);
  const [first, retry] = requests;
  assert.ok(first.headers.get("Idempotency-Key"));
  assert.equal(first.headers.get("Idempotency-Key"), retry.headers.get("Idempotency-Key"));
  assert.deepEqual(JSON.parse(first.body), { expected_action_hash: item.action_hash });
  assert.equal(first.body, retry.body);
});

test("reject unrelated inbox and evidence receipts", async () => {
  const client = body => new LamposClient({ baseUrl: "https://example.test", fetchImpl: async () => Response.json(body) });
  const [item] = fixture.inbox.items;
  const invalid = { status: 502, code: "invalid_response" };
  await assert.rejects(client({ items: null }).listInbox(), invalid);
  await assert.rejects(client(fixture.approvedItem).approveInboxItem(item.item_id, "0".repeat(64)), invalid);
  const unrelated = { ...fixture.approvedItem, execution_run_id: "unrelated" };
  await assert.rejects(client(unrelated).approveInboxItem(item.item_id, item.action_hash), invalid);
  await assert.rejects(client(fixture.dismissedItem).dismissInboxItem(item.item_id), invalid);
  await assert.rejects(client(fixture.evidencePage).listMemoryEvidence("unrelated"), invalid);
});

test("both clients enforce the same feedback reasons before submission", async () => {
  const bodies = [];
  const options = {
    baseUrl: "https://example.test", accessToken: "fixture",
    async fetchImpl(url, init) {
      bodies.push(JSON.parse(init.body));
      return new Response(null, { status: 204 });
    },
  };
  const app = new LamposBusinessClient(options);
  assert.deepEqual(feedbackReasons, ["incorrect_answer", "wrong_tool", "missed_context", "incomplete_task", "slow_response"]);
  for (const sender of [new LamposClient(options), app]) {
    for (const reason of ["", null, "free text", "wrong_tool ", "MISSED_CONTEXT", [], false]) {
      await assert.rejects(sender.negativeFeedback(fixture.run, reason), TypeError);
    }
  }
  assert.equal(bodies.length, 0);
  for (const reason of feedbackReasons) await app.negativeFeedback(fixture.run, reason);
  assert.deepEqual(bodies, feedbackReasons.map(reason => ({ rating: "negative", reason })));
});

test("inconsistent feedback counts cannot become a campaign report", async () => {
  for (const [count, reasons] of [
    [-1, {}], [65, {}], [true, {}], [2, { extra: 1 }], [2, null], [2, []], [2, { wrong_tool: 0 }],
    [1, { wrong_tool: true }], [2, { wrong_tool: -1 }], [1, { wrong_tool: 1, incorrect_answer: 1 }],
    [2, { slow_response: 1.5 }],
  ]) {
    const row = { ...fixture.campaign, business_feedback_count: count, business_feedback_reasons: reasons };
    const client = new LamposClient({ baseUrl: "https://example.test", fetchImpl: async () => Response.json([row]) });
    await assert.rejects(client.listEvolutionCampaigns("writer"), { status: 502, code: "invalid_response" });
  }
});

test("live trial feedback is bounded per arm independently of admission", async () => {
  const [campaign] = fixture.campaigns;
  const empty = Object.fromEntries([...feedbackReasons, "unclassified"].map(key => [key, 0]));
  const feedback = {
    baseline: { ...empty, wrong_tool: 2, unclassified: 1 },
    candidate: { ...empty, missed_context: 3, slow_response: 1 },
  };
  const trial = { ...campaign.trial, feedback };
  const noVotes = {
    business_traffic: true, baseline_runs: 0, candidate_runs: 0, feedback: { baseline: empty, candidate: empty },
  };
  const client = body => new LamposClient({ baseUrl: "https://example.test", fetchImpl: async () => Response.json(body) });
  // Seven live ratings are valid even with five frozen at admission.
  for (const valid of [trial, noVotes, campaign.trial, fixture.trial]) {
    const rows = [{ ...campaign, trial: valid }];
    assert.deepEqual(await client(rows).listEvolutionCampaigns("writer"), rows);
  }
  const invalidFeedback = [
    null, [], { baseline: empty }, { candidate: empty }, { ...feedback, extra: empty },
    { ...feedback, baseline: { ...empty, false_positive: 1 } },
    { ...feedback, candidate: { ...empty, unclassified: undefined } },
    ...[-1, true, 1.5, "0", null].map(n => ({ ...feedback, baseline: { ...empty, incorrect_answer: n } })),
  ];
  const expected = { status: 502, code: "invalid_response" };
  for (const invalid of [
    { ...trial, baseline_runs: 2, candidate_runs: 5 }, { ...trial, baseline_runs: 4, candidate_runs: 3 },
    { ...trial, candidate_runs: 4.5 }, { ...noVotes, baseline_runs: true },
    { ...trial, business_traffic: false }, { ...fixture.trial, feedback: noVotes.feedback },
    ...invalidFeedback.map(value => ({ ...trial, feedback: value })),
  ]) {
    await assert.rejects(client([{ ...campaign, trial: invalid }]).listEvolutionCampaigns("writer"), expected);
  }
  const decided = { ...campaign, trial, rollout_status: "PROMOTED" };
  await assert.rejects(client(decided).decideEvolution("writer", campaign.campaign_id, "approve"), expected);
});

test("invalid legacy payloads fail before submission", async () => {
  const client = new LamposClient({ baseUrl: "http://localhost", fetchImpl() { assert.fail(); } });
  await assert.rejects(client.approveHitl("r", "i", "APPROVE"), /callId/);
  await assert.rejects(client.respondToQuestion("r", "i", { freeformText: "x" }), /callId/);
  await assert.rejects(client.approveHitl("r", "i", "MODIFY_AND_APPROVE", { callId: "c" }), /modifiedArgs/);
  await assert.rejects(client.sendMessage("s", "Hi", { metadata: {} }), /metadata/);
  await assert.rejects(client.startCall({ sessionId: "s" }), /primary session/);
  await assert.rejects(client.triggerEvolution("writer", { idempotencyKey: "bad" }), /UUID/);
  await assert.rejects(client.listMemories({ window: { axis: "recorded" } }), /requires axis/);
  await assert.rejects(client.correctMemory(fixture.pageAnchor.memory_id, "old", "new"), /correction/);
  await assert.rejects(client.listMemoryUses("../other"), /memory use/);
  await assert.rejects(client.correctMemory(fixture.pageAnchor.memory_id, "a".repeat(64), "界".repeat(683)), /correction/);
  await assert.rejects(client.forgetMemory("../other"), /deletion/);
  await assert.rejects(client.approveInboxItem("item", ""), /action hash/);
  await assert.rejects(client.approveInboxItem("item", "f".repeat(64), { idempotencyKey: "" }), /idempotency key/);
  await assert.rejects(client.listInbox({ limit: 0 }), /inbox limit/);
  await assert.rejects(client.listMemoryEvidence(""), /memory ID/);
});

test("concurrent 401s share one rotation, retry once and preserve typed HTTP errors", async () => {
  let rotations = 0;
  const client = new LamposClient({
    baseUrl: "http://localhost", accessToken: "old", refreshToken: "rotate",
    async fetchImpl(url, init) {
      if (url.endsWith("/refresh")) {
        rotations++;
        assert.deepEqual(JSON.parse(init.body), { refresh_token: "rotate" });
        assert.equal(init.headers.has("Authorization"), false);
        return Response.json({ access_token: "new", refresh_token: "next", expires_in: 60, token_type: "Bearer" });
      }
      if (init.headers.get("Authorization") === "Bearer old") return new Response(null, { status: 401 });
      if (url.endsWith("/missing")) return Response.json({ code: "run_missing" }, { status: 404 });
      return Response.json({ ok: true });
    },
  });
  const results = await Promise.all([client.me(), client.me(), client.me()]);
  assert.ok(results.every(r => r.ok));
  assert.equal(rotations, 1);
  await assert.rejects(client.getRun("missing"), err => err instanceof LamposError && err.code === "run_missing" && err.status === 404);
});

test("invalid refresh response leaves the previous pair intact", async () => {
  const client = new LamposClient({
    baseUrl: "http://localhost", accessToken: "current", refreshToken: "refresh",
    async fetchImpl() { return Response.json({ access_token: "missing-fields" }); },
  });
  await assert.rejects(client.refreshSession(), err => err instanceof LamposError && err.code === "invalid_response");
  assert.deepEqual(client.getTokens(), { access_token: "current", refresh_token: "refresh" });
});

test("streaming preserves UTF-8 across chunks, ignores incomplete frames and cancels on early return", async () => {
  let cancelled = false;
  const frame = 'id: 7\r\ndata: {"type":"agent.message.delta","seq_no":7,\r\ndata: "data":{"text":"你好"}}\r\n\r\n';
  const client = new LamposClient({
    baseUrl: "http://localhost",
    async fetchImpl(url, init) {
      assert.equal(init.headers.get("Last-Event-ID"), "6");
      const stream = new ReadableStream({
        start(c) {
          for (const byte of new TextEncoder().encode(frame + "id: 8\ndata: {}\n")) c.enqueue(Uint8Array.of(byte));
          if (url.includes("eof")) c.close();
        },
        cancel() { cancelled = true; },
      });
      return new Response(stream, { headers: { "content-type": "text/event-stream; charset=utf-8" } });
    },
  });
  const ids = [];
  for await (const ev of client.streamSession("eof", { lastEventId: "6" })) {
    ids.push(ev.id);
    assert.equal(ev.data.text, "你好");
  }
  assert.deepEqual(ids, ["7"]);
  for await (const _ of client.streamSession("early", { lastEventId: "6" })) break;
  assert.ok(cancelled);
});

test("lampd Gateway + Runtime admits, parks, resumes, streams and branches", {
  skip: !process.env.LAMP_SDK_GATEWAY, timeout: 35_000,
}, async () => {
  const client = new LamposClient({ baseUrl: process.env.LAMP_SDK_GATEWAY });
  await client.loginPasswordless({ handle: "sdk-ts" });
  await client.refreshSession();
  const { primary_session: primary, loopback_chat } = await client.me();
  assert.equal(loopback_chat, undefined);
  const sid = primary.id;
  for (const text of ["question", "approval"]) {
    const receipt = await client.sendAgentMessage(primary.agent_id, text, { sessionId: sid, idempotencyKey: text });
    const opts = { signal: AbortSignal.timeout(10_000) };
    let paused;
    for await (const ev of client.streamRun(receipt, opts)) {
      if (ev.event === "agent.interaction.ask_user" || ev.event === "agent.interaction.hitl_required") {
        paused = ev;
        break;
      }
    }
    assert.ok(paused?.id);
    const { interaction: prompt } = await client.getRun(receipt.run_id);
    assert.equal(prompt.call_id, paused.data.call_id);
    if (text === "question") {
      await client.respondToQuestion(receipt.run_id, prompt.interaction_id, { callId: prompt.call_id, selectedOptionIds: ["one"] });
    } else {
      await client.approveHitl(receipt.run_id, prompt.interaction_id, "MODIFY_AND_APPROVE", {
        callId: prompt.call_id, modifiedArgs: { title: "Edited", kind: "markdown", content: "Edited draft" },
      });
    }
    const resumed = [];
    for await (const ev of client.streamRun(receipt, { ...opts, lastEventId: paused.id })) {
      assert.equal(ev.run_id, receipt.run_id);
      assert.ok(ev.seq_no > paused.seq_no);
      resumed.push(ev);
    }
    assert.equal(resumed.at(-1).event, "agent.run.completed");
    assert.equal(resumed.at(-1).data.text, "Done");
    if (text === "approval") assert.ok(resumed.some(ev => ev.event === "agent.canvas.created" && ev.data.title === "Edited"));
  }

  const preview = await client.previewRewind(sid, { mode: "CONVERSATION_ONLY", targetSeqNo: 0 });
  const fork = await client.forkSession(sid, {
    operationId: "branch-sdk", seqNo: preview.active_head_seq_no,
    expectedRevision: preview.lineage_revision, expectedHeadSeqNo: preview.active_head_seq_no,
  });
  assert.equal(fork.session_id, sid);
  assert.ok(fork.child_session_id && fork.child_session_id !== sid);
  assert.equal((await client.getTimelineOperation(sid, fork.operation_id)).child_session_id, fork.child_session_id);
  await assert.rejects(client.rewindSession(sid, {
    operationId: "stale", mode: "CONVERSATION_ONLY", targetSeqNo: 0, expectedRevision: preview.lineage_revision + 1,
  }), err => err instanceof LamposError && err.status === 409);
  const restored = await client.rewindSession(sid, {
    operationId: "restore", mode: "CONVERSATION_ONLY", targetSeqNo: 0,
    expectedRevision: preview.lineage_revision, expectedHeadSeqNo: preview.active_head_seq_no,
  });
  assert.equal(restored.stage, "COMPLETED");
  assert.equal((await client.me()).primary_session.active_head_seq_no, 0);
  assert.deepEqual(await client.listConnectors(), []);
  assert.deepEqual(await client.listInbox(), { items: [] });
  const metrics = await client.getInboxMetrics();
  for (const [key, value] of Object.entries(fixture.emptyInboxMetrics)) {
    if (!["window_start", "as_of"].includes(key)) assert.equal(metrics[key], value);
  }
  assert.deepEqual(await client.listMemories(), { items: [], evidence_time_available: false });
  const res = await fetch(process.env.LAMP_SDK_GATEWAY + "/v1/agent-api/memory/items", {
    method: "POST",
    headers: { Authorization: "Bearer " + client.getTokens().access_token, "Content-Type": "application/json" },
    body: JSON.stringify({ fact: "Project 蓝" }),
  });
  assert.equal(res.status, 201);
  const item = await res.json();
  const page = await client.listMemories({
    query: "蓝", history: true,
    window: { axis: "recorded", from: item.ingested_at, until: new Date(Date.parse(item.ingested_at) + 60000).toISOString() },
  });
  assert.deepEqual(page.items, [item]);
  const anchor = await client.createMemoryEvidence({
    memory_id: item.id, modality: "image_region", bbox_json: [0.1, 0.2, 0.3, 0.4],
    artifact_uri: fixture.pageAnchor.artifact_uri, content_sha256: "b".repeat(64),
    mime_type: "image/png", title: "Project roadmap",
  });
  assert.deepEqual(anchor.bbox_json, [0.1, 0.2, 0.3, 0.4]);
  assert.deepEqual(await client.listMemoryEvidence(item.id), { items: [anchor] });
  assert.equal((await client.listMemories({ sourceTitle: "roadmap" })).items[0].id, item.id);
  const corrected = await client.correctMemory(item.id, item.revision, "Project 绿");
  assert.deepEqual(await client.listMemoryUses(corrected.id), { items: [], recent_run_limit: 128 });
  await assert.rejects(client.listMemoryUses(item.id), e => e.status === 404);
  assert.deepEqual(await client.listMemoryUses(item.id, { history: true }), { items: [], recent_run_limit: 128 });
  assert.deepEqual(await client.correctMemory(item.id, item.revision, "Project 绿"), corrected);
  assert.deepEqual((await client.listMemories()).items, [corrected]);
  assert.deepEqual(await client.listMemoryEvidence(corrected.id), { items: [] });
  assert.deepEqual(await client.listMemoryEvidence(item.id), { items: [anchor] });
  assert.deepEqual((await client.listMemories({ sourceTitle: "roadmap" })).items, []);
  assert.equal((await client.listMemories({ history: true, sourceTitle: "roadmap" })).items[0].corrected, true);
  await client.forgetMemory(item.id, { history: true });
  await assert.rejects(client.listMemoryUses(item.id, { history: true }), e => e.status === 404);
  assert.deepEqual(await client.listMemoryEvidence(item.id), { items: [] });
  assert.deepEqual((await client.listMemories({ history: true, sourceTitle: "roadmap" })).items, []);
  assert.deepEqual((await client.listMemories({ history: true })).items, [corrected]);
  await client.forgetMemory(corrected.id);
  await assert.rejects(client.listMemories({
    window: { axis: "valid", from: "2026-01-01T00:00:00Z", until: "2025-01-01T00:00:00Z" },
  }), err => err instanceof LamposError && err.status === 400);
  const call = await client.startCall({ transport: "auto", mode: "audio", syncCallContext: false });
  assert.equal(call.transport, "websocket");
  assert.equal(call.sync_call_context, false);
});
