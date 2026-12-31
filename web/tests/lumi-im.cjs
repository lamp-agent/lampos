// node --test web/tests/lumi-im.cjs
const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { join } = require("node:path");
const { test } = require("node:test");
const ts = require("typescript");

// Compile the actual reader and transport with an isolated tab per test.
function tab(respond) {
  const calls = [];
  const session = new Map();
  const storage = {
    getItem: key => session.get(key) ?? null,
    setItem: (key, value) => session.set(key, value),
    removeItem: key => session.delete(key),
  };
  function load(file, imports = {}) {
    const source = readFileSync(join(__dirname, "../lib/", file), "utf8");
    const { outputText } = ts.transpileModule(source, {
      compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022 },
    });
    const exports = {};
    const fetch = async (path, init) => {
      calls.push(path);
      return respond(path, init);
    };
    new Function("exports", "require", "fetch", "sessionStorage", "window", outputText)(
      exports, id => imports[id], fetch, storage, new EventTarget(),
    );
    return exports;
  }
  const gateway = load("gateway.ts");
  storage.setItem(gateway.tokenKey, JSON.stringify({ access_token: "first", refresh_token: "first-refresh" }));
  const im = load("im.ts", { "./gateway": gateway });
  const view = load("view.ts", { "./canvas": load("canvas.ts"), "./gateway": gateway });
  const stream = load("stream.ts", { "./gateway": gateway });
  const reader = new im.MessageReader("chat", 2);
  return { gateway, ...im, ...view, ...stream, calls, next: () => reader.next(new AbortController().signal) };
}

const row = (id, n) => ({
  id, message_id: "im-" + id, display: "text", role: "assistant", modality: "TEXT",
  session_id: "chat", im_seq: n, seq_no: 50 + n, text: "same",
});
const page = (messages, cursor, more = false, revision = 2) => Response.json({
  session_id: "chat", lineage_revision: revision, cursor, more, messages,
}, { headers: { "X-Lineage-Revision": String(revision) } });

const replyRunID = "98ae2357-3ab9-4beb-b779-7793e68ce102";

test("recovery decisions follow the exact run, interaction and call across replay", () => {
  const { applyView, gateway } = tab();
  const run = { id: "r", checkpoint_step: 3, lease_epoch: 9, crash_takeover_count: 1, status: "RUNNING" };
  assert.equal(gateway.runLabel(run, 9), "Resuming · Step 4");
  assert.equal(gateway.runLabel(run, 8), "Running after recovery · Step 4");
  const prompt = { risk_reason: "uncertain_side_effect_recovery", interaction_id: "retry", call_id: "call" };
  assert.equal(gateway.runLabel({ ...run, status: "WAITING_APPROVAL", interaction: prompt }), "Check external action");
  assert.equal(gateway.runLabel({ ...run, status: "WAITING_APPROVAL", last_error: "uncertain_effect_requires_reconciliation" }), "Check external action");
  const event = (type, data, run_id = run.id) => ({ type: "ui." + type, data, run_id });
  const pending = applyView(new Map(), event("interaction.hitl_required", prompt));
  const decision = { interaction_id: "retry", call_id: "call", decision: "APPROVE" };
  assert.equal(applyView(pending, event("interaction.resolved", decision, "other")), pending);
  for (const bad of [{ interaction_id: "old" }, { call_id: "other" }, { decision: "RESPOND" }]) {
    assert.equal(applyView(pending, event("interaction.resolved", { ...decision, ...bad })), pending);
  }
  const accepted = applyView(pending, event("interaction.resolved", decision));
  assert.equal(accepted.get("r").recovery.decision, "APPROVE");
  assert.equal(accepted.get("r").finished, undefined);
  const resumed = applyView(accepted, event("run.resuming", { lease_epoch: 10 }));
  assert.equal(resumed.get("r").recovery.decision, "APPROVE");
  const newer = applyView(resumed, event("interaction.hitl_required", { ...prompt, interaction_id: "retry2" }));
  assert.equal(newer.get("r").recovery.decision, undefined);
  assert.equal(applyView(newer, event("interaction.resolved", decision)), newer);
  const canceled = applyView(newer, event("run.canceled", {}));
  assert.equal(canceled.get("r").finished, true);
  assert.equal(canceled.get("r").recovery.interaction, "retry2");
});

test("Pulse approvals bind the displayed hash and keep their operation key through a token refresh", async () => {
  const hash = "fa".repeat(32);
  const action = { item_id: "pending#1", action_hash: hash, status: "PENDING_APPROVAL", session_id: "s2" };
  let attempts = 0;
  const { gateway } = tab((path, init) => {
    if (path === "/bff/v1/auth/refresh") return Response.json({ access_token: "second", refresh_token: "later" });
    assert.equal(init.redirect, "error");
    assert.equal(init.cache, "no-store");
    if (path === "/bff/v1/inbox?status=PENDING_APPROVAL&limit=100") return Response.json({ items: [action] });
    assert.equal(init.method, "POST");
    if (path === "/bff/v1/inbox/pending%231/dismiss") {
      assert.equal(init.body, undefined);
      return Response.json({ item: { ...action, status: "DISMISSED" }, session_id: "s2" });
    }
    assert.equal(path, "/bff/v1/inbox/pending%231/approve");
    assert.equal(init.headers.get("Idempotency-Key"), "operation-1");
    assert.deepEqual(JSON.parse(init.body), { expected_action_hash: hash });
    if (!attempts++) return Response.json({}, { status: 401 });
    assert.equal(init.headers.get("Authorization"), "Bearer second");
    return Response.json({ item: { ...action, status: "APPROVED" }, execution_run_id: "run", session_id: "s2" }, { status: 202 });
  });
  const { items } = await gateway.listInbox("PENDING_APPROVAL", 100);
  assert.deepEqual(items, [action]);
  const response = await gateway.approveInboxItem(items[0].item_id, items[0].action_hash, "operation-1");
  assert.equal(attempts, 2);
  assert.equal(response.execution_run_id, "run");
  assert.equal((await gateway.dismissInboxItem(action.item_id)).item.status, "DISMISSED");
});

test("Pulse never retries an approval after a conflict", async () => {
  const { gateway, calls } = tab(() => Response.json({ code: "inbox_conflict" }, { status: 409 }));
  await assert.rejects(gateway.approveInboxItem("item", "old-hash", "key"), { status: 409 });
  assert.deepEqual(calls, ["/bff/v1/inbox/item/approve"]);
});

test("only a committed local assistant reply in a personal thread can be reported", () => {
  const { feedbackRun } = tab(() => assert.fail("a reply must never trigger an automatic vote"));
  const viewer = { user: { id: "owner", tenant_id: "personal" }, dot: { id: "dot", user_id: "owner" } };
  const session = { id: "chat", status: "ACTIVE", dot_id: "dot", kind: "PRIMARY_DOT" };
  const answer = { ...row("answer", 1), run_id: replyRunID };
  assert.equal(feedbackRun(viewer, session, answer), replyRunID);
  assert.equal(feedbackRun(viewer, { ...session, kind: "TASK_SUBSESSION" }, answer), replyRunID);
  for (const patch of [
    { dot_id: "other" }, { status: "ARCHIVED" }, { kind: "UNKNOWN" }, { app_id: "business" },
    { kind: "TASK_SUBSESSION", parent_session_id: "parent" },
  ]) assert.equal(feedbackRun(viewer, { ...session, ...patch }, answer), undefined);
  for (const patch of [
    { user: { ...viewer.user, tenant_id: "app.customer" } },
    { dot: { ...viewer.dot, user_id: "different" } },
  ]) assert.equal(feedbackRun({ ...viewer, ...patch }, session, answer), undefined);
  for (const patch of [
    { message_id: undefined }, { im_seq: undefined }, { im_seq: 0 }, { run_id: undefined }, { run_id: "../bad" },
    { session_id: "other" }, { source_session_id: "parent" }, { role: "user" }, { role: "tool" },
    { modality: "TOOL" }, { tool: {} }, { display: "pulse" }, { personal_pulse: true },
    { modality: "AUDIO_CALL" }, { modality: "VIDEO_CALL" }, { call: {} }, { subtype: "STEER" },
  ]) assert.equal(feedbackRun(viewer, session, { ...answer, ...patch }), undefined);
});

test("feedback is a manual, closed negative rating and accepts only a 204 receipt", async () => {
  const votes = [];
  const responses = [204, 204, 204, 204, 204, 204, 409, 200];
  const { reportReply, calls } = tab((path, init) => {
    assert.equal(path, "/bff/v1/runs/" + replyRunID + "/feedback");
    assert.equal(init.method, "POST");
    assert.equal(init.cache, "no-store");
    assert.equal(init.redirect, "error");
    votes.push(JSON.parse(init.body));
    return new Response(null, { status: responses.shift() });
  });
  const signal = new AbortController().signal;
  for (const reason of ["comment", "", null, { reason: "wrong_tool" }]) {
    await assert.rejects(reportReply(replyRunID, reason, signal));
  }
  await assert.rejects(reportReply("../other", "wrong_tool", signal));
  assert.equal(calls.length, 0);
  await reportReply(replyRunID, undefined, signal);
  assert.deepEqual(votes[0], { rating: "negative" });
  for (const reason of ["incorrect_answer", "wrong_tool", "missed_context", "incomplete_task", "slow_response"]) {
    await reportReply(replyRunID, reason, signal);
    assert.deepEqual(votes.at(-1), { rating: "negative", reason });
  }
  await assert.rejects(reportReply(replyRunID, "wrong_tool", signal), error => error.status === 409);
  await assert.rejects(reportReply(replyRunID, undefined, signal), /not confirmed/);
  assert.equal(calls.length, 8);
});

test("IM advances across omitted source events, deduplicates by identity and invalidates on rewind", async () => {
  const replies = [page([], 4, true), page([row("a", 5), row("b", 6)], 6),
    page([row("b", 7)], 7), page([], 0, true, 3)];
  const { calls, next, TimelineChanged } = tab(() => replies.shift());
  assert.equal((await next()).more, true);
  assert.deepEqual((await next()).rows.map(r => r.seq_no), [55, 56]);
  assert.equal((await next()).rows.length, 0);
  await assert.rejects(next(), TimelineChanged);
  assert.deepEqual(calls, [0, 4, 6, 7].map(n =>
    "/bff/v1/sessions/chat/im?after_seq=" + n + "&limit=200&lineage_revision=2"));
});

test("an unavailable ephemeral cursor is rebuilt from zero, never from the model history position", async () => {
  const replies = [page([row("a", 1)], 1), Response.json({ code: "invalid_im_cursor" }, { status: 409 }),
    page([row("a", 1), row("b", 2)], 2)];
  const { calls, next } = tab(() => replies.shift());
  await next();
  const recovered = await next();
  assert(recovered.replace);
  assert.equal(recovered.rows.length, 2);
  assert.equal(calls[2], calls[0]);
});

test("reject wrong sessions, gaps that cannot advance and conflicting display identities before publishing", async () => {
  const replies = [page([{ ...row("a", 1), session_id: "other" }], 1),
    page([], 0, true), page([row("a", 1), { ...row("b", 2), message_id: "im-a" }], 2),
    page([row("a", 1)], 1), Response.json({}, { status: 404 })];
  const { next, calls } = tab(() => replies.shift());
  await assert.rejects(next(), /session/);
  await assert.rejects(next(), /cursor/);
  await assert.rejects(next(), /identity/);
  assert.equal((await next()).rows.length, 1);
  await assert.rejects(next(), e => e.status === 404);
  assert(calls.every(path => path.includes("/im?")));
});

test("pairing conflicts on a later page leave both identities and the cursor unchanged", async () => {
  const replies = [page([row("a", 1)], 1),
    page([row("b", 2), { ...row("a", 3), message_id: "im-c" }], 3),
    page([{ ...row("b", 2), message_id: "im-a" }], 2),
    page([row("b", 2), row("c", 3)], 3)];
  const { calls, next } = tab(() => replies.shift());
  await next();
  await assert.rejects(next(), /identity/);
  await assert.rejects(next(), /identity/);
  assert.deepEqual((await next()).rows.map(m => m.id), ["b", "c"]);
  assert(calls.slice(1).every(path => path.includes("after_seq=1&")));
});

test("legacy /events is an initial 404 compatibility path only", async () => {
  for (const status of [403, 404, 503]) {
    const { next, calls } = tab(() => Response.json({ code: "session_unavailable" }, { status }));
    await assert.rejects(next(), e => e.status === status);
    assert.equal(calls.length, 1);
  }
  const { next, calls } = tab(path => path.includes("/im?") ? Response.json({}, { status: 404 }) :
    Response.json(path.includes("after_seq=0") ? [{ ...row("a", 1), im_seq: undefined, message_id: undefined }] : []));
  await next();
  await next();
  assert.match(calls[2], /events\?after_seq=51&/);
});

test("same-text turns attach once to their own messages, never to an inherited or proactive answer", () => {
  const { joinMessages } = tab(() => assert.fail("unexpected request"));
  const turns = new Map(["a", "b", "inherited", "alert", "old", "active", "user-5", "wrong-run"].map(key =>
    [key, { id: key, eventId: key === "active" ? undefined : key, steps: [{ blocks: [{ type: "text", text: "same" }] }] }]));
  const rows = [row("a", 1), row("b", 2), { ...row("inherited", 3), source_session_id: "older" },
    { ...row("alert", 4), personal_pulse: true }, user(5), { ...row("wrong-run", 6), run_id: "other" }];
  const joined = joinMessages(rows, turns, true, new Set(["active"]));
  assert.deepEqual([...joined.anchored.keys()], ["a", "b"]);
  assert.deepEqual(joined.unanchored.map(t => t.id), ["active"]);
  const original = joinMessages(rows, turns, false, new Set());
  assert.deepEqual(original.unanchored.map(t => t.id), ["old", "active"]);
});

test("a pending request from an earlier login cannot be reissued as the next account", async () => {
  let finish;
  const pending = new Promise(resolve => { finish = resolve; });
  const { gateway, calls } = tab(path => path.endsWith("/passwordless")
    ? Response.json({ access_token: "second", refresh_token: "second-refresh" }) : pending);
  const previous = gateway.request("/sessions/chat/messages", gateway.jsonBody({ text: "first account" }));
  gateway.signOut();
  await gateway.signIn({ handle: "second" });
  finish(Response.json({}, { status: 401 }));
  await assert.rejects(previous, /Session changed/);
  assert.equal(calls.length, 2);
  assert(gateway.hasLogin());
});

const user = n => ({ ...row("user-" + n, n), role: "user" });
const propose = (n, fields = {}) => ({
  ...row("proposal-" + n, n), display: "activity", modality: "TOOL",
  tool: { ToolCalls: [{ ID: "reuse", Name: "computer_click" }] }, ...fields,
});
const result = (n, fields = {}) => ({
  ...row("result-" + n, n), display: "activity", modality: "TOOL", role: "tool",
  tool: { ToolCallID: "reuse" }, ...fields,
});
const terminal = n => propose(n, { tool: { ToolCalls: [{ ID: "reuse", Name: "terminal_exec" }] } });
const turn = (id, eventId) => ({
  id, eventId, steps: [{ step: 1, blocks: [
    { type: "tool", id: "reuse", name: "computer_click", status: "Finished" },
  ] }],
});

test("a repeated tool ID hides only its own projected occurrence in a legacy conversation", () => {
  const { joinMessages, joinReceipts } = tab(() => assert.fail("unexpected request"));
  const rows = [
    user(1), propose(2), result(3), row("a", 4), user(5), propose(6),
    { ...user(7), subtype: "STEER" }, result(8),
    { ...row("voice", 9), call: { call_id: "phone", turn_id: "voice" } },
    { ...row("alert", 10), personal_pulse: true }, row("b", 11),
  ];
  const turns = new Map([["run-b", turn("run-b", "b")]]);
  const { anchored, unanchored } = joinMessages(rows, turns, false, new Set());
  const { receipts, logs } = joinReceipts("chat", rows, anchored, unanchored);
  assert.deepEqual([...receipts.keys()], ["proposal-2"]);
  assert.deepEqual(logs.map(a => a.id), ["proposal-2/reuse", "run-b/1/reuse"]);
  assert(logs.every(a => a.label === "computer click · finished"));
  const replay = joinReceipts("chat", rows, new Map(), []);
  assert.equal(replay.receipts.size, 2);
  assert.equal(replay.logs.length, 2);
});

test("receipt pairing respects source branches, user boundaries and partial view coverage", () => {
  const { joinReceipts } = tab(() => assert.fail("unexpected request"));
  const origin = { source_session_id: "parent", run_id: "run" };
  const rows = [
    propose(1, origin), result(2, origin), row("inherited", 3), user(4), propose(5),
    user(6), result(7), user(8), propose(9), result(10), propose(11), result(12),
  ];
  const { receipts, logs } = joinReceipts("chat", rows, new Map(), [turn("run")]);
  assert.deepEqual([...receipts.keys()].sort(), ["proposal-1", "proposal-5", "proposal-9"]);
  assert.deepEqual(logs.map(a => a.label), ["finished", "requested", "finished", "finished"].map(
    state => "computer click · " + state));
  const unknown = joinReceipts("chat", [propose(1), result(2, origin)], new Map(), []);
  assert.equal(unknown.logs[0].label, "computer click · requested");
  const partial = joinReceipts("chat", [propose(1), result(2), terminal(3), result(4)], new Map(), [turn("run")]);
  assert.deepEqual([...partial.receipts.keys()], ["proposal-3"]);
  assert.equal(partial.receipts.get("proposal-3")[0].Name, "terminal_exec");
  const many = joinReceipts("chat", Array.from({ length: 70 }, (_, n) => propose(n + 1)), new Map(), []);
  assert.equal(many.receipts.size, 70);
  assert.equal(many.logs.length, 64);
  assert.equal(many.logs[0].id, "proposal-7/reuse");
});

const frame = (seq_no, type, data) => ({ seq_no, type, session_id: "chat", run_id: "run", data });
const sse = frames => new Response(frames.map(({ id, ...event }) =>
  "id: " + (id ?? event.seq_no) + "\r\ndata: " + JSON.stringify(event) + "\r\n\r\n").join(""),
  { headers: { "Content-Type": "text/event-stream" } });

test("reconnect, snapshot replay and a late ledger page converge without merging cursor spaces", async () => {
  const frames = [
    frame(5, "ui.tool.proposed", { step: 1, call_id: "reuse", tool_name: "computer_click" }),
    frame(6, "ui.tool.started", { step: 1, call_id: "reuse" }),
    frame(7, "ui.tool.completed", { step: 1, call_id: "reuse" }),
    frame(8, "ui.tool.completed", { step: 2, call_id: "reuse", tool_name: "terminal_exec", result: { status: "ERROR" } }),
    frame(9, "ui.text.delta", { step: 3, text: "same" }),
    frame(10, "ui.run.completed", { event_id: "answer" }),
  ];
  const rows = [user(1), propose(2), result(3), terminal(4), result(5), row("answer", 6)];
  const { next, readStream, applyView, joinMessages, joinReceipts } = tab((path, init) => {
    if (path.includes("/stream?")) {
      const cursor = Number(init.headers.get("Last-Event-ID"));
      assert(path.endsWith("after_seq=" + cursor));
      if (cursor === 4) return sse(frames.slice(0, 5));
      assert.equal(cursor, 9);
      return sse(frames.slice(4)); // server repeats the final delta on resume
    }
    if (path.includes("after_seq=0&")) return page(rows.slice(0, 5), 5);
    assert(path.includes("after_seq=5&"));
    return page(rows.slice(5), 6);
  });
  let turns = new Map();
  const read = cursor => readStream("chat", cursor, new AbortController().signal,
    event => { turns = applyView(turns, event); }, () => {});
  const messages = (await next()).rows;
  await read(4);
  const open = joinMessages(messages, turns, false, new Set(["run"]));
  assert.equal(open.unanchored.length, 1);
  assert.equal(joinReceipts("chat", messages, open.anchored, open.unanchored).receipts.size, 0);
  await read(9);
  assert.deepEqual(turns, frames.reduce(applyView, new Map()));
  messages.push(...(await next()).rows);
  assert.equal(messages.at(-1).seq_no, 56);
  const { anchored, unanchored } = joinMessages(messages, turns, false, new Set());
  assert.equal(unanchored.length, 0);
  assert.equal(anchored.get("answer").steps[2].blocks[0].text, "same");
  const { receipts, logs } = joinReceipts("chat", messages, anchored, unanchored);
  assert.equal(receipts.size, 0);
  assert.deepEqual(logs.map(a => a.label), ["computer click · finished", "terminal exec · failed"]);
  assert.equal(new Set(logs.map(a => a.id)).size, 2);
});

test("stream gaps, contradictory cursors, switched sessions and aborted readers cannot publish", async () => {
  const valid = frame(2, "ui.text.delta", { text: "draft" });
  const replies = [{ ...valid, seq_no: 3 }, { ...valid, id: 3 }, { ...valid, session_id: "other" }, valid];
  const { readStream } = tab(() => sse([replies.shift()]));
  const read = (abort = false) => {
    const control = new AbortController();
    return readStream("chat", 1, control.signal, () => assert.fail("invalid event published"),
      () => { if (abort) control.abort(); });
  };
  await assert.rejects(read(), /gap/i);
  await assert.rejects(read(), /cursor/);
  await assert.rejects(read(), /session/);
  await assert.rejects(read(true), e => e.name === "AbortError");
});

test("a login change during refresh discards the old response and starts a fresh IM reader", async () => {
  let start, finish;
  const refreshing = new Promise(resolve => { start = resolve; });
  const pending = new Promise(resolve => { finish = resolve; });
  const { gateway, calls, next, MessageReader } = tab((path, init) => {
    if (path.endsWith("/refresh")) { start(); return pending; }
    if (path.endsWith("/passwordless")) return Response.json({ access_token: "second", refresh_token: "second-refresh" });
    if (init.headers.get("Authorization") === "Bearer first") return Response.json({}, { status: 401 });
    assert.equal(init.headers.get("Authorization"), "Bearer second");
    return page([row("new-login", 1)], 1);
  });
  const previous = next();
  await refreshing;
  gateway.signOut();
  await gateway.signIn({ device_fingerprint: "second-device" });
  finish(Response.json({ access_token: "old-renewal", refresh_token: "old-refresh" }));
  await assert.rejects(previous, /Session changed/);
  const current = await new MessageReader("chat", 2).next(new AbortController().signal);
  assert.deepEqual(current.rows.map(item => item.id), ["new-login"]);
  assert.equal(calls.length, 4);
});
