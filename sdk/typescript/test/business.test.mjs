import test from "node:test";
import assert from "node:assert/strict";
import { createHmac } from "node:crypto";
import { readFileSync } from "node:fs";
import { setTimeout as sleep } from "node:timers/promises";
import { LamposBusinessClient, verifyBusinessWebhook } from "../dist/index.js";

test("application credentials, external ID limits and raw webhook verification", async () => {
  const key = "sdk-local-fixture-".repeat(3);
  const opts = { baseUrl: "https://example.test", appKey: key, userId: "user" };
  assert.throws(() => new LamposBusinessClient({ ...opts, accessToken: "token" }));
  assert.throws(() => new LamposBusinessClient({ ...opts, baseUrl: "http://example.test" }));
  const client = new LamposBusinessClient(opts);
  for (const id of ["lamp:event:reserved", "界".repeat(86)]) {
    await assert.rejects(client.sendMessage("session", "hello", { externalMessageId: id }), TypeError);
  }
  const data = { event_id: "delivery", app_id: "shop", agent_id: "demo", session_id: "room",
    external_session_key: "owner:chat", trigger_external_message_id: "msg", run_id: "run",
    event_type: "run.completed", created_at: "2026-01-01T00:00:00Z", payload: { status: "COMPLETED" } };
  const body = Buffer.from(JSON.stringify(data));
  const signature = "sha256=" + createHmac("sha256", key).update(body).digest("hex");
  const auth = { secret: key, appId: "shop", eventId: "delivery", signature };
  assert.deepEqual(await verifyBusinessWebhook(body, auth), data);
  for (const mutation of [{ appId: "other" }, { eventId: "other" }, { signature: signature + "0" }]) {
    await assert.rejects(verifyBusinessWebhook(body, { ...auth, ...mutation }));
  }
  await assert.rejects(verifyBusinessWebhook(Buffer.concat([body, Buffer.from(" ")]), auth));
});

const fixtures = JSON.parse(readFileSync(new URL("../../contracts.json", import.meta.url), "utf8"));
const trigger = fixtures.eventTrigger;
const streamOptions = { sessionId: trigger.session_id, operationId: trigger.operation_id, instruction: trigger.instruction };
const eventOptions = { externalEventId: "shipment-48-3", triggerRevision: 1 };
const business = { baseUrl: "https://example.test", appKey: "fixture-key-".repeat(3), userId: "customer", actorId: "viewer" };

test("unsigned events preserve actor, payload bytes and revision", async () => {
  const cases = [...fixtures.businessEvents];
  const replies = { ...fixtures, eventPage: [trigger] };
  const sent = [];
  const actor = new LamposBusinessClient({ ...business, async fetchImpl(url, init) {
    const next = cases.shift();
    const path = next.path.replace("{trigger_id}", trigger.id) + (next.query ?? "");
    assert.equal(url, business.baseUrl + "/v1/agent-api" + path);
    assert.equal(init.method ?? "GET", next.method ?? "POST");
    assert.equal(init.redirect, "error");
    assert.equal(init.headers.get("X-Lamp-App-Key"), business.appKey);
    assert.equal(init.headers.get("X-Lamp-User-ID"), business.userId);
    assert.equal(init.headers.get("X-Lamp-Actor-ID"), business.actorId);
    assert.equal(init.headers.get("X-Lamp-Actor-Type"), "HUMAN");
    assert.equal(init.headers.get("If-Match"), next.if_match ?? null);
    assert.equal(init.headers.get("X-Lamp-Signature-256"), null);
    assert.equal(init.headers.get("Authorization"), null);
    assert.deepEqual(init.body ? JSON.parse(init.body) : undefined, next.body);
    if (path.endsWith("/events")) sent.push(init.body);
    if (next.status === 204) return new Response(null, { status: 204 });
    return Response.json(replies[next.response], { status: next.status });
  } });
  const row = await actor.createEventTrigger("order-desk", { ...streamOptions, coalesceWindowMs: 30000, maxBatchSize: 2 });
  assert.deepEqual(row, trigger);
  assert.deepEqual(await actor.getEventTrigger(row.id), row);
  assert.deepEqual(await actor.listEventTriggers("order-desk", { sessionId: row.session_id, after: fixtures.key, limit: 10 }), [row]);
  const notes = ["延迟", null, false];
  assert.deepEqual(await actor.pushEvent(row.id, { order: "48", notes }, eventOptions), fixtures.eventReceipt);
  assert.deepEqual(await actor.pushEvent(row.id, { notes, order: "48" }, eventOptions), fixtures.eventDuplicate);
  assert.equal(sent[0], sent[1]);
  assert.equal(sent[0], JSON.stringify({ external_event_id: "shipment-48-3", payload: { notes, order: "48" }, trigger_revision: 1 }));
  await actor.cancelEventTrigger(row.id, { revision: row.revision });
  assert.equal(cases.length, 0);
});

test("invalid event inputs cannot turn into wider operations or lossy JSON", async () => {
  const actor = new LamposBusinessClient({ ...business, fetchImpl() { assert.fail(); } });
  for (const invalid of [
    { sessionId: ".." }, { operationId: "" }, { operationId: "界".repeat(86) }, { instruction: " " },
    { instruction: "界".repeat(2731) }, { maxBatchSize: 33 }, { maxBatchSize: 0 }, { coalesceWindowMs: 86400001 },
    { coalesceWindowMs: true }, { kind: "CRON" }, { snapshot: {} }, { hmac_secret_ref: "ref" },
  ]) await assert.rejects(actor.createEventTrigger("order-desk", { ...streamOptions, ...invalid }), TypeError);
  const cycle = {};
  cycle.self = cycle;
  for (const payload of [
    undefined, [], null, cycle, { v: NaN }, { v: 1n }, { v: undefined }, { v: new Date() }, { v: new Array(1) },
    { v: "界".repeat(22000) }, { v: "bad\0value" }, { v: () => "bad" },
  ]) await assert.rejects(actor.pushEvent(trigger.id, payload, eventOptions), TypeError);
  for (const value of [undefined, true, null, 0, -1, Number.MAX_SAFE_INTEGER + 1]) {
    await assert.rejects(actor.cancelEventTrigger(trigger.id, { revision: value }), TypeError);
    await assert.rejects(actor.pushEvent(trigger.id, {}, { ...eventOptions, triggerRevision: value }), TypeError);
  }
  await assert.rejects(actor.pushEvent(trigger.id, {}, { ...eventOptions, adapter: "custom" }), TypeError);
  await assert.rejects(actor.listEventTriggers("order-desk", { sessionId: trigger.session_id, limit: 201 }), TypeError);
});

test("signed or misbound event responses cannot be used to cancel or confirm", async () => {
  for (const fields of [{ kind: "CRON" }, { id: fixtures.key }, { signed_events: true }, { revision: false },
                        { snapshot: {} }, { hmac_secret_ref: "ref" }]) {
    const actor = new LamposBusinessClient({ ...business, async fetchImpl(url, init) {
      assert.equal(init.method ?? "GET", "GET");
      return Response.json({ ...trigger, ...fields });
    } });
    await assert.rejects(actor.cancelEventTrigger(trigger.id, { revision: 1 }), { status: 502 });
  }
  for (const change of [{ agent_id: "other" }, { session_id: fixtures.key }, { operation_id: "different" }]) {
    const actor = new LamposBusinessClient({ ...business, fetchImpl: async () => Response.json({ ...trigger, ...change }, { status: 201 }) });
    await assert.rejects(actor.createEventTrigger("order-desk", streamOptions), { status: 502 });
  }
  const actor = new LamposBusinessClient({ ...business, fetchImpl: async () => Response.json(fixtures.eventReceipt, { status: 202 }) });
  await assert.rejects(actor.pushEvent(trigger.id, {}, { ...eventOptions, externalEventId: "different" }), { status: 502 });
});

test("a stale cancellation never upgrades the caller's revision", async () => {
  const actor = new LamposBusinessClient({ baseUrl: business.baseUrl, accessToken: "fixture", async fetchImpl(url, init) {
    assert.equal(init.headers.get("Authorization"), "Bearer fixture");
    assert.equal(init.headers.get("X-Lamp-App-Key"), null);
    if (init.method !== "DELETE") return Response.json({ ...trigger, revision: 2 });
    assert.equal(init.headers.get("If-Match"), '"1"');
    return Response.json({ code: "trigger_revision_changed" }, { status: 412 });
  } });
  await assert.rejects(actor.cancelEventTrigger(trigger.id, { revision: 1 }), { status: 412, code: "trigger_revision_changed" });
});

const { LAMP_SDK_GATEWAY: baseUrl, SDK_APP_KEY: appKey, SDK_RECEIVER: receiver, SDK_WEBHOOK_KEY: secret } = process.env;
test("business room, service bearer, retry and signed Gateway redelivery", {
  skip: !baseUrl || !receiver, timeout: 30000,
}, async () => {
  const speaker = { actorId: "alice", displayName: "Alice" };
  const opts = { baseUrl, appKey, userId: "account-ts", ...speaker };
  const app = new LamposBusinessClient(opts);
  const message = { externalSessionKey: "account-ts:room-1", externalMessageId: "message-1", topology: "GROUP", deliveryMode: "INGEST_ONLY" };
  const first = await app.sendAgentMessage("dot-default", "Background context", message);
  assert.equal(first.delivery_mode, "INGEST_ONLY");
  assert(!("run_id" in first));
  assert.throws(() => app.streamRun(first));
  await assert.rejects(app.sendAgentMessage("dot-default", "Changed body", message), { status: 409 });
  await assert.rejects(new LamposBusinessClient({ ...opts, actorId: "bob" }).getSession(first.session_id), { status: 403 });
  const bearer = new LamposBusinessClient({ baseUrl, accessToken: (await app.exchangeToken()).access_token, ...speaker });
  const info = await bearer.getSession(first.session_id);
  assert.equal(info.app_id, "sdk-shop");
  assert.equal(info.viewer.actor_id, "alice");
  assert.equal(info.external_session_key, message.externalSessionKey);
  const params = { externalMessageId: "message-2" };
  const receipt = await bearer.sendMessage(info.id, "What changed?", params);
  assert.deepEqual(await app.sendMessage(info.id, "What changed?", params), { ...receipt, duplicate: true });
  let last;
  for await (last of app.streamRun(receipt, { signal: AbortSignal.timeout(12000) })) {}
  assert.equal(last.event, "agent.run.completed");
  assert.equal(last.data.text, "Done");
  assert.equal((await bearer.getRun(receipt.run_id)).status, "COMPLETED");
  const history = await app.getSessionEvents(info.id, { afterSeq: first.seq_no });
  assert.equal(history[0].id, receipt.event_id);
  assert.equal(history.at(-1).id, last.data.event_id);
  await app.negativeFeedback(receipt.run_id);
  await app.negativeFeedback(receipt.run_id);
  let events = [];
  for (let i = 0; i < 120 && events.length < 2; i++) {
    await sleep(100);
    events = await (await fetch(receiver + "/" + receipt.run_id)).json();
  }
  assert(events.length >= 2);
  assert.deepEqual(events[0], events[1]);
  const { body, event_id: eventId, signature } = events[1];
  const result = await verifyBusinessWebhook(Buffer.from(body, "base64"), { signature, eventId, secret, appId: "sdk-shop" });
  assert.deepEqual([result.run_id, result.event_type, result.trigger_external_message_id, result.payload.text],
    [receipt.run_id, "run.completed", "message-2", "Done"]);
});
