import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { LamposClient } from "../dist/index.js";

const { callTask } = JSON.parse(readFileSync(new URL("../../contracts.json", import.meta.url), "utf8"));
const spec = callTask.preview;
const review = { ...spec, ...callTask.review };
const admitted = { ...review, ...callTask.admitted };
const finished = { ...admitted, ...callTask.completed };
const hash = review.action_hash;
const baseUrl = "http://localhost";
const api = baseUrl + "/v1/agent-api";
const invalid = { status: 502, code: "invalid_response" };

test("call handoffs never confirm during preview and preserve the exact reviewed request", async () => {
  const requests = [];
  const responses = [Response.json(review), Response.json(admitted, { status: 202 }), Response.json(finished)];
  const client = new LamposClient({ baseUrl, accessToken: "fixture", fetchImpl: async (url, init) => {
    assert.equal(init.headers.get("Authorization"), "Bearer fixture");
    assert.equal(init.redirect, "manual");
    requests.push([init.method ?? "GET", url, init.body && JSON.parse(init.body)]);
    return responses.shift();
  } });
  const seen = await client.previewCallHandoff(spec);
  assert.deepEqual(seen, review);
  assert.deepEqual(requests, [["POST", api + "/call-handoffs/preview", spec]]);
  const receipt = await client.confirmCallHandoff(seen, hash);
  assert.deepEqual(receipt, admitted);
  assert.deepEqual(requests[1], ["POST", api + "/call-handoffs/confirm", { ...spec, expected_action_hash: hash }]);
  assert.deepEqual(await client.getCallHandoff(receipt.run_id, { expectedActionHash: hash }), finished);
  assert.deepEqual(requests[2], ["GET", api + "/runs/" + receipt.run_id + "/call-handoff", undefined]);
});

test("handoff rejects identity overrides, unrelated reviews and incomplete result locators", async () => {
  let reply;
  const client = new LamposClient({ baseUrl, fetchImpl: async () => {
    assert.ok(reply);
    return reply;
  } });
  for (const change of [{ call_id: "other" }, { actor_id: "bob" }, { expected_action_hash: hash },
    { source_seq_no: true }, { text: "月".repeat(3000) }, { edge_read: null },
    { edge_read: { ...spec.edge_read, path: "../other.csv" } }, { edge_read: { ...spec.edge_read, write: true } }]) {
    await assert.rejects(client.previewCallHandoff({ ...spec, ...change }), TypeError);
  }
  await assert.rejects(client.confirmCallHandoff(review, "0".repeat(64)), TypeError);
  await assert.rejects(client.confirmCallHandoff(admitted, hash), TypeError);
  await assert.rejects(client.getCallHandoff(admitted.run_id, { actorId: "bob" }), TypeError);
  for (const change of [{ session_id: admitted.run_id }, { source_seq_no: 1 }, { text: "different" },
    { edge_read: { ...spec.edge_read, path: "elsewhere.csv" } }]) {
    reply = Response.json({ ...review, ...change });
    await assert.rejects(client.previewCallHandoff(spec), invalid);
  }
  for (const change of [{ action_hash: "0".repeat(64) }, { agent_version: 8 }, { turn_id: "other" },
    { source_transcript: "Not reviewed" }, { result_seq_no: 2 }]) {
    reply = Response.json({ ...admitted, ...change }, { status: 202 });
    await assert.rejects(client.confirmCallHandoff(review, hash), invalid);
  }
  for (const change of [{ run_id: spec.session_id }, { result_event_id: undefined }, { result_seq_no: 0 },
    { action_hash: "0".repeat(64) }, { status: "FAILED" }]) {
    reply = Response.json({ ...finished, ...change });
    await assert.rejects(client.getCallHandoff(admitted.run_id, { expectedActionHash: hash }), invalid);
  }
  reply = Response.json({ code: "conflict" }, { status: 409 });
  await assert.rejects(client.confirmCallHandoff(review, hash), { status: 409, code: "conflict" });
});

test("refresh retries only the reviewed request and never follows a redirect", async () => {
  const requests = [];
  const client = new LamposClient({ baseUrl, accessToken: "first", refreshToken: "fixture", fetchImpl: async (url, init) => {
    assert.equal(init.redirect, "manual");
    requests.push({ url, body: init.body, auth: init.headers.get("authorization") });
    if (requests.length === 1) return new Response(null, { status: 401 });
    if (requests.length === 2) {
      return Response.json({ access_token: "second", refresh_token: "updated", token_type: "Bearer", expires_in: 60 });
    }
    return Response.json(admitted, { status: 202 });
  } });
  assert.deepEqual(await client.confirmCallHandoff(review, hash), admitted);
  const [first, renewal, retry] = requests;
  assert.equal(renewal.url, baseUrl + "/v1/auth/refresh");
  assert.equal(first.auth, "Bearer first");
  assert.deepEqual(retry, { ...first, auth: "Bearer second" });
});

test("downloads cap concurrent reads and return the slots after failure", async () => {
  const pending = [];
  const client = new LamposClient({ baseUrl, fetchImpl: async () => new Promise(resolve => pending.push(resolve)) });
  const download = () => client.downloadArtifact(spec.session_id, callTask.artifact_id);
  const first = download(), second = download();
  await assert.rejects(download(), { status: 429, code: "download_busy" });
  for (const resolve of pending) resolve(new Response(null, { status: 403 }));
  await Promise.all([first, second].map(p => assert.rejects(p, { status: 403 })));
  const next = download();
  pending.at(-1)(new Response(null, { status: 404 }));
  await assert.rejects(next, { status: 404 });
});

test("private downloads bind the artifact and call turn and verify all bytes", async () => {
  const id = callTask.artifact_id, sid = spec.session_id;
  const data = new Uint8Array(256 * 1024 + 7).fill(66);
  const expectedSha256 = createHash("sha256").update(data).digest("hex");
  const headers = { "content-length": String(data.length), "content-type": "text/csv",
    "content-disposition": "attachment; filename=LampOS-" + id + ".csv", "x-lamp-artifact-sha256": expectedSha256 };
  let result, target;
  const client = new LamposClient({ baseUrl, accessToken: "fixture", fetchImpl: async (url, init) => {
    assert.equal(init.headers.get("Authorization"), "Bearer fixture");
    assert.equal(init.headers.has("Range"), false);
    assert.equal(init.redirect, "manual");
    target = url;
    return result;
  } });
  result = new Response(new ReadableStream({
    start(c) { c.enqueue(data.slice(0, 7)); c.enqueue(data.slice(7)); c.close(); },
  }), { headers });
  const file = await client.downloadArtifact(sid, id, { expectedSha256, expectedSize: data.length });
  assert.equal(target, api + "/sessions/" + sid + "/artifacts/" + id + "/download");
  assert.deepEqual(file.data, data);
  assert.equal(file.sha256, expectedSha256);
  const switched = new LamposClient({ baseUrl, accessToken: "old", fetchImpl: async () => {
    switched.setTokens({ access_token: "new", refresh_token: "next" });
    return new Response(data, { headers });
  } });
  await assert.rejects(switched.downloadArtifact(sid, id), { status: 401 });
  for (const change of [{ "content-length": String(129 << 20) }, { "content-length": "1" },
    { "content-length": String(data.length + 1) }, { "content-type": "text/html" },
    { "content-disposition": "attachment; filename=elsewhere.csv" }, { "x-lamp-artifact-sha256": "0".repeat(64) },
    { "content-encoding": "gzip" }, { "content-range": "bytes 0-1/*" }]) {
    result = new Response(data, { headers: { ...headers, ...change } });
    await assert.rejects(client.downloadArtifact(sid, id), invalid);
  }
  result = new Response(data, { headers });
  await assert.rejects(client.downloadArtifact(sid, id, { expectedSha256: "0".repeat(64) }), invalid);
  result = Response.redirect("https://other.invalid/file");
  await assert.rejects(client.downloadArtifact(sid, id), invalid);
  for (const wrong of ["https://other.invalid/file", id + "?actor=bob"]) {
    await assert.rejects(client.downloadArtifact(sid, wrong), TypeError);
  }
  await assert.rejects(client.downloadArtifact(sid, id, { actorId: "bob" }), TypeError);
  await assert.rejects(client.downloadArtifact(sid, id, { signal: AbortSignal.abort() }), { name: "AbortError" });
  const media = callTask.attachment;
  const event = { session_id: sid, seq_no: 9, call: { call_id: review.call_id, turn_id: "a+b" },
    modality: "AUDIO_CALL", role: "user", media: [media] };
  result = new Response(data, { headers: { ...headers, "content-type": media.mime,
    "content-disposition": "attachment; filename=LampOS-" + media.uri.slice("artifact://".length) + ".wav" } });
  assert.deepEqual((await client.downloadCallMedia(event, media.uri)).data, data);
  const url = new URL(target);
  assert.equal(url.pathname, "/v1/realtime/calls/" + review.call_id + "/media");
  assert.deepEqual(Object.fromEntries(url.searchParams), { session_id: sid, turn_id: "a+b", role: "user",
    uri: media.uri, event_seq: "9" });
  await assert.rejects(client.downloadCallMedia(event, "artifact://" + id), TypeError);
  await assert.rejects(client.downloadCallMedia(event, media.uri, { maxBytes: (6 << 20) + 1 }), TypeError);
});

test("saved call to verified handoff and owner-only downloads", {
  skip: !process.env.LAMP_SDK_CALL_FIXTURE || !process.env.LAMP_SDK_GATEWAY, timeout: 25_000,
}, async () => {
  const baseUrl = process.env.LAMP_SDK_GATEWAY;
  const owner = new LamposClient({ baseUrl }), other = new LamposClient({ baseUrl });
  await owner.loginPasswordless({ handle: "handoff-typescript" });
  await other.loginPasswordless({ handle: "other-typescript" });
  const sid = (await owner.me()).primary_session.id;
  const event = (await owner.getSessionEvents(sid)).find(e => e.role === "user" && e.call);
  const uri = event.media.find(m => m.mime === "audio/wav").uri;
  const recording = await owner.downloadCallMedia(event, uri);
  assert.equal(Buffer.from(recording.data.slice(0, 4)).toString(), "RIFF");
  await assert.rejects(other.downloadCallMedia(event, uri), { status: 404 });
  const reviewed = await owner.previewCallHandoff({ source_session_id: sid, source_event_id: event.id,
    source_seq_no: event.seq_no, session_id: sid, text: "Prepare my next task." });
  assert.equal(reviewed.source_transcript, event.text);
  const approved = reviewed.action_hash;
  const receipt = await owner.confirmCallHandoff(reviewed, approved);
  assert.equal((await owner.confirmCallHandoff(reviewed, approved)).run_id, receipt.run_id);
  let final;
  for (let i = 0; i < 100; ++i) {
    final = await owner.getCallHandoff(receipt.run_id, { expectedActionHash: approved });
    if (final.status === "COMPLETED") break;
    await delay(50);
  }
  assert.equal(final.status, "COMPLETED");
  const last = (await owner.getSessionEvents(sid)).at(-1);
  assert.deepEqual([final.result_event_id, final.result_seq_no], [last.id, last.seq_no]);
  await assert.rejects(other.getCallHandoff(final.run_id), { status: 404 });
  const bytes = Buffer.from("date,total\n" + "August,12\n".repeat(55000));
  const upload = await fetch(baseUrl + "/v1/agent-api/sessions/" + sid + "/artifacts", {
    method: "POST", headers: { Authorization: "Bearer " + owner.getTokens().access_token, "Content-Type": "text/csv" },
    body: bytes, redirect: "error",
  });
  assert.ok(upload.ok);
  const item = await upload.json();
  const downloaded = await owner.downloadArtifact(sid, item.artifact_id,
    { expectedSize: item.size_bytes, expectedSha256: item.sha256 });
  assert.ok(bytes.equals(downloaded.data));
  await assert.rejects(other.downloadArtifact(sid, item.artifact_id), { status: 404 });
});
