// node --test tests/call-handoff.mjs
import assert from "node:assert/strict";
import test from "node:test";
import { callRunHints, matchesAnswer, matchesSource, matchesTarget, readOnlyMount, sameTask,
  savedFinal, taskTargets, validFile, validReceipt, validTask, verifiedRoom } from "../lib/call-handoff.ts";

const id = n => "12345678-1234-8123-8234-" + String(n).padStart(12, "0");
const viewer = { tenant_id: "team", user_id: "one" };
const source = {
  id: id(1), dot_id: "dot", kind: "PRIMARY_DOT", agent_id: "dot-default", agent_version: 2,
  active_head_seq_no: 21, last_seq_no: 21, lineage_revision: 1, status: "ACTIVE", viewer,
};
const me = { user: { id: "one", tenant_id: "team" }, dot: { id: "dot", user_id: "one" }, primary_session: source };
const room = { ...source, id: id(2), kind: "TASK_SUBSESSION", agent_id: "research", agent_version: 3 };
const event = {
  id: id(3), session_id: id(1), seq_no: 17, modality: "AUDIO_CALL", role: "user", text: "Review the memo",
  call: { call_id: "call", turn_id: "turn" },
};
const draft = { source_session_id: id(1), source_event_id: id(3), source_seq_no: 17, session_id: id(2), text: "Draft a memo" };
const receipt = {
  ...draft, source_agent_id: source.agent_id, source_lineage_revision: 1, source_transcript: event.text, ...event.call,
  modality: "AUDIO_CALL", agent_id: room.agent_id, agent_version: 3, lineage_revision: 1, action_hash: "a".repeat(64),
  run_id: id(4), status: "COMPLETED", confirmed_at: "2026-12-30T01:02:00Z", result_seq_no: 29, result_event_id: id(5),
};

test("only the owner's committed primary user finals can offer a task", () => {
  assert.ok(savedFinal(me, source, event));
  assert.ok(savedFinal(me, source, { ...event, modality: "VIDEO_CALL" }));
  for (const change of [
    { id: "" }, { call: null }, { call: { call_id: "call" } }, { text: " " }, { role: "assistant" }, { subtype: "partial" },
    { modality: "TEXT" }, { session_id: id(2) }, { seq_no: 22 }, { source_session_id: id(9) }, { seq_no: 1.2 },
  ]) assert.ok(!savedFinal(me, source, { ...event, ...change }));
  for (const change of [
    { viewer: undefined }, { viewer: { ...viewer, user_id: "two" } }, { viewer: { ...viewer, tenant_id: "elsewhere" } },
    { viewer: { ...viewer, actor_id: "actor" } }, { viewer: { ...viewer, app_id: "app" } }, { app_id: "app" },
  ]) assert.ok(!savedFinal(me, { ...source, ...change }, event));
  assert.ok(!savedFinal({ ...me, user: { ...me.user, tenant_id: "app.team" } }, source, event));
});

test("a chooser never offers a foreign, delegated, archived, branch or rewound target", () => {
  const bad = [{ dot_id: "other" }, { parent_session_id: id(7) }, { forked_from_session_id: id(1) },
    { active_head_seq_no: 5 }, { app_id: "app" }, { status: "ARCHIVED" }, { agent_id: "sys.internal" },
    { kind: "VISITOR" }, { id: "../not-a-session" }].map((fields, i) => ({ ...room, id: id(i + 10), ...fields }));
  assert.deepEqual(taskTargets(me, [source, ...bad, room, source]), [source, room]);
  assert.ok(verifiedRoom(me, room, room.id));
  assert.ok(!verifiedRoom(me, room, source.id));
  assert.ok(!verifiedRoom(me, { ...room, viewer: { ...viewer, actor_type: "HUMAN" } }, room.id));
});

test("only an existing online read-only binding permits an exact relative file", () => {
  const target = { target_edge_device_id: "device", target_mount_id: "mount" };
  const mount = { mount_id: "mount", device_id: "device", alias: "Docs", status: "ACTIVE", online: true, exec_policy: "READ_ONLY" };
  const device = { device_id: "device", device_name: "Desk", status: "ACTIVE", online: true, mounts: [mount] };
  assert.equal(readOnlyMount(target, [device]).label, "Desk / Docs");
  assert.equal(readOnlyMount({}, [device]), undefined);
  assert.equal(readOnlyMount(target, [{ ...device, online: false }]), undefined);
  for (const fields of [{ online: false }, { exec_policy: "LOCAL_OPT_IN" }, { mount_id: "different" }, { status: "REVOKED" },
    { device_id: "other" }, { capabilities: { read: false } }, { capabilities: { read: true, write: true } }]) {
    assert.equal(readOnlyMount(target, [{ ...device, mounts: [{ ...mount, ...fields }] }]), undefined);
  }
  assert.ok(validFile("Sales/第一季度.csv"));
  assert.ok(validFile("x/".repeat(31) + "ok"));
  for (const path of ["", ".", "..", "../doc", "d/../doc", "x//doc", "/file", "C:/file", ".\\file", "file.",
    "doc ", "COM¹.txt", "dir/CON .csv", "a:b", "x\n", "x\u202ey", "x/".repeat(32) + "file", "学".repeat(86)]) {
    assert.equal(validFile(path), false, JSON.stringify(path));
  }
  assert.ok(validTask("a".repeat(8192)));
  for (const text of ["", "  ", "a\0b", "\ud800", "文".repeat(2731)]) assert.ok(!validTask(text));
});

test("the review binds the source, task, target and exact file", () => {
  assert.ok(matchesSource(receipt, source, event));
  assert.ok(matchesTarget(receipt, room));
  assert.ok(sameTask(receipt, draft));
  for (const fields of [{ source_transcript: "different" }, { call_id: "other" }, { turn_id: "other" },
    { modality: "VIDEO_CALL" }, { source_lineage_revision: 2 }, { action_hash: "" }, { source_event_id: id(9) }]) {
    assert.ok(!matchesSource({ ...receipt, ...fields }, source, event));
  }
  assert.ok(!matchesTarget(receipt, { ...room, lineage_revision: 2 }));
  const file = { ...draft, edge_read: { device_id: "desk", mount_id: "docs", path: "a.txt" } };
  assert.ok(!sameTask(receipt, file));
  assert.ok(!sameTask(receipt, { ...draft, text: "changed" }));
  assert.ok(!sameTask(file, { ...file, edge_read: { ...file.edge_read, path: "b.txt" } }));
});

test("only the committed answer on the active target is a usable result", () => {
  assert.ok(validReceipt(receipt));
  for (const fields of [{ run_id: "" }, { confirmed_at: undefined }, { result_seq_no: 0 }, { result_event_id: "" }]) {
    assert.ok(!validReceipt({ ...receipt, ...fields }));
  }
  const result = { id: id(5), seq_no: 29, role: "assistant", modality: "TEXT", session_id: id(2) };
  assert.ok(matchesAnswer(receipt, result)); // This run has no feedback attribution.
  for (const fields of [{ id: id(4) }, { session_id: id(1) }, { source_session_id: id(1) }, { role: "user" },
    { seq_no: 28 }, { modality: "AUDIO_CALL" }]) assert.ok(!matchesAnswer(receipt, { ...result, ...fields }));
});

test("tab history stores bounded identifiers only and ignores malformed values", t => {
  const store = new Map();
  const key = "lamp.call-runs." + id(1);
  const old = Object.getOwnPropertyDescriptor(globalThis, "sessionStorage");
  Object.defineProperty(globalThis, "sessionStorage", { configurable: true, value: {
    getItem: key => store.get(key), setItem: (k, v) => store.set(k, v),
  } });
  t.after(() => {
    if (old) Object.defineProperty(globalThis, "sessionStorage", old);
    else delete globalThis.sessionStorage;
  });
  store.set(key, JSON.stringify([["bad", id(6)], [id(7), "../../elsewhere"]]));
  assert.equal(callRunHints(id(1)).size, 0);
  for (let i = 10; i <= 20; i++) callRunHints(id(1), [id(i), id(i + 100)]);
  assert.equal(callRunHints(id(1)).size, 10);
  assert.equal(callRunHints(id(1)).get(id(20)), id(120));
  assert.equal(callRunHints(id(2)).size, 0);
  assert.equal(callRunHints(id(1), [id(20), ""]).get(id(20)), undefined);
});
