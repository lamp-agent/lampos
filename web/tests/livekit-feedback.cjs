// node --test tests/livekit-feedback.cjs
// Exercise the browser call against a controllable Room. The SFU suite
// separately exercises the real LiveKit SDK, Chromium and gateway.
const assert = require("node:assert/strict");
const { EventEmitter } = require("node:events");
const fs = require("node:fs");
const path = require("node:path");
const test = require("node:test");
const ts = require("typescript");

const code = ts.transpileModule(fs.readFileSync(path.join(__dirname, "../components/call-overlay/livekit.ts"), "utf8"), {
  compilerOptions: {target: ts.ScriptTarget.ES2022, module: ts.ModuleKind.CommonJS},
}).outputText;
const load = new Function("exports", "require", "document", "location", "performance", code);
const flush = () => new Promise(resolve => setImmediate(resolve));

async function fixture(t, {video = "h264", receipts = true, failFirstUnpublish = false} = {}) {
  t.mock.timers.enable({apis: ["Date", "setTimeout", "setInterval"]});
  const agent = {identity: "agent", sid: "agent1"};
  const statuses = [], ended = [], frames = [], controls = [];
  const room = Object.assign(new EventEmitter(), {
    name: "room", state: "connected", remoteParticipants: new Map([[agent.identity, agent]]),
    async connect() {}, async disconnect() {},
  });
  const data = (bytes, topic, from = agent) => room.emit("DataReceived", bytes, from, null, topic);
  const signal = message => data(new TextEncoder().encode(JSON.stringify(message)), "lamp.v1");
  const receipt = (bytes, from) => data(Uint8Array.from(bytes), "lamp.frame.v1", from);
  const user = room.localParticipant = {
    sid: "user1",
    async publishTrack() { return {mimeType: "video/" + video}; },
    async unpublishTrack() {
      if (failFirstUnpublish) {
        failFirstUnpublish = false;
        throw Error("temporarily unavailable");
      }
    },
    async publishData(bytes, options) {
      assert.deepEqual(options.destinationIdentities, ["agent"]);
      if (options.topic === "lamp.jpeg.v1") {
        frames.push(new DataView(bytes.buffer).getUint32(0));
        return;
      }
      const message = JSON.parse(new TextDecoder().decode(bytes));
      controls.push(message.type);
      if (message.type === "client.ready") signal({
        type: "call.ready", vision: ["vp8", "lamp.jpeg.v1"], resume: true,
        vision_receipts: receipts ? "lamp.frame.v1" : undefined,
      });
    },
  };
  const mod = {};
  load(mod, () => ({
    Room: class { constructor() { return room; } },
    ConnectionState: {Connected: "connected"}, RoomEvent: new Proxy({}, {get: (_, key) => key}),
    Track: {Source: {}}, AudioPresets: {},
  }), {createElement: () => ({remove() {}}), body: {append() {}}}, {protocol: "https:"}, {now: () => Date.now()});
  const call = new mod.LiveKitCall({room: room.name, url: "wss://sfu.test", agent_identity: agent.identity},
    () => assert.fail("feedback leaked into application data"), reason => ended.push(reason), state => statuses.push(state));
  t.after(() => call.close());
  await call.connect({});
  await call.setVision({getVideoTracks: () => [{readyState: "live"}]});
  return {call, agent, user, room, ended, statuses, controls, frames, signal, receipt};
}

test("a stale receipt cannot confirm a newer JPEG, another source or another participant", async t => {
  const {call, receipt, frames, statuses, ended} = await fixture(t);
  const sample = () => call.sample("camera", "YQ==");
  const first = sample();
  assert.equal(await sample(), false);
  await flush();
  t.mock.timers.tick(1500);
  assert.equal(await first, false);
  assert.equal(statuses.at(-1).visionState, "retrying");
  assert.equal(call.sampling(), false);
  t.mock.timers.tick(1000);
  let result;
  const second = sample().then(ok => { result = ok; });
  const valid = [1, 2, 0, 0, 0, 2];
  receipt(valid, {identity: "other", sid: "agent1"});
  receipt([1, 2, 0, 0, 0, 1]);
  receipt([2, 2, 0, 0, 0, 2]);
  receipt([1, 1, 0, 0, 0, 0]);
  receipt([1]);
  await flush();
  assert.equal(result, undefined);
  assert.deepEqual(frames, [1, 2]);
  receipt(valid);
  await second;
  assert.equal(result, true);
  assert.equal(statuses.at(-1).visionState, "receiving");
  assert.deepEqual(ended, []);
});

test("reconnect discards partial images and restores only pending controls under the same SID", async t => {
  const {call, room, frames, ended, user, statuses, controls} = await fixture(t);
  const first = call.sample("camera", "YWFh".repeat(5000));
  room.emit("SignalReconnecting");
  assert.equal(call.send({type: "client.barge_in", turn_id: "first"}), false);
  assert.equal(call.send({type: "audio.commit"}), false);
  assert.equal(call.send({type: "audio.commit"}), false);
  assert.equal(await first, false);
  room.emit("Reconnected");
  await flush();
  assert.deepEqual(frames, [1]);
  assert.equal(statuses.at(-1).reconnecting, false);
  assert.deepEqual(controls.slice(-4), ["client.ready", "client.set_mode", "client.barge_in", "audio.commit"]);
  assert.deepEqual(ended, []);
  const pending = call.sample("camera", "YQ==");
  await call.setVision(null);
  assert.equal(await pending, false);
  room.emit("Reconnecting");
  user.sid = "replacement";
  room.emit("Reconnected");
  assert.equal(ended.length, 1);
  assert.equal(controls.at(-1), "client.set_mode");
});

test("VP8 heartbeat resets the watchdog and failed unpublish never starts duplicate video", async t => {
  const {call, user, receipt, statuses, ended, signal} = await fixture(t, {video: "vp8"});
  let attempts = 0;
  user.unpublishTrack = async () => { if (++attempts === 1) throw Error("temporarily unavailable"); };
  t.mock.timers.tick(4000);
  receipt([1, 1, 0, 0, 0, 0]);
  assert.equal(statuses.at(-1).visionState, "receiving");
  t.mock.timers.tick(4999);
  await flush();
  assert.equal(attempts, 0);
  t.mock.timers.tick(1);
  signal({type: "call.vision.fallback", topic: "lamp.jpeg.v1"});
  await flush();
  assert.equal(attempts, 1);
  assert.equal(statuses.at(-1).visionState, "retrying");
  assert.equal(call.sampling(), false);
  t.mock.timers.tick(5000);
  await flush();
  assert.equal(attempts, 2);
  assert.equal(call.sampling(), true);
  assert.equal(statuses.at(-1).visionCodec, "JPEG");
  assert.deepEqual(ended, []);
});

test("unexpected H.264 negotiation waits for the track to be released", async t => {
  const {call, statuses, ended} = await fixture(t, {failFirstUnpublish: true});
  assert.equal(statuses.at(-1).visionState, "retrying");
  assert.equal(statuses.at(-1).visionCodec, undefined);
  assert.equal(call.sampling(), false);
  t.mock.timers.tick(5000);
  await flush();
  assert.equal(call.sampling(), true);
  assert.equal(statuses.at(-1).visionCodec, "JPEG");
  assert.deepEqual(ended, []);
});

test("back-to-back signal restarts restore one commit and reject a replaced agent", async t => {
  const {call, room, agent, controls, statuses, ended} = await fixture(t);
  room.emit("SignalReconnecting");
  call.send({type: "audio.commit"});
  room.emit("Reconnected");
  room.emit("SignalReconnecting");
  room.emit("Reconnected");
  room.emit("Reconnected");
  await flush();
  assert.equal(statuses.at(-1).reconnecting, false);
  assert.equal(controls.filter(type => type === "audio.commit").length, 1);
  assert.deepEqual(ended, []);
  room.emit("SignalReconnecting");
  agent.sid = "agent2";
  room.emit("Reconnected");
  assert.equal(ended.length, 1);
  assert.equal(controls.at(-1), "audio.commit");
});

test("a legacy gateway needs no receipts or watchdog", async t => {
  const {call, statuses, frames, ended} = await fixture(t, {video: "vp8", receipts: false});
  t.mock.timers.tick(60000);
  await flush();
  assert.equal(statuses.at(-1).visionCodec, "VP8");
  assert.equal(statuses.at(-1).visionState, undefined);
  assert.deepEqual(frames, []);
  assert.deepEqual(ended, []);
});

test("legacy JPEG still accepts an enqueued image", async t => {
  const legacy = await fixture(t, {receipts: false});
  assert.equal(await legacy.call.sample("camera", "YQ=="), true);
  assert.equal(legacy.statuses.at(-1).visionState, undefined);
});

test("closing resolves a pending image and cancels feedback", async t => {
  const {call, receipt, statuses} = await fixture(t);
  const result = call.sample("camera", "YQ==");
  await flush();
  const count = statuses.length;
  call.close();
  receipt([1, 2, 0, 0, 0, 1]);
  assert.equal(await result, false);
  t.mock.timers.tick(60000);
  assert.equal(statuses.length, count);
});
