import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import ts from "typescript";

const code = ts.transpileModule(readFileSync(new URL("../components/call-overlay/vision.ts", import.meta.url), "utf8"), {
  compilerOptions: { target: ts.ScriptTarget.ES2022, module: ts.ModuleKind.CommonJS },
}).outputText;
const load = new Function("exports", "document", "navigator", "performance", code);
const flush = () => new Promise(resolve => setImmediate(resolve));

function fixture(t) {
  t.mock.timers.enable({ apis: ["Date", "setInterval", "setTimeout"] });
  const inputs = [], updates = [], frames = [], videos = [];
  const capture = () => inputs.shift();
  const document = {
    createElement(type) {
      if (type === "canvas") return {
        getContext: () => ({ drawImage() {}, getImageData: () => ({ data: new Uint8ClampedArray(4) }) }),
        toDataURL: () => "data:image/jpeg;base64,YQ==",
      };
      assert.equal(type, "video");
      const video = Object.assign(new EventTarget(), {
        readyState: 0, videoWidth: 0, videoHeight: 0,
        play() { return this.srcObject.playback.promise; },
        pause() {},
        frame() {
          this.readyState = 2; this.videoWidth = 320; this.videoHeight = 200;
          this.dispatchEvent(new Event("loadeddata"));
        },
      });
      videos.push(video);
      return video;
    },
  };
  const module = {};
  load(module, document, { mediaDevices: { getDisplayMedia: capture, getUserMedia: capture } }, { now: () => Date.now() });
  const vision = new module.CallVision((_stream, source) => updates.push(source ?? "off"),
    source => { frames.push(source); return true; }, () => true, () => updates.push("ended"));
  t.after(() => vision.stop());
  function input() {
    const track = { stopped: 0, stop() { this.stopped++; } };
    const playback = Promise.withResolvers();
    const stream = { playback, getTracks: () => [track], getVideoTracks: () => [track] };
    inputs.push(stream);
    return { playback, track, stream };
  }
  return { vision, input, inputs, updates, frames, videos };
}

test("a granted track needs playback and a usable frame, then releases on timeout", async t => {
  const { vision, input, frames, updates, videos } = fixture(t);
  for (const pending of [true, false]) {
    const { playback, track } = input();
    const opening = vision.start("camera");
    if (!pending) playback.resolve();
    await flush();
    t.mock.timers.tick(4999);
    assert.equal(track.stopped, 0);
    t.mock.timers.tick(1);
    await assert.rejects(opening, /No video frame/);
    assert.equal(track.stopped, 1);
    assert.equal(videos.at(-1).srcObject, null);
    playback.resolve(); videos.at(-1).frame();
    await flush();
  }
  assert.deepEqual(updates, ["off", "off"]);
  assert.deepEqual(frames, []);
});

test("reselecting or stopping a stalled source cancels the wait and ignores late frames", async t => {
  const { vision, input, frames, updates, videos } = fixture(t);
  const first = input(), second = input();
  const old = vision.start("camera");
  await flush();
  const replacement = vision.start("screen");
  await flush();
  assert.equal(await old, false);
  assert.equal(first.track.stopped, 1);
  second.playback.resolve();
  await flush();
  videos[1].frame();
  assert.equal(await replacement, true);
  first.playback.reject(Error("late failure")); videos[0].frame();
  await flush();
  t.mock.timers.tick(6000);
  assert.deepEqual(updates, ["off", "screen"]);
  assert.deepEqual(frames, ["screen"]);
  const last = input();
  const pending = vision.start("camera");
  await flush();
  vision.stop();
  assert.equal(await pending, false);
  assert.equal(last.track.stopped, 1);
  assert.equal(second.track.stopped, 1);
  last.playback.resolve(); videos[2].frame();
  await flush();
  t.mock.timers.tick(6000);
  assert.deepEqual(updates, ["off", "screen", "off"]);
});

test("a permission prompt has no frame deadline and a late grant cannot reopen a stopped source", async t => {
  const { vision, inputs, input, updates, videos } = fixture(t);
  const permission = Promise.withResolvers();
  inputs.push(permission.promise);
  const opening = vision.start("screen");
  t.mock.timers.tick(30000);
  assert.deepEqual(updates, []);
  vision.stop();
  const late = input();
  permission.resolve(late.stream);
  assert.equal(await opening, false);
  assert.equal(late.track.stopped, 1);
  assert.deepEqual(videos, []);
  assert.deepEqual(updates, ["off"]);
});

test("a browser-ended track cancels startup and its late callbacks cannot stop a retry", async t => {
  const { vision, input, videos, updates } = fixture(t);
  const { track, playback } = input();
  const opening = vision.start("screen");
  await flush();
  const ended = track.onended;
  ended();
  assert.equal(await opening, false);
  assert.equal(track.onended, null);
  const next = input();
  const retry = vision.start("camera");
  await flush();
  ended(); playback.resolve(); videos[0].frame();
  next.playback.resolve(); videos[1].frame();
  assert.equal(await retry, true);
  t.mock.timers.tick(6000);
  assert.deepEqual(updates, ["off", "ended", "camera"]);
  assert.equal(next.track.stopped, 0);
});

test("a declined camera leaves the active screen and its deduplication intact", async t => {
  const { vision, input, inputs, frames, updates, videos } = fixture(t);
  input().playback.resolve();
  const sharing = vision.start("screen");
  await flush();
  videos[0].frame();
  assert.equal(await sharing, true);
  inputs.push(Promise.reject(new DOMException("declined", "NotAllowedError")));
  await assert.rejects(vision.start("camera"), { name: "NotAllowedError" });
  await flush();
  t.mock.timers.tick(1040);
  await flush();
  t.mock.timers.tick(1040);
  assert.deepEqual(frames, ["screen"]);
  assert.deepEqual(updates, ["screen"]);
});
