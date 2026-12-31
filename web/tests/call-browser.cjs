// Run against the local lamp.loopback.yaml fixture and a running Next workbench.
// Chromium uses test devices. WebKit and the interruption scenario use a cued tone.
const assert = require("node:assert/strict");
const { createHash } = require("node:crypto");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { chromium, webkit } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");
const engine = process.env.LAMP_CALL_BROWSER || "chromium";
assert(["chromium", "webkit"].includes(engine), "Expected chromium or webkit");
const useWebKit = engine === "webkit";

function tone(file) {
  const rate = 48000, seconds = 5, samples = rate * seconds;
  const wav = Buffer.alloc(44 + samples * 2);
  wav.write("RIFF"); wav.writeUInt32LE(36 + samples * 2, 4); wav.write("WAVEfmt ", 8);
  wav.writeUInt32LE(16, 16); wav.writeUInt16LE(1, 20); wav.writeUInt16LE(1, 22); wav.writeUInt32LE(rate, 24);
  wav.writeUInt32LE(rate * 2, 28); wav.writeUInt16LE(2, 32); wav.writeUInt16LE(16, 34);
  wav.write("data", 36); wav.writeUInt32LE(samples * 2, 40);
  for (let i = rate / 2; i < rate; i++) wav.writeInt16LE(Math.round(9500 * Math.sin(i * Math.PI * 560 / rate)), 44 + i * 2);
  fs.writeFileSync(file, wav);
}

async function until(check, description, timeout = 15000) {
  const deadline = performance.now() + timeout;
  while (performance.now() < deadline) {
    if (await check()) return;
    await new Promise(resolve => setTimeout(resolve, 50));
  }
  throw Error("Timed out waiting for " + description);
}

async function phoneControls(page, call) {
  for (const [width, height] of [[844, 390], [390, 844]]) {
    await page.setViewportSize({ width, height });
    await until(() => call.evaluate(dialog => {
      const actions = [...dialog.querySelectorAll(".call-tool, .call-end")];
      return actions.length === 5 && actions.every(button => {
        const { x, y, width, height } = button.getBoundingClientRect();
        return width >= 44 && height >= 44 && x >= 0 && y >= 0 &&
          x + width <= innerWidth && y + height <= innerHeight &&
          button.contains(document.elementFromPoint(x + width / 2, y + height / 2));
      });
    }), `reachable call controls at ${width}x${height}`, 4000);
  }
  // Aim while listening. The same point must interrupt the upcoming reply.
  const button = call.getByRole("button", {name:"Interrupt", exact:true});
  assert(await button.isDisabled());
  await call.evaluate(async dialog => {
    await Promise.allSettled(dialog.getAnimations().map(animation => animation.finished));
  });
  const { x, y, width, height } = await button.boundingBox();
  return () => page.touchscreen.tap(x + width / 2, y + height / 2);
}

// The input is the actual user final saved by the preceding WebSocket call.
// Use the real Gateway and worker through the BFF. The only altered response
// below simulates a stale history row and must never navigate to an answer.
async function handoff(page, event) {
  const requests = [];
  page.on("request", request => {
    if (new URL(request.url()).pathname.startsWith("/bff/v1/call-handoffs/")) {
      requests.push({ path: new URL(request.url()).pathname, body: request.postDataJSON() });
    }
  });
  const studio = page.getByRole("button", { name: "Voice Studio", exact: true });
  await studio.click();
  const item = page.locator(".voice-history-item").filter({hasText: event.text}).first();
  const begin = item.getByRole("button", {name: "Create task", exact: true});
  await begin.click();
  const task = page.getByRole("dialog", {name:"Task from a saved call"});
  const click = name => task.getByRole("button", {name, exact:true}).click();
  const text = task.getByLabel("Task instructions");
  assert.equal(await task.locator("blockquote").first().textContent(), event.text);
  assert.equal(await task.getByLabel("Destination chat").inputValue(), event.session_id);
  assert.equal(await text.inputValue(), "");
  assert.equal(await task.getByRole("button", {name:"Confirm and start"}).count(), 0);
  await text.fill("Unconfirmed draft");
  await click("Preview task");
  await task.getByText("Unconfirmed draft", {exact:true}).waitFor();
  await click("Edit task");
  await click("Close");
  assert.deepEqual(requests.map(r => r.path), ["/bff/v1/call-handoffs/preview"]);

  await begin.click();
  const draft = {
    source_session_id: event.session_id, source_event_id: event.id, source_seq_no: event.seq_no,
    session_id: event.session_id, text: "Prepare the call notes",
  };
  await text.fill(draft.text);
  const preview = page.waitForResponse(r => r.url().endsWith("/call-handoffs/preview"));
  await click("Preview task");
  const proof = await (await preview).json();
  assert.equal(proof.source_transcript, event.text);
  assert.equal(proof.call_id, event.call.call_id);
  assert.equal(proof.turn_id, event.call.turn_id);
  assert.equal(proof.run_id, undefined);
  await task.getByText(/No device access/).waitFor();
  assert.deepEqual(requests[1].body, draft);
  assert.equal(requests.length, 2);
  const confirmed = page.waitForResponse(r => r.url().endsWith("/call-handoffs/confirm"));
  const completed = page.waitForResponse(async r => r.url().endsWith("/call-handoff") && r.ok() && (await r.json()).status === "COMPLETED");
  await click("Confirm and start");
  const accepted = await confirmed;
  assert.equal(accepted.status(), 202);
  assert.deepEqual(requests[2].body, {...draft, expected_action_hash: proof.action_hash});
  const receipt = await (await completed).json();
  assert.equal(receipt.run_id, (await accepted.json()).run_id);
  assert.equal(receipt.action_hash, proof.action_hash);
  assert.ok(receipt.result_event_id && receipt.result_seq_no > event.seq_no);
  await click("Close");
  await item.getByRole("button", {name:"View task", exact:true}).click();
  await task.getByText("Answer ready").waitFor();
  assert.equal(requests.length, 3, "reopening a receipt must be read-only");
  const path = "**/sessions/" + receipt.session_id + "/events?after_seq=" + (receipt.result_seq_no - 1) + "&limit=1";
  const acknowledgment = "Call task received. This demo shows the handoff only. No file was read or message sent.";
  let injected = false;
  await page.route(path, async route => {
    const original = await route.fetch();
    const [row] = await original.json();
    assert.equal(row.id, receipt.result_event_id);
    assert.equal(row.session_id, receipt.session_id);
    assert.equal(row.source_session_id, undefined);
    if (row.run_id !== undefined) assert.equal(row.run_id, receipt.run_id);
    assert.equal(row.seq_no, receipt.result_seq_no);
    assert.equal(row.role, "assistant");
    assert.equal(row.modality, "TEXT");
    // The BFF history row anchors the answer. Only the rendered view supplies its text.
    assert.equal(row.text, undefined);
    injected = true;
    await route.fulfill({ response: original, json: [{...row, id: event.id}] });
  }, { times: 1 });
  await click("View result");
  await task.getByRole("alert").waitFor();
  assert(injected, "the request for the answer must encounter the stale row");
  await click("Refresh status");
  await click("View result");
  const located = page.locator(".turn-block.located");
  await located.getByText(acknowledgment, {exact: true}).waitFor();
  assert(!(await located.innerText()).includes("lamp_untrusted_data_"));
  assert.equal(requests.length, 3);
  console.log("Saved call, review, explicit confirmation, receipt and exact answer passed");
}

// Keep the real saved transcript. Simulate read-only device metadata and
// a business viewer to exercise UI restrictions without pairing a device.
async function handoffGuards(page, event) {
  const studio = page.getByRole("button", { name: "Voice Studio", exact: true });
  const item = page.locator(".voice-history-item").filter({hasText: event.text}).first();
  const session = "**/bff/v1/sessions/" + event.session_id;
  const changes = [];
  page.on("request", req => {
    if (req.method() !== "GET" && /call-handoffs|edge-mount|edge\/devices/.test(req.url())) changes.push(req.method());
  });
  await page.route(session + "/edge-mount", route => route.fulfill({json:{target_edge_device_id:"desk", target_mount_id:"docs"}}));
  await page.route("**/bff/v1/edge/devices", route => route.fulfill({json:{items:[{
    device_id:"desk", device_name:"Desk", online:true, status:"ACTIVE",
    mounts:[{device_id:"desk", mount_id:"docs", alias:"Docs", exec_policy:"READ_ONLY", online:true, status:"ACTIVE"}],
  }]}}));
  await studio.click();
  await item.getByRole("button", {name:"创建任务"}).click();
  await page.setViewportSize({width:390, height:844});
  const dialog = page.getByRole("dialog", {name:"通话任务"});
  await dialog.getByLabel("任务内容").fill("整理销售简报");
  const opt = dialog.getByRole("checkbox", {name:/Desk \/ Docs/});
  assert.equal(await opt.isChecked(), false);
  await opt.check();
  const file = dialog.getByRole("textbox", {name:/文件相对路径/});
  const preview = dialog.getByRole("button", {name:"预览任务"});
  await file.fill("../sensitive.csv");
  assert.ok(await preview.isDisabled());
  await file.fill("reports/sales.csv");
  assert.ok(await preview.isEnabled());
  assert.ok(await dialog.evaluate(el => el.scrollWidth <= el.clientWidth));
  await dialog.getByRole("button", {name:"关闭"}).click();
  await page.setViewportSize({width:1280, height:850});
  await page.getByRole("button", { name: "Back to chat" }).click();
  await page.getByRole("heading", {name:"Lumi"}).waitFor();
  await page.route(session, async route => {
    const response = await route.fetch();
    const room = await response.json();
    await route.fulfill({ response, json: {...room, viewer:{...room.viewer, app_id:"business", actor_id:"actor"}} });
  });
  await studio.click();
  await item.waitFor();
  assert.equal(await page.locator(".voice-task-link").count(), 0);
  assert.deepEqual(changes, []);
  console.log("Chinese mobile task editor, read-only path and business viewer controls passed");
}

function installDevices({ rate, fallback, controlledTone }) {
  window.AudioContext = class extends AudioContext {
    constructor(opts = {}) { super({ ...opts, sampleRate: rate }); }
    get audioWorklet() { return fallback ? undefined : super.audioWorklet; }
    createScriptProcessor(...args) {
      window.legacyAudio = true;
      return super.createScriptProcessor(...args);
    }
    createMediaStreamSource(stream) {
      window.captureRate = this.sampleRate;
      return super.createMediaStreamSource(stream);
    }
  };
  // Only the test canvas can be shared, even on a physical workstation.
  const view = (camera = false) => {
    const canvas = document.createElement("canvas"); canvas.width = 1280; canvas.height = 720;
    const paint = canvas.getContext("2d");
    function draw() {
      paint.fillStyle = camera ? "#284050" : "#2a4934"; paint.fillRect(0, 0, 1280, 720);
      paint.fillStyle = "#f7f7ee";
      if (camera) {
        paint.beginPath(); paint.arc(640, 360, 92, 0, Math.PI * 2); paint.fill();
        paint.fillStyle = "#5496aa";
        paint.beginPath(); paint.arc(640, 360, 56, 0, Math.PI * 2); paint.fill();
      } else {
        paint.font = "56px sans-serif"; paint.textAlign = "center";
        paint.fillText("Shared screen", 640, 380);
      }
    }
    draw();
    const stream = canvas.captureStream(5);
    const frame = setInterval(draw, 180);
    const track = stream.getVideoTracks()[0], stop = track.stop.bind(track);
    track.stop = () => { clearInterval(frame); stop(); };
    return stream;
  };
  const display = async () => {
    if (!window.withholdScreen) return view();
    window.withholdScreen = false;
    // Grant a live capture, but never draw a frame. Keep the canvas alive
    // so the track can end only when the client releases it.
    window.blankScreen = document.createElement("canvas");
    const stream = window.blankScreen.captureStream(0);
    window.blankTrack = stream.getVideoTracks()[0];
    return stream;
  };
  // A WebKit navigator can supply a fresh MediaDevices wrapper after
  // initialization. Install the fixture on the prototype before capture.
  Object.defineProperty(MediaDevices.prototype, "getDisplayMedia", { value: display, configurable: true, writable: true });
  window.testDisplay = display;
  if (!controlledTone) return;
  // A looping microphone file can finish the reply while a slow browser is
  // still locating the control. Cue this input only after the pointer is ready.
  // The worklet, encoding, socket and playback are the browser's real pipeline.
  const capture = async constraints => {
    if (constraints.video) return view(true);
    const audio = new AudioContext();
    const output = audio.createMediaStreamDestination();
    const tone = audio.createOscillator(), gain = audio.createGain();
    tone.frequency.value = 280; gain.gain.value = 0;
    tone.connect(gain); gain.connect(output); tone.start();
    await audio.resume();
    window.sendTestTone = () => {
      gain.gain.setValueAtTime(.3, audio.currentTime);
      gain.gain.setValueAtTime(0, audio.currentTime + .5);
      return audio.sampleRate;
    };
    const track = output.stream.getAudioTracks()[0], stop = track.stop.bind(track);
    track.stop = () => { stop(); void audio.close(); };
    return output.stream;
  };
  Object.defineProperty(MediaDevices.prototype, "getUserMedia", { value: capture, configurable: true, writable: true });
  window.testCapture = capture;
}

async function exercise(browser, origin, rate, fallback, handle, interrupt = false, unreachableSFU = false) {
  const viewport = { width: 1280, height: 850 };
  const dir = process.env.LAMP_CALL_VIDEO_DIR;
  const context = await browser.newContext({
    locale: interrupt ? "zh-CN" : "en-US", viewport,
    // Route interception must see the deliberately stale answer and the
    // simulated offline SFU. PWA behavior has its own browser check.
    serviceWorkers: "block",
    ...(useWebKit ? { hasTouch: true } : { permissions: ["microphone", "camera"] }),
    ...(dir && !fallback && !interrupt ? { recordVideo: { dir, size: viewport } } : {}),
  });
  try {
    const controlledTone = useWebKit || interrupt;
    await context.addInitScript(installDevices, { rate, fallback, controlledTone });
    const page = await context.newPage();
    const errors = [], frames = [], received = [], pcmSizes = [], captured = [];
    let disconnectedRoom;
    if (unreachableSFU) {
      await page.route("**/bff/v1/realtime/calls", async route => {
        if (route.request().method() !== "POST" || route.request().postDataJSON().transport !== "auto") { await route.continue(); return; }
        const response = await route.fetch();
        const room = await response.json();
        disconnectedRoom = room.call_id;
        const url = new URL("/unreachable-livekit", origin);
        url.protocol = "ws:";
        await route.fulfill({ response, json: { ...room, transport: "livekit", livekit: { url: url.href, room: "test", token: "test", agent_identity: "test" } } });
      });
    }
    page.on("pageerror", error => errors.push(error.message));
    page.on("websocket", ws => {
      if (!new URL(ws.url()).pathname.startsWith("/bff/v1/realtime/calls/")) return;
      ws.on("framesent", ({ payload }) => {
        if (Buffer.isBuffer(payload)) { pcmSizes.push(payload.length); return; }
        const e = JSON.parse(payload);
        if (e.type === "video.frame" || e.type === "screen.frame") {
          captured.push({ type: e.type, at: performance.now(), image: Buffer.from(e.data, "base64") });
        } else frames.push(e);
      });
      ws.on("framereceived", ({ payload }) => { if (typeof payload === "string") received.push(JSON.parse(payload).type); });
    });
    await page.goto(origin);
    assert(await page.evaluate(cued => !!window.testDisplay && navigator.mediaDevices.getDisplayMedia === window.testDisplay
      && (!cued || !!window.testCapture && navigator.mediaDevices.getUserMedia === window.testCapture), controlledTone));
    await page.getByRole("textbox", { name: "Workspace handle" }).fill(handle);
    await page.getByRole("button", { name: "Enter workspace" }).click();
    await page.getByRole("heading", { name: "Lumi" }).waitFor();
    if (unreachableSFU) {
      await page.getByRole("button", { name: "Voice Studio", exact: true }).click();
      const engine = page.getByRole("status").filter({ hasText: "Realtime Engine" });
      await engine.getByText(/Direct Duplex WS/).waitFor();
      await engine.getByText("Voice pipeline enabled").waitFor();
      await page.getByRole("button", { name: "Back to chat" }).click();
    }
    if (fallback) {
      await page.getByLabel("Call history settings").click();
      await page.getByLabel("Save call turns to chat").selectOption("off");
      await page.getByLabel("Call history settings").click();
    }
    const opened = page.waitForResponse(r => r.url().endsWith("/bff/v1/realtime/calls") && r.request().method() === "POST" && (!unreachableSFU || r.request().postDataJSON().transport === "websocket"));
    const abandoned = unreachableSFU && page.waitForResponse(r => r.request().method() === "DELETE" && r.url().endsWith("/" + disconnectedRoom));
    await page.getByRole("button", { name: fallback || interrupt ? "Voice call" : "Video call", exact: true }).click();
    const response = await opened;
    assert.equal(response.status(), 201);
    if (abandoned) assert.equal((await abandoned).status(), 204);
    const access = await response.json(), id = access.call_id;
    await until(() => pcmSizes.length > 5, "24 kHz binary microphone packets");
    assert(pcmSizes.every(size => size === 960), "20 ms packets must have 480 PCM16 samples");
    assert.deepEqual(await page.evaluate(() => [window.captureRate, !!window.legacyAudio]), [rate, fallback]);
    const call = page.getByRole("dialog");
    await call.getByText("Direct Duplex WS", { exact: true }).waitFor();
    const tap = useWebKit && !fallback && await phoneControls(page, call);
    if (interrupt && !tap) {
      // Position the pointer before playback. Performing a locator action
      // after the first progress event can outlast the 800 ms reply.
      const button = call.getByRole("button", {name: "Interrupt", exact: true});
      await button.waitFor({state: "visible"});
      assert(await button.isDisabled());
      const { x, y, width, height } = await button.boundingBox();
      await page.mouse.move(x + width / 2, y + height / 2);
    }
    if (useWebKit && fallback && !unreachableSFU) {
      const share = call.getByRole("button", { name: "Share screen" });
      await page.evaluate(() => { window.withholdScreen = true; });
      await share.click();
      await page.waitForFunction(() => window.blankTrack?.readyState === "live");
      const before = pcmSizes.length;
      await call.getByRole("alert").filter({ hasText: "No video frame arrived" }).waitFor({ timeout: 10000 });
      assert.equal(await page.evaluate(() => window.blankTrack.readyState), "ended");
      assert(pcmSizes.length > before + 5, "microphone stopped during video startup");
      assert(!frames.some(f => f.mode === "VIDEO_CALL") && !captured.length);
      await share.click();
      await until(() => captured.some(f => f.type === "screen.frame"), "screen retry JPEG");
      assert.equal(await call.getByRole("alert").count(), 0);
      await call.getByRole("button", { name: "Stop sharing" }).click();
      await until(() => frames.at(-1)?.mode === "VOICE_ONLY", "return to voice");
      console.log("WebKit kept the microphone live, released a stalled screen and retried successfully");
    }
    if (controlledTone) {
      assert(!received.includes("audio.done"), "reply began before the microphone cue");
      assert.equal(await page.evaluate(() => window.sendTestTone()), rate);
    }
    await until(() => received.includes("transcript.final") && received.includes("audio.done"), "full-duplex response");
    if (interrupt) {
      await until(() => frames.some(f => f.type === "client.playback" && f.played_audio_ms >= 150), "partially audible reply");
      if (tap) await tap();
      else { await page.mouse.down(); await page.mouse.up(); }
      await until(() => frames.some(f => f.type === "client.barge_in"), "browser interruption during playback");
      const stop = frames.find(f => f.type === "client.barge_in");
      assert(stop && stop.played_audio_ms > 0 && stop.played_audio_ms < 790);
      await until(() => received.includes("server.audio.clear"), "server playback flush");
      await call.getByLabel("Live captions").getByText(/\[interrupted\]/).waitFor();
      console.log(`${engine} interrupted the 800 ms reply at ${stop.played_audio_ms} ms of browser playback`);
    } else {
      await until(() => frames.some(f => f.type === "client.playback" && f.played_audio_ms >= 790), "audible assistant response");
      await call.getByLabel("Live captions").getByText(/offline call response/).waitFor();
    }
    await call.getByRole("button", { name: "Mute", exact: true }).click();
    const before = pcmSizes.length;
    await page.waitForTimeout(220);
    assert(pcmSizes.length <= before + 2, "muted microphone continued uploading");
    if (!fallback && !interrupt) {
      await until(() => captured.some(f => f.type === "video.frame"), "camera JPEG");
      await call.getByRole("button", { name: "Share screen" }).click();
      await until(() => captured.some(f => f.type === "screen.frame"), "screen JPEG");
      await page.waitForTimeout(2250);
      const samples = captured.filter(f => f.type === "screen.frame");
      assert.equal(samples.length, 1, "Unexpected static screen uploads with JPEG lengths " + samples.map(f => f.image.length).join(", "));
      for (const shot of captured) {
        const jpeg = shot.image;
        const dimensions = await page.evaluate(async data => {
          const blob = await (await fetch("data:image/jpeg;base64," + data)).blob();
          const bitmap = await createImageBitmap(blob); const size = [bitmap.width, bitmap.height]; bitmap.close(); return size;
        }, jpeg.toString("base64"));
        assert(Math.max(...dimensions) <= 768);
      }
      await call.getByRole("button", { name: "Stop sharing" }).click();
      await until(() => frames.at(-1)?.mode === "VOICE_ONLY", "vision disabled without reconnecting");
    }
    if (process.env.LAMP_CALL_SCREENSHOT && !fallback && !interrupt) await call.screenshot({path: process.env.LAMP_CALL_SCREENSHOT});
    const ended = page.waitForResponse(r => r.request().method() === "DELETE" && r.url().endsWith("/" + id));
    const hangUp = call.getByRole("button", { name: "End call" });
    if (tap) await hangUp.tap();
    else await hangUp.click();
    assert.equal((await ended).status(), 204);
    if (tap) await page.setViewportSize(viewport);
    const history = await page.evaluate(async () => {
      const headers = { Authorization: "Bearer " + JSON.parse(sessionStorage.getItem("lamp.session.v1")).access_token };
      const me = await (await fetch("/bff/v1/me", { headers })).json();
      return (await fetch("/bff/v1/sessions/" + me.primary_session.id + "/events?limit=200", { headers })).json();
    });
    const turns = history.filter(e => e.call?.call_id === id);
    if (fallback) assert.equal(turns.length, 0);
    else {
      assert(turns.some(e => e.role === "user")); assert(turns.some(e => e.role === "assistant"));
      assert(turns.every(e => ["VIDEO_CALL", "AUDIO_CALL"].includes(e.modality)));
      await page.locator("article.message .turn-source").first().waitFor();
      if (interrupt) assert(turns.some(e => e.role === "assistant" && e.text.endsWith("[interrupted]")));
      const answer = turns.find(e => e.role === "assistant");
      assert(answer.media?.some(m => m.mime === "audio/wav"), "assistant recording was not archived");
      await page.getByRole("button", { name: "Load recording", exact: true }).last().click();
      await until(() => page.locator("article.message audio").first().evaluate(el => el.readyState >= 1 && el.duration > 0).catch(() => false), "authorized WAV playback");
      // An explicit save must reauthorize the visible turn even when a
      // preview Blob is already loaded in the audio element.
      const [download, saved] = await Promise.all([
        page.waitForEvent("download", {timeout: 12000}),
        page.waitForResponse(r => {
          const url = new URL(r.url());
          return url.pathname.endsWith("/calls/" + id + "/media") && url.searchParams.get("event_seq") === String(answer.seq_no);
        }, {timeout: 12000}),
        page.getByRole("button", {name:"Download recording", exact:true}).last().click(),
      ]);
      assert.equal(saved.status(), 200);
      const ref = answer.media.find(m => m.mime === "audio/wav");
      assert.equal(download.suggestedFilename(), "LampOS-" + ref.uri.slice("artifact://".length) + ".wav");
      const hash = createHash("sha256");
      for await (const chunk of await download.createReadStream()) hash.update(chunk);
      assert.equal(hash.digest("hex"), saved.headers()["x-lamp-artifact-sha256"]);
      const savedUser = turns.findLast(e => e.role === "user");
      if (interrupt) await handoffGuards(page, savedUser);
      else await handoff(page, savedUser);
    }
    assert.deepEqual(errors, []);
    console.log(engine + " " + rate + " Hz " + (unreachableSFU ? "LiveKit connection fallback" : interrupt ? "barge-in and truncated recording" : fallback ? "fallback, isolated" : "AudioWorklet, synchronized") + " passed");
  } finally { await context.close(); }
}

(async () => {
  const url = new URL(process.env.LAMP_WORKBENCH_TEST_URL || "http://127.0.0.1:3000");
  assert(["127.0.0.1", "localhost", "[::1]"].includes(url.hostname), "Use the local loopback fixture");
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "lamp-call-browser-"));
  const wav = path.join(dir, "input.wav");
  if (!useWebKit) tone(wav);
  let browser;
  try {
    const executablePath = process.env.LAMP_UI_CHROMIUM;
    browser = useWebKit ? await webkit.launch() : await chromium.launch({ ...(executablePath ? { executablePath } : {channel: "chrome"}), headless: true, args: [
      "--use-fake-device-for-media-stream", "--use-fake-ui-for-media-stream", "--use-file-for-fake-audio-capture=" + wav,
      "--autoplay-policy=no-user-gesture-required",
    ] });
    const handle = "voice-browser-" + Date.now().toString(36);
    await exercise(browser, url.origin, 44100, false, handle);
    await exercise(browser, url.origin, 48000, true, handle);
    await exercise(browser, url.origin, 48000, false, handle, true);
    await exercise(browser, url.origin, 48000, true, handle, false, true);
  } finally { await browser?.close(); fs.rmSync(dir, { recursive: true, force: true }); }
})().catch(error => { console.error(error.message); process.exitCode = 1; });
