// Run against the local lamp.loopback.yaml fixture and a running Next workbench.
// All capture uses Chrome test devices. Screen frames come from a test canvas.
const assert = require("node:assert/strict");
const { createHash } = require("node:crypto");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { chromium } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");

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

async function exercise(browser, origin, rate, fallback, handle, interrupt = false, unreachableSFU = false) {
  const context = await browser.newContext({ viewport: { width: 1280, height: 850 }, permissions: ["microphone", "camera"] });
  try {
    await context.addInitScript(({ rate, fallback }) => {
      window.AudioContext = class extends AudioContext { constructor(opts = {}) { super({ ...opts, sampleRate: rate }); } };
      if (fallback) Object.defineProperty(BaseAudioContext.prototype, "audioWorklet", { get: () => undefined });
      // Only the test canvas can be shared, even on a physical workstation.
      navigator.mediaDevices.getDisplayMedia = async () => {
        const canvas = document.createElement("canvas"); canvas.width = 1280; canvas.height = 720;
        const paint = canvas.getContext("2d"); paint.fillStyle = "#2a4934"; paint.fillRect(0, 0, 1280, 720);
        const stream = canvas.captureStream(5);
        const frame = setInterval(() => paint.fillRect(0, 0, 1280, 720), 180);
        const track = stream.getVideoTracks()[0], stop = track.stop.bind(track);
        track.stop = () => { clearInterval(frame); stop(); };
        return stream;
      };
    }, { rate, fallback });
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
    const call = page.getByRole("dialog");
    await call.getByText("Direct Duplex WS", { exact: true }).waitFor();
    await until(() => received.includes("transcript.final") && received.includes("audio.done"), "full-duplex response");
    if (interrupt) {
      await until(() => frames.some(f => f.type === "client.playback" && f.played_audio_ms >= 150), "partially audible reply");
      await call.getByRole("button", { name: "Interrupt" }).click();
      await until(() => received.includes("server.audio.clear"), "server playback flush");
      await call.getByLabel("Live captions").getByText(/\[interrupted\]/).waitFor();
      const stop = frames.find(f => f.type === "client.barge_in");
      assert(stop && stop.played_audio_ms > 0 && stop.played_audio_ms < 790);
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
      const expected = captured.filter(f => f.type === "screen.frame").length;
      await page.waitForTimeout(2250);
      assert.equal(captured.filter(f => f.type === "screen.frame").length, expected, "unchanged screen was retransmitted");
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
    await call.getByRole("button", { name: "End call" }).click();
    assert.equal((await ended).status(), 204);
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
    }
    assert.deepEqual(errors, []);
    console.log(rate + " Hz " + (unreachableSFU ? "LiveKit connection fallback" : interrupt ? "barge-in and truncated recording" : fallback ? "fallback, isolated" : "AudioWorklet, synchronized") + " passed");
  } finally { await context.close(); }
}

(async () => {
  const url = new URL(process.env.LAMP_WORKBENCH_TEST_URL || "http://127.0.0.1:3000");
  assert(["127.0.0.1", "localhost", "[::1]"].includes(url.hostname), "Use the local loopback fixture");
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "lamp-call-browser-"));
  const wav = path.join(dir, "input.wav"); tone(wav);
  let browser;
  try {
    const executablePath = process.env.LAMP_UI_CHROMIUM;
    browser = await chromium.launch({ ...(executablePath ? { executablePath } : {channel: "chrome"}), headless: true, args: [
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
