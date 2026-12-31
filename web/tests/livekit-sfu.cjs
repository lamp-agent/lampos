// Launched by gateway.TestLiveKitBrowserSFU. No real devices, app accounts
// or external network endpoints are needed. Only sanitized stages go to stdout.
const fs = require("node:fs");
const path = require("node:path");
const ts = require("typescript");
const { chromium, webkit } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");

function browserModule(name) {
  const src = fs.readFileSync(path.join(__dirname, "../components/call-overlay", name + ".ts"), "utf8");
  const compiled = ts.transpileModule(src, { compilerOptions: {
    target: ts.ScriptTarget.ES2022, module: ts.ModuleKind.CommonJS,
  }}).outputText;
  return "(function(exports,require){" + compiled + "})(window, () => window.LivekitClient);";
}

async function exercise() {
  const access = JSON.parse(fs.readFileSync(0, "utf8"));
  const scenario = process.argv[2];
  const jpeg = scenario === "jpeg";
  const engine = process.env.LAMP_CALL_BROWSER || "chromium";
  if (!["chromium", "webkit"].includes(engine)) throw Error("Unsupported test browser");
  const browser = engine === "webkit" ? await webkit.launch() : await chromium.launch({
    executablePath: process.env.LAMP_UI_CHROMIUM || undefined,
    args: ["--autoplay-policy=no-user-gesture-required"],
  });
  try {
    const page = await browser.newPage();
    // Use a real loopback document so the browser can classify the origin
    // correctly for local network access during signal reconnects.
    const local = require("node:http").createServer((_, response) => {
      response.writeHead(200, {"Content-Type":"text/html"});
      response.end("<body></body>");
    });
    await new Promise((resolve, reject) => local.once("error", reject).listen(0, "127.0.0.1", resolve));
    try { await page.goto("http://127.0.0.1:" + local.address().port); }
    finally { local.close(); }
    await page.addScriptTag({ path: path.join(__dirname, "../node_modules/livekit-client/dist/livekit-client.umd.js") });
    await page.addScriptTag({ content: browserModule("livekit") });
    await page.addScriptTag({ content: browserModule("vision") });
    process.stdout.write("loaded ");
    await page.evaluate(async access => {
      const audio = new AudioContext();
      const signal = audio.createOscillator();
      const dest = audio.createMediaStreamDestination();
      signal.connect(dest);
      signal.start();
      await audio.resume();
      window.events = [];
      window.statuses = [];
      window.call = new LiveKitCall(access, raw => {
        const event = JSON.parse(raw);
        events.push(event.type);
        if (event.type === "audio.chunk") call.chunk(event.turn_id, event.offset_ms);
      }, () => { window.ended = true; }, state => statuses.push(state));
      await call.connect(dest.stream.getAudioTracks()[0]);
    }, access);
    process.stdout.write("connected ");
    await page.evaluate(async () => {
      const resumed = new Promise((resolve, reject) => {
        const timeout = setTimeout(() => reject(Error("signal timeout")), 7000);
        call.room.once(LivekitClient.RoomEvent.Reconnected, () => { clearTimeout(timeout); resolve(); });
      });
      await call.room.simulateScenario("signal-reconnect");
      await resumed;
    });
    await page.waitForFunction(() => statuses.some(s => s.reconnecting) &&
      !statuses.at(-1)?.reconnecting && !window.ended, null, {timeout:6000});
    process.stdout.write("resumed ");
    await page.evaluate(async jpeg => {
      const canvas = document.createElement("canvas");
      canvas.width = 480;
      canvas.height = 320;
      const paint = canvas.getContext("2d");
      const pixels = paint.createImageData(canvas.width,canvas.height);
      for (let i = 0; i < pixels.data.length; i += 4) {
        pixels.data[i] = (i*17 + (i>>8)*31)%256;
        pixels.data[i+1] = (i*7 + (i>>7)*83)%256;
        pixels.data[i+3] = 255;
      }
      paint.putImageData(pixels,0,0);
      const stream = canvas.captureStream(8);
      // WebKit needs a draw after capture starts. Keep repainting the exact
      // same pixels for JPEG so a retry still requires a missing receipt.
      window.repaint = setInterval(() => {
        if (jpeg) paint.putImageData(pixels,0,0);
        else {
          paint.fillStyle = Math.floor(performance.now()/300)%2 ? "white" : "green";
          paint.fillRect(0,0,100,100);
        }
      }, 120);
      const user = call.room.localParticipant;
      const publish = user.publishData.bind(user);
      window.jpegFrames = new Set();
      user.publishData = async (packet, options) => {
        if (options.topic === "lamp.jpeg.v1") {
          if (call.publishedVideo) window.duplicateTransport = true;
          const frame = new DataView(packet.buffer, packet.byteOffset).getUint32(0);
          jpegFrames.add(frame);
          // Simulate a lost fragment despite a successful enqueue. The
          // screen is static, so only a missing receipt can trigger a retry.
          if (jpeg && jpegFrames.size === 1 && packet[5] === 1) {
            window.droppedPart = true;
            return;
          }
        }
        return publish(packet, options);
      };
      if (jpeg) {
        const get = RTCRtpSender.getCapabilities.bind(RTCRtpSender);
        Object.defineProperty(RTCRtpSender, "getCapabilities", {
          value: type => type === "video" ? {codecs:[{mimeType:"video/H264"}]} : get(type),
        });
      }
      Object.defineProperty(MediaDevices.prototype, jpeg ? "getDisplayMedia" : "getUserMedia", {
        value: async () => stream,
      });
      window.vision = new CallVision(
        (stream, source) => call.setVision(stream,source),
        (source, jpg) => call.sample(source,jpg),
        () => call.sampling(), () => {}, () => call.maxJPEGLength
      );
      await vision.start(jpeg ? "screen" : "camera");
      await call.videoUpdate;
      if (statuses.at(-1)?.visionCodec !== (jpeg ? "JPEG" : "VP8") || Boolean(call.publishedVideo) === jpeg) {
        throw Error("unexpected path");
      }
      window.commit = setInterval(() => call.send({type:"audio.commit"}), 800);
    }, jpeg);
    process.stdout.write("published ");
    await page.waitForFunction(scenario => statuses.at(-1)?.visionState === "receiving" &&
      statuses.at(-1)?.visionCodec === (scenario === "vp8" ? "VP8" : "JPEG"), scenario, {timeout:14000});
    process.stdout.write(scenario === "vp8" ? "vp8-confirmed " : scenario === "jpeg" ? "jpeg-retried " : "vp8-recovered-via-jpeg ");
    await page.waitForFunction(() => events.includes("transcript.final") && events.includes("audio.chunk"), null, {timeout:5000});
    process.stdout.write("received ");
    await page.waitForFunction(() => call.progress().some(p => p.played_audio_ms > 0), null, {timeout:4000});
    if (jpeg) await page.waitForTimeout(2200);
    await page.evaluate(scenario => {
      if (window.ended || window.duplicateTransport) throw Error("unexpected media state");
      if (scenario === "jpeg" && (!window.droppedPart || jpegFrames.size !== 2 ||
        !statuses.some(s => s.visionState === "retrying"))) throw Error("static frame delivery");
      if (scenario === "vp8" && jpegFrames.size !== 0) throw Error("unneeded fallback");
      if (scenario === "stalled" && (call.publishedVideo || !jpegFrames.size)) throw Error("no fallback");
      clearInterval(window.repaint);
      clearInterval(window.commit);
      vision.stop();
      call.close();
    }, scenario);
    process.stdout.write("played");
  } finally { await browser.close(); }
}
exercise().catch(() => { process.exitCode = 1; });
