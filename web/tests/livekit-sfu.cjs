// Launched by gateway.TestLiveKitBrowserSFU. No real devices, app accounts
// or external network endpoints are needed. Only sanitized stages go to stdout.
const fs = require("node:fs");
const path = require("node:path");
const ts = require("typescript");
const { chromium } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");

function browserModule(name) {
  const src = fs.readFileSync(path.join(__dirname, "../components/call-overlay", name + ".ts"), "utf8");
  const compiled = ts.transpileModule(src, { compilerOptions: {
    target: ts.ScriptTarget.ES2022, module: ts.ModuleKind.CommonJS,
  }}).outputText;
  return "(function(exports,require){" + compiled + "})(window, () => window.LivekitClient);";
}

async function exercise() {
  const access = JSON.parse(fs.readFileSync(0, "utf8"));
  const jpeg = process.argv[2] === "jpeg";
  const browser = await chromium.launch({
    executablePath: process.env.LAMP_UI_CHROMIUM || undefined,
    args: ["--autoplay-policy=no-user-gesture-required"],
  });
  try {
    const page = await browser.newPage();
    await page.route("http://127.0.0.1/", route => route.fulfill({contentType:"text/html",body:"<body></body>"}));
    await page.goto("http://127.0.0.1/");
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
      setInterval(() => {
        paint.fillStyle = Math.floor(performance.now()/300)%2 ? "white" : "green";
        paint.fillRect(0,0,100,100);
      }, 120);
      const stream = canvas.captureStream(8);
      if (jpeg) {
        const get = RTCRtpSender.getCapabilities.bind(RTCRtpSender);
        RTCRtpSender.getCapabilities = type => type === "video" ? {codecs:[{mimeType:"video/H264"}]} : get(type);
        navigator.mediaDevices.getDisplayMedia = async () => stream;
      } else navigator.mediaDevices.getUserMedia = async () => stream;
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
      setInterval(() => call.send({type:"audio.commit"}), 800);
    }, jpeg);
    process.stdout.write("published ");
    await page.waitForFunction(() => events.includes("transcript.final") && events.includes("audio.chunk"), null, {timeout:9000});
    process.stdout.write("received ");
    await page.waitForFunction(() => call.progress().some(p => p.played_audio_ms > 0), null, {timeout:4000});
    await page.evaluate(() => {
      if (window.ended) throw Error("call ended");
      vision.stop();
      call.close();
    });
    process.stdout.write("played");
  } finally { await browser.close(); }
}
exercise().catch(() => { process.exitCode = 1; });
