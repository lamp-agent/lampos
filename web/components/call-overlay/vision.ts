export type VisionSource = "camera" | "screen";

// Permission has already been granted. A live track can still produce no
// frames, and WebKit may keep play() pending until the first one arrives.
async function firstFrame(video: HTMLVideoElement, signal: AbortSignal) {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    await new Promise<void>((resolve, reject) => {
      let playing = false;
      const check = () => {
        if (playing && video.readyState >= 2 && video.videoWidth && video.videoHeight) resolve();
      };
      signal.addEventListener("abort", () => resolve(), { once: true });
      video.addEventListener("loadeddata", check, { signal });
      video.addEventListener("resize", check, { signal });
      timer = setTimeout(() => reject(new Error("No video frame arrived. Try the camera or screen again.")), 5000);
      video.play().then(() => { playing = true; check(); }, reject);
    });
  } finally {
    clearTimeout(timer);
  }
}

export class CallVision {
  private stream?: MediaStream;
  private video?: HTMLVideoElement;
  private opening?: AbortController;
  private timer?: ReturnType<typeof setInterval>;
  private generation = 0;
  private lastSent = -Infinity;

  constructor(private update: (stream: MediaStream | null, source?: VisionSource) => void,
              private send: (source: VisionSource, jpeg: string) => boolean | Promise<boolean>,
              private sampleFrames: () => boolean,
              private ended: () => void,
              private maxJPEGLength?: () => number | undefined) {}

  async start(source: VisionSource) {
    if (this.opening) this.stop();
    const generation = ++this.generation;
    const devices = navigator.mediaDevices;
    if (!devices || (source === "screen" && !devices.getDisplayMedia)) throw new Error("Screen sharing is unavailable in this browser.");
    const stream = source === "screen"
      ? await devices.getDisplayMedia({ video: { width: { ideal: 768, max: 1280 }, height: { ideal: 576, max: 768 }, frameRate: { ideal: 5, max: 10 } }, audio: false })
      : await devices.getUserMedia({ video: { width: { ideal: 768, max: 768 }, height: { ideal: 576, max: 768 }, frameRate: { ideal: 5, max: 10 }, facingMode: "user" }, audio: false });
    if (generation !== this.generation) { stream.getTracks().forEach(track => track.stop()); return false; }
    this.release();
    this.stream = stream;
    const video = document.createElement("video");
    this.video = video; video.muted = true; video.playsInline = true; video.srcObject = stream;
    stream.getVideoTracks().forEach(track => { track.onended = () => { if (this.stream === stream) { this.stop(); this.ended(); } }; });
    const opening = new AbortController();
    this.opening = opening;
    try {
      await firstFrame(video, opening.signal);
    } catch (error) {
      if (generation !== this.generation) return false;
      this.stop();
      throw error;
    } finally {
      opening.abort();
      if (this.opening === opening) this.opening = undefined;
    }
    if (generation !== this.generation) return false;
    this.update(stream, source);
    const canvas = document.createElement("canvas"), thumb = document.createElement("canvas");
    thumb.width = 32; thumb.height = 24;
    const ctx = canvas.getContext("2d"), tiny = thumb.getContext("2d", { willReadFrequently: true });
    if (!ctx || !tiny) { this.stop(); throw new Error("This browser cannot sample video frames."); }
    let previous: Uint8ClampedArray | undefined;
    let lastScreen: string | undefined;
    const sample = async () => {
      if (this.video !== video || !this.sampleFrames() || !video.videoWidth || !video.videoHeight || video.readyState < 2 || performance.now() - this.lastSent < 1000) return;
      let pixels: Uint8ClampedArray | undefined;
      if (source === "camera") {
        tiny.drawImage(video, 0, 0, thumb.width, thumb.height);
        pixels = tiny.getImageData(0, 0, thumb.width, thumb.height).data;
        if (previous) {
          let changed = 0;
          for (let i = 0; i < pixels.length; i += 4) {
            if (Math.max(Math.abs(pixels[i] - previous[i]), Math.abs(pixels[i + 1] - previous[i + 1]), Math.abs(pixels[i + 2] - previous[i + 2])) > 16) changed++;
          }
          if (changed < 4) return;
        }
      }
      const scale = Math.min(1, 768 / Math.max(video.videoWidth, video.videoHeight));
      canvas.width = Math.max(1, Math.round(video.videoWidth * scale)); canvas.height = Math.max(1, Math.round(video.videoHeight * scale));
      ctx.drawImage(video, 0, 0, canvas.width, canvas.height);
      const budget = this.maxJPEGLength?.() ?? Infinity;
      let jpeg = canvas.toDataURL("image/jpeg", .7).split(",")[1];
      for (const quality of [.45, .25]) {
        if (!jpeg || jpeg.length <= budget) break;
        jpeg = canvas.toDataURL("image/jpeg", quality).split(",")[1];
      }
      // Small terminal edits can disappear entirely in the camera thumbnail.
      if (!jpeg || jpeg.length > budget || jpeg === lastScreen) return;
      this.lastSent = performance.now();
      // Once a new image is in flight, the peer may have sampled it even
      // if its receipt is lost. A return to the prior view must be sent.
      previous = undefined;
      lastScreen = undefined;
      // A denied source switch leaves the previous stream active. Its
      // acknowledgments must still suppress duplicate frames.
      if (await this.send(source, jpeg) && this.video === video) {
        previous = pixels;
        if (source === "screen") lastScreen = jpeg;
      }
    };
    sample(); this.timer = setInterval(sample, 1040);
    return true;
  }

  private release() {
    this.opening?.abort(); this.opening = undefined;
    clearInterval(this.timer); this.timer = undefined;
    this.stream?.getTracks().forEach(track => { track.onended = null; track.stop(); });
    if (this.video) { this.video.pause(); this.video.srcObject = null; }
    this.stream = undefined; this.video = undefined;
  }
  stop() { this.generation++; this.release(); this.update(null); }
}
