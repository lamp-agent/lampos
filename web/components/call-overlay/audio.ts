const rate = 24000;
export type PlaybackPosition = { turn_id: string; played_audio_ms: number };

// Integrate each input sample over the output interval. Fractional intervals
// cross callback boundaries, including on devices clocked at 44.1 kHz.
export function pcmEncoder(sourceRate: number, send: (frame: ArrayBuffer, rms: number) => void) {
  const width = sourceRate / rate;
  let remaining = width, sum = 0, energy = 0, used = 0;
  let buffer = new DataView(new ArrayBuffer(960));
  return (samples: Float32Array) => {
    for (const sample of samples) {
      let left = 1;
      while (left > 1e-9) {
        const count = Math.min(remaining, left);
        sum += sample * count;
        left -= count;
        remaining -= count;
        if (remaining > 1e-9) continue;
        const value = Math.max(-1, Math.min(1, sum / width));
        buffer.setInt16(used * 2, Math.round(value * (value < 0 ? 32768 : 32767)), true);
        energy += value * value;
        remaining = width; sum = 0;
        if (++used === 480) {
          send(buffer.buffer as ArrayBuffer, Math.sqrt(energy / used));
          buffer = new DataView(new ArrayBuffer(960)); used = 0; energy = 0;
        }
      }
    }
  };
}

type Segment = { start: number; end: number; turn: string; source: AudioBufferSourceNode };
type Meter = { completed: number; sent: number };

export class CallAudio {
  readonly context: AudioContext;
  private mic?: MediaStream;
  private processor?: AudioWorkletNode | ScriptProcessorNode;
  private input?: MediaStreamAudioSourceNode;
  private sink?: GainNode;
  private muted = false;
  private closed = false;
  private segments: Segment[] = [];
  private meters = new Map<string, Meter>();
  private next = 0;

  constructor() { this.context = new AudioContext({ latencyHint: "interactive" }); }

  get microphone() { return this.mic?.getAudioTracks()[0]; }

  async capture(send: (pcm: ArrayBuffer, rms: number) => void, lost: () => void) {
    const media = await navigator.mediaDevices.getUserMedia({ audio: {
      channelCount: { ideal: 1 }, echoCancellation: true, noiseSuppression: true, autoGainControl: true,
    } });
    if (this.closed) { media.getTracks().forEach(t => t.stop()); return; }
    this.mic = media;
    for (const track of media.getAudioTracks()) { track.enabled = !this.muted; track.onended = lost; }
    const source = this.context.createMediaStreamSource(media);
    this.input = source;
    const gain = this.context.createGain();
    gain.gain.value = 0; gain.connect(this.context.destination); this.sink = gain;
    const encode = pcmEncoder(this.context.sampleRate, (pcm, rms) => { if (!this.closed && !this.muted) send(pcm, rms); });
    if (this.context.audioWorklet) {
      try {
        await this.context.audioWorklet.addModule("/lamp-microphone.js");
        if (this.closed) return;
        const node = new AudioWorkletNode(this.context, "lamp-microphone", { channelCount: 1, channelCountMode: "explicit" });
        node.port.onmessage = event => encode(event.data);
        this.processor = node;
      } catch { /* Use the legacy capture path on browsers without worklet support. */ }
    }
    if (this.closed) return;
    if (!this.processor) {
      const node = this.context.createScriptProcessor(1024, 1, 1);
      node.onaudioprocess = event => encode(event.inputBuffer.getChannelData(0));
      this.processor = node;
    }
    source.connect(this.processor); this.processor.connect(gain);
  }

  mute(value: boolean) { this.muted = value; this.mic?.getAudioTracks().forEach(t => { t.enabled = !value; }); }

  enqueue(turn: string, encoded: string, sampleRate: number, mime: string) {
    if (this.closed || !turn || !Number.isInteger(sampleRate) || sampleRate < 8000 || sampleRate > 96000) return;
    const bytes = atob(encoded);
    const ulaw = /pcmu|g711[_-]?ulaw/i.test(mime), alaw = /pcma|g711[_-]?alaw/i.test(mime);
    if (!ulaw && !alaw && (!/^audio\/(pcm|pcm16|l16)$/.test(mime) || bytes.length % 2)) throw new Error("Unsupported call audio format.");
    const frames = ulaw || alaw ? bytes.length : bytes.length / 2;
    if (!frames || frames > sampleRate * 10 || this.next - this.context.currentTime > 20) throw new Error("Call audio exceeded its playback buffer.");
    const buffer = this.context.createBuffer(1, frames, sampleRate);
    const data = buffer.getChannelData(0);
    for (let i = 0; i < frames; i++) {
      if (ulaw) {
        const x = (~bytes.charCodeAt(i)) & 255, magnitude = (((x & 15) * 8 + 132) << ((x >> 4) & 7)) - 132;
        data[i] = ((x & 128) ? -magnitude : magnitude) / 32768;
      } else if (alaw) {
        const x = bytes.charCodeAt(i) ^ 85, exponent = (x >> 4) & 7;
        const magnitude = exponent === 0 ? (x & 15) * 16 + 8 : ((x & 15) * 16 + 264) << (exponent - 1);
        data[i] = ((x & 128) ? magnitude : -magnitude) / 32768;
      } else {
        const value = bytes.charCodeAt(i * 2) | bytes.charCodeAt(i * 2 + 1) << 8;
        data[i] = ((value << 16) >> 16) / 32768;
      }
    }
    const source = this.context.createBufferSource();
    source.buffer = buffer; source.connect(this.context.destination);
    const start = Math.max(this.context.currentTime + .012, this.next);
    this.next = start + buffer.duration;
    this.segments.push({ start, end: this.next, turn, source });
    if (!this.meters.has(turn)) this.meters.set(turn, { completed: 0, sent: -1 });
    source.start(start);
  }

  private audibleTime() {
    const timestamp = this.context.getOutputTimestamp?.();
    return timestamp?.contextTime || Math.max(0, this.context.currentTime - (this.context.outputLatency || this.context.baseLatency || .03));
  }

  progress(): PlaybackPosition[] {
    const now = this.audibleTime();
    const partial = new Map<string, number>();
    this.segments = this.segments.filter(s => {
      const meter = this.meters.get(s.turn)!;
      if (now >= s.end) { meter.completed += (s.end - s.start) * 1000; s.source.disconnect(); return false; }
      if (now > s.start) partial.set(s.turn, (partial.get(s.turn) || 0) + (now - s.start) * 1000);
      return true;
    });
    const changed: PlaybackPosition[] = [];
    for (const [turn, meter] of this.meters) {
      const ms = Math.round(meter.completed + (partial.get(turn) || 0));
      if (ms > meter.sent) { changed.push({ turn_id: turn, played_audio_ms: ms }); meter.sent = ms; }
    }
    return changed;
  }
  playing() { return this.segments.length > 0; }
  position(turn?: string): PlaybackPosition | undefined {
    const id = turn || this.segments[0]?.turn;
    const meter = id && this.meters.get(id);
    return id && meter ? { turn_id: id, played_audio_ms: Math.max(0, meter.sent) } : undefined;
  }
  clear(turn?: string) {
    for (const s of this.segments.filter(s => !turn || s.turn === turn)) {
      try { s.source.stop(); } catch { /* Already ended. */ }
      s.source.disconnect();
    }
    this.segments = this.segments.filter(s => turn && s.turn !== turn);
    this.next = this.segments.at(-1)?.end || 0;
    if (turn) this.meters.delete(turn); else this.meters.clear();
  }
  finish(turn: string) { if (!this.segments.some(s => s.turn === turn)) this.meters.delete(turn); }
  close() {
    this.closed = true; this.clear();
    this.mic?.getTracks().forEach(t => { t.onended = null; t.stop(); });
    this.processor?.disconnect(); this.input?.disconnect(); this.sink?.disconnect();
    if (this.processor && "port" in this.processor) { this.processor.port.onmessage = null; this.processor.port.close(); }
    else if (this.processor) this.processor.onaudioprocess = null;
    void this.context.close().catch(() => {});
  }
}
