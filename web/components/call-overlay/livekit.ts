import { AudioPresets, ConnectionState, Room, RoomEvent, Track, type RemoteTrack } from "livekit-client";
import type { PlaybackPosition } from "./audio";
import type { VisionSource } from "./vision";

export type LiveKitAccess = { url: string; room: string; token: string; agent_identity: string };
export type LiveKitStatus = {
  reconnecting: boolean;
  visionCodec?: "VP8" | "JPEG";
  visionState?: "waiting" | "receiving" | "retrying";
};

const topic = "lamp.v1";
const jpegTopic = "lamp.jpeg.v1";
const receiptTopic = "lamp.frame.v1";
const vp8TimeoutMS = 5000;
const jpegTimeoutMS = 1500;
const jpegPartBytes = 12 * 1024;
const jpegPartLimit = 16;
const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true });
const playoutAllowanceMS = 80;

type Playback = { id: string; end: number; sent: number; began?: number; done?: number; base: number };
type Vision = {
  track: MediaStreamTrack;
  source: VisionSource;
  sampled: boolean;
  switching?: boolean;
  state?: LiveKitStatus["visionState"];
  failures: number;
  retryAt: number;
};

function canPublishVP8() {
  // Older senders lack capability introspection. Let publication negotiate
  // in this case and check the actual publication before trusting the codec.
  const codecs = globalThis.RTCRtpSender?.getCapabilities?.("video")?.codecs;
  return !codecs?.length || codecs.some(codec => codec.mimeType.toLowerCase() === "video/vp8");
}

export class LiveKitCall {
  private readonly room = new Room({ stopLocalTrackOnUnpublish: false });
  private readonly element = document.createElement("audio");
  private remoteAudio?: RemoteTrack;
  private playback?: Playback;
  private publishedVideo?: MediaStreamTrack;
  private videoUpdate = Promise.resolve();
  private jpegSupported = false;
  private vision?: Vision;
  private receipts = false;
  private vp8Timer?: ReturnType<typeof setTimeout>;
  private pendingFrame?: { id: number; resolve: (ok: boolean) => void };
  private connection = 0;
  private frame = 0;
  private sending = false;
  private agentSID?: string;
  private userSID?: string;
  private resumable = false;
  private restoring = false;
  private pendingInterrupt?: object;
  private pendingCommit = false;
  private closed = false;
  private active = false;
  private handshake?: (ready: boolean) => void;

  constructor(private access: LiveKitAccess, receive: (raw: string) => void, ended: (message: string) => void,
              private status: (state: LiveKitStatus) => void = () => {}) {
    this.element.autoplay = true;
    this.element.hidden = true;
    document.body.append(this.element);
    const authorized = (sender?: { identity: string; sid: string }) => {
      if (this.closed || !sender?.sid || sender.identity !== access.agent_identity) return false;
      this.agentSID ??= sender.sid;
      if (this.agentSID === sender.sid && this.room.name === access.room) return true;
      this.handshake?.(false);
      if (this.active) ended("The call participant changed. Please start a new call.");
      return false;
    };
    this.room.on(RoomEvent.DataReceived, (payload, sender, _kind, packetTopic) => {
      if (packetTopic === receiptTopic) {
        if (this.receipts && authorized(sender)) this.frameReceipt(payload);
        return;
      }
      if (packetTopic !== topic || !authorized(sender)) return;
      try {
        const raw = decoder.decode(payload);
        const message = JSON.parse(raw);
        if (message.type === "call.ready") {
          this.jpegSupported = Array.isArray(message.vision) && message.vision.includes(jpegTopic);
          this.receipts = message.vision_receipts === receiptTopic;
          this.resumable = message.resume === true;
          this.handshake?.(true);
        } else if (message.type === "call.vision.fallback" && message.topic === jpegTopic) {
          this.fallback();
        } else receive(raw);
      } catch { ended("The call returned an unreadable media packet."); }
    });
    this.room.on(RoomEvent.TrackSubscribed, (track, _publication, sender) => {
      if (!authorized(sender) || track.kind !== Track.Kind.Audio) return;
      this.remoteAudio?.detach(this.element);
      this.remoteAudio = track;
      this.rebasePlayback();
      track.attach(this.element);
    });
    this.room.on(RoomEvent.TrackUnsubscribed, track => {
      if (track !== this.remoteAudio) return;
      track.detach(this.element); this.remoteAudio = undefined;
    });
    this.room.on(RoomEvent.ParticipantDisconnected, sender => {
      if (sender.identity !== access.agent_identity || this.restoring) return;
      const current = this.room.remoteParticipants.get(access.agent_identity);
      if (current && current.sid === this.agentSID) return;
      this.handshake?.(false);
      if (this.active && !this.closed) ended("");
    });
    this.room.on(RoomEvent.Disconnected, () => {
      this.handshake?.(false);
      if (this.active && !this.closed) ended("The call connection was interrupted.");
    });
    const reconnecting = () => {
      if (!this.active || this.closed) return;
      this.connection++;
      this.handshake?.(false);
      this.handshake = undefined;
      this.resetFeedback();
      this.restoring = true;
      this.reportStatus();
    };
    this.room.on(RoomEvent.Reconnecting, reconnecting);
    this.room.on(RoomEvent.SignalReconnecting, reconnecting);
    this.room.on(RoomEvent.Reconnected, () => {
      if (this.closed || !this.active) return;
      const agent = this.room.remoteParticipants.get(access.agent_identity);
      if (!agent || agent.sid !== this.agentSID || agent.identity !== access.agent_identity ||
          this.room.name !== access.room || this.room.localParticipant.sid !== this.userSID) {
        ended("The call session changed. Please start a new call.");
        return;
      }
      if (this.handshake) return;
      this.restoring = true;
      const attempt = this.connection;
      void this.restore(attempt).catch(() => {
        if (!this.closed && attempt === this.connection) ended("Could not resume the call.");
      });
    });
  }

  private reportStatus() {
    if (!this.closed) this.status({
      reconnecting: this.restoring,
      visionCodec: this.vision?.sampled ? "JPEG" : this.publishedVideo && this.vision?.state !== "retrying" ? "VP8" : undefined,
      visionState: this.vision?.state,
    });
  }

  async connect(microphone: MediaStreamTrack) {
    const url = new URL(this.access.url);
    if ((url.protocol !== "wss:" && (url.protocol !== "ws:" || location.protocol === "https:")) || url.username || url.password || url.search || url.hash || !this.access.agent_identity) throw new Error("Invalid call signaling address.");
    await this.room.connect(url.href, this.access.token, { maxRetries: 0, websocketTimeout: 4000, peerConnectionTimeout: 4000 });
    if (this.closed || this.room.name !== this.access.room) throw new Error("Could not join the call room.");
    this.userSID = this.room.localParticipant.sid;
    await this.ready();
    // Silence frames drive server turn detection. Disable Opus DTX so the
    // VAD continues to receive the silence after the user finishes speaking.
    await this.room.localParticipant.publishTrack(microphone, { source: Track.Source.Microphone, audioPreset: AudioPresets.speech, dtx: false, red: false });
    if (this.closed || this.room.state !== ConnectionState.Connected || !this.room.remoteParticipants.has(this.access.agent_identity)) throw new Error("The call connection was interrupted.");
    this.active = true;
  }

  private async ready() {
    if (this.handshake) throw new Error("Call handshake is already in progress.");
    const connection = this.connection;
    const ready = new Promise<boolean>(resolve => { this.handshake = resolve; });
    const retry = setInterval(() => this.send({ type: "client.ready" }), 400);
    const timeout = setTimeout(() => {
      if (connection === this.connection) this.handshake?.(false);
    }, 4000);
    try {
      this.send({ type: "client.ready" });
      if (!await ready || this.closed) throw new Error("The call agent did not respond.");
    } finally {
      clearInterval(retry); clearTimeout(timeout);
      if (connection === this.connection) this.handshake = undefined;
    }
  }

  private async restore(attempt: number) {
    if (this.resumable) await this.ready();
    if (this.closed || attempt !== this.connection) return;
    this.rebasePlayback();
    this.restoring = false;
    this.send({ type: "client.set_mode", mode: this.vision?.track.readyState === "live" ? "VIDEO_CALL" : "VOICE_ONLY" });
    if (this.pendingInterrupt) this.send(this.pendingInterrupt);
    if (this.pendingCommit) this.send({ type: "audio.commit" });
    this.pendingInterrupt = undefined;
    this.pendingCommit = false;
    this.watchVideo();
    this.reportStatus();
  }

  send(frame: object) {
    if (this.closed) return false;
    const type = (frame as { type?: string }).type;
    if (this.room.state !== ConnectionState.Connected || (this.restoring && type !== "client.ready")) {
      if (type === "client.barge_in") this.pendingInterrupt = frame;
      if (type === "audio.commit") this.pendingCommit = true;
      return false;
    }
    void this.room.localParticipant.publishData(encoder.encode(JSON.stringify(frame)), { reliable: true, topic, destinationIdentities: [this.access.agent_identity] }).catch(() => {});
    return true;
  }

  private async unpublishVideo() {
    if (!this.publishedVideo) return;
    await this.room.localParticipant.unpublishTrack(this.publishedVideo, false);
    this.publishedVideo = undefined;
  }

  private resetFeedback() {
    clearTimeout(this.vp8Timer);
    this.pendingFrame?.resolve(false);
    this.pendingFrame = undefined;
  }

  private watchVideo() {
    const current = this.vision;
    clearTimeout(this.vp8Timer);
    if (!current || this.closed || this.restoring) return;
    // A confirmed static JPEG survives a signaling-only reconnect. The
    // same participant and call retain the sampled view without a resend.
    if (!current.sampled || current.state !== "receiving" || !this.receipts) {
      current.state = this.receipts ? "waiting" : undefined;
    }
    current.failures = current.retryAt = 0;
    if (this.receipts && this.jpegSupported && this.publishedVideo === current.track) {
      this.vp8Timer = setTimeout(() => this.fallback(), vp8TimeoutMS);
    }
  }

  private frameReceipt(data: Uint8Array) {
    const current = this.vision;
    if (!current || this.restoring || data.length !== 6 || data[0] !== (current.source === "screen" ? 2 : 1)) return;
    const id = new DataView(data.buffer, data.byteOffset, data.byteLength).getUint32(2);
    if (current.sampled) {
      if (data[1] === 2 && this.pendingFrame?.id === id) this.pendingFrame.resolve(true);
    } else if (data[1] === 1 && id === 0 && this.publishedVideo === current.track && !current.switching) {
      clearTimeout(this.vp8Timer);
      if (this.jpegSupported) this.vp8Timer = setTimeout(() => this.fallback(), vp8TimeoutMS);
      if (current.state !== "receiving") { current.state = "receiving"; this.reportStatus(); }
    }
  }

  // Never send both transports at once. A silent or undecodable VP8 stream
  // stays on sampled frames until the user deliberately selects a new source.
  private fallback() {
    const current = this.vision;
    if (this.closed || this.restoring || !this.jpegSupported || !current || current.sampled || current.switching) return;
    current.switching = true;
    this.videoUpdate = this.videoUpdate.then(async () => {
      if (!this.restoring) await this.switchToSamples(current);
    }).finally(() => { current.switching = false; });
  }

  private async switchToSamples(current: Vision) {
    if (this.closed || this.vision !== current || current.sampled) return;
    try {
      await this.unpublishVideo();
    } catch {
      // A failed unpublish is inconclusive. Keep Opus alive and never start
      // a parallel JPEG sender while the original track may still be active.
      if (this.closed || this.restoring || this.vision !== current) return;
      current.state = "retrying";
      this.reportStatus();
      clearTimeout(this.vp8Timer);
      this.vp8Timer = setTimeout(() => this.fallback(), vp8TimeoutMS);
      return;
    }
    if (this.closed || this.vision !== current) return;
    current.sampled = true;
    this.watchVideo();
    this.reportStatus();
  }

  setVision(stream: MediaStream | null, source: VisionSource = "camera") {
    this.resetFeedback();
    const track = stream?.getVideoTracks()[0];
    const current: Vision | undefined = track?.readyState === "live" ? { track, source, sampled: false, failures: 0, retryAt: 0 } : undefined;
    this.vision = current;
    const apply = this.videoUpdate.then(async () => {
      if (this.closed || current !== this.vision) return;
      await this.unpublishVideo();
      if (this.closed || current !== this.vision) return;
      const video = current?.track.readyState === "live";
      this.send({ type: "client.set_mode", mode: video ? "VIDEO_CALL" : "VOICE_ONLY" });
      if (!current || !video) { this.reportStatus(); return; }
      const encoding = { maxBitrate: 600_000, maxFramerate: 10 };
      try {
        if (!canPublishVP8()) throw new Error("VP8 unavailable.");
        const pub = await this.room.localParticipant.publishTrack(current.track, {
          source: source === "screen" ? Track.Source.ScreenShare : Track.Source.Camera,
          videoCodec: "vp8", simulcast: false, videoEncoding: encoding, screenShareEncoding: encoding,
        });
        this.publishedVideo = current.track;
        if (pub.mimeType && pub.mimeType.toLowerCase() !== "video/vp8") throw new Error("VP8 was not negotiated.");
      } catch (error) {
        if (this.jpegSupported) return this.switchToSamples(current);
        await this.unpublishVideo();
        this.send({ type: "client.set_mode", mode: "VOICE_ONLY" });
        this.reportStatus();
        throw error;
      }
      if (current === this.vision) {
        this.watchVideo();
        this.reportStatus();
      }
    });
    this.videoUpdate = apply.catch(() => {});
    return apply;
  }

  sampling() {
    return !this.closed && !this.restoring && !this.sending && this.vision?.sampled === true &&
      this.vision.track.readyState === "live" && performance.now() >= this.vision.retryAt && this.room.state === ConnectionState.Connected;
  }

  get maxJPEGLength() { return jpegPartBytes * jpegPartLimit * 4 / 3; }

  async sample(source: VisionSource, jpeg: string) {
    if (!this.sampling() || this.vision?.source !== source || !jpeg || jpeg.length > this.maxJPEGLength) return false;
    const vision = this.vision;
    const raw = atob(jpeg);
    const count = Math.ceil(raw.length / jpegPartBytes);
    const id = this.frame = (this.frame + 1) >>> 0;
    const connection = this.connection;
    const active = () => !this.closed && !this.restoring && this.connection === connection &&
      this.vision === vision && vision.track.readyState === "live" && this.room.state === ConnectionState.Connected;
    this.sending = true;
    // Register before sending. A fast local peer can acknowledge the final
    // part before publishData has resolved. Only one sample can be in flight.
    const receipt = this.receipts ? new Promise<boolean>(resolve => { this.pendingFrame = { id, resolve }; }) : undefined;
    let timeout: ReturnType<typeof setTimeout> | undefined;
    let delivered = false;
    try {
      for (let n = 0; n < count; n++) {
        if (!active()) return false;
        const offset = n * jpegPartBytes;
        const packet = new Uint8Array(7 + Math.min(raw.length - offset, jpegPartBytes));
        new DataView(packet.buffer).setUint32(0, id);
        packet.set([source === "screen" ? 2 : 1, n, count], 4);
        for (let i = 7; i < packet.length; i++) packet[i] = raw.charCodeAt(offset + i - 7);
        await this.room.localParticipant.publishData(packet, {
          reliable: true, topic: jpegTopic, destinationIdentities: [this.access.agent_identity],
        });
      }
      if (!active()) return false;
      if (receipt) timeout = setTimeout(() => this.pendingFrame?.resolve(false), jpegTimeoutMS);
      delivered = !receipt || await receipt;
      return delivered && active();
    } catch {
      // Do not mark this sample as delivered. A static screen must be
      // eligible for a retry, even when none of its pixels have changed.
      return false;
    } finally {
      this.sending = false;
      clearTimeout(timeout);
      this.pendingFrame = undefined;
      if (active()) {
        vision.failures = delivered ? 0 : Math.min(4, vision.failures + 1);
        vision.retryAt = delivered ? 0 : performance.now() + 500 * 2 ** vision.failures;
        const state = delivered ? (receipt ? "receiving" : undefined) : "retrying";
        if (vision.state !== state) { vision.state = state; this.reportStatus(); }
      }
    }
  }

  chunk(turn: string, end: number) {
    if (!Number.isSafeInteger(end) || end <= 0) return;
    if (this.playback?.id !== turn) {
      this.element.muted = false;
      this.playback = { id: turn, end: 0, sent: -1, base: 0 };
    }
    this.playback.end = Math.max(this.playback.end, end);
    this.observePlayout(this.playback);
  }

  complete(turn: string) { if (this.playback?.id === turn) this.playback.done = performance.now(); }

  private rebasePlayback() {
    if (!this.playback) return;
    this.playback.base = Math.max(0, this.playback.sent);
    this.playback.began = undefined;
  }

  private observePlayout(turn: Playback) {
    if (this.restoring || !this.remoteAudio || this.element.paused || this.element.readyState < 2 || this.element.muted) return 0;
    const now = this.element.currentTime * 1000;
    turn.began ??= now;
    // Native playout clock with an allowance for the receiver jitter buffer.
    // The server's cumulative media duration bounds acknowledgments.
    return Math.min(turn.end, turn.base + Math.max(0, Math.floor(now - turn.began - playoutAllowanceMS)));
  }

  progress(): PlaybackPosition[] {
    const turn = this.playback;
    if (!turn) return [];
    const played = this.observePlayout(turn);
    if (played <= turn.sent) return [];
    turn.sent = played;
    return [{ turn_id: turn.id, played_audio_ms: played }];
  }

  playing() {
    const turn = this.playback;
    return !!turn && (turn.done === undefined || (turn.sent < turn.end && performance.now() - turn.done < 1000));
  }

  position(turn?: string): PlaybackPosition | undefined {
    const current = this.playback;
    if (current && (!turn || turn === current.id)) return { turn_id: current.id, played_audio_ms: Math.max(0, current.sent) };
  }

  clear(turn?: string) {
    if (turn && this.playback?.id !== turn) return;
    this.element.muted = true;
    this.playback = undefined;
  }

  finish(turn: string) { if (this.playback?.id === turn && !this.playing()) this.playback = undefined; }

  close() {
    if (this.closed) return;
    this.closed = true;
    this.resetFeedback();
    this.handshake?.(false);
    this.clear();
    this.remoteAudio?.detach(this.element);
    this.element.remove();
    this.room.removeAllListeners();
    void this.room.disconnect(false).catch(() => {});
  }
}
