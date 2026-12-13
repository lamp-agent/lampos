import { AudioPresets, ConnectionState, Room, RoomEvent, Track, type RemoteTrack } from "livekit-client";
import type { PlaybackPosition } from "./audio";
import type { VisionSource } from "./vision";

export type LiveKitAccess = { url: string; room: string; token: string; agent_identity: string };
export type LiveKitStatus = { reconnecting: boolean; visionCodec?: "VP8" | "JPEG" };

const topic = "lamp.v1";
const jpegTopic = "lamp.jpeg.v1";
const jpegPartBytes = 12 * 1024;
const jpegPartLimit = 16;
const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true });
const playoutAllowanceMS = 80;

type Playback = { id: string; end: number; sent: number; began?: number; done?: number; base: number };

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
  private vision?: { track: MediaStreamTrack; source: VisionSource; sampled: boolean };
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
      if (packetTopic !== topic || !authorized(sender)) return;
      try {
        const raw = decoder.decode(payload);
        const message = JSON.parse(raw);
        if (message.type === "call.ready") {
          this.jpegSupported = Array.isArray(message.vision) && message.vision.includes(jpegTopic);
          this.resumable = message.resume === true;
          this.handshake?.(true);
        } else if (message.type === "call.vision.fallback" && message.topic === jpegTopic) {
          const current = this.vision;
          if (!this.jpegSupported || !current) return;
          this.videoUpdate = this.videoUpdate.then(async () => {
            if (this.closed || this.vision !== current) return;
            await this.unpublishVideo();
            current.sampled = true;
            this.reportStatus();
          }).catch(() => ended("Could not switch the video stream."));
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
      this.restoring = true;
      this.reportStatus();
    };
    this.room.on(RoomEvent.Reconnecting, reconnecting);
    this.room.on(RoomEvent.SignalReconnecting, reconnecting);
    this.room.on(RoomEvent.Reconnected, () => {
      if (this.closed || !this.active) return;
      if (!authorized(this.room.remoteParticipants.get(access.agent_identity)) || this.room.localParticipant.sid !== this.userSID) {
        ended("The call session changed. Please start a new call.");
        return;
      }
      this.restoring = true;
      void this.restore().catch(() => { if (!this.closed) ended("Could not resume the call."); });
    });
  }

  private reportStatus() {
    if (!this.closed) this.status({
      reconnecting: this.restoring,
      visionCodec: this.vision?.sampled ? "JPEG" : this.publishedVideo ? "VP8" : undefined,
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
    const ready = new Promise<boolean>(resolve => { this.handshake = resolve; });
    const retry = setInterval(() => this.send({ type: "client.ready" }), 400);
    const timeout = setTimeout(() => this.handshake?.(false), 4000);
    try {
      this.send({ type: "client.ready" });
      if (!await ready || this.closed) throw new Error("The call agent did not respond.");
    } finally {
      clearInterval(retry); clearTimeout(timeout); this.handshake = undefined;
    }
  }

  private async restore() {
    if (this.resumable) await this.ready();
    if (this.closed) return;
    this.rebasePlayback();
    this.restoring = false;
    this.send({ type: "client.set_mode", mode: this.vision?.track.readyState === "live" ? "VIDEO_CALL" : "VOICE_ONLY" });
    if (this.pendingInterrupt) this.send(this.pendingInterrupt);
    if (this.pendingCommit) this.send({ type: "audio.commit" });
    this.pendingInterrupt = undefined;
    this.pendingCommit = false;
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

  setVision(stream: MediaStream | null, source: VisionSource = "camera") {
    const track = stream?.getVideoTracks()[0];
    const current = track?.readyState === "live" ? { track, source, sampled: false } : undefined;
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
        await this.unpublishVideo();
        if (!this.jpegSupported) {
          this.send({ type: "client.set_mode", mode: "VOICE_ONLY" });
          this.reportStatus();
          throw error;
        }
        current.sampled = true;
      }
      if (current === this.vision) this.reportStatus();
    });
    this.videoUpdate = apply.catch(() => {});
    return apply;
  }

  sampling() {
    return !this.closed && !this.restoring && !this.sending && this.vision?.sampled === true &&
      this.vision.track.readyState === "live" && this.room.state === ConnectionState.Connected;
  }

  get maxJPEGLength() { return jpegPartBytes * jpegPartLimit * 4 / 3; }

  async sample(source: VisionSource, jpeg: string) {
    if (!this.sampling() || this.vision?.source !== source || !jpeg || jpeg.length > this.maxJPEGLength) return false;
    const vision = this.vision;
    const raw = atob(jpeg);
    const count = Math.ceil(raw.length / jpegPartBytes);
    const id = ++this.frame;
    this.sending = true;
    try {
      for (let n = 0; n < count; n++) {
        if (this.closed || this.restoring || this.vision !== vision || vision.track.readyState !== "live") return false;
        const offset = n * jpegPartBytes;
        const packet = new Uint8Array(7 + Math.min(raw.length - offset, jpegPartBytes));
        new DataView(packet.buffer).setUint32(0, id);
        packet.set([source === "screen" ? 2 : 1, n, count], 4);
        for (let i = 7; i < packet.length; i++) packet[i] = raw.charCodeAt(offset + i - 7);
        await this.room.localParticipant.publishData(packet, {
          reliable: true, topic: jpegTopic, destinationIdentities: [this.access.agent_identity],
        });
      }
      return true;
    } catch {
      // Do not mark this sample as delivered. A static screen must be
      // eligible for a retry, even when none of its pixels have changed.
      return false;
    } finally { this.sending = false; }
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
    this.handshake?.(false);
    this.clear();
    this.remoteAudio?.detach(this.element);
    this.element.remove();
    this.room.removeAllListeners();
    void this.room.disconnect(false).catch(() => {});
  }
}
