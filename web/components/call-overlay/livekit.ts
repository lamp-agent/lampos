import { AudioPresets, ConnectionState, Room, RoomEvent, Track, type RemoteTrack } from "livekit-client";
import type { PlaybackPosition } from "./audio";
import type { VisionSource } from "./vision";

export type LiveKitAccess = { url: string; room: string; token: string; agent_identity: string };

const topic = "lamp.v1";
const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true });
const playoutAllowanceMS = 80;

type Playback = { id: string; end: number; sent: number; began?: number; done?: number };

export class LiveKitCall {
  private readonly room = new Room({ stopLocalTrackOnUnpublish: false });
  private readonly element = document.createElement("audio");
  private remoteAudio?: RemoteTrack;
  private playback?: Playback;
  private publishedVideo?: MediaStreamTrack;
  private videoUpdate = Promise.resolve();
  private closed = false;
  private active = false;
  private handshake?: (ready: boolean) => void;

  constructor(private access: LiveKitAccess, receive: (raw: string) => void, ended: (message: string) => void) {
    this.element.autoplay = true;
    this.element.hidden = true;
    document.body.append(this.element);
    this.room.on(RoomEvent.DataReceived, (payload, sender, _kind, packetTopic) => {
      if (this.closed || sender?.identity !== access.agent_identity || packetTopic !== topic) return;
      try {
        const raw = decoder.decode(payload);
        if (JSON.parse(raw).type === "call.ready") this.handshake?.(true);
        else receive(raw);
      } catch { ended("The call returned an unreadable media packet."); }
    });
    this.room.on(RoomEvent.TrackSubscribed, (track, _publication, sender) => {
      if (this.closed || sender.identity !== access.agent_identity || track.kind !== Track.Kind.Audio) return;
      this.remoteAudio?.detach(this.element);
      this.remoteAudio = track;
      if (this.playback) this.playback.began = undefined;
      track.attach(this.element);
    });
    this.room.on(RoomEvent.TrackUnsubscribed, track => {
      if (track !== this.remoteAudio) return;
      track.detach(this.element); this.remoteAudio = undefined;
    });
    this.room.on(RoomEvent.ParticipantDisconnected, sender => {
      if (sender.identity !== access.agent_identity) return;
      this.handshake?.(false);
      if (this.active && !this.closed) ended("");
    });
    this.room.on(RoomEvent.Disconnected, () => {
      this.handshake?.(false);
      if (this.active && !this.closed) ended("The call connection was interrupted.");
    });
  }

  async connect(microphone: MediaStreamTrack) {
    const url = new URL(this.access.url);
    if ((url.protocol !== "wss:" && (url.protocol !== "ws:" || location.protocol === "https:")) || url.username || url.password || url.search || url.hash || !this.access.agent_identity) throw new Error("Invalid call signaling address.");
    await this.room.connect(url.href, this.access.token, { maxRetries: 0, websocketTimeout: 4000, peerConnectionTimeout: 4000 });
    if (this.closed || this.room.name !== this.access.room) throw new Error("Could not join the call room.");
    const ready = new Promise<boolean>(resolve => { this.handshake = resolve; });
    const retry = setInterval(() => this.send({ type: "client.ready" }), 400);
    const timeout = setTimeout(() => this.handshake?.(false), 4000);
    try {
      this.send({ type: "client.ready" });
      if (!await ready || this.closed) throw new Error("The call agent did not respond.");
    } finally {
      clearInterval(retry); clearTimeout(timeout); this.handshake = undefined;
    }
    // Silence frames drive server turn detection. Disable Opus DTX so the
    // VAD continues to receive the silence after the user finishes speaking.
    await this.room.localParticipant.publishTrack(microphone, { source: Track.Source.Microphone, audioPreset: AudioPresets.speech, dtx: false, red: false });
    if (this.closed || this.room.state !== ConnectionState.Connected || !this.room.remoteParticipants.has(this.access.agent_identity)) throw new Error("The call connection was interrupted.");
    this.active = true;
  }

  send(frame: object) {
    if (this.closed || this.room.state !== ConnectionState.Connected) return false;
    void this.room.localParticipant.publishData(encoder.encode(JSON.stringify(frame)), { reliable: true, topic, destinationIdentities: [this.access.agent_identity] }).catch(() => {});
    return true;
  }

  setVision(stream: MediaStream | null, source?: VisionSource) {
    const track = stream?.getVideoTracks()[0];
    const apply = this.videoUpdate.then(async () => {
      if (this.closed) return;
      if (this.publishedVideo) {
        await this.room.localParticipant.unpublishTrack(this.publishedVideo, false);
        this.publishedVideo = undefined;
      }
      if (this.closed) return;
      const video = track?.readyState === "live";
      this.send({ type: "client.set_mode", mode: video ? "VIDEO_CALL" : "VOICE_ONLY" });
      if (!track || !video) return;
      const encoding = { maxBitrate: 600_000, maxFramerate: 10 };
      await this.room.localParticipant.publishTrack(track, {
        source: source === "screen" ? Track.Source.ScreenShare : Track.Source.Camera,
        videoCodec: "vp8", simulcast: false, videoEncoding: encoding, screenShareEncoding: encoding,
      });
      this.publishedVideo = track;
    });
    this.videoUpdate = apply.catch(() => {});
    return apply;
  }

  chunk(turn: string, end: number) {
    if (!Number.isSafeInteger(end) || end <= 0) return;
    if (this.playback?.id !== turn) {
      this.element.muted = false;
      this.playback = { id: turn, end: 0, sent: -1 };
    }
    this.playback.end = Math.max(this.playback.end, end);
    this.observePlayout(this.playback);
  }

  complete(turn: string) { if (this.playback?.id === turn) this.playback.done = performance.now(); }

  private observePlayout(turn: Playback) {
    if (!this.remoteAudio || this.element.paused || this.element.readyState < 2 || this.element.muted) return 0;
    const now = this.element.currentTime * 1000;
    turn.began ??= now;
    // Native playout clock with an allowance for the receiver jitter buffer.
    // The server's cumulative media duration bounds acknowledgments.
    return Math.min(turn.end, Math.max(0, Math.floor(now - turn.began - playoutAllowanceMS)));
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
