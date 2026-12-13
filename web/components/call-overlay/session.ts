import { api, errorMessage, jsonBody } from "../../lib/gateway";
import { CallAudio, type PlaybackPosition } from "./audio";
import type { LiveKitAccess, LiveKitCall, LiveKitStatus } from "./livekit";
import { SpeechOnset } from "./speech";
import { CallVision, type VisionSource } from "./vision";

export type Stage = "Connecting" | "Listening" | "Thinking" | "Speaking" | "Spawning sub-agent" | "Ended";
export type Caption = { key: string; role: "user" | "assistant"; text: string };
export const transportLabel = { livekit: "LiveKit WebRTC", websocket: "Direct Duplex WS" } as const;
export type CallTransport = keyof typeof transportLabel;
export type CallView = { stage: Stage; started?: number; transport?: CallTransport; media?: LiveKitStatus; muted: boolean; stream: MediaStream | null; source?: VisionSource; working: boolean; captions: Caption[]; error: string; saved?: boolean };
type Access = { call_id: string; token: string; signaling_url: string; sync_call_context: boolean; transport?: CallTransport; livekit?: LiveKitAccess };
type Wire = { type: string; turn_id?: string; role?: string; text?: string; data?: string; mime?: string; sample_rate_hz?: number; channels?: number; status?: string; offset_ms?: number };
const quotaMessage = "This call reached its usage limit.";

function captureError(error: unknown) {
  if (error instanceof DOMException) {
    if (error.name === "NotAllowedError") return "Media permission was declined. Allow access in your browser to use this source.";
    if (error.name === "NotFoundError") return "This media source is unavailable. Check your connected devices.";
    if (error.name === "NotReadableError") return "The selected device is busy or unavailable.";
  }
  return errorMessage(error);
}
export class BrowserCall {
  view: CallView = { stage: "Connecting", muted: false, stream: null, working: false, captions: [], error: "" };
  private audio?: CallAudio;
  private vision: CallVision;
  private socket?: WebSocket;
  private livekit?: LiveKitCall;
  private access?: Access;
  private timer?: ReturnType<typeof setInterval>;
  private connectTimeout?: ReturnType<typeof setTimeout>;
  private doneAudio = new Set<string>();
  private stoppedTurns = new Set<string>();
  private lastPositions = new Map<string, PlaybackPosition>();
  private closed = false;
  private quotaExhausted = false;
  private speech = new SpeechOnset();
  private userSpeaking = false;
  private visionGeneration = 0;
  private callbackTimer?: ReturnType<typeof setTimeout>;
  constructor(private change: (view: CallView) => void, private refresh: () => void) {
    this.vision = new CallVision((stream, source) => {
      if (this.closed) return;
      this.set({ stream, source });
      if (this.livekit) {
        void this.livekit.setVision(stream, source).catch(error => {
          if (!this.closed && this.view.stream === stream) this.set({ error: captureError(error) });
        });
      } else this.control({ type: "client.set_mode", mode: this.mode() });
    }, (source, jpeg) => this.livekit ? this.livekit.sample(source, jpeg) :
      this.control({ type: source === "camera" ? "video.frame" : "screen.frame", mime: "image/jpeg", data: jpeg }),
    () => this.livekit?.sampling() ?? this.socket?.readyState === WebSocket.OPEN,
    () => this.set({ working: false }),
    () => this.livekit?.maxJPEGLength);
  }
  private set(patch: Partial<CallView>) { this.view = { ...this.view, ...patch }; this.change(this.view); }
  private mode() { return this.view.stream ? "VIDEO_CALL" : "VOICE_ONLY"; }
  private output() { return this.livekit ?? this.audio; }
  private control(frame: object) {
    if (this.livekit) return this.livekit.send(frame);
    if (this.socket?.readyState !== WebSocket.OPEN) return false;
    this.socket.send(JSON.stringify(frame)); return true;
  }
  private report() {
    const output = this.output();
    for (const pos of output?.progress() || []) {
      this.lastPositions.set(pos.turn_id, pos);
      if (this.lastPositions.size > 64) this.lastPositions.delete(this.lastPositions.keys().next().value!);
      this.control({ type: "client.playback", ...pos });
    }
    if (output && !output.playing()) {
      for (const id of this.doneAudio) output.finish(id);
      this.doneAudio.clear();
      if (this.view.stage === "Speaking") this.set({ stage: "Listening" });
    }
  }

  async start(video: boolean, sync?: boolean) {
    try {
      if (!window.isSecureContext || !navigator.mediaDevices?.getUserMedia || !window.AudioContext) throw new Error("Calls require a secure browser with microphone and Web Audio support.");
      const audio = new CallAudio();
      this.audio = audio;
      const resume = audio.context.resume();
      await Promise.all([resume, audio.capture((pcm, rms) => {
        if (this.socket?.readyState === WebSocket.OPEN) {
          if (this.socket.bufferedAmount > 1_000_000) { this.fail("Call connection is too slow to carry live audio."); return; }
          this.socket.send(pcm);
        }
        if (this.speech.observe(pcm, rms, !!this.output()?.playing())) this.interrupt();
      }, () => this.fail("The microphone disconnected."))]);
      if (this.closed) return;
      if (video) await this.switchVision("camera");
      if (this.closed) return;
      let access = await this.openRoom(window.RTCPeerConnection ? "auto" : "websocket", sync);
      if (this.closed) return;
      if (access.livekit || access.transport === "livekit") {
        try {
          const { LiveKitCall } = await import("./livekit");
          if (this.closed) return;
          if (!access.livekit || !audio.microphone) throw new Error("The call media credentials are incomplete.");
          this.livekit = new LiveKitCall(access.livekit, raw => this.receive(raw), message => this.transportEnded(message),
            media => { if (!this.closed) this.set({ media }); });
          await this.livekit.connect(audio.microphone);
          if (this.closed) return;
          await this.livekit.setVision(this.view.stream, this.view.source);
          if (!this.closed) this.connected(access);
          return;
        } catch {
          if (this.closed) return;
          this.livekit?.close(); this.livekit = undefined; this.set({ media: undefined });
          await this.deleteRoom();
          if (this.closed) return;
          access = await this.openRoom("websocket", sync);
        }
      }
      if (!this.closed) this.connectWebSocket(access);
    } catch (error) { if (!this.closed) this.fail(captureError(error)); }
  }

  private async openRoom(transport: "auto" | "websocket", sync?: boolean) {
    const access = await api<Access>("/realtime/calls", jsonBody({ mode: this.mode(), transport, sync_call_context: sync }));
    this.access = access;
    if (this.closed) void this.deleteRoom();
    return access;
  }

  private connected(access: Access) {
    if (this.view.stage === "Connecting") this.set({ stage: "Listening" });
    this.set({ started: Date.now(), saved: access.sync_call_context, transport: this.livekit ? "livekit" : "websocket" });
    this.timer = setInterval(() => this.report(), 40);
  }

  private connectWebSocket(access: Access) {
    const url = new URL(access.signaling_url, window.location.href);
    if (url.host !== location.host || !url.pathname.startsWith("/bff/v1/realtime/calls/")) throw new Error("Unexpected call signaling address.");
    if (url.protocol === "http:") url.protocol = "ws:";
    if (url.protocol === "https:") url.protocol = "wss:";
    if (!["wss:", "ws:"].includes(url.protocol) || url.username || url.password || (location.protocol === "https:" && url.protocol !== "wss:")) throw new Error("Invalid call signaling address.");
    const ws = new WebSocket(url, ["lamp.v1", "lamp.ticket." + access.token]);
    this.socket = ws;
    this.connectTimeout = setTimeout(() => this.fail("The call service did not respond."), 15000);
    ws.onopen = () => {
      if (this.closed) return;
      clearTimeout(this.connectTimeout);
      this.control({ type: "client.set_mode", mode: this.mode() });
      this.connected(access);
    };
    ws.onmessage = e => this.receive(e.data);
    ws.onerror = () => this.transportEnded("Could not connect to the call service.");
    ws.onclose = e => this.transportEnded(e.wasClean ? "" : "The call connection was interrupted.");
  }

  private receive(raw: string) {
    if (this.closed) return;
    try { this.event(JSON.parse(raw) as Wire); } catch { this.fail("The call returned an unreadable media packet."); }
  }

  private transportEnded(message: string) {
    if (this.closed) return;
    if (!this.quotaExhausted) { this.fail(message); return; }
    if (!this.output()?.playing()) { this.fail(quotaMessage); return; }
    const drainUntil = performance.now() + (this.livekit ? 1500 : 21000);
    clearInterval(this.timer);
    this.timer = setInterval(() => {
      this.report();
      if (!this.output()?.playing() || performance.now() >= drainUntil) this.fail(quotaMessage);
    }, 40);
  }

  private event(e: Wire) {
    const turn = e.turn_id || "";
    switch (e.type) {
      case "audio.chunk":
        if (!turn || this.stoppedTurns.has(turn)) return;
        if (e.channels && e.channels !== 1) throw new Error("Unsupported channel count.");
        if (this.livekit) this.livekit.chunk(turn, e.offset_ms || 0);
        else if (e.data) this.audio?.enqueue(turn, e.data, e.sample_rate_hz || 24000, e.mime || "audio/pcm");
        else return;
        if (this.view.stage !== "Speaking") this.set({ stage: "Speaking" });
        break;
      case "audio.done":
        if (turn) { this.doneAudio.add(turn); this.livekit?.complete(turn); }
        this.report(); break;
      case "server.audio.clear": {
        this.report();
        const pos = turn ? this.lastPositions.get(turn) || { turn_id: turn, played_audio_ms: 0 } : this.output()?.position();
        const stopped = turn || pos?.turn_id;
        if (stopped) this.markStopped(stopped);
        this.output()?.clear(turn || undefined);
        if (pos) this.control({ type: "client.barge_in", ...pos });
        this.set({ stage: "Listening" }); break;
      }
      case "vad.speech_start":
        this.userSpeaking = true; this.set({ stage: "Listening" }); break;
      case "vad.speech_end":
        this.userSpeaking = false; this.set({ stage: "Thinking" }); break;
      case "transcript.delta":
      case "transcript.final": {
        if (!turn || (e.role !== "user" && e.role !== "assistant") || !e.text) return;
        const key = e.role + "/" + turn;
        const captions = [...this.view.captions];
        const previous = captions.findIndex(c => c.key === key);
        if (previous < 0) captions.push({ key, role: e.role, text: e.text.slice(-8192) });
        else captions[previous] = { ...captions[previous], text: (e.type === "transcript.final" ? e.text : captions[previous].text + e.text).slice(-8192) };
        this.set({ captions: captions.slice(-6) });
        if (e.type === "transcript.final") this.refresh();
        break;
      }
      case "call.task":
        if (e.status === "RUNNING" || e.status === "QUEUED") this.spawned();
        else this.refresh();
        break;
      case "quota.exhausted":
        this.quotaExhausted = true;
        this.set({ error: quotaMessage });
        break;
    }
  }
  private spawned() {
    clearTimeout(this.callbackTimer);
    this.set({ stage: "Spawning sub-agent" }); this.refresh();
    this.callbackTimer = setTimeout(() => { if (!this.closed && this.view.stage === "Spawning sub-agent") this.set({ stage: this.output()?.playing() ? "Speaking" : "Listening" }); }, 1000);
  }
  private markStopped(id: string) {
    this.stoppedTurns.add(id);
    if (this.stoppedTurns.size > 64) this.stoppedTurns.delete(this.stoppedTurns.values().next().value!);
  }
  interrupt() {
    this.report();
    const output = this.output(), pos = output?.position();
    if (!pos) return;
    this.control({ type: "client.barge_in", ...pos });
    output?.clear(pos.turn_id); this.markStopped(pos.turn_id); this.speech.reset();
    this.set({ stage: "Listening" });
  }
  mute() {
    const muted = !this.view.muted;
    this.audio?.mute(muted); this.speech.reset();
    if (muted && this.userSpeaking) this.control({ type: "audio.commit" });
    this.set({ muted });
  }
  async switchVision(source?: VisionSource) {
    const generation = ++this.visionGeneration;
    if (!source) { this.vision.stop(); this.set({ working: false, error: "" }); return; }
    this.set({ working: true, error: "" });
    try { await this.vision.start(source); }
    catch (error) { if (!this.closed && generation === this.visionGeneration) this.set({ error: captureError(error) }); }
    finally { if (!this.closed && generation === this.visionGeneration) this.set({ working: false }); }
  }
  private async deleteRoom() {
    if (!this.access) return;
    const id = this.access.call_id; this.access = undefined;
    await api("/realtime/calls/" + encodeURIComponent(id), { method: "DELETE", keepalive: true }).catch(() => {});
  }
  stop() {
    if (this.closed) return;
    this.report(); this.closed = true;
    clearInterval(this.timer); clearTimeout(this.connectTimeout); clearTimeout(this.callbackTimer);
    this.vision.stop(); this.livekit?.close(); this.audio?.close();
    const ws = this.socket;
    if (ws && ws.readyState < WebSocket.CLOSING) {
      ws.onmessage = null; ws.onerror = null; ws.onopen = null;
      const fallback = setTimeout(() => void this.deleteRoom(), 1500);
      ws.onclose = () => { clearTimeout(fallback); void this.deleteRoom(); };
      ws.close(1000, "call ended");
    } else void this.deleteRoom();
    this.refresh();
  }
  private fail(message: string) {
    if (this.closed) return;
    this.stop(); this.set({ stage: "Ended", error: message, stream: null, source: undefined, media: undefined, working: false });
  }
}
