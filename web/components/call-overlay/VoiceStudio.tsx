"use client";

import { useEffect, useRef, useState } from "react";
import { api, errorMessage, type HistoryEvent, type Me, type Session } from "../../lib/gateway";
import { callRunHints, savedFinal, taskTargets, type ViewedRoom } from "../../lib/call-handoff";
import { CallHandoff } from "./CallHandoff";
import { Icon } from "../workbench/Symbol";
import { LumiField } from "../lumi/LumiField";
import { CallStageContent } from "./CallControls";
import { CallMedia } from "./CallMedia";
import { BrowserCall, transportLabel, type CallTransport, type CallView } from "./session";

function createSyntheticVideoStream(kind: "camera" | "screen"): MediaStream | null {
  if (typeof document === "undefined") return null;
  const canvas = document.createElement("canvas");
  canvas.width = 960;
  canvas.height = 540;
  const ctx = canvas.getContext("2d");
  if (!ctx || typeof canvas.captureStream !== "function") return null;
  let tick = 0;
  const render = () => {
    tick += 0.04;
    const grad = ctx.createLinearGradient(0, 0, canvas.width, canvas.height);
    if (kind === "camera") {
      grad.addColorStop(0, "#0b1428");
      grad.addColorStop(0.5, "#173754");
      grad.addColorStop(1, "#09132a");
    } else {
      grad.addColorStop(0, "#0c1317");
      grad.addColorStop(1, "#121c39");
    }
    ctx.fillStyle = grad;
    ctx.fillRect(0, 0, canvas.width, canvas.height);

    // Subtle spatial grid
    ctx.strokeStyle = "rgba(122, 235, 219, 0.08)";
    ctx.lineWidth = 1;
    for (let x = 0; x < canvas.width; x += 48) {
      ctx.beginPath();
      ctx.moveTo(x, 0);
      ctx.lineTo(x, canvas.height);
      ctx.stroke();
    }
    for (let y = 0; y < canvas.height; y += 48) {
      ctx.beginPath();
      ctx.moveTo(0, y);
      ctx.lineTo(canvas.width, y);
      ctx.stroke();
    }

    if (kind === "screen") {
      // Simulated live dashboard card on screen share
      ctx.fillStyle = "rgba(17, 25, 39, 0.88)";
      ctx.strokeStyle = "rgba(122, 235, 219, 0.25)";
      ctx.lineWidth = 1.5;
      ctx.beginPath();
      ctx.roundRect(72, 64, 816, 412, 16);
      ctx.fill();
      ctx.stroke();

      ctx.fillStyle = "#7aebdb";
      ctx.font = "600 16px sans-serif";
      ctx.fillText("LampOS · Live Screen Co-Pilot Preview", 104, 110);
      ctx.fillStyle = "#94a3b8";
      ctx.font = "400 13px monospace";
      ctx.fillText("Simulated data · No screen or microphone captured", 104, 140);

      // Animated live throughput waveform
      ctx.strokeStyle = "#65d6e3";
      ctx.lineWidth = 2.5;
      ctx.beginPath();
      for (let i = 0; i < 60; i++) {
        const x = 104 + i * 12.5;
        const y = 310 + Math.sin(tick * 2 + i * 0.25) * 42 + Math.cos(tick * 1.4 - i * 0.15) * 22;
        if (i === 0) ctx.moveTo(x, y);
        else ctx.lineTo(x, y);
      }
      ctx.stroke();
    } else {
      // Studio camera ambient silhouette wave
      const r = 90 + Math.sin(tick * 1.6) * 10;
      const halo = ctx.createRadialGradient(480, 250, 12, 480, 250, r * 2.2);
      halo.addColorStop(0, "rgba(122, 235, 219, 0.35)");
      halo.addColorStop(1, "rgba(0, 0, 0, 0)");
      ctx.fillStyle = halo;
      ctx.beginPath();
      ctx.arc(480, 250, r * 2.2, 0, Math.PI * 2);
      ctx.fill();

      ctx.fillStyle = "#d1fae5";
      ctx.font = "500 22px Georgia, serif";
      ctx.textAlign = "center";
      ctx.fillText("Interactive Studio Camera Preview", 480, 246);
      ctx.fillStyle = "#86efac";
      ctx.font = "400 13px sans-serif";
      ctx.fillText("Real webcam attaches automatically when device permission is granted", 480, 276);
      ctx.textAlign = "start";
    }
  };
  render();
  const timer = window.setInterval(render, 60);
  const stream = canvas.captureStream(15);
  const track = stream.getVideoTracks()[0];
  if (track) {
    const origStop = track.stop.bind(track);
    track.stop = () => {
      clearInterval(timer);
      origStop();
    };
  }
  return stream;
}

export function VoiceStudio({
  me,
  taskRooms,
  onOpenTask,
  onDock,
  onOpenChat,
  onRefresh,
}: {
  me: Me;
  taskRooms?: Session[];
  onOpenTask: (room: Session, seq?: number) => void;
  onDock: () => void;
  onOpenChat: () => void;
  onRefresh: () => void;
}) {
  const [sync, setSync] = useState<"default" | "on" | "off">("default");
  const [view, setView] = useState<CallView | null>(null);
  const [demoMode, setDemoMode] = useState(false);
  const [elapsed, setElapsed] = useState(0);
  const [expanded, setExpanded] = useState(false);
  const [history, setHistory] = useState<HistoryEvent[]>([]);
  const [source, setSource] = useState<ViewedRoom>();
  const [choice, setChoice] = useState<HistoryEvent>();
  const [hints, setHints] = useState(new Map<string, string>());
  const [historyError, setHistoryError] = useState("");
  const [engine, setEngine] = useState<{ transport?: CallTransport; status: string }>({ status: "Checking voice pipeline…" });
  const call = useRef<BrowserCall | null>(null);
  const dialog = useRef<HTMLDialogElement>(null);
  const demoTimers = useRef<number[]>([]);
  const demoStream = useRef<MediaStream | null>(null);

  useEffect(() => {
    const controller = new AbortController();
    void api<{ available: string[] }>("/system/Capabilities", { signal: controller.signal })
      .then(({ available }) => {
        if (controller.signal.aborted) return;
        if (!available.includes("duplex_calls")) {
          setEngine({ status: "Voice pipeline unavailable" });
          return;
        }
        const webRTC = available.includes("livekit_realtime_media") && typeof RTCPeerConnection !== "undefined";
        setEngine({ transport: webRTC ? "livekit" : "websocket", status: "Voice pipeline enabled" });
      })
      .catch(() => {
        if (!controller.signal.aborted) setEngine({ status: "Voice pipeline status unknown" });
      });
    return () => controller.abort();
  }, []);

  useEffect(() => {
    if (view) return;
    const c = new AbortController();
    const path = "/sessions/" + encodeURIComponent(me.primary_session.id);
    const options = { signal: c.signal, redirect: "error" } as const;
    setHistoryError("");
    setSource(undefined);
    setHistory([]);
    setChoice(undefined);
    void (async () => {
      const current = await api<ViewedRoom>(path, options);
      const after = Math.max(0, (current.active_head_seq_no ?? 0) - 200);
      const rows = await api<HistoryEvent[]>(path + "/events?limit=200&after_seq=" + after, options);
      if (c.signal.aborted || !Array.isArray(rows)) return;
      setHistory(rows.filter(e => e.session_id === me.primary_session.id &&
        (e.modality === "AUDIO_CALL" || e.modality === "VIDEO_CALL")).slice(-10).reverse());
      setSource(current);
      setHints(callRunHints(me.primary_session.id));
    })().catch(e => {
      if (!c.signal.aborted) setHistoryError(errorMessage(e));
    });
    return () => c.abort();
  }, [me.primary_session.id, view === null]);

  useEffect(() => {
    if (!view?.started || view.stage === "Ended") return;
    const since = view.started;
    const timer = setInterval(() => setElapsed(Math.floor((Date.now() - since) / 1000)), 1000);
    return () => clearInterval(timer);
  }, [view?.started, view?.stage === "Ended"]);

  function clearDemo() {
    for (const id of demoTimers.current) clearTimeout(id);
    demoTimers.current = [];
    demoStream.current?.getTracks().forEach((t) => t.stop());
    demoStream.current = null;
  }

  useEffect(
    () => () => {
      call.current?.stop();
      call.current = null;
      clearDemo();
    },
    [],
  );

  const personalSource = !view && !demoMode && taskRooms ? source : undefined;
  const targets = personalSource && taskRooms ? taskTargets(me, [personalSource, ...taskRooms]) : [];
  const zh = typeof navigator !== "undefined" && /^zh/i.test(navigator.language);

  function startRealCall(mode: "voice" | "video" | "screen") {
    if (call.current) return;
    clearDemo();
    setDemoMode(false);
    const session = new BrowserCall(setView, onRefresh);
    call.current = session;
    setView(session.view);
    setElapsed(0);
    setExpanded(mode !== "voice");
    dialog.current?.showModal();
    void session.start(mode === "video", sync === "default" ? undefined : sync === "on").then(() => {
      if (mode === "screen" && call.current === session) {
        void session.switchVision("screen");
      }
    });
  }

  function startDemoPreview(mode: "voice" | "video" | "screen") {
    call.current?.stop();
    call.current = null;
    clearDemo();
    setDemoMode(true);
    setElapsed(0);
    setExpanded(mode !== "voice");
    const stream = mode === "voice" ? null : createSyntheticVideoStream(mode === "video" ? "camera" : "screen");
    demoStream.current = stream;
    const started = Date.now();
    setView({
      stage: "Listening",
      started,
      muted: false,
      stream,
      source: mode === "voice" ? undefined : mode === "video" ? "camera" : "screen",
      working: false,
      saved: sync !== "off",
      error: "",
      captions: [
        { key: "d1", role: "user", text: mode === "screen" ? "What stands out on this chart?" : "Lumi, can you help me prepare for launch day?" },
      ],
    });
    dialog.current?.showModal();

    demoTimers.current.push(
      window.setTimeout(() => {
        setView((prev) => (prev ? { ...prev, stage: "Thinking" } : prev));
      }, 1400),
      window.setTimeout(() => {
        setView((prev) =>
          prev
            ? {
                ...prev,
                stage: "Speaking",
                captions: [
                  ...prev.captions,
                  {
                    key: "d2",
                    role: "assistant",
                    text:
                      mode === "screen"
                        ? "There’s a repeating pattern. I’d compare the peaks with the times you sent your updates."
                        : "Let’s start with the audience. Are you inviting a small pilot group or opening up to the whole community?",
                  },
                ],
              }
            : prev,
        );
      }, 2800),
      window.setTimeout(() => {
        setView((prev) => (prev && prev.stage === "Speaking" ? { ...prev, stage: "Listening" } : prev));
      }, 8500),
    );
  }

  function endCall() {
    call.current?.stop();
    call.current = null;
    clearDemo();
    dialog.current?.close();
    setView(null);
    setDemoMode(false);
    setExpanded(false);
  }

  const engineTransport = view?.transport ?? engine.transport;
  const engineStatus = view?.media?.reconnecting ? "Reconnecting…" :
    view?.media?.visionState === "waiting" ? "Voice connected, connecting video…" :
    view?.media?.visionState === "retrying" ? "Voice connected, retrying video…" :
    view?.transport && view.stage !== "Ended" ? "Call connected" : engine.status;
  const liveKitMedia = view?.media?.visionCodec === "JPEG" ? "Opus audio + JPEG frames" :
    view?.media?.visionCodec === "VP8" ? "Opus audio + VP8 video" : "Opus audio";
  return (
    <main className="voice-studio">
      <header className="stage-header">
        <button className="icon-btn mobile-only" aria-label="Open sessions" onClick={onDock}>
          <Icon name="panes" />
        </button>
        <Icon name="headphones" size={18} />
        <div className="stage-title">
          <h1>Voice &amp; Video Studio</h1>
        </div>
        <div className="spacer" />
        <button type="button" className="secondary" onClick={onOpenChat}>
          <Icon name="dot" size={15} />
          Back to chat
        </button>
      </header>

      <div className="voice-studio-body">
        <section className="voice-hero-card">
          <div className="voice-hero-stage">
            {!view && <LumiField compact />}
            {engineTransport && (
              <span className="voice-hero-codec">
                <Icon name="radio" size={13} />
                {engineTransport === "livekit" ? liveKitMedia : "PCM audio + JPEG frames"}
              </span>
            )}
          </div>
          <div className="voice-hero-copy">
            <h2>Talk with <em>Lumi.</em></h2>
            <p>Start with your voice. Switch to your camera or share a window at any time.</p>

            <div className="voice-mode-grid">
              <button type="button" className="voice-mode-card featured" onClick={() => startRealCall("voice")}>
                <span className="voice-mode-icon"><Icon name="phone" size={20} /></span>
                <strong>Start Voice Call</strong>
                <small>Talk hands-free.</small>
              </button>
              <button type="button" className="voice-mode-card" onClick={() => startRealCall("video")}>
                <span className="voice-mode-icon"><Icon name="video" size={20} /></span>
                <strong>Start Video Call</strong>
                <small>Show what you see.</small>
              </button>
              <button type="button" className="voice-mode-card" onClick={() => startRealCall("screen")}>
                <span className="voice-mode-icon"><Icon name="desktop" size={20} /></span>
                <strong>Screen Co-Pilot</strong>
                <small>Walk through a task.</small>
              </button>
            </div>

            <div className="voice-studio-bar">
              <div className="voice-engine-pill" role="status">
                <Icon name="radio" size={15} />
                <div>
                  <strong>Realtime Engine{engineTransport && ` · ${transportLabel[engineTransport]}`}</strong>
                  <span>{engineStatus}</span>
                </div>
              </div>
              <label className="voice-sync-select">
                <span>Call transcript sync</span>
                <select value={sync} onChange={(e) => setSync(e.target.value as typeof sync)}>
                  <option value="default">Workspace default</option>
                  <option value="on">Save turns to chat</option>
                  <option value="off">Keep private to call</option>
                </select>
              </label>
              <div className="voice-demo-actions">
                <button type="button" className="text-btn" onClick={() => startDemoPreview("voice")}>
                  <Icon name="sparkles" size={14} /> Preview voice UI
                </button>
                <button type="button" className="text-btn" onClick={() => startDemoPreview("screen")}>
                  <Icon name="video" size={14} /> Preview video UI
                </button>
              </div>
            </div>
          </div>
        </section>

        <section className="voice-history-section" aria-label="Recent call history">
          <div className="workspace-card-head">
            <h2><Icon name="wave" size={16} /> Recent conversations</h2>
            <span className="muted">{history.length} saved {history.length === 1 ? "turn" : "turns"}</span>
          </div>
          {historyError && <p className="error" role="alert">{historyError}</p>}
          {!history.length && !historyError && (
            <div className="voice-history-empty">
              <Icon name="phone" size={24} />
              <p>When you save a call to chat, its recent turns appear here.</p>
            </div>
          )}
          <div className="voice-history-list">
            {history.map((event) => (
              <article key={event.id} className="voice-history-item">
                <div className="voice-history-meta">
                  <strong>{event.role === "user" ? "You" : "Lumi"}</strong>
                  <span className="turn-source">
                    <Icon name={event.modality === "VIDEO_CALL" ? "video" : "phone"} size={12} />
                    {event.modality === "VIDEO_CALL" ? "Video call" : "Voice call"}
                  </span>
                  {event.call?.ttfa_ms != null && (
                    <span className="muted">TTFA {event.call.ttfa_ms} ms</span>
                  )}
                </div>
                {event.text && <p>{event.text}</p>}
                {personalSource && savedFinal(me, personalSource, event) && (targets.length > 0 || hints.has(event.id)) && (
                  <button type="button" className="text-btn voice-task-link" onClick={() => setChoice(event)}>
                    {hints.has(event.id) ? (zh ? "查看任务" : "View task") : (zh ? "创建任务" : "Create task")}
                  </button>
                )}
                {event.media?.map((item) =>
                  event.call ? (
                    <CallMedia key={item.uri} session={me.primary_session.id} event={event} item={item} />
                  ) : null,
                )}
              </article>
            ))}
          </div>
        </section>
      </div>

      {personalSource && choice && savedFinal(me, personalSource, choice) && (
        <CallHandoff me={me} source={personalSource} event={choice} targets={targets} zh={zh}
          hint={hints.get(choice.id)} onClose={() => setChoice(undefined)} onOpen={onOpenTask}
          onRun={id => setHints(callRunHints(personalSource.id, [choice.id, id]))} />
      )}

      <dialog
        ref={dialog}
        className={"call-overlay" + (expanded ? " expanded" : "")}
        aria-labelledby="call-title"
        onCancel={(e) => {
          e.preventDefault();
          endCall();
        }}
      >
        {view && (
          <CallStageContent
            view={view}
            elapsed={elapsed}
            expanded={expanded}
            demoBadge={demoMode ? "Interactive Stage Preview" : undefined}
            onToggleExpand={() => setExpanded((v) => !v)}
            onMute={() => {
              if (demoMode) setView((p) => (p ? { ...p, muted: !p.muted } : p));
              else call.current?.mute();
            }}
            onToggleCamera={() => {
              if (demoMode) {
                demoStream.current?.getTracks().forEach((t) => t.stop());
                if (view.source === "camera") {
                  demoStream.current = null;
                  setView((p) => (p ? { ...p, stream: null, source: undefined } : p));
                } else {
                  const s = createSyntheticVideoStream("camera");
                  demoStream.current = s;
                  setView((p) => (p ? { ...p, stream: s, source: "camera" } : p));
                }
              } else {
                void call.current?.switchVision(view.source === "camera" ? undefined : "camera");
              }
            }}
            onToggleScreen={() => {
              if (demoMode) {
                demoStream.current?.getTracks().forEach((t) => t.stop());
                if (view.source === "screen") {
                  demoStream.current = null;
                  setView((p) => (p ? { ...p, stream: null, source: undefined } : p));
                } else {
                  const s = createSyntheticVideoStream("screen");
                  demoStream.current = s;
                  setView((p) => (p ? { ...p, stream: s, source: "screen" } : p));
                }
              } else {
                void call.current?.switchVision(view.source === "screen" ? undefined : "screen");
              }
            }}
            onInterrupt={() => {
              if (demoMode) {
                setView((p) =>
                  p
                    ? {
                        ...p,
                        stage: "Listening",
                        captions: [...p.captions, { key: "int-" + Date.now(), role: "assistant", text: "[interrupted] Go ahead, I'm listening." }],
                      }
                    : p,
                );
              } else {
                call.current?.interrupt();
              }
            }}
            onEnd={endCall}
          />
        )}
      </dialog>
    </main>
  );
}
