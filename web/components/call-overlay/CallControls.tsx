"use client";

import { useEffect, useRef, useState } from "react";
import { Icon } from "../workbench/Symbol";
import { LumiField } from "../lumi/LumiField";
import { AudioOrb } from "./AudioOrb";
import { BrowserCall, transportLabel, type CallView } from "./session";

function Preview({ stream, mirror }: { stream: MediaStream; mirror: boolean }) {
  const element = useRef<HTMLVideoElement>(null);
  useEffect(() => {
    const video = element.current;
    if (!video) return;
    video.srcObject = stream;
    void video.play().catch(() => {});
    return () => {
      video.srcObject = null;
    };
  }, [stream]);
  return (
    <video
      ref={element}
      className={"call-preview" + (mirror ? " mirrored" : "")}
      aria-label={mirror ? "Camera preview" : "Shared screen preview"}
      autoPlay
      playsInline
      muted
    />
  );
}

export function formatCallDuration(seconds: number) {
  return `${Math.floor(seconds / 60)}:${String(seconds % 60).padStart(2, "0")}`;
}

export function CallStageContent({
  view,
  elapsed,
  expanded,
  onToggleExpand,
  onMute,
  onToggleCamera,
  onToggleScreen,
  onInterrupt,
  onEnd,
  demoBadge,
}: {
  view: CallView;
  elapsed: number;
  expanded: boolean;
  onToggleExpand: () => void;
  onMute: () => void;
  onToggleCamera: () => void;
  onToggleScreen: () => void;
  onInterrupt: () => void;
  onEnd: () => void;
  demoBadge?: string;
}) {
  const live = !!view.started && view.stage !== "Ended";
  const speaking = view.stage === "Speaking";
  const transport = demoBadge ?? (view.transport && transportLabel[view.transport]);

  return (
    <div className={"call-layout" + (expanded ? " expanded" : "")}>
      <header className="call-top">
        <div className="call-top-title">
          <div className="call-top-badges">
            <span className="call-mode-pill">
              <Icon name={view.source ? "video" : "phone"} size={12} />
              {view.source === "screen" ? "Screen Co-Pilot" : view.source ? "Video call" : "Voice call"}
            </span>
            {transport && (
              <span className="call-transport-pill" role="status">
                <Icon name="radio" size={11} />
                {view.media?.reconnecting ? "Reconnecting…" : transport}
                {!view.media?.reconnecting && view.media?.visionCodec === "JPEG" && " · JPEG"}
                {!view.media?.reconnecting && view.media?.visionState === "waiting" && " · Connecting video…"}
                {!view.media?.reconnecting && view.media?.visionState === "retrying" && " · Retrying video…"}
              </span>
            )}
          </div>
          <h2 id="call-title">Lumi</h2>
        </div>
        <div className="call-top-right">
          {live && (
            <time className="call-timer" aria-label="Call duration">
              <span className="call-live-dot" aria-hidden="true" />
              {formatCallDuration(elapsed)}
            </time>
          )}
          <button
            type="button"
            className="call-icon-ghost"
            onClick={onToggleExpand}
            aria-label={expanded ? "Compact call view" : "Expand call view"}
            title={expanded ? "Compact view" : "Expand view"}
          >
            <Icon name={expanded ? "minimize" : "maximize"} size={15} />
          </button>
        </div>
      </header>

      <div className={"call-scene" + (view.stream ? " with-video" : "") + (speaking ? " speaking" : "")}>
        {view.stream ? (
          <>
            <Preview stream={view.stream} mirror={view.source === "camera"} />
            <div className={"call-pip-dot" + (speaking ? " speaking" : "")} aria-hidden="true">
              <AudioOrb stage={view.stage} muted={view.muted} size={64} />
              <span>Lumi</span>
            </div>
          </>
        ) : (
          <div className="call-voice-stage">
            <LumiField compact activity={
              speaking ? "speaking" :
              view.stage === "Thinking" || view.stage === "Spawning sub-agent" ? "thinking" :
              view.stage === "Listening" && !view.muted ? "listening" : "quiet"
            } />
          </div>
        )}

        <span className="call-state" role="status">
          <i aria-hidden="true" />
          {view.stage}
        </span>

        {view.captions.length > 0 && (
          <div className="call-subtitles" aria-label="Live captions" role="log" aria-live="off">
            {view.captions.slice(-3).map((line) => (
              <p key={line.key} className={line.role === "assistant" ? "dot-caption" : "user-caption"}>
                <strong>{line.role === "user" ? "You" : "Lumi"}</strong>
                <span>{line.text}</span>
              </p>
            ))}
          </div>
        )}
      </div>

      {view.error && (
        <p className="call-error" role="alert">
          {view.error}
        </p>
      )}

      {live && (
        <div className="call-tools" aria-label="Call controls">
          <button
            type="button"
            className={"call-tool" + (view.muted ? " active muted" : "")}
            aria-pressed={view.muted}
            onClick={onMute}
          >
            <Icon name={view.muted ? "mic-off" : "mic"} size={17} />
            <span>{view.muted ? "Unmute" : "Mute"}</span>
          </button>
          <button
            type="button"
            className={"call-tool" + (view.source === "camera" ? " active" : "")}
            aria-pressed={view.source === "camera"}
            disabled={view.working}
            onClick={onToggleCamera}
          >
            <Icon name="video" size={17} />
            <span>Camera</span>
          </button>
          <button
            type="button"
            className={"call-tool" + (view.source === "screen" ? " active" : "")}
            aria-pressed={view.source === "screen"}
            disabled={view.working}
            onClick={onToggleScreen}
          >
            <Icon name="desktop" size={17} />
            <span>{view.source === "screen" ? "Stop sharing" : "Share screen"}</span>
          </button>
          {speaking && (
            <button type="button" className="call-tool call-tool-interrupt" onClick={onInterrupt}>
              <Icon name="wave" size={17} />
              <span>Interrupt</span>
            </button>
          )}
        </div>
      )}

      <footer className="call-footer">
        {live && (
          <small>
            <Icon name="shield" size={13} />
            {demoBadge ? "Preview only · Nothing saved" : view.saved ? "Saving call turns to chat" : "Turns stay in this call"}
          </small>
        )}
        <button type="button" className="call-end" onClick={onEnd}>
          <Icon name={view.stage === "Ended" ? "close" : "hangup"} size={16} />
          <span>{view.stage === "Ended" ? "Close" : "End call"}</span>
        </button>
      </footer>
    </div>
  );
}

export function CallControls({ refresh }: { refresh: () => void }) {
  const [view, setView] = useState<CallView | null>(null);
  const [sync, setSync] = useState<"default" | "on" | "off">("default");
  const [elapsed, setElapsed] = useState(0);
  const [expanded, setExpanded] = useState(false);
  const call = useRef<BrowserCall | null>(null);
  const dialog = useRef<HTMLDialogElement>(null);
  const changed = useRef(refresh);
  useEffect(() => {
    changed.current = refresh;
  }, [refresh]);
  useEffect(
    () => () => {
      call.current?.stop();
      call.current = null;
    },
    [],
  );
  useEffect(() => {
    if (!view?.started || view.stage === "Ended") return;
    const since = view.started;
    const timer = setInterval(() => setElapsed(Math.floor((Date.now() - since) / 1000)), 1000);
    return () => clearInterval(timer);
  }, [view?.started, view?.stage === "Ended"]);

  function begin(video: boolean) {
    if (call.current) return;
    const session = new BrowserCall(setView, () => changed.current());
    call.current = session;
    setView(session.view);
    setElapsed(0);
    setExpanded(video);
    dialog.current?.showModal();
    void session.start(video, sync === "default" ? undefined : sync === "on");
  }
  function end() {
    call.current?.stop();
    call.current = null;
    dialog.current?.close();
    setView(null);
    setExpanded(false);
  }

  return (
    <>
      <div className="call-entry">
        <button className="call-entry-btn" aria-label="Voice call" title="Voice call" onClick={() => begin(false)}>
          <Icon name="phone" size={15} />
          <span className="call-entry-label">Voice</span>
        </button>
        <button className="call-entry-btn" aria-label="Video call" title="Video call" onClick={() => begin(true)}>
          <Icon name="video" size={15} />
          <span className="call-entry-label">Video</span>
        </button>
        <details className="call-options">
          <summary title="Call history settings" aria-label="Call history settings">
            <Icon name="chevron" size={13} />
          </summary>
          <label>
            Save call turns to chat
            <select value={sync} onChange={(e) => setSync(e.target.value as typeof sync)}>
              <option value="default">Workspace default</option>
              <option value="on">Save turns</option>
              <option value="off">Keep in this call</option>
            </select>
          </label>
        </details>
      </div>
      <dialog
        ref={dialog}
        className={"call-overlay" + (expanded ? " expanded" : "")}
        aria-labelledby="call-title"
        onCancel={(e) => {
          e.preventDefault();
          end();
        }}
      >
        {view && (
          <CallStageContent
            view={view}
            elapsed={elapsed}
            expanded={expanded}
            onToggleExpand={() => setExpanded((v) => !v)}
            onMute={() => call.current?.mute()}
            onToggleCamera={() => void call.current?.switchVision(view.source === "camera" ? undefined : "camera")}
            onToggleScreen={() => void call.current?.switchVision(view.source === "screen" ? undefined : "screen")}
            onInterrupt={() => call.current?.interrupt()}
            onEnd={end}
          />
        )}
      </dialog>
    </>
  );
}
