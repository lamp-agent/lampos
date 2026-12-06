import { useEffect, useRef, useState } from "react";
import { Icon, Orb } from "../workbench/Symbol";
import { BrowserCall, type CallView } from "./session";

function Preview({ stream, mirror }: { stream: MediaStream; mirror: boolean }) {
  const element = useRef<HTMLVideoElement>(null);
  useEffect(() => {
    const video = element.current;
    if (!video) return;
    video.srcObject = stream;
    void video.play().catch(() => {});
    return () => { video.srcObject = null; };
  }, [stream]);
  return <video ref={element} className={"call-preview" + (mirror ? " mirrored" : "")} aria-label={mirror ? "Camera preview" : "Shared screen preview"} autoPlay playsInline muted/>;
}

export function CallControls({ refresh }: { refresh: () => void }) {
  const [view, setView] = useState<CallView | null>(null);
  const [sync, setSync] = useState<"default" | "on" | "off">("default");
  const [elapsed, setElapsed] = useState(0);
  const call = useRef<BrowserCall | null>(null);
  const dialog = useRef<HTMLDialogElement>(null);
  const changed = useRef(refresh);
  useEffect(() => { changed.current = refresh; }, [refresh]);
  useEffect(() => () => { call.current?.stop(); call.current = null; }, []);
  useEffect(() => {
    if (!view?.started || view.stage === "Ended") return;
    const since = view.started;
    const timer = setInterval(() => setElapsed(Math.floor((Date.now() - since) / 1000)), 1000);
    return () => clearInterval(timer);
  }, [view?.started, view?.stage === "Ended"]);

  function begin(video: boolean) {
    if (call.current) return;
    const session = new BrowserCall(setView, () => changed.current());
    call.current = session; setView(session.view); setElapsed(0);
    dialog.current?.showModal();
    void session.start(video, sync === "default" ? undefined : sync === "on");
  }
  function end() {
    call.current?.stop(); call.current = null;
    dialog.current?.close(); setView(null);
  }
  const live = !!view?.started && view.stage !== "Ended";
  const speaking = view?.stage === "Speaking";
  return <><div className="call-entry">
    <button className="icon-btn" aria-label="Voice call" title="Voice call" onClick={() => begin(false)}><Icon name="phone"/></button>
    <button className="icon-btn" aria-label="Video call" title="Video call" onClick={() => begin(true)}><Icon name="video"/></button>
    <details className="call-options"><summary title="Call history settings" aria-label="Call history settings"><Icon name="chevron" size={14}/></summary>
      <label>Save call turns to chat<select value={sync} onChange={e => setSync(e.target.value as typeof sync)}><option value="default">Workspace default</option><option value="on">Save turns</option><option value="off">Keep in this call</option></select></label>
    </details></div>
    <dialog ref={dialog} className="call-overlay" aria-labelledby="call-title" onCancel={e => { e.preventDefault(); end(); }}>
      {view && <div className="call-layout">
        <header className="call-top"><div><span className="mini-label">{view.source ? "Video call" : "Voice call"}</span><h2 id="call-title">Personal Dot</h2></div>
          {live && <time aria-label="Call duration">{Math.floor(elapsed / 60)}:{String(elapsed % 60).padStart(2, "0")}</time>}</header>
        <div className={"call-scene" + (view.stream ? " with-video" : "") + (speaking ? " speaking" : "")}>
          {view.stream ? <Preview stream={view.stream} mirror={view.source === "camera"}/> : <Orb/>}
          <span className="call-state" role="status"><i aria-hidden="true"/>{view.stage}</span>
        </div>
        {view.captions.length > 0 && <div className="call-subtitles" aria-label="Live captions" role="log" aria-live="off">
          {view.captions.slice(-2).map(line => <p key={line.key}><strong>{line.role === "user" ? "You" : "Dot"}</strong><span>{line.text}</span></p>)}
        </div>}
        {view.error && <p className="call-error" role="alert">{view.error}</p>}
        {live && <div className="call-tools" aria-label="Call controls">
          <button className={"call-tool" + (view.muted ? " active" : "")} aria-pressed={view.muted} onClick={() => call.current?.mute()}><Icon name={view.muted ? "mic-off" : "mic"}/>{view.muted ? "Unmute" : "Mute"}</button>
          <button className={"call-tool" + (view.source === "camera" ? " active" : "")} aria-pressed={view.source === "camera"} disabled={view.working} onClick={() => void call.current?.switchVision(view.source === "camera" ? undefined : "camera")}><Icon name="video"/>Camera</button>
          <button className={"call-tool" + (view.source === "screen" ? " active" : "")} aria-pressed={view.source === "screen"} disabled={view.working} onClick={() => void call.current?.switchVision(view.source === "screen" ? undefined : "screen")}><Icon name="desktop"/>{view.source === "screen" ? "Stop sharing" : "Share screen"}</button>
          {speaking && <button className="call-tool" onClick={() => call.current?.interrupt()}><Icon name="wave"/>Interrupt</button>}
        </div>}
        <footer className="call-footer">{live && <small>{view.saved ? "Saving call turns to chat" : "Turns stay in this call"}</small>}
          <button className="call-end" onClick={end}><Icon name={view.stage === "Ended" ? "close" : "hangup"}/>{view.stage === "Ended" ? "Close" : "End call"}</button></footer>
      </div>}
    </dialog></>;
}
