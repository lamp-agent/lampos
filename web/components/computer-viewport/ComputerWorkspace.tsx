"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import { api, errorMessage, type Me } from "../../lib/gateway";
import { Icon } from "../workbench/Symbol";
import { EdgeDevices } from "./EdgeDevices";

interface Computer {
  state: string;
  id: string;
}
interface Lease {
  lease_id: string;
  url: string;
  subprotocols: string[];
}
interface EdgeMount {
  mount_id: string;
  alias: string;
  root_path_display: string;
  exec_policy: string;
  status: string;
  online: boolean;
}
interface EdgeDevice {
  device_id: string;
  name: string;
  os: string;
  online: boolean;
  mounts?: EdgeMount[];
}

export function ComputerWorkspace({
  me,
  onDock,
  onOpenChat,
}: {
  me: Me;
  onDock: () => void;
  onOpenChat: () => void;
}) {
  const sessionId = me.primary_session.id;
  const sessionQuery = "?session_id=" + encodeURIComponent(sessionId);
  const [computer, setComputer] = useState<Computer | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [lease, setLease] = useState<Lease | null>(null);
  const [online, setOnline] = useState(false);
  const [devices, setDevices] = useState<EdgeDevice[]>([]);
  const [manageEdge, setManageEdge] = useState(false);
  const frame = useRef<HTMLDivElement>(null);
  const alive = useRef(false);

  const release = useCallback(
    (ticket: Lease) =>
      api<void>("/me/computer/leases/" + encodeURIComponent(ticket.lease_id) + sessionQuery, {
        method: "DELETE",
        signal: AbortSignal.timeout(4000),
      }).catch(() => {}),
    [sessionQuery],
  );

  useEffect(() => {
    alive.current = true;
    const abort = new AbortController();
    async function load() {
      try {
        const [comp, edgeResp] = await Promise.all([
          api<Computer>("/computer" + sessionQuery, { signal: abort.signal }).catch(() => null),
          api<{ devices?: EdgeDevice[] } | EdgeDevice[]>("/edge/devices", { signal: abort.signal }).catch(() => []),
        ]);
        if (abort.signal.aborted) return;
        if (comp) setComputer(comp);
        setDevices(Array.isArray(edgeResp) ? edgeResp : edgeResp?.devices || []);
      } catch (e) {
        if (!abort.signal.aborted) setError(errorMessage(e));
      }
    }
    void load();
    const timer = setInterval(() => void load(), 8000);
    return () => {
      alive.current = false;
      abort.abort();
      clearInterval(timer);
    };
  }, [sessionQuery, manageEdge]);

  useEffect(() => {
    if (!lease) return;
    let closed = false;
    let stop: (() => void) | undefined;
    setOnline(false);
    void (async () => {
      const { default: RFB } = await import("@novnc/novnc");
      if (!frame.current || closed) return;
      const url = new URL(lease.url, window.location.origin);
      if (url.origin !== window.location.origin || !url.pathname.startsWith("/bff/v1/me/computer/stream/")) {
        throw new Error("Unexpected desktop address.");
      }
      url.protocol = location.protocol === "https:" ? "wss:" : "ws:";
      const rfb = new RFB(frame.current, url.href, { wsProtocols: lease.subprotocols });
      rfb.scaleViewport = true;
      rfb.resizeSession = false;
      rfb.addEventListener("connect", () => {
        if (!closed) setOnline(true);
      });
      rfb.addEventListener("disconnect", () => {
        stop = undefined;
        if (!closed) {
          setError("Desktop connection ended.");
          setLease(null);
        }
      });
      stop = () => rfb.disconnect();
    })().catch((e) => {
      if (!closed) {
        setError(errorMessage(e));
        setLease(null);
      }
    });
    return () => {
      closed = true;
      void release(lease).finally(() => stop?.());
    };
  }, [lease, release]);

  async function action(name: "wake" | "pause" | "takeover") {
    setBusy(true);
    setError("");
    try {
      if (name === "takeover") {
        const result = await api<Lease>("/me/computer/takeover" + sessionQuery, { method: "POST" });
        if (alive.current) setLease(result);
        else await release(result);
      } else {
        setLease(null);
        const result = await api<Computer>("/computer/" + name + sessionQuery, { method: "POST" });
        if (alive.current) setComputer(result);
      }
    } catch (e) {
      if (alive.current) setError(errorMessage(e));
    } finally {
      if (alive.current) setBusy(false);
    }
  }

  const running = computer?.state === "RUNNING";

  return (
    <main className="computer-workspace">
      <header className="stage-header">
        <button className="icon-btn mobile-only" aria-label="Open sessions" onClick={onDock}>
          <Icon name="panes" />
        </button>
        <Icon name="desktop" size={18} />
        <div className="stage-title">
          <h1>Cloud Computer &amp; Edge</h1>
          <span className={"connection" + (running ? " online" : "")}>
            {lease ? (online ? "Takeover live" : "Connecting VNC") : computer?.state || "Standby"}
          </span>
        </div>
        <div className="spacer" />
        <button type="button" className="secondary" onClick={() => setManageEdge(true)}>
          <Icon name="devices" size={15} />
          Pair local device
        </button>
        <button type="button" className="secondary" onClick={onOpenChat}>
          <Icon name="dot" size={15} />
          Back to chat
        </button>
      </header>

      <div className="computer-workspace-body">
        <section className="workspace-card" aria-label="Cloud desktop console">
          <div className="workspace-card-head">
            <h2>
              <Icon name="cpu" size={17} />
              Personal Cloud Desktop
            </h2>
            <span className={"status-pill" + (running ? " online" : "")}>
              <i aria-hidden="true" />
              {lease ? (online ? "Connected" : "Connecting") : computer?.state || "Hibernated"}
            </span>
          </div>

          <div className="computer-screen" aria-label="Desktop takeover display" ref={frame} hidden={!lease} />
          {!lease && (
            <div className="computer-console">
              <Icon name="terminal" size={38} />
              <strong>Isolated Personal Sandbox</strong>
              <span className="muted">
                Firecracker / gVisor · AXTree + Set-of-Mark Browser · X11 / AT-SPI GUI
              </span>
            </div>
          )}

          {error && (
            <p className="error" role="alert" style={{ marginTop: 10 }}>
              {error}
            </p>
          )}

          <div className="actions" style={{ marginBottom: 8 }}>
            {running ? (
              <>
                <button
                  className="primary"
                  disabled={busy}
                  onClick={() => (lease ? setLease(null) : void action("takeover"))}
                >
                  <Icon name="desktop" size={15} />
                  {lease ? "Release control" : "Take control"}
                </button>
                <button className="secondary" disabled={busy} onClick={() => void action("pause")}>
                  Pause sandbox
                </button>
              </>
            ) : (
              <button className="primary" disabled={busy || !computer} onClick={() => void action("wake")}>
                <Icon name="power" size={15} />
                Wake computer
              </button>
            )}
          </div>

          <div className="computer-detail">
            <span className="mini-label">Isolation &amp; Egress</span>
            <span>Default-deny · Filtered allowlist · Owner-scoped CAS snapshots</span>
          </div>
        </section>

        <section className="workspace-card" aria-label="Paired Edge devices">
          <div className="workspace-card-head">
            <h2>
              <Icon name="devices" size={17} />
              Local Edge Workstations
            </h2>
            <button type="button" className="text-btn" onClick={() => setManageEdge(true)}>
              Manage
            </button>
          </div>
          <p className="muted" style={{ marginBottom: 14 }}>
            Pair your laptop or server via outbound Ed25519 Yamux tunnel (<code>lamp-edge</code>) for checkpointed writes,
            HITL-approved commands, and private port previews.
          </p>

          {devices.length === 0 ? (
            <div className="voice-history-empty" style={{ padding: "24px 16px" }}>
              <Icon name="terminal" size={22} />
              <p>No local workstations paired yet.</p>
              <code style={{ fontSize: 11.5, color: "var(--accent)" }}>
                lamp-edge up --workspace ./repo --allow-write
              </code>
            </div>
          ) : (
            <div style={{ display: "grid", gap: 10 }}>
              {devices.map((dev) => (
                <article key={dev.device_id} className="edge-device" style={{ marginTop: 0 }}>
                  <div className="edge-row">
                    <strong>{dev.name}</strong>
                    <span className={"status-pill" + (dev.online ? " online" : "")}>
                      <i aria-hidden="true" />
                      {dev.online ? "Online" : "Offline"}
                    </span>
                  </div>
                  <small>{dev.os || "Workstation"} · {dev.mounts?.length || 0} mounts</small>
                </article>
              ))}
            </div>
          )}
        </section>
      </div>

      {manageEdge && (
        <EdgeDevices
          session={sessionId}
          title="Personal Dot"
          allowAttach={true}
          onClose={() => setManageEdge(false)}
        />
      )}
    </main>
  );
}
