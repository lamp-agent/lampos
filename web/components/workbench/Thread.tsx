"use client";

import { useEffect, useRef, useState } from "react";
import { api, errorMessage, isActive, type HistoryEvent, type Session } from "../../lib/gateway";
import { agentName, agentPath, defaultAgent, edgeWorkspaceTools, type AgentSnapshot } from "../../lib/agents";
import { RunStatus } from "./RunStatus";
import { RichResponse } from "./RichResponse";
import { TurnQueue } from "./TurnQueue";
import { InteractionCard } from "./InteractionCard";
import { CallControls } from "../call-overlay/CallControls";
import { CallMedia } from "../call-overlay/CallMedia";
import { ComputerDrawer } from "../computer-viewport/ComputerDrawer";
import { EdgeDevices } from "../computer-viewport/EdgeDevices";
import { TimelineDialog, BranchSwitcher, recentOperation, type TimelineChoice } from "./Timeline";
import { Composer } from "./Composer";
import { Icon, Orb } from "./Symbol";
import { useConversation } from "./useConversation";
import { CanvasDrawer } from "./CanvasDrawer";
import type { CanvasLink } from "../../lib/canvas";

const starterPrompts = [
  {
    icon: "sparkles",
    title: "Plan a zero-downtime migration",
    summary: "Create a structured multi-step rollout checklist with verification gates.",
    prompt: "Create a concise 4-step rollout plan for upgrading PostgreSQL 17 with pgvector HNSW indexing and zero downtime.",
  },
  {
    icon: "wave",
    title: "Delegate to specialist swarm",
    summary: "Run parallel deep research & independent cross-verification.",
    prompt: "Compare Firecracker microVMs vs gVisor runsc for multi-tenant AI code execution and cross-verify latency trade-offs.",
  },
  {
    icon: "terminal",
    title: "Co-edit architecture in Canvas",
    summary: "Draft a live Markdown or Mermaid architecture spec side-by-side.",
    prompt: "Draft an interactive architecture note comparing 4-layer bi-temporal Knowledge Graph memory with standard vector RAG.",
  },
  {
    icon: "shield",
    title: "Audit security & IFC boundaries",
    summary: "Review prompt-injection defenses, OAuth token vaults, and egress rules.",
    prompt: "Outline a zero-trust checklist for agent tool execution covering IFC taint tracking, OAuth token leases, and filtered egress.",
  },
];

function HistoryLine({
  event,
  session,
  agent,
  projectedTools,
}: {
  event: HistoryEvent;
  session: string;
  agent: string;
  projectedTools: Set<string>;
}) {
  if (event.modality === "TOOL") {
    const calls = event.tool?.ToolCalls?.filter((c) => !projectedTools.has(c.ID)) || [];
    return (
      <>
        {calls.map((call) => (
          <div className="receipt" key={call.ID}>
            <Icon name="terminal" size={13} />
            {call.Name.replace(/[_\.]/g, " ")}
          </div>
        ))}
      </>
    );
  }
  if (event.role !== "user" && event.role !== "assistant") return null;
  const call = event.modality === "AUDIO_CALL" || event.modality === "VIDEO_CALL";
  return (
    <article className={"message " + event.role}>
      <div className="message-header">
        {event.role === "assistant" && (
          <span className="assistant-badge" aria-hidden="true">
            <Icon name="dot" size={12} />
          </span>
        )}
        <strong>{event.role === "user" ? "You" : agent}</strong>
        {call && (
          <span className="turn-source">
            <Icon name={event.modality === "VIDEO_CALL" ? "video" : "phone"} size={11} />
            {event.modality === "VIDEO_CALL" ? "Video call" : "Voice call"}
          </span>
        )}
      </div>
      {event.text && <p>{event.text}</p>}
      {event.media?.map((item, index) =>
        call && event.call && !event.source_session_id ? (
          <CallMedia key={item.uri} session={session} event={event} item={item} />
        ) : (
          <span className="receipt" key={index}>
            <Icon name="image" size={13} />
            Attachment · {item.mime}
          </span>
        ),
      )}
    </article>
  );
}

export function Thread({
  session,
  branches,
  onSession,
  onRefresh,
  onArchive,
  onDock,
  onCanvasDirty,
  onOpenVoiceStudio,
  onOpenComputerWorkspace,
}: {
  session: Session;
  branches: Session[];
  onSession: (s: Session) => void;
  onRefresh: () => void;
  onArchive: () => void;
  onDock: () => void;
  onCanvasDirty: (value: boolean) => void;
  onOpenVoiceStudio?: () => void;
  onOpenComputerWorkspace?: () => void;
}) {
  const thread = useConversation(session.id, onRefresh, session.lineage_revision, onSession);
  const [computer, setComputer] = useState(false);
  const [canvas, setCanvas] = useState<CanvasLink | null>(null);
  const [canvasDirty, setCanvasDirty] = useState(false);
  const [draftSeed, setDraftSeed] = useState("");
  useEffect(() => {
    onCanvasDirty(canvasDirty);
    return () => onCanvasDirty(false);
  }, [onCanvasDirty, canvasDirty]);
  function changeCanvas(next: CanvasLink | null) {
    if (canvas?.id === next?.id && next) return;
    if (canvasDirty && !window.confirm("Discard unsaved canvas changes?")) return;
    setCanvas(next);
    setCanvasDirty(false);
    if (next) setComputer(false);
  }
  const [devices, setDevices] = useState(false);
  const [timeline, setTimeline] = useState<TimelineChoice | null>(null);
  const receipt = recentOperation(session.id);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [blueprint, setBlueprint] = useState<AgentSnapshot | null>(null);
  const agent = session.agent_id;
  const dot = agent === defaultAgent;
  const assistant = dot ? "Lumi" : agentName(agent);
  const owner = useRef<AbortController | null>(null);
  useEffect(() => {
    const c = new AbortController();
    owner.current = c;
    setBlueprint(null);
    void api<AgentSnapshot>(agentPath(agent), { signal: c.signal })
      .then((result) => {
        if (
          result.definition.agent_id !== agent ||
          result.version.agent_id !== agent ||
          result.version.version !== result.definition.latest_version
        ) {
          throw new Error("Couldn't load the agent blueprint. Please refresh.");
        }
        if (!c.signal.aborted) setBlueprint(result);
      })
      .catch((e) => {
        if (!c.signal.aborted) setError(errorMessage(e));
      });
    return () => c.abort();
  }, [agent, session.agent_version]);

  const allowComputer = blueprint?.version.sandbox_policy === "PERSONAL_COMPUTER";
  const edgePolicy =
    blueprint?.version.sandbox_policy === "CLIENT_EDGE" || blueprint?.version.sandbox_policy === "HYBRID_EDGE_CLOUD";
  const allowEdge =
    edgePolicy &&
    !session.parent_session_id &&
    !session.app_id &&
    !!blueprint?.version.tool_policy?.allowed_tools?.some((name) => edgeWorkspaceTools.includes(name));
  const archiveDialog = useRef<HTMLDialogElement>(null);
  const scroll = useRef<HTMLDivElement>(null);
  const follow = useRef(true);
  const [count, setCount] = useState(80);
  const primary = session.kind === "PRIMARY_DOT";
  const archived = session.status === "ARCHIVED";
  const active =
    thread.runs.find(
      (run) => run.interaction && (run.status === "WAITING_APPROVAL" || run.status === "WAITING_USER_INPUT"),
    ) ||
    thread.runs.find((run) => isActive(run) && run.status !== "QUEUED") ||
    thread.runs.find(isActive);
  const latest = active || thread.runs[0];
  const canSteer = !!active && ["RUNNING", "WAITING_REMOTE_JOB", "WAITING_TIMER"].includes(active.status);
  const pending = active?.interaction;
  const prompt =
    active?.status === "WAITING_APPROVAL" && pending?.kind === "hitl_required" && pending.proposed_args != null
      ? pending
      : active?.status === "WAITING_USER_INPUT" && pending?.kind === "ask_user"
        ? pending
        : undefined;
  const events = thread.events.filter((e) => e.role === "user" || e.role === "assistant");
  const canonical = new Set(events.map((e) => e.id));
  const revised =
    (session.lineage_revision ?? 0) > 0 ||
    !!session.forked_from_session_id ||
    (session.active_head_seq_no ?? 0) < (session.last_seq_no ?? 0);
  const activeRuns = new Set(thread.runs.filter(isActive).map((run) => run.id));
  const visibleTurns = Array.from(thread.turns.values()).filter(
    (turn) => !revised || (turn.eventId && canonical.has(turn.eventId)) || activeRuns.has(turn.id),
  );
  const visibleRuns = new Set(visibleTurns.map((turn) => turn.id));
  const visibleActivity = thread.activity.filter((action) => action.runID && visibleRuns.has(action.runID));
  const completedTools = new Set(thread.events.flatMap((event) => (event.tool?.ToolCallID ? [event.tool.ToolCallID] : [])));
  const projectedTools = new Set(visibleActivity.map((action) => action.id.split("/").at(-1)!));
  const historicalActions = thread.events.flatMap((event) =>
    (event.tool?.ToolCalls || [])
      .filter((call) => !projectedTools.has(call.ID) && /computer|terminal|browser|sandbox|desktop/i.test(call.Name))
      .map((call) => ({
        id: event.id + "/" + call.ID,
        label: call.Name.replace(/[_.]/g, " ") + (completedTools.has(call.ID) ? " · finished" : " · requested"),
        computer: true,
      })),
  );
  const liveActions = visibleActivity.filter((action) => action.computer);
  const shown = events.slice(-count);
  const anchored = new Map(visibleTurns.filter((t) => t.eventId).map((t) => [t.eventId, t]));
  const unanchored = visibleTurns.filter(
    (t) =>
      (!t.eventId || !canonical.has(t.eventId)) &&
      (t.plan ||
        t.swarms?.length ||
        t.previews?.length ||
        t.checkpoints?.length ||
        t.expiredSteers?.length ||
        t.steps.some((s) => s.blocks.length)),
  );
  const hasMessages = shown.length > 0 || unanchored.length > 0 || !!prompt;
  useEffect(() => {
    if (follow.current && scroll.current) scroll.current.scrollTop = scroll.current.scrollHeight;
  }, [thread.events, thread.turns, prompt]);

  async function archive() {
    setBusy(true);
    setError("");
    const signal = owner.current?.signal;
    try {
      await api("/sessions/" + encodeURIComponent(session.id), { method: "DELETE", signal });
      if (!signal?.aborted) onArchive();
    } catch (e) {
      if (!signal?.aborted) setError(errorMessage(e));
    } finally {
      if (!signal?.aborted) {
        setBusy(false);
        archiveDialog.current?.close();
      }
    }
  }

  return (
    <div className="workspace-body">
      <main className="stage">
        <header className="stage-header">
          <button className="icon-btn mobile-only" aria-label="Open sessions" onClick={onDock}>
            <Icon name="panes" />
          </button>
          <Icon name={primary ? "dot" : "folder"} size={17} />
          <div className="stage-title">
            <h1>{primary ? agentName(agent) : session.title || "Task session"}</h1>
            <span className={"connection" + (thread.connection === "Live" ? " online" : "")}>{thread.connection}</span>
            {!dot && (
              <span className="agent-identity">
                {assistant} · v{blueprint?.version.version || session.agent_version}
              </span>
            )}
          </div>
          <div className="spacer" />
          {!primary && !archived && (
            <button
              className="icon-btn"
              aria-label="Archive task"
              title="Archive task"
              onClick={() => archiveDialog.current?.showModal()}
            >
              <Icon name="archive" size={16} />
            </button>
          )}
          <BranchSwitcher session={session} rows={branches} onSession={onSession} />
          {receipt && (
            <button className="text-btn" onClick={() => setTimeline(receipt)}>
              Last timeline operation
            </button>
          )}
          {(session.last_seq_no ?? 0) > (session.active_head_seq_no ?? session.last_seq_no ?? 0) && (
            <button className="text-btn" onClick={() => setTimeline({ seq: session.last_seq_no!, kind: "redo" })}>
              Redo
            </button>
          )}
          {primary && dot && (
            <CallControls
              refresh={() => {
                thread.refresh();
                onRefresh();
              }}
            />
          )}
          <button
            type="button"
            className="icon-btn"
            title="Local devices"
            aria-label="Local devices"
            aria-haspopup="dialog"
            onClick={() => setDevices(true)}
          >
            <Icon name="devices" size={16} />
          </button>
          {allowComputer && (
            <button
              className={"tool-button" + (computer ? " enabled" : "")}
              aria-expanded={computer}
              onClick={() => {
                if (canvas && canvasDirty && !window.confirm("Discard unsaved canvas changes?")) return;
                setCanvas(null);
                setComputer(!computer);
              }}
            >
              <Icon name="desktop" size={15} />
              <span>Computer</span>
            </button>
          )}
        </header>

        <div
          className="conversation"
          ref={scroll}
          onScroll={() => {
            const node = scroll.current;
            if (node) follow.current = node.scrollHeight - node.scrollTop - node.clientHeight < 80;
          }}
        >
          {!hasMessages ? (
            <div className="empty-conversation">
              <Orb />
              <h2>{primary ? "What shall we build today?" : "Start this task"}</h2>
              <p>
                {primary && dot
                  ? "Chat with Lumi, jump into a live full-duplex voice or video call, or dispatch isolated specialists."
                  : "Send the first instruction to launch this durable workspace."}
              </p>
              {primary && dot && (
                <>
                  <div className="starter-actions">
                    {onOpenVoiceStudio && (
                      <button type="button" className="starter-pill" onClick={onOpenVoiceStudio}>
                        <Icon name="headphones" size={14} /> Open Voice &amp; Video Studio
                      </button>
                    )}
                    {onOpenComputerWorkspace && (
                      <button type="button" className="starter-pill" onClick={onOpenComputerWorkspace}>
                        <Icon name="desktop" size={14} /> Open Cloud Computer
                      </button>
                    )}
                  </div>
                  <div className="starter-grid">
                    {starterPrompts.map((item) => (
                      <button
                        key={item.title}
                        type="button"
                        className="starter-card"
                        onClick={() => setDraftSeed(item.prompt)}
                      >
                        <div className="starter-card-head">
                          <Icon name={item.icon} size={15} />
                          {item.title}
                        </div>
                        <span>{item.summary}</span>
                      </button>
                    ))}
                  </div>
                </>
              )}
            </div>
          ) : (
            <div className="history">
              {events.length > count && (
                <button
                  className="secondary"
                  onClick={() => {
                    follow.current = false;
                    setCount((v) => v + 80);
                  }}
                >
                  Show earlier messages
                </button>
              )}
              {shown.map((event) => {
                const turn = anchored.get(event.id);
                if (!turn && event.role === "assistant" && !event.call && event.modality !== "TOOL" && !event.source_session_id)
                  return null;
                const control =
                  !archived &&
                  session.lineage_revision != null &&
                  (event.role === "user" || event.role === "assistant") &&
                  event.modality !== "TOOL" &&
                  event.modality !== "COMPACTION_SUMMARY";
                return (
                  <div className="turn-block" key={event.id}>
                    {turn ? (
                      <RichResponse turn={turn} session={session.id} agent={assistant} onCanvas={changeCanvas} />
                    ) : (
                      <HistoryLine event={event} session={session.id} agent={assistant} projectedTools={projectedTools} />
                    )}
                    {control && (
                      <div className="turn-controls">
                        <button className="text-btn" onClick={() => setTimeline({ seq: event.seq_no, kind: "fork" })}>
                          Fork from here
                        </button>
                        <button className="text-btn" onClick={() => setTimeline({ seq: event.seq_no, kind: "rewind" })}>
                          Rewind to here
                        </button>
                      </div>
                    )}
                  </div>
                );
              })}
              {unanchored.map((turn) => (
                <RichResponse key={turn.id} turn={turn} session={session.id} agent={assistant} onCanvas={changeCanvas} />
              ))}
              {active && prompt && (
                <InteractionCard
                  key={prompt.interaction_id}
                  run={active.id}
                  prompt={prompt}
                  onChange={() => {
                    thread.refresh();
                    onRefresh();
                  }}
                />
              )}
            </div>
          )}
        </div>

        <div className="stage-bottom">
          {(error || thread.error) && (
            <p role="alert" className="error">
              {error || thread.error}
            </p>
          )}
          <TurnQueue session={session.id} items={thread.queue} canSteer={canSteer} onChange={thread.refresh} />
          {latest && (
            <RunStatus
              key={latest.id}
              queued={thread.queue.length}
              run={latest}
              recoveryEpoch={thread.recovery?.run === latest.id ? thread.recovery.epoch : undefined}
              onChange={() => {
                thread.refresh();
                onRefresh();
              }}
            />
          )}
          {archived ? (
            <p className="muted">Archived session</p>
          ) : (
            <Composer
              session={session.id}
              agent={agent}
              primary={primary}
              active={!!active}
              canSteer={canSteer}
              draftSeed={draftSeed}
              onSeedConsumed={() => setDraftSeed("")}
              onSent={() => {
                follow.current = true;
                thread.refresh();
                onRefresh();
              }}
            />
          )}
        </div>

        {devices && (
          <EdgeDevices
            session={session.id}
            title={session.title || assistant}
            allowAttach={allowEdge && !archived}
            onClose={() => setDevices(false)}
          />
        )}
        {timeline && (
          <TimelineDialog
            key={timeline.kind + timeline.seq}
            session={session}
            {...timeline}
            onClose={() => setTimeline(null)}
            onSession={(s) => {
              setTimeline(null);
              onSession(s);
            }}
          />
        )}
        <dialog ref={archiveDialog}>
          <h2>Archive this task?</h2>
          <p>The conversation will be kept in your task history.</p>
          <div className="actions">
            <button className="secondary" onClick={() => archiveDialog.current?.close()}>
              Keep task
            </button>
            <button className="primary" disabled={busy} onClick={() => void archive()}>
              Archive task
            </button>
          </div>
        </dialog>
      </main>
      {canvas && (
        <CanvasDrawer
          key={canvas.id}
          session={session.id}
          link={canvas}
          hint={thread.canvases.get(canvas.id)?.revision || 0}
          active={!!active}
          archived={archived}
          onClose={() => changeCanvas(null)}
          onDirty={setCanvasDirty}
          onSent={() => {
            thread.refresh();
            onRefresh();
          }}
        />
      )}
      {allowComputer && computer && (
        <ComputerDrawer
          sessionId={session.id}
          onClose={() => setComputer(false)}
          logs={[...historicalActions, ...liveActions].slice(-64)}
        />
      )}
    </div>
  );
}
