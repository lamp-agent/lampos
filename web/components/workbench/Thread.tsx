"use client";

import { useEffect, useRef, useState, type Ref } from "react";
import { api, errorMessage, isActive, type HistoryEvent, type Me, type Session } from "../../lib/gateway";
import { feedbackRun, joinMessages, joinReceipts } from "../../lib/im";
import { agentName, agentPath, defaultAgent, edgeWorkspaceTools, type AgentSnapshot } from "../../lib/agents";
import { RunStatus } from "./RunStatus";
import { RichResponse } from "./RichResponse";
import { TurnQueue } from "./TurnQueue";
import { interactionKey, InteractionCard } from "./InteractionCard";
import { CallControls } from "../call-overlay/CallControls";
import { CallMedia } from "../call-overlay/CallMedia";
import { ComputerDrawer } from "../computer-viewport/ComputerDrawer";
import { EdgeDevices } from "../computer-viewport/EdgeDevices";
import { TimelineDialog, BranchSwitcher, recentOperation, type TimelineChoice } from "./Timeline";
import { Composer } from "./Composer";
import { PulseInbox, type InboxLauncher } from "./PulseInbox";
import { ReplyFeedback } from "./ReplyFeedback";
import { LumiField } from "../lumi/LumiField";
import { Icon } from "./Symbol";
import { useConversation } from "./useConversation";
import { CanvasDrawer } from "./CanvasDrawer";
import type { CanvasLink } from "../../lib/canvas";

const starterPrompts = [
  { icon: "clock", title: "Plan my day", prompt: "Help me plan my day. Ask what is on my schedule and what needs to get done, then suggest a realistic timeline." },
  { icon: "stack", title: "Compare options", prompt: "Help me make a decision. Ask about the options and my priorities, then compare the trade-offs in a table." },
  { icon: "sparkles", title: "Start a draft", prompt: "Help me turn rough notes into a first draft. Ask who I am writing for and what I want them to take away." },
  { icon: "terminal", title: "Build a prototype", prompt: "Help me prototype an idea. Ask about the user and the key interaction, then sketch the simplest working version." },
];

function HistoryLine({
  event,
  session,
  agent,
  calls = [],
}: {
  event: HistoryEvent;
  session: string;
  agent: string;
  calls?: { ID: string; Name: string }[];
}) {
  if (event.modality === "TOOL") {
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
        {event.personal_pulse && <span className="turn-source"><Icon name="clock" size={12} /> Pulse</span>}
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
  loopback = false,
  initialEvent,
  viewer,
  session,
  branches,
  onSession,
  onRefresh,
  onArchive,
  onDock,
  onCanvasDirty,
  onOpenVoiceStudio,
  onOpenComputerWorkspace,
  onOpenAutomations,
  inboxRef,
}: {
  loopback?: boolean;
  initialEvent?: { seq: number; run?: string };
  viewer: Pick<Me, "user" | "dot">;
  session: Session;
  branches: Session[];
  onSession: (s: Session) => void;
  onRefresh: () => void;
  onArchive: () => void;
  onDock: () => void;
  onCanvasDirty: (value: boolean) => void;
  onOpenVoiceStudio?: () => void;
  onOpenComputerWorkspace?: () => void;
  onOpenAutomations: () => void;
  inboxRef?: Ref<InboxLauncher>;
}) {
  const thread = useConversation(session.id, onRefresh, session.lineage_revision, onSession, session.active_head_seq_no);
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
  const demoReady = loopback && ["canvas_create", "plan_write", "plan_update"].every(
    name => blueprint?.version.tool_policy?.allowed_tools?.includes(name),
  );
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
  const revised =
    (session.lineage_revision ?? 0) > 0 ||
    !!session.forked_from_session_id ||
    (session.active_head_seq_no ?? 0) < (session.last_seq_no ?? 0);
  const activeRuns = new Set(thread.runs.filter(isActive).map((run) => run.id));
  const { anchored, unanchored } = joinMessages(thread.events, thread.turns, revised, activeRuns);
  const { receipts, logs } = joinReceipts(session.id, thread.events, anchored, unanchored);
  const events = thread.events.filter(e => e.modality === "TOOL"
    ? receipts.has(e.id)
    : e.role === "user" || (e.role === "assistant" && (anchored.has(e.id) || e.call || e.text || e.media?.length)));
  const shown = events.slice(-count);
  const updates = events.filter(e => e.personal_pulse && e.role === "assistant" && e.text).reverse();
  const [located, setLocated] = useState("");
  const target = useRef<HTMLDivElement>(null);
  const pendingEvent = useRef(initialEvent);
  useEffect(() => {
    const wanted = pendingEvent.current;
    if (!wanted || thread.blocked) return;
    const index = events.findIndex(event => event.seq_no === wanted.seq &&
      (!wanted.run || (event.role === "assistant" && event.run_id === wanted.run)) &&
      (!event.source_session_id || event.source_session_id === session.id));
    if (index === -1) return;
    pendingEvent.current = undefined;
    follow.current = false;
    setCount(n => Math.max(n, events.length - index));
    setLocated(events[index].id);
  }, [events, session.id, thread.blocked]);
  useEffect(() => {
    if (!located) return;
    target.current?.scrollIntoView({ block: "center", behavior: "instant" });
    target.current?.focus({ preventScroll: true });
    const timer = setTimeout(() => setLocated(""), 2400);
    return () => clearTimeout(timer);
  }, [located]);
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

  if (thread.blocked) return (
    <div className="workspace-body">
      <main className="stage">
        <header className="stage-header">
          <button className="icon-btn mobile-only" aria-label="Open sessions" onClick={onDock}><Icon name="panes" /></button>
          <h1>Conversation unavailable</h1>
        </header>
        <div className="empty-conversation">
          <p role="alert">{thread.error}</p>
          <button className="secondary" onClick={thread.retry}>Try again</button>
        </div>
      </main>
    </div>
  );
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
            <span title={thread.connection} role="status" className={"connection" + (thread.connection === "Live" ? " online" : "")}>{thread.connection}</span>
            {!dot && (
              <span className="agent-identity">
                {assistant} · v{blueprint?.version.version || session.agent_version}
              </span>
            )}
          </div>
          <div className="spacer" />
          {inboxRef && !session.app_id && <PulseInbox
            ref={inboxRef}
            conversation={{
              items: updates,
              onLocate: id => {
                follow.current = false;
                setCount(n => Math.max(n, events.length - events.findIndex(event => event.id === id)));
                setLocated(id);
              },
            }}
            onManage={onOpenAutomations}
            onSession={onSession}
            onApproved={sessionID => {
              if (session.id === sessionID) thread.refresh();
              onRefresh();
            }}
          />}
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
              aria-label="Computer"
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
              <LumiField compact />
              <h2>{demoReady && dot && primary ? <>Try a <em>launch plan.</em></> : primary ? <>What’s on your <em>mind?</em></> : "Start this task"}</h2>
              {loopback ? (
                <div className="demo-guide">
                  <p>{dot && primary && demoReady
                    ? "Choose an audience and edit a launch brief in Canvas. The demo runs locally and publishes nothing."
                    : "This workspace uses a local test model that echoes your messages."}</p>
                  <div className="starter-actions">
                    {dot && primary && demoReady && (
                      <button type="button" className="primary" onClick={() => setDraftSeed("/demo launch")}>
                        <Icon name="sparkles" size={15} /> Prepare demo
                      </button>
                    )}
                    {dot && primary && onOpenVoiceStudio && (
                      <button type="button" className="starter-pill" onClick={onOpenVoiceStudio}>
                        <Icon name="headphones" size={14} /> Voice &amp; video
                      </button>
                    )}
                  </div>
                </div>
              ) : (
                <p>{primary && dot
                  ? "Talk it through with Lumi or start with an idea."
                  : "Tell your agent what you want to accomplish."}</p>
              )}
              {!loopback && primary && dot && (
                <>
                  <div className="starter-actions">
                    {onOpenVoiceStudio && (
                      <button type="button" className="starter-pill" onClick={onOpenVoiceStudio}>
                        <Icon name="headphones" size={14} /> Voice &amp; video
                      </button>
                    )}
                    {onOpenComputerWorkspace && (
                      <button type="button" className="starter-pill" onClick={onOpenComputerWorkspace}>
                        <Icon name="desktop" size={14} /> Cloud computer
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
                        <Icon name="arrow" size={14} />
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
                const reportRun = feedbackRun(viewer, session, event);
                const control =
                  !archived &&
                  session.lineage_revision != null &&
                  (event.role === "user" || event.role === "assistant") &&
                  event.modality !== "TOOL" &&
                  event.modality !== "COMPACTION_SUMMARY";
                return (
                  <div className={"turn-block" + (event.id === located ? " located" : "")} key={event.message_id ?? event.id}
                    ref={event.id === located ? target : undefined} tabIndex={event.personal_pulse || event.id === located ? -1 : undefined}>
                    {turn ? (
                      <RichResponse turn={turn} fallbackText={event.text} session={session.id} agent={assistant} onCanvas={changeCanvas} />
                    ) : (
                      <HistoryLine event={event} session={session.id} agent={assistant} calls={receipts.get(event.id)} />
                    )}
                    {(control || reportRun) && (
                      <div className={"turn-controls" + (reportRun ? " with-feedback" : "")}>
                        {reportRun && <ReplyFeedback key={reportRun} run={reportRun} />}
                        {control && <>
                          <button className="text-btn" onClick={() => setTimeline({ seq: event.seq_no, kind: "fork" })}>
                            Fork from here
                          </button>
                          <button className="text-btn" onClick={() => setTimeline({ seq: event.seq_no, kind: "rewind" })}>
                            Rewind to here
                          </button>
                        </>}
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
                  key={interactionKey(active.id, prompt)}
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
              recovery={thread.turns.get(latest.id)?.recovery}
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
              loopback={loopback}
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
          logs={logs}
        />
      )}
    </div>
  );
}
