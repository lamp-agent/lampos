"use client";

import { useEffect, useRef, useState } from "react";
import { api, errorMessage, isActive, jsonBody, runLabel, signOut, type Me, type Session } from "../../lib/gateway";
import { Brand, Icon } from "../workbench/Symbol";
import { ThemeToggle } from "../workbench/ThemeToggle";
import { workspaceViews, type WorkspaceView } from "../workbench/workspaceViews";
import { agentName, defaultAgent, openAgentSession, type AgentBinding, type AgentDefinition } from "../../lib/agents";

export function SessionDock({
  me,
  tasks,
  selected,
  onSelect,
  onRefresh,
  open,
  onClose,
  bindings,
  definitions,
  hub,
  evolution,
  voice,
  computer,
  mission,
  activeView,
  pendingCount,
  onHub,
  onEvolution,
  onVoice,
  onComputer,
  onMission,
  onWorkspace,
  onAgent,
  onPalette,
}: {
  me: Me;
  tasks: Session[];
  selected: Session | null;
  onSelect: (s: Session) => void;
  onRefresh: () => void;
  open: boolean;
  onClose: () => void;
  bindings: AgentBinding[];
  definitions: AgentDefinition[];
  hub: boolean;
  evolution: boolean;
  voice: boolean;
  computer: boolean;
  mission: boolean;
  activeView: string;
  pendingCount: number;
  onHub: () => void;
  onEvolution: () => void;
  onVoice: () => void;
  onComputer: () => void;
  onMission: () => void;
  onWorkspace: (view: WorkspaceView) => void;
  onAgent: (id: string) => void;
  onPalette: () => void;
}) {
  const [create, setCreate] = useState(false);
  const [title, setTitle] = useState("");
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const [stopping, setStopping] = useState("");
  const field = useRef<HTMLInputElement>(null);
  const owner = useRef<AbortController | null>(null);
  useEffect(() => {
    const c = new AbortController();
    owner.current = c;
    return () => c.abort();
  }, []);
  const currentAgent = selected?.agent_id || defaultAgent;
  const specialist = definitions.some((d) => d.agent_id === currentAgent && d.archetype === "TASK_SPECIALIST");
  useEffect(() => {
    if (create) field.current?.focus();
  }, [create]);

  async function submit() {
    if (!title.trim() || busy) return;
    setBusy(true);
    setError("");
    const signal = owner.current?.signal;
    try {
      const task = specialist
        ? await openAgentSession(currentAgent, title.trim(), signal)
        : await api<Session>("/subsessions", { ...jsonBody({ title: title.trim() }), signal });
      if (signal?.aborted) return;
      setTitle("");
      setCreate(false);
      onRefresh();
      onSelect(task);
    } catch (e) {
      if (!signal?.aborted) setError(errorMessage(e));
    } finally {
      if (!signal?.aborted) setBusy(false);
    }
  }

  async function stop(id: string) {
    setStopping(id);
    setError("");
    try {
      await api("/runs/" + encodeURIComponent(id) + "/cancel", { method: "POST" });
      onRefresh();
    } catch (e) {
      setError(errorMessage(e));
    } finally {
      setStopping("");
    }
  }

  return (
    <aside className={"dock" + (open ? " open" : "")} aria-label="Session dock">
      <div className="dock-brand">
        <Brand />
        <button className="icon-btn mobile-only" aria-label="Close sessions" onClick={onClose}>
          <Icon name="close" />
        </button>
      </div>

      <button type="button" className="dock-search-btn" onClick={onPalette} aria-label="Open command palette">
        <Icon name="search" size={14} />
        <span>Quick jump…</span>
        <kbd className="kbd">⌘K</kbd>
      </button>

      <div className="dock-section">
        <div className="mini-label">Companion</div>
        <button
          className={"nav-item" + (selected?.id === me.primary_session.id ? " selected" : "")}
          onClick={() => onSelect(me.primary_session)}
        >
          <Icon name="dot" size={16} />
          <span>Lumi</span>
        </button>
        <button className={"nav-item" + (voice ? " selected" : "")} onClick={onVoice}>
          <Icon name="headphones" size={16} />
          <span>Voice Studio</span>
        </button>
        <button className={"nav-item" + (computer ? " selected" : "")} onClick={onComputer}>
          <Icon name="desktop" size={16} />
          <span>Cloud Computer</span>
        </button>
      </div>

      <div className="dock-section">
        <div className="mini-label">Platform</div>
        <button className={"nav-item" + (hub && !evolution ? " selected" : "")} onClick={onHub}>
          <Icon name="panes" size={16} />
          <span>Agent Hub</span>
        </button>
        <button className={"nav-item" + (evolution ? " selected" : "")} onClick={onEvolution}>
          <Icon name="flask" size={16} />
          <span>Evolution Lab</span>
        </button>
        <button className={"nav-item" + (mission ? " selected" : "")} onClick={onMission}>
          <Icon name="wave" size={16} />
          <span>Mission Control</span>
          {pendingCount > 0 && <span className="nav-badge">{pendingCount}</span>}
        </button>
        <a className="nav-item" href="/eval">
          <Icon name="stack" size={16} />
          <span>Evaluations</span>
        </a>
      </div>

      <nav className="dock-section" aria-label="Workspace">
        <div className="mini-label">Workspace</div>
        {workspaceViews.map(({ id, label, icon }) => (
          <button
            key={id}
            type="button"
            className={"nav-item" + (activeView === id ? " selected" : "")}
            aria-current={activeView === id ? "page" : undefined}
            onClick={() => onWorkspace(id)}
          >
            <Icon name={icon} size={16} />
            <span>{label}</span>
          </button>
        ))}
      </nav>

      {bindings.some((b) => b.agent_id !== defaultAgent) && (
        <section className="dock-section installed-nav" aria-label="Installed agents">
          <h2 className="mini-label">Installed agents</h2>
          {bindings
            .filter((b) => b.agent_id !== defaultAgent)
            .map((binding) => (
              <button
                key={binding.agent_id}
                className={"nav-item" + (selected?.agent_id === binding.agent_id ? " selected" : "")}
                onClick={() => onAgent(binding.agent_id)}
              >
                <Icon name="stack" size={15} />
                <span>{agentName(binding.agent_id)}</span>
              </button>
            ))}
        </section>
      )}

      <div className="task-list">
        <div className="section-head">
          <h2 className="mini-label">Task sessions</h2>
          {(currentAgent === defaultAgent || specialist) && (
            <button
              className="icon-btn"
              aria-label="New task session"
              title="New task session"
              onClick={() => setCreate(!create)}
            >
              <Icon name="plus" size={15} />
            </button>
          )}
        </div>
        {create && (
          <form
            className="create-task"
            onSubmit={(e) => {
              e.preventDefault();
              void submit();
            }}
          >
            <input
              aria-label="Task title"
              ref={field}
              placeholder="Task title"
              maxLength={200}
              required
              value={title}
              onChange={(e) => setTitle(e.target.value)}
            />
            <button className="secondary" disabled={!title.trim() || busy}>
              Create task
            </button>
          </form>
        )}
        {error && (
          <p role="alert" className="error">
            {error}
          </p>
        )}
        {!tasks.length && !create && <p className="muted dock-empty">No task sessions yet.</p>}
        {tasks.map((task) => {
          const candidate = task.pending_approval_run || task.latest_run;
          const run = candidate?.session_id === task.id ? candidate : undefined;
          return (
            <div className="nav-row" key={task.id}>
              <button
                className={"nav-item" + (selected?.id === task.id ? " selected" : "")}
                onClick={() => onSelect(task)}
              >
                <Icon name="folder" size={15} />
                <span>
                  <strong>{task.title || "Delegated task"}</strong>
                  {task.agent_id && task.agent_id !== defaultAgent && (
                    <span className="agent-identity">
                      {agentName(task.agent_id)} · v{task.agent_version}
                    </span>
                  )}
                  {run && <small>{runLabel(run)}</small>}
                  {task.status === "ARCHIVED" && <small>Archived</small>}
                </span>
              </button>
              {run && isActive(run) && (
                <button
                  className="icon-btn"
                  disabled={Boolean(stopping)}
                  aria-label={"Stop " + (task.title || "delegated task")}
                  onClick={() => void stop(run.id)}
                >
                  <Icon name="stop" size={13} />
                </button>
              )}
            </div>
          );
        })}
      </div>

      <div className="dock-footer">
        <span className="avatar">{me.user.id.slice(0, 1).toUpperCase()}</span>
        <span className="account" title={me.user.id}>{me.user.id}</span>
        <ThemeToggle compact />
        <button className="icon-btn" title="Sign out" aria-label="Sign out" onClick={signOut}>
          <Icon name="exit" size={16} />
        </button>
      </div>
    </aside>
  );
}
