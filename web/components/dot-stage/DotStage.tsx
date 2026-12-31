"use client";

import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { api, errorMessage, hasLogin, sessionList, type Me, type Session } from "../../lib/gateway";
import { agentName, defaultAgent, openAgentSession, type AgentBinding, type AgentDefinition } from "../../lib/agents";
import { AgentHub } from "../agent-hub/AgentHub";
import { SessionDock } from "../subsession-dock/SessionDock";
import { VoiceStudio } from "../call-overlay/VoiceStudio";
import { ComputerWorkspace } from "../computer-viewport/ComputerWorkspace";
import { Brand } from "../workbench/Symbol";
import { Login } from "../workbench/Login";
import { Thread } from "../workbench/Thread";
import { PulseInbox, type InboxLauncher } from "../workbench/PulseInbox";
import { Fleet } from "../workbench/Fleet";
import { CommandPalette, type PaletteAction } from "../workbench/CommandPalette";
import { useTheme } from "../workbench/ThemeToggle";
import { workspaceViews, type WorkspaceView } from "../workbench/workspaceViews";
import { MemoryStudio } from "../memory/MemoryStudio";
import { ConnectionsHub } from "../connections/ConnectionsHub";
import { AutomationsHub } from "../automations/AutomationsHub";
import { SettingsHub } from "../settings/SettingsHub";

const topViews = ["chat", "mission", "voice", "computer", "hub", "evolution", ...workspaceViews.map(({ id }) => id)] as const;
type TopView = (typeof topViews)[number];

function readView(): TopView {
  const name = new URLSearchParams(window.location.search).get("view");
  return topViews.find((view) => view === name) ?? "chat";
}

function writeView(view: TopView, replace = false) {
  const url = new URL(window.location.href);
  if (view === "chat") url.searchParams.delete("view");
  else url.searchParams.set("view", view);
  if (url.href === window.location.href) return;
  if (replace) window.history.replaceState(null, "", url);
  else window.history.pushState(null, "", url);
}

export function DotStage() {
  const [me, setMe] = useState<Me | null>(null);
  const [selected, setSelected] = useState<Session | null>(null);
  const [initialEvent, setInitialEvent] = useState<{ session: string; seq: number; run?: string }>();
  const [tasks, setTasks] = useState<Session[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [dock, setDock] = useState(false);
  const [rail, setRail] = useState(false);
  useEffect(() => {
    try { setRail(localStorage.getItem("lampos.rail") === "compact"); } catch {}
    const mobile = matchMedia("(max-width: 820px)");
    const close = () => setDock(false);
    mobile.addEventListener("change", close);
    return () => mobile.removeEventListener("change", close);
  }, []);
  function resizeDock(compact: boolean) {
    setRail(compact);
    try { localStorage.setItem("lampos.rail", compact ? "compact" : "full"); } catch {}
  }
  const [view, setView] = useState<TopView>("chat");
  const [hubTarget, setHubTarget] = useState<string>(defaultAgent);
  const [opening, setOpening] = useState("");
  const [palette, setPalette] = useState(false);
  const [inbox, setInbox] = useState<InboxLauncher | null>(null);
  const personal = !!me && !!selected && !me.user.tenant_id.startsWith("app.") &&
    !me.primary_session.app_id && !selected.app_id && !opening;
  const openInbox = useCallback(() => {
    setDock(false);
    inbox?.openGlobal();
  }, [inbox]);
  const [agents, setAgents] = useState<AgentDefinition[]>([]);
  const [bindings, setBindings] = useState<AgentBinding[]>([]);
  const [catalogError, setCatalogError] = useState("");
  const { theme, toggle: toggleTheme } = useTheme();
  const navigation = useRef<AbortController | null>(null);
  const catalogRequest = useRef(0);
  const dirtyCanvas = useRef(false);
  const setCanvasDirty = useCallback((value: boolean) => {
    dirtyCanvas.current = value;
  }, []);
  const leaveEditor = useCallback(
    () => !dirtyCanvas.current || window.confirm("Discard unsaved canvas changes?"),
    [],
  );
  const pending = useRef<AbortController | null>(null);
  const boot = useRef<AbortController | null>(null);

  const load = useCallback(async () => {
    boot.current?.abort();
    const abort = new AbortController();
    boot.current = abort;
    setLoading(true);
    setError("");
    try {
      if (hasLogin()) {
        const owner = await api<Me>("/me", { signal: abort.signal });
        let home = owner.primary_session;
        const binding = owner.lumi_home;
        if (binding?.primary_session_id) {
          const room = await api<Session>("/sessions/" + encodeURIComponent(binding.primary_session_id), { signal: abort.signal });
          if (room.id !== binding.primary_session_id || room.agent_id !== binding.agent_id ||
              room.dot_id !== owner.dot.id || room.kind !== "PRIMARY_DOT" || room.status !== "ACTIVE" || room.app_id) {
            throw new Error("The companion session does not match your account.");
          }
          home = room;
        }
        if (!abort.signal.aborted) {
          setMe(owner);
          setSelected(home);
        }
      }
    } catch (e) {
      if (!abort.signal.aborted) setError(errorMessage(e));
    } finally {
      if (!abort.signal.aborted) setLoading(false);
    }
  }, []);

  const refresh = useCallback(() => {
    pending.current?.abort();
    const abort = new AbortController();
    pending.current = abort;
    void sessionList(abort.signal)
      .then((result) => {
        if (!abort.signal.aborted) {
          setTasks(result);
          setError("");
        }
      })
      .catch((e) => {
        if (!abort.signal.aborted) setError(errorMessage(e));
      });
  }, []);

  const refreshAgents = useCallback(async (signal: AbortSignal) => {
    const request = ++catalogRequest.current;
    try {
      const [catalog, installed] = await Promise.all([
        api<AgentDefinition[]>("/agents", { signal }),
        api<AgentBinding[]>("/me/agents", { signal }),
      ]);
      if (!signal.aborted && request === catalogRequest.current) {
        setAgents(catalog.filter((d) => d.visibility !== "PUBLIC_PLATFORM" && !d.agent_id.startsWith("sys.")));
        setBindings(installed.filter((b) => !b.agent_id.startsWith("sys.")));
        setCatalogError("");
      }
    } catch (e) {
      if (!signal.aborted && request === catalogRequest.current) setCatalogError(errorMessage(e));
    }
  }, []);

  const activate = useCallback((session: Session, seq?: number, run?: string) => {
    navigation.current?.abort();
    setInitialEvent(seq ? { session: session.id, seq, run } : undefined);
    setView("chat");
    writeView("chat");
    setOpening("");
    setSelected(session);
    setDock(false);
  }, []);

  const choose = useCallback(
    (session: Session) => {
      if (session.id === selected?.id || leaveEditor()) activate(session);
    },
    [activate, leaveEditor, selected?.id],
  );

  const navigateView = useCallback(
    (next: Exclude<TopView, "chat">, targetAgent?: string) => {
      if (!leaveEditor()) return;
      navigation.current?.abort();
      setInitialEvent(undefined);
      setOpening("");
      if (targetAgent) setHubTarget(targetAgent);
      setView(next);
      writeView(next);
      setDock(false);
    },
    [leaveEditor],
  );
  const showWorkspace = useCallback((next: WorkspaceView) => navigateView(next), [navigateView]);

  useEffect(() => {
    const restore = () => {
      const next = readView();
      if (next === view) return;
      if (!leaveEditor()) {
        writeView(view, true);
        return;
      }
      navigation.current?.abort();
      setInitialEvent(undefined);
      setOpening("");
      setView(next);
      setDock(false);
    };
    window.addEventListener("popstate", restore);
    return () => window.removeEventListener("popstate", restore);
  }, [view, leaveEditor]);

  const showHub = useCallback(() => {
    navigateView("hub", selected?.agent_id || defaultAgent);
  }, [navigateView, selected?.agent_id]);

  const showEvolution = useCallback(() => {
    const owned = agents.find((a) => me && a.owner_user_id === me.user.id);
    navigateView("evolution", owned?.agent_id || selected?.agent_id || defaultAgent);
  }, [agents, me, navigateView, selected?.agent_id]);

  const openKnown = useCallback(
    async (session: Session) => {
      if (session.id !== selected?.id && !leaveEditor()) return;
      if (session.lineage_revision == null) {
        activate(session);
        return;
      }
      navigation.current?.abort();
      const c = new AbortController();
      navigation.current = c;
      setOpening(session.id === selected?.id ? "" : session.title || agentName(session.agent_id || defaultAgent));
      setDock(false);
      try {
        const fresh = await api<Session>("/sessions/" + encodeURIComponent(session.id), { signal: c.signal });
        if (fresh.id !== session.id) throw new Error("Unexpected session.");
        if (!c.signal.aborted) activate(fresh);
      } catch (e) {
        if (!c.signal.aborted) {
          setOpening("");
          setError(errorMessage(e));
        }
      }
    },
    [activate, leaveEditor, selected?.id],
  );

  async function switchAgent(agent: string) {
    if (!me) return;
    if (agent === defaultAgent) {
      void openKnown(me.primary_session);
      return;
    }
    if (selected?.agent_id === agent && selected.status !== "ARCHIVED") {
      void openKnown(selected);
      return;
    }
    const specialist = agents.some((d) => d.agent_id === agent && d.archetype === "TASK_SPECIALIST");
    const existing = specialist ? tasks.find((s) => s.agent_id === agent && s.status !== "ARCHIVED") : undefined;
    if (existing) {
      void openKnown(existing);
      return;
    }
    if (!leaveEditor()) return;
    navigation.current?.abort();
    const c = new AbortController();
    navigation.current = c;
    setOpening(agentName(agent));
    setView("chat");
    writeView("chat");
    setDock(false);
    try {
      const session = await openAgentSession(agent, "", c.signal);
      if (!c.signal.aborted) {
        activate(session);
        refresh();
      }
    } catch (e) {
      if (!c.signal.aborted) {
        setOpening("");
        setHubTarget(agent);
        setView("hub");
        writeView("hub");
        setCatalogError(errorMessage(e));
      }
    }
  }

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape" && !document.querySelector("dialog[open]")) setDock(false);
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        if (document.querySelector("dialog.pulse-inbox[open]")) return;
        setDock(false);
        setPalette((v) => !v);
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  useEffect(() => {
    const end = () => {
      pending.current?.abort();
      boot.current?.abort();
      navigation.current?.abort();
      ++catalogRequest.current;
      setView("chat");
      writeView("chat", true);
      setAgents([]);
      setBindings([]);
      setCatalogError("");
      setOpening("");
      setMe(null);
      setSelected(null);
      setInitialEvent(undefined);
      setTasks([]);
      setError("");
      setDock(false);
      setPalette(false);
      setInbox(null);
      setLoading(false);
    };
    setView(readView());
    window.addEventListener("lamp:signed-out", end);
    void load();
    return () => {
      pending.current?.abort();
      boot.current?.abort();
      navigation.current?.abort();
      window.removeEventListener("lamp:signed-out", end);
    };
  }, [load]);

  useEffect(() => {
    if (!me || view === "mission") return;
    refresh();
    const timer = setInterval(refresh, 6000);
    return () => {
      clearInterval(timer);
      pending.current?.abort();
    };
  }, [me, view, refresh]);

  const watchedID = !opening && view === "chat" && selected?.lineage_revision != null ? selected.id : "";
  useEffect(() => {
    if (!watchedID) return;
    const abort = new AbortController();
    let loadingSession = false;
    async function check() {
      if (loadingSession) return;
      loadingSession = true;
      try {
        const current = await api<Session>("/sessions/" + encodeURIComponent(watchedID), { signal: abort.signal });
        if (!abort.signal.aborted && current.id === watchedID)
          setSelected((prior) =>
            prior?.id === watchedID && (current.lineage_revision ?? 0) >= (prior.lineage_revision ?? 0)
              ? current
              : prior,
          );
      } catch (e) {
        if (!abort.signal.aborted) setError(errorMessage(e));
      } finally {
        loadingSession = false;
      }
    }
    const timer = setInterval(() => void check(), 5000);
    return () => {
      abort.abort();
      clearInterval(timer);
    };
  }, [watchedID]);

  useEffect(() => {
    if (!me) return;
    const c = new AbortController();
    void refreshAgents(c.signal);
    return () => c.abort();
  }, [me, refreshAgents]);

  const paletteActions = useMemo<PaletteAction[]>(() => {
    if (!me) return [];
    const base: PaletteAction[] = [
      {
        id: "lumi",
        label: "Lumi · Chat",
        hint: "Return to your primary conversation with Lumi",
        section: "Companion",
        icon: "dot",
        run: () => void openKnown(me.primary_session),
      },
      ...(personal && inbox ? [{
        id: "inbox",
        label: "Inbox & approvals",
        hint: "Review pending actions, personal briefings and calendar results",
        section: "Companion",
        icon: "inbox",
        run: openInbox,
      }] : []),
      {
        id: "voice",
        label: "Voice & Video Studio",
        hint: "Start full-duplex voice, video, or screen co-pilot calls",
        section: "Companion",
        icon: "headphones",
        run: () => navigateView("voice"),
      },
      {
        id: "computer",
        label: "Cloud Computer & Edge",
        hint: "Control your isolated cloud desktop and paired local devices",
        section: "Companion",
        icon: "desktop",
        run: () => navigateView("computer"),
      },
      {
        id: "hub",
        label: "Agent Hub",
        hint: "Manage blueprints, specialists, MCP/A2A, and plugins",
        section: "Platform",
        icon: "panes",
        run: showHub,
      },
      {
        id: "evolution",
        label: "Evolution Lab (RSI 2.0)",
        hint: "Inspect candidate diffs, Pareto Arena scores, and SPRT canaries",
        section: "Platform",
        icon: "flask",
        run: showEvolution,
      },
      {
        id: "mission",
        label: "Mission Control",
        hint: "Review pending approvals, active fleet, and OpenTelemetry traces",
        section: "Platform",
        icon: "wave",
        run: () => navigateView("mission"),
      },
      {
        id: "eval",
        label: "Evaluation Inspector",
        hint: "Open benchmark scorecards and regression gates",
        section: "Platform",
        icon: "stack",
        run: () => {
          window.location.href = "/eval";
        },
      },
      ...workspaceViews.map((item) => ({
        id: item.id,
        label: "title" in item ? item.title : item.label,
        hint: item.hint,
        section: "Workspace",
        icon: item.icon,
        run: () => showWorkspace(item.id),
      })),
      {
        id: "theme",
        label: theme === "dark" ? "Switch to Light Mode" : "Switch to Dark Mode",
        hint: "Toggle LampOS appearance",
        section: "Preferences",
        icon: theme === "dark" ? "sun" : "moon",
        run: toggleTheme,
      },
    ];
    for (const task of tasks.slice(0, 8)) {
      base.push({
        id: "task-" + task.id,
        label: task.title || "Delegated task",
        hint: agentName(task.agent_id || defaultAgent),
        section: "Task",
        icon: "folder",
        run: () => void openKnown(task),
      });
    }
    return base;
  }, [me, navigateView, openKnown, showEvolution, showHub, showWorkspace, tasks, theme, toggleTheme, personal, inbox, openInbox]);

  if (loading)
    return (
      <main className="loading">
        <Brand />
        <p>Opening workspace…</p>
      </main>
    );
  if (!me || !selected)
    return (
      <>
        {error && (
          <div className="boot-error" role="alert">
            {error} <button onClick={() => void load()}>Retry</button>
          </div>
        )}
        <Login onLogin={load} />
      </>
    );

  const pendingReviews = tasks.filter((task) => {
    const run = task.pending_approval_run || task.latest_run;
    return (
      task.status !== "ARCHIVED" &&
      run?.session_id === task.id &&
      (run.status === "WAITING_APPROVAL" || run.status === "WAITING_USER_INPUT")
    );
  });

  const isHub = view === "hub" || view === "evolution";
  const sessionKey = JSON.stringify([me.user.tenant_id, me.user.id, me.dot.id, selected.id, selected.lineage_revision ?? 0]);

  return (
    <div className="workbench">
      {dock && <button className="scrim" aria-label="Dismiss sessions" onClick={() => setDock(false)} />}
      <SessionDock
        key={view === "chat" ? selected.id : view}
        me={me}
        tasks={tasks}
        selected={view === "chat" && !opening ? selected : null}
        open={dock}
        compact={rail}
        onCompact={resizeDock}
        onClose={() => setDock(false)}
        mission={view === "mission"}
        voice={view === "voice"}
        computer={view === "computer"}
        hub={isHub}
        evolution={view === "evolution"}
        activeView={view}
        pendingCount={pendingReviews.length}
        onMission={() => navigateView("mission")}
        onVoice={() => navigateView("voice")}
        onComputer={() => navigateView("computer")}
        onHub={showHub}
        onEvolution={showEvolution}
        onWorkspace={showWorkspace}
        bindings={bindings}
        definitions={agents}
        onAgent={switchAgent}
        onInbox={personal && inbox ? openInbox : undefined}
        onLumi={() => {
          const id = me.lumi_home?.agent_id;
          if (id && bindings.some(b => b.agent_id === id)) void switchAgent(id);
          else if (id) navigateView("hub", id);
        }}
        onSelect={(s) => void openKnown(s)}
        onRefresh={refresh}
        onPalette={() => { setDock(false); setPalette(true); }}
      />
      <div className="work-area" inert={dock}>
        {error && (
          <p className="error" role="alert" style={{ padding: "8px 18px" }}>
            {error}{" "}
            <button className="text-btn" onClick={refresh}>
              Retry
            </button>
          </p>
        )}
        {isHub && catalogError && (
          <p className="boot-error" role="alert">
            {catalogError}{" "}
            <button
              onClick={() => {
                navigation.current?.abort();
                const c = new AbortController();
                navigation.current = c;
                void refreshAgents(c.signal);
              }}
            >
              Retry catalog
            </button>
          </p>
        )}

        {view === "mission" ? (
          <Fleet onSession={choose} onDock={() => setDock(true)} />
        ) : view === "voice" ? (
          <VoiceStudio
            key={JSON.stringify([me.user.tenant_id, me.user.id, me.primary_session.id])}
            me={me}
            taskRooms={personal ? [selected, ...tasks] : undefined}
            onOpenTask={activate}
            onDock={() => setDock(true)}
            onOpenChat={() => void openKnown(me.primary_session)}
            onRefresh={refresh}
          />
        ) : view === "computer" ? (
          <ComputerWorkspace
            me={me}
            onDock={() => setDock(true)}
            onOpenChat={() => void openKnown(me.primary_session)}
          />
        ) : view === "memory" ? (
          <MemoryStudio bindings={bindings} definitions={agents} onDock={() => setDock(true)} onInspect={activate} />
        ) : view === "connections" ? (
          <ConnectionsHub userId={me.user.id} definitions={agents} onDock={() => setDock(true)}
            personal={!me.primary_session.app_id && !me.user.tenant_id.startsWith("app.")} />
        ) : view === "automations" ? (
          <AutomationsHub me={me} bindings={bindings} onDock={() => setDock(true)} />
        ) : view === "settings" ? (
          <SettingsHub me={me} bindings={bindings} definitions={agents} onDock={() => setDock(true)} />
        ) : isHub ? (
          <AgentHub
            key={hubTarget + "/" + view}
            definitions={agents}
            bindings={bindings}
            initialID={hubTarget}
            initialPanel={view === "evolution" ? "evolution" : "blueprint"}
            user={me.user.id}
            refresh={refreshAgents}
            onSession={(s) => {
              choose(s);
              refresh();
            }}
            onDock={() => setDock(true)}
          />
        ) : (
          <>
            {opening && (
              <main className="loading" role="status">
                <p>Opening {opening}…</p>
              </main>
            )}
            <div style={{ display: opening ? "none" : "contents" }} inert={!!opening}>
              {selected.id === me.primary_session.id && pendingReviews.length > 0 && (
                <div className="review-notice">
                  <span>
                    {pendingReviews.length === 1 ? (
                      <>
                        <strong>{pendingReviews[0].title || "Delegated task"}</strong> needs your input.
                      </>
                    ) : (
                      <>
                        <strong>{pendingReviews.length} tasks</strong> need your input.
                      </>
                    )}
                  </span>
                  <button className="text-btn" onClick={() => void openKnown(pendingReviews[0])}>
                    Review task
                  </button>
                </div>
              )}
              <Thread
                loopback={me.loopback_chat}
                key={sessionKey}
                inboxRef={personal ? setInbox : undefined}
                viewer={me}
                session={selected}
                initialEvent={initialEvent?.session === selected.id ? initialEvent : undefined}
                branches={[me.primary_session, ...tasks]}
                onCanvasDirty={setCanvasDirty}
                onSession={(s) => {
                  if (!opening) {
                    choose(s);
                    refresh();
                  }
                }}
                onDock={() => setDock(true)}
                onRefresh={refresh}
                onOpenVoiceStudio={() => navigateView("voice")}
                onOpenComputerWorkspace={() => navigateView("computer")}
                onOpenAutomations={() => navigateView("automations")}
                onArchive={() => {
                  refresh();
                  void openKnown(me.primary_session);
                }}
              />
            </div>
          </>
        )}
      </div>
      {personal && view !== "chat" && <PulseInbox
        key={sessionKey + view}
        ref={setInbox}
        onManage={() => navigateView("automations")}
        onSession={choose}
        onApproved={refresh}
      />}
      <CommandPalette open={palette} onClose={() => setPalette(false)} actions={paletteActions} />
    </div>
  );
}
