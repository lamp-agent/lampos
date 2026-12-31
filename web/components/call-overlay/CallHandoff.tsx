"use client";

import { useEffect, useRef, useState } from "react";
import { agentName } from "../../lib/agents";
import { GatewayError, type Session } from "../../lib/gateway";
import { validFile, validTask, type CallReceipt, type CallReview, type CallTask } from "../../lib/call-handoff";
import { confirmTask, currentMount, previewTask, readTask, verifyRoom, type Source, type Mount } from "./callTasks";

type Translate = (english: string, chinese: string) => string;
type Accepted = { row: CallReceipt; room: Session };
type Open = (room: Session, seq?: number) => void;

export function CallHandoff({ me, source, event, targets, zh, hint, onClose, onOpen, onRun }: Source & {
  targets: Session[]; zh: boolean; hint?: string;
  onClose: () => void; onOpen: Open; onRun: (id: string) => void;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  const [accepted, setAccepted] = useState<Accepted>();
  const [confirming, setConfirming] = useState(false);
  const id = accepted?.row.run_id || hint;
  const t: Translate = (en, cn) => zh ? cn : en;
  useEffect(() => {
    const node = dialog.current!;
    node.showModal();
    return () => node.close();
  }, []);
  return (
    <dialog ref={dialog} className="call-task" aria-labelledby="call-task-title" lang={zh ? "zh-CN" : "en"}
      onCancel={e => { e.preventDefault(); if (!confirming) onClose(); }}>
      <header>
        <h2 id="call-task-title">{t("Task from a saved call", "通话任务")}</h2>
        <button type="button" className="text-btn" onClick={onClose} disabled={confirming}>{t("Close", "关闭")}</button>
      </header>
      <div className="call-task-body">
        <section>
          <h3>{t("Saved transcript", "已保存的通话转录")} · {event.modality === "VIDEO_CALL" ? t("Video", "视频") : t("Voice", "语音")} · #{event.seq_no}</h3>
          <blockquote dir="auto">{event.text}</blockquote>
        </section>
        {id ? (
          <TaskProgress me={me} source={source} event={event} id={id} initial={accepted} t={t} onOpen={onOpen}
            onForget={() => { setAccepted(undefined); onRun(""); }} />
        ) : (
          <TaskEditor me={me} source={source} event={event} targets={targets} t={t} lock={setConfirming}
            onAccepted={value => { setAccepted(value); onRun(value.row.run_id); }} />
        )}
      </div>
    </dialog>
  );
}

function roomName(room: Session, t: Translate) {
  return room.title || (room.kind === "PRIMARY_DOT" ? t("Main chat", "主会话") : t("Task", "任务"));
}

function TaskEditor({ me, source, event, targets, t, lock, onAccepted }: Source & {
  targets: Session[]; t: Translate; lock: (busy: boolean) => void; onAccepted: (value: Accepted) => void;
}) {
  const [id, setID] = useState(targets[0]?.id);
  const candidate = targets.find(room => room.id === id);
  const [room, setRoom] = useState<Session>();
  const [text, setText] = useState("");
  const [mount, setMount] = useState<Mount>();
  const [read, setRead] = useState(false);
  const [path, setPath] = useState("");
  const [proof, setProof] = useState<CallReview>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const request = useRef<AbortController | null>(null);
  const field = useRef<HTMLTextAreaElement>(null);

  useEffect(() => {
    const controller = new AbortController();
    const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(15000)]);
    setRoom(undefined); setProof(undefined); setError("");
    setMount(undefined); setRead(false); setPath("");
    if (candidate) {
      void verifyRoom(me, candidate, signal).then(async fresh => {
        if (signal.aborted) return;
        if (fresh.active_head_seq_no !== fresh.last_seq_no) throw Error("Session changed.");
        setRoom(fresh);
        // Unavailable device information cannot widen a text-only request.
        const bound = await currentMount(fresh.id, signal).catch(() => undefined);
        if (!signal.aborted) setMount(bound);
      }).catch(() => {
        if (!controller.signal.aborted) setError(t("Reopen the call to check access to this chat.", "请重新打开通话记录，检查目标会话权限。"));
      });
    }
    return () => { controller.abort(); request.current?.abort(); };
  }, [me, candidate?.id, candidate?.agent_id]);

  const valid = !!room && candidate?.id === room.id && validTask(text) && (!read || (!!mount && validFile(path)));
  async function submit() {
    if (!valid || !room || request.current) return;
    const draft: CallTask = {
      source_session_id: source.id, source_event_id: event.id, source_seq_no: event.seq_no, session_id: room.id, text,
      ...(read && mount ? { edge_read: { device_id: mount.device_id, mount_id: mount.mount_id, path } } : {}),
    };
    const controller = new AbortController();
    request.current = controller;
    const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(20000)]);
    setBusy(true); setError("");
    if (proof) lock(true);
    try {
      if (proof) {
        const row = await confirmTask({ me, source, event }, room, draft, proof, signal);
        if (!signal.aborted) onAccepted({ row, room });
      } else {
        const result = await previewTask({ me, source, event }, room, draft, signal);
        if (!signal.aborted) setProof(result);
      }
    } catch (e) {
      if (controller.signal.aborted) return;
      if (e instanceof GatewayError && e.status === 409) {
        setProof(undefined);
        setError(t("The selection changed or this turn already has a task. Check the destination before retrying.",
          "所选内容已变化，或这条转录已有任务。请先检查目标会话。"));
      } else if (e instanceof GatewayError && [400, 401, 403, 404].includes(e.status)) {
        setProof(undefined);
        setError(t("Check the saved turn, chat and file permissions, then preview again.", "请核对转录、会话和文件权限后重新预览。"));
      } else {
        setError(proof ? t("Confirmation could not be verified. Confirm the same task again to check for an existing run.",
          "暂时无法核实确认结果。再次确认同一任务可找回已提交的记录。") :
          t("Could not verify the preview. Check your selection and retry.", "无法核实预览，请检查所选内容后重试。"));
      }
    } finally {
      request.current = null;
      if (proof) lock(false);
      if (!controller.signal.aborted) setBusy(false);
    }
  }

  return <>
    {proof && room ? <Summary row={proof} room={room} t={t} mount={mount} /> : <>
      <label>{t("Destination chat", "目标会话")}
        <select value={id} disabled={busy} onChange={e => setID(e.target.value)}>
          {targets.map(s => <option key={s.id} value={s.id}>{roomName(s, t)} · {agentName(s.agent_id)} · {s.id.slice(0, 8)}</option>)}
        </select>
      </label>
      <label>{t("Task instructions", "任务内容")}
        <textarea ref={field} value={text} disabled={busy} rows={4} dir="auto"
          placeholder={t("What should the Agent do?", "请填写希望 Agent 完成的任务")} onChange={e => setText(e.target.value)} />
      </label>
      {!!text && !validTask(text) && <p className="error">{t("Enter a task up to 8,192 UTF-8 bytes.", "任务不能为空，UTF-8 编码最多 8192 字节。")}</p>}
      {mount && <>
        <label className="call-task-check">
          <input type="checkbox" checked={read} disabled={busy} onChange={e => setRead(e.target.checked)} />
          <span>{t("Allow one file read from", "允许从以下只读工作区读取一个文件")} <bdi>{mount.label}</bdi></span>
        </label>
        {read && <label>{t("Relative file path", "文件相对路径")}
          <input type="text" dir="ltr" value={path} disabled={busy} autoComplete="off" spellCheck={false}
            onChange={e => setPath(e.target.value)} placeholder="reports/sales.csv" />
          {!!path && !validFile(path) && <span className="error">{t("Use one relative file path with / separators.", "请填写一个相对文件路径，使用 / 分隔目录。")}</span>}
        </label>}
      </>}
    </>}
    <Permissions withFile={read} t={t} />
    {error && <p className="error" role="alert">{error}</p>}
    <footer>
      {proof && <button className="secondary" type="button" disabled={busy}
        onClick={() => { setProof(undefined); setError(""); requestAnimationFrame(() => field.current?.focus()); }}>
        {t("Edit task", "修改任务")}
      </button>}
      {proof ? <button key="confirm" type="button" className="primary" disabled={!valid || busy} onClick={submit}>
        {busy ? t("Confirming…", "确认中…") : t("Confirm and start", "确认并启动")}
      </button> : <button key="preview" type="button" className="primary" disabled={!valid || busy} onClick={submit}>
        {busy ? t("Checking…", "检查中…") : t("Preview task", "预览任务")}
      </button>}
    </footer>
  </>;
}

function Permissions({ withFile, t }: { withFile: boolean; t: Translate }) {
  return <section className="call-task-scope">
    <h3>{t("Permissions", "本次权限")}</h3>
    <p>{withFile
      ? t("At most one file read. A clarification can use that allowance. The model provider may see the task and file contents.",
        "最多读取一次指定文件。澄清提问也可能占用这次额度。模型服务商可接收任务和读取的文件内容。")
      : t("No device access. The model provider receives your task and the Agent may ask you a question.",
        "不访问设备。模型服务商会接收任务内容，Agent 可以向你提问。")}</p>
    <p>{t("No sending messages, editing files, running scripts or delegating. One task per saved turn.",
      "禁止发消息、修改文件、执行脚本或委派其他 Agent。每条转录限一个任务。")}</p>
  </section>;
}

function Summary({ row, room, t, mount }: { row: CallReview; room: Session; t: Translate; mount?: Mount }) {
  const heading = useRef<HTMLHeadingElement>(null);
  useEffect(() => {
    if (!("run_id" in row)) heading.current?.focus();
  }, [row]);
  return <section className="call-task-summary">
    <h3 ref={heading} tabIndex={-1}>{t("Destination", "执行目标")}</h3>
    <p><bdi>{roomName(room, t)}</bdi> · <bdi>{row.agent_id}</bdi> v{row.agent_version}</p>
    <code dir="ltr">{row.session_id}</code>
    <h3>{t("Task to run", "任务内容")}</h3>
    <blockquote dir="auto">{row.text}</blockquote>
    {row.edge_read && <>
      <h3>{t("Only this file", "仅读取此文件")}</h3>
      {mount && <bdi>{mount.label}</bdi>}
      <code dir="ltr">{row.edge_read.path}</code>
      <small>{t("Device", "设备")} <bdi>{row.edge_read.device_id}</bdi> · {t("Mount", "挂载")} <bdi>{row.edge_read.mount_id}</bdi></small>
    </>}
  </section>;
}

function taskStatus(row: CallReceipt, t: Translate) {
  switch (row.status) {
    case "COMPLETED": return t("Answer ready", "已生成回答");
    case "QUEUED": return t("Queued", "排队中");
    case "WAITING_APPROVAL": return t("Waiting for your approval in chat", "等待你在会话中审批");
    case "WAITING_USER_INPUT": return t("Waiting for your reply in chat", "等待你在会话中回复");
    case "CANCELED": return t("Canceled", "已取消");
    case "FAILED": case "QUARANTINED_POISON_PILL": return t("Failed", "执行失败");
    case "COMPLETED_SUPPRESSED": return t("Finished without an answer", "已结束，无可查看的回答");
    default: return t("In progress", "执行中");
  }
}

function TaskProgress({ me, source, event, id, initial, t, onOpen, onForget }: Source & {
  id: string; initial?: Accepted; t: Translate; onOpen: Open; onForget: () => void;
}) {
  const [value, setValue] = useState(initial);
  const [request, setRequest] = useState({ open: false });
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [unavailable, setUnavailable] = useState(false);
  const latest = useRef(initial?.row);
  useEffect(() => {
    const controller = new AbortController();
    let timer: number | undefined;
    let attempts = 0;
    async function refresh() {
      setBusy(true); setUnavailable(false); setError("");
      try {
        const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(15000)]);
        const result = await readTask({ me, source, event }, id, latest.current, request.open, signal);
        if (signal.aborted) return;
        latest.current = result.row;
        setValue(result);
        if (request.open) {
          onOpen(result.room, result.row.status === "COMPLETED" ? result.row.result_seq_no : undefined);
          return;
        }
        if (["QUEUED", "RUNNING", "WAITING_REMOTE_JOB"].includes(result.row.status) && ++attempts < 6) {
          timer = window.setTimeout(refresh, Math.min(5000, 800 * 2 ** (attempts - 1)));
        }
      } catch (e) {
        if (controller.signal.aborted) return;
        setValue(undefined);
        setUnavailable(!latest.current || (e instanceof GatewayError && e.status === 404));
        setError(t("Could not verify this task or its result. Check access to both chats and try again.",
          "无法核实任务或结果。请检查两个会话的访问权限后重试。"));
      } finally {
        if (!controller.signal.aborted) setBusy(false);
      }
    }
    void refresh();
    return () => { controller.abort(); window.clearTimeout(timer); };
  }, [me, source, event, id, request, onOpen]);

  return <>
    {value && <>
      <section className="call-task-status">
        <h3 role="status">{taskStatus(value.row, t)}</h3>
        <small>{t("Confirmed", "已确认")} · {new Date(value.row.confirmed_at).toLocaleString()}</small>
        <details>
          <summary>{t("Confirmation details", "确认记录")}</summary>
          <small>{t("Call and turn", "通话与轮次")}</small>
          <code>{value.row.call_id} / {value.row.turn_id}</code>
          <small>{t("Source event", "转录事件")}</small>
          <code>{value.row.source_event_id}</code>
          <small>{t("Run", "执行记录")}</small>
          <code>{value.row.run_id}</code>
          {value.row.status === "COMPLETED" && <>
            <small>{t("Answer event", "回答事件")} · #{value.row.result_seq_no}</small>
            <code>{value.row.result_event_id}</code>
          </>}
        </details>
      </section>
      <Summary row={value.row} room={value.room} t={t} />
      <Permissions withFile={!!value.row.edge_read} t={t} />
    </>}
    {error && <p className="error" role="alert">{error}</p>}
    <footer>
      {unavailable && <button type="button" className="text-btn" onClick={onForget}>{t("Forget this tab’s link", "移除此页的任务链接")}</button>}
      <button className="secondary" type="button" disabled={busy} onClick={() => setRequest({ open: false })}>
        {busy ? t("Checking…", "检查中…") : t("Refresh status", "刷新状态")}
      </button>
      {value && <button className="primary" type="button" disabled={busy} onClick={() => setRequest({ open: true })}>
        {value.row.status === "COMPLETED" ? t("View result", "查看结果") : t("Open chat", "打开会话")}
      </button>}
    </footer>
  </>;
}
