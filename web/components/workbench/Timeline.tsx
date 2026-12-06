import { useEffect, useRef, useState } from "react";
import { api, errorMessage, GatewayError, jsonBody, type Session } from "../../lib/gateway";

export function BranchSwitcher({ session, rows, onSession }: { session: Session; rows: Session[]; onSession: (s: Session) => void }) {
  const byID = new Map(rows.map(s => [s.id, s])); byID.set(session.id, session);
  function root(s: Session) {
    let id = s.id; const visited = new Set<string>();
    while (!visited.has(id)) { visited.add(id); const parent = byID.get(id)?.forked_from_session_id; if (!parent) break; id = parent; }
    return id;
  }
  const lineage = root(session);
  const family = [...byID.values()].filter(s => root(s) === lineage && s.status !== "ARCHIVED");
  // A companion's primary is outside the task list. Its authorized child
  // already identifies that parent; resolve it through the session API on selection.
  const missingAncestor = lineage !== session.id && !byID.has(lineage);
  const [error, setError] = useState("");
  const request = useRef<AbortController | null>(null);
  useEffect(() => () => request.current?.abort(), []);
  if (family.length < 2 && !missingAncestor) return null;
  async function switchTo(id: string) {
    request.current?.abort(); const c = new AbortController(); request.current = c;
    try {
      const target = await api<Session>("/sessions/" + encodeURIComponent(id), {signal: c.signal});
      if (target.id !== id) throw new Error("Unexpected branch.");
      if (!c.signal.aborted) onSession(target);
    } catch (e) { if (!c.signal.aborted) setError(errorMessage(e)); }
  }
  return <><select className="branch-picker" aria-label="Switch branch" value={session.id} onChange={e => void switchTo(e.target.value)}>
    {missingAncestor && <option value={lineage}>Parent conversation</option>}
    {family.map(s => <option key={s.id} value={s.id}>{s.forked_from_session_id ? "Branch at " + s.fork_point_seq_no + " · " + s.id.slice(0,8) : "Original conversation"}</option>)}</select>
    {error && <span role="alert">{error}</span>}</>;
}

type Mode = "CONVERSATION_ONLY" | "WORKSPACE_ONLY" | "BOTH";
interface Checkpoint { id: string; session_id: string; seq_no: number; target_kind: "CLOUD_COMPUTER" | "CLIENT_EDGE"; target_id?: string; kind?: string; files_changed_count: number; added_paths?: string[]; modified_paths?: string[]; deleted_paths?: string[]; warnings?: string[] }
interface Preview { items?: Checkpoint[]; active_head_seq_no: number; last_seq_no: number; lineage_revision: number; workspace_checkpoint?: Checkpoint }
interface Operation { session_id: string; operation_id: string; stage: string; kind: "FORK" | "REWIND"; child_session_id?: string; target_seq_no: number; expected_head_seq_no?: number; expected_revision?: number; mode: string; fork_workspace?: boolean; checkpoint_id?: string; checkpoint?: Checkpoint; safety_checkpoint_id?: string }
const modes: [Mode, string][] = [["BOTH","Conversation and files"],["CONVERSATION_ONLY","Conversation only"],["WORKSPACE_ONLY","Files only"]];
export type TimelineChoice = { seq: number; kind: "fork" | "rewind" | "redo"; receipt?: string };
export function recentOperation(sid: string): TimelineChoice | null {
  try {
    const value = JSON.parse(sessionStorage.getItem("lamp.timeline." + sid) || "null") as TimelineChoice | null;
    return value?.receipt && Number.isSafeInteger(value.seq) && ["fork","rewind","redo"].includes(value.kind) ? value : null;
  } catch { return null; }
}

export function TimelineDialog({ session, seq, kind, receipt, onClose, onSession }: TimelineChoice & { session: Session;
  onClose: () => void; onSession: (s: Session) => void }) {
  const dialog = useRef<HTMLDialogElement>(null);
  const request = useRef<AbortController | null>(null);
  const [preview, setPreview] = useState<Preview | null>(null);
  const [mode, setMode] = useState<Mode>("CONVERSATION_ONLY");
  const [withFiles, setWithFiles] = useState(false);
  const [consent, setConsent] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [operation, setOperation] = useState<Operation | null>(null);
  const [revision, setRevision] = useState(0);
  const [safetyID, setSafetyID] = useState("");
  const [safetySeq,setSafetySeq] = useState(0);
  const [restoringSafety, setRestoringSafety] = useState(false);
  const [detached, setDetached] = useState(false);
  const [acknowledged, setAcknowledged] = useState(false);
  const operationID = useRef(receipt || "");
  const [uncertain,setUncertain] = useState(!!receipt);
  const path = "/sessions/" + encodeURIComponent(session.id);
  const target = restoringSafety ? safetySeq : seq;
  useEffect(() => { dialog.current?.showModal(); return () => request.current?.abort(); }, []);
  useEffect(() => {
    if (uncertain || operation && !restoringSafety) return;
    const c = new AbortController(); setPreview(null); setError(""); setConsent(false);
    async function load() {
      // Conversation-only preview also works when a turn has no file checkpoint.
      const v = await api<Preview>(path + "/rewind/preview", { ...jsonBody({target_seq_no: target, mode: restoringSafety ? "WORKSPACE_ONLY" : "CONVERSATION_ONLY",
        ...(restoringSafety && {checkpoint_id:safetyID})}), signal:c.signal });
      if (!Number.isSafeInteger(v.lineage_revision) || !Number.isSafeInteger(v.active_head_seq_no)) throw new Error("Missing timeline precondition.");
      const list = await api<Preview>(path + "/checkpoints?seq_no=" + target, {signal:c.signal});
      if (list.lineage_revision !== v.lineage_revision || list.active_head_seq_no !== v.active_head_seq_no) throw new Error("The timeline changed. Refresh the preview.");
      if (!c.signal.aborted) setPreview({...v, items:list.items, workspace_checkpoint: v.workspace_checkpoint ?? list.workspace_checkpoint});
    }
    void load().catch(e => { if (!c.signal.aborted) setError(errorMessage(e)); });
    return () => c.abort();
  }, [path,target,revision,restoringSafety,safetyID,uncertain,operation]);
  // STEP manifests retain the physical ancestor ID. This authorized branch
  // query has already applied frozen ancestry intervals and checkpoint order.
  const point = [preview?.workspace_checkpoint,...preview?.items || []].find(p => p?.seq_no === target && !!p.id &&
    (p.target_kind === "CLOUD_COMPUTER" || p.target_kind === "CLIENT_EDGE") &&
    (restoringSafety ? p.id === safetyID && p.session_id === session.id && p.kind === "PRE_REWIND_SAFETY" : p.kind === "STEP"));
  const isFork = kind === "fork" && !restoringSafety;
  const files = isFork ? withFiles : mode !== "CONVERSATION_ONLY";
  const local = files && point?.target_kind === "CLIENT_EDGE";
  const pending = !!operation && !["COMPLETED","ABORTED"].includes(operation.stage);
  const edgeSafety = operation?.stage === "SAFETY_SAVED" && operation.checkpoint?.target_kind === "CLIENT_EDGE";
  const cloud = operation?.checkpoint?.target_kind === "CLOUD_COMPUTER";
  const cloudClone = cloud && operation?.kind === "FORK" && operation.fork_workspace;
  const cloudRestore = cloud && operation?.kind === "REWIND";
  const abandonCloud = cloudClone && operation.stage === "FORKED" || cloudRestore && operation.stage === "SAFETY_SAVED";
  const canAbandon = edgeSafety && detached || abandonCloud;
  const canRecoverFiles = operation?.safety_checkpoint_id && (operation.stage === "COMPLETED" || operation.stage === "ABORTED" && cloudRestore);
  useEffect(() => {
    setDetached(false); setAcknowledged(false);
    const mount = operation?.checkpoint?.target_id;
    if (!edgeSafety || !mount) return;
    const c = new AbortController();
    void api<{target_mount_id?: string}>(path + "/edge-mount", {signal:c.signal}).then(binding => {
      if (!c.signal.aborted && binding && (binding.target_mount_id == null || typeof binding.target_mount_id === "string"))
        setDetached(binding.target_mount_id !== mount);
    }).catch(e => { if (!c.signal.aborted) setError(errorMessage(e)); });
    return () => c.abort();
  }, [path,operation,edgeSafety]);
  async function apply(action: "submit" | "status" | "cancel" | "abandon" | "resume" = "submit") {
    if (request.current || action === "submit" && (!preview || files && !consent)) return;
    if (action === "abandon" && (!canAbandon || !acknowledged || uncertain)) return;
    if (action === "resume" && (!operation || !pending || operation.checkpoint?.target_kind === "CLIENT_EDGE")) return;
    const c = new AbortController(); request.current = c; setBusy(true); setError("");
    try {
      if (!operationID.current) operationID.current = crypto.randomUUID();
      const id = operationID.current;
      const params = { expected_revision: preview?.lineage_revision, expected_head_seq_no: preview?.active_head_seq_no, operation_id: id };
      let body: object = isFork ? { ...params, seq_no: target, fork_workspace: withFiles, ...(withFiles && point && {checkpoint_id:point.id}) } :
        { ...params, target_seq_no: target, mode, ...(files && point && {checkpoint_id:point.id}) };
      if (action === "submit") sessionStorage.setItem("lamp.timeline." + session.id, JSON.stringify({seq:target,kind,receipt:id}));
      const record = path + "/timeline-operations/" + encodeURIComponent(id);
      if (action === "cancel" && operation?.stage !== "PENDING") return;
      if (action === "resume" && operation) {
        if (operation.kind !== (isFork ? "FORK" : "REWIND")) throw new Error("Unexpected operation kind.");
        body = {operation_id:id, expected_revision:operation.expected_revision,expected_head_seq_no:operation.expected_head_seq_no,checkpoint_id:operation.checkpoint_id,
          ...(isFork ? {seq_no:operation.target_seq_no, fork_workspace:!!operation.fork_workspace} : {target_seq_no:operation.target_seq_no,mode:operation.mode})};
      }
      const write = action === "submit" || action === "resume";
      const stop = action === "cancel" || action === "abandon";
      const url = write ? path + (isFork ? "/fork" : "/rewind") : record + (action === "abandon" ? "?acknowledge_uncertain_workspace=true" : "");
      const op = await api<Operation>(url, { ...(write ? jsonBody(body) : {}), ...(stop && {method:"DELETE"}), signal:c.signal });
      if (op.session_id !== session.id || op.operation_id !== id) throw new Error("Unexpected timeline operation.");
      if (c.signal.aborted) return;
      setOperation(op); setUncertain(false);
      if (op.stage === "ABORTED" && !(op.safety_checkpoint_id && op.checkpoint?.target_kind === "CLOUD_COMPUTER"))
        sessionStorage.removeItem("lamp.timeline." + session.id);
      if (op.stage === "COMPLETED") {
        const sid = isFork ? op.child_session_id : session.id;
        if (!sid) throw new Error("Missing branch identity.");
        const updated = await api<Session>("/sessions/" + encodeURIComponent(sid), {signal:c.signal});
        if (updated.id !== sid) throw new Error("Unexpected session.");
        if (!c.signal.aborted) {
          if (!op.safety_checkpoint_id || restoringSafety || isFork) {
            sessionStorage.removeItem("lamp.timeline." + session.id);
            onSession(updated);
          } else if (updated.lineage_revision !== session.lineage_revision || updated.active_head_seq_no !== session.active_head_seq_no) {
            onSession(updated);
          }
        }
      }
    } catch (e) { if (!c.signal.aborted) {
      setError(action === "abandon" && abandonCloud ? errorMessage(e) +
        " · Cloud stop unconfirmed. Check status before retrying. If the computer host stays unavailable, ask your administrator to recover it." : errorMessage(e));
      if ((action === "status" || action === "submit") && e instanceof GatewayError && [400,403,404,422].includes(e.status)) {
        operationID.current = ""; setOperation(null); setUncertain(false); sessionStorage.removeItem("lamp.timeline." + session.id);
      } else setUncertain(true);
    } }
    finally { if (!c.signal.aborted) { request.current = null; setBusy(false); } }
  }
  async function undo() {
    if (!operation?.safety_checkpoint_id || request.current) return;
    const c = new AbortController(); request.current = c; setBusy(true); setError("");
    try {
      const query = operation.expected_head_seq_no != null ? "?seq_no=" + operation.expected_head_seq_no : "";
      const list = await api<Preview>(path + "/checkpoints" + query, {signal:c.signal});
      const safety = list.items?.find(i=>i.id===operation.safety_checkpoint_id && i.session_id===session.id && i.kind==="PRE_REWIND_SAFETY");
      if (!safety) throw new Error("The pre-rewind checkpoint is unavailable.");
      if (!c.signal.aborted) {setSafetyID(safety.id);setSafetySeq(safety.seq_no);setOperation(null);setRestoringSafety(true);setMode("WORKSPACE_ONLY");reload();}
    } catch(e) {if (!c.signal.aborted) setError(errorMessage(e));}
    finally {if (!c.signal.aborted) {request.current=null;setBusy(false);}}
  }
  function reload() { operationID.current = ""; setRevision(n=>n+1); }
  const title = restoringSafety ? "Restore pre-rewind files" : isFork ? "Fork branch" : kind === "redo" ? "Redo conversation" : "Rewind session";
  return <dialog ref={dialog} className="timeline-dialog" aria-label={title} onClose={onClose}><h2>{title}</h2>
    <p>Turn {target} · {session.title || session.agent_id}</p>
    {!preview && !error && !uncertain && !operation && <p>Checking timeline…</p>}
    {uncertain && <p role="status">Check the recorded operation before submitting another change.</p>}
    {preview && !uncertain && !pending && (!operation || restoringSafety) && <>
      {isFork ? <label className="timeline-choice"><input type="checkbox" checked={withFiles} disabled={point?.target_kind !== "CLOUD_COMPUTER" || busy}
        onChange={e=>{ setWithFiles(e.target.checked); setConsent(false); }}/>Include isolated cloud workspace</label> :
        <fieldset disabled={busy || restoringSafety}><legend>Restore</legend>{modes.map(([value,label]) => <label className="timeline-choice" key={value}>
          <input type="radio" name="rewind-mode" value={value} checked={mode===value} disabled={value!=="CONVERSATION_ONLY" && (!point || kind==="redo")}
            onChange={()=>{setMode(value);setConsent(false);}}/>{label}</label>)}</fieldset>}
      {!point && <p>No workspace checkpoint is available at this turn.</p>}
      {point && <section><h3>Recorded checkpoint changes</h3><p>{point.files_changed_count} files · {point.target_kind === "CLIENT_EDGE" ? "Local workspace" : "Cloud workspace"}</p>
        <ul>{[["Added",point.added_paths],["Modified",point.modified_paths],["Deleted",point.deleted_paths]].map(([label,paths]) =>
          Array.isArray(paths) && paths.map(p=><li key={label + "/" + p}>{label} · <code>{p}</code></li>))}</ul>{point.warnings?.map(w=><p key={w}>{w}</p>)}</section>}
      {files && <label className="timeline-choice"><input type="checkbox" checked={consent} onChange={e=>setConsent(e.target.checked)}/>
        {local ? "Request a local restore for review on my paired device." : isFork ? "Copy the checkpoint into the new branch." : "Restore the checkpoint files in this workspace."}</label>}
      {!isFork && <p>Applying this operation may stop active work in this session.</p>}</>}
    {pending && <p role="status">Operation {operation.stage.toLowerCase().replaceAll("_"," ")}. <code>{operation.operation_id}</code></p>}
    {pending && operation.checkpoint?.target_kind === "CLIENT_EDGE" && !detached && <section><h3>Confirm on your paired device</h3><p>Stop the foreground <code>lamp-edge up</code> with Ctrl+C. Run this command with your local workspace path. Add the original <code>--alias</code> if you used one. After the restore, start the workspace again.</p>
      <code>lamp-edge restore --workspace &lt;local-directory&gt; --session {session.id} --request {operation.operation_id}</code>
      <p>Review the file changes printed on your device. To apply them, repeat the command with <code>--approve-sha256 &lt;displayed-plan-digest&gt;</code>.</p></section>}
    {edgeSafety && detached && <section><h3>Original mount detached</h3><p>The device saved a safety checkpoint. Its current files could already reflect the restore. Abandoning the operation releases the session at its current conversation head.</p>
      <label className="timeline-choice"><input type="checkbox" checked={acknowledged} onChange={e=>setAcknowledged(e.target.checked)}/>I understand the local disk state is unknown.</label></section>}
    {abandonCloud && !uncertain && <section><h3>{cloudClone ? "Stop the incomplete clone" : "Stop the cloud restore"}</h3>
      <p>The computer host must confirm the outcome. A completed operation takes effect. {cloudClone ?
        "Stopping an incomplete clone archives the child branch and keeps the source conversation available." :
        "Stopping an incomplete restore keeps the conversation head and safety checkpoint. Some workspace files may have changed."}</p>
      <label className="timeline-choice"><input type="checkbox" checked={acknowledged} onChange={e=>setAcknowledged(e.target.checked)}/>
        {cloudClone ? "Archive the child branch if its clone is incomplete." : "I understand the cloud workspace may contain partial changes."}</label></section>}
    {operation?.stage === "ABORTED" && <p role="status">{cloudClone ? "Clone abandoned. The incomplete branch is archived." :
      cloudRestore && operation.safety_checkpoint_id ? "Restore abandoned. Inspect the cloud workspace or recover the pre-rewind files." :
      operation.safety_checkpoint_id && operation.checkpoint?.target_kind === "CLIENT_EDGE" ? "Operation abandoned. The local disk state is unknown." : "This operation was aborted."}</p>}
    {operation?.stage === "COMPLETED" && !restoringSafety && <p role="status">Timeline updated. A safety checkpoint preserves the files from before this rewind.</p>}
    {error && <p className="error" role="alert">{error} {!operation && !uncertain && <button className="text-btn" onClick={reload}>Refresh preview</button>}</p>}
    <div className="actions"><button className="secondary" disabled={busy} onClick={()=>dialog.current?.close()}>Close</button>
      {operation?.stage === "PENDING" && !uncertain && <button className="secondary" disabled={busy} onClick={()=>void apply("cancel")}>Cancel pending operation</button>}
      {canAbandon && !uncertain && <button className="secondary" disabled={busy || !acknowledged} onClick={()=>void apply("abandon")}>{cloudClone ? "Abandon clone" : "Abandon restore"}</button>}
      {pending && !uncertain && operation.checkpoint?.target_kind !== "CLIENT_EDGE" && <button className="secondary" disabled={busy} onClick={()=>void apply("resume")}>Resume operation</button>}
      {pending || uncertain ? <button className="primary" disabled={busy} onClick={()=>void apply("status")}>Check status</button> :
        canRecoverFiles && !restoringSafety ? <button className="secondary" disabled={busy} onClick={()=>void undo()}>Undo file restore</button> :
        (!operation || restoringSafety) && <button className="primary" disabled={!preview || busy || !!error || files && (!consent || !point)} onClick={()=>void apply()}>{busy ? "Applying…" : title}</button>}</div>
  </dialog>;
}
