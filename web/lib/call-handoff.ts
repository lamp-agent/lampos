import type { HistoryEvent, Me, Run, Session } from "./gateway";
import type { EdgeDevice, EdgeTarget } from "./edge";

type FileRead = { device_id: string; mount_id: string; path: string };
export interface CallTask {
  source_session_id: string;
  source_event_id: string;
  source_seq_no: number;
  session_id: string;
  text: string;
  edge_read?: FileRead;
}
export interface CallReview extends CallTask {
  source_agent_id: string;
  source_lineage_revision: number;
  call_id: string;
  turn_id: string;
  modality: string;
  agent_id: string;
  agent_version: number;
  lineage_revision: number;
  action_hash: string;
  source_transcript: string;
}
export interface CallReceipt extends CallReview {
  run_id: string;
  confirmed_at: string;
  status: Run["status"];
  result_event_id?: string;
  result_seq_no?: number;
}

export type ViewedRoom = Session & {
  viewer?: { tenant_id: string; user_id: string; app_id?: string; actor_id?: string; actor_type?: string };
};

const uuid = /^[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}$/;
const binding = /^[a-zA-Z0-9][a-zA-Z0-9_-]{0,127}$/;
const bytes = (s: string) => new TextEncoder().encode(s).byteLength;

export function personalRoom(me: Me, room: Session) {
  return !!me.user.id && !!me.user.tenant_id && !me.user.tenant_id.startsWith("app.") &&
    !!me.dot.id && me.dot.user_id === me.user.id && room.dot_id === me.dot.id &&
    uuid.test(room.id) && room.status === "ACTIVE" && !room.app_id && !room.parent_session_id &&
    !room.forked_from_session_id && !!room.agent_id && !room.agent_id.startsWith("sys.") &&
    room.agent_version > 0 && (room.kind === "PRIMARY_DOT" || room.kind === "TASK_SUBSESSION");
}

// Session reads include the gateway-authenticated viewer. Require that proof
// even when a stale task list or a browser hint names an otherwise valid ID.
export function verifiedRoom(me: Me, room: ViewedRoom, id: string) {
  const view = room.viewer;
  return room.id === id && personalRoom(me, room) && view?.tenant_id === me.user.tenant_id &&
    view.user_id === me.user.id && !view.app_id && !view.actor_id && !view.actor_type;
}

export function taskTargets(me: Me, candidates: Session[]) {
  const rooms = new Map<string, Session>();
  for (const s of candidates) {
    if (personalRoom(me, s) && s.active_head_seq_no === s.last_seq_no && !rooms.has(s.id)) rooms.set(s.id, s);
  }
  return [...rooms.values()];
}

export function savedFinal(me: Me, source: ViewedRoom, event: HistoryEvent) {
  return verifiedRoom(me, source, me.primary_session.id) && source.kind === "PRIMARY_DOT" &&
    source.agent_id === me.primary_session.agent_id && !me.primary_session.app_id &&
    event.session_id === source.id && !event.source_session_id && uuid.test(event.id) &&
    Number.isSafeInteger(event.seq_no) && event.seq_no > 0 && event.seq_no <= (source.active_head_seq_no ?? 0) &&
    !event.subtype && event.role === "user" && (event.modality === "AUDIO_CALL" || event.modality === "VIDEO_CALL") &&
    !!event.call?.call_id && !!event.call.turn_id && !!event.text?.trim();
}

export function readOnlyMount(target: EdgeTarget, devices: EdgeDevice[]) {
  const device = devices.find(d => d.device_id === target.target_edge_device_id);
  const mount = device?.mounts?.find(m => m.mount_id === target.target_mount_id);
  if (!device?.online || device.status !== "ACTIVE" || !mount?.online || mount.status !== "ACTIVE" ||
      mount.exec_policy !== "READ_ONLY" || mount.device_id !== device.device_id ||
      !binding.test(device.device_id) || !binding.test(mount.mount_id)) return;
  const caps = mount.capabilities;
  if (caps && (!caps.read || caps.write || caps.exec || caps.preview_ports?.length)) return;
  return { device_id: device.device_id, mount_id: mount.mount_id, label: device.device_name + " / " + mount.alias };
}

export function validFile(path: string) {
  if (!path || bytes(path) > 1024 || /[\\:"*?<>|\p{Cc}\p{Cf}\p{Cs}]/u.test(path)) return false;
  const parts = path.split("/");
  return parts.length <= 32 && parts.every(name => name && bytes(name) <= 255 && !/[. ]$/.test(name) &&
    !/^(CON|PRN|AUX|NUL|CONIN\$|CONOUT\$|CLOCK\$|(?:COM|LPT)[0-9¹²³])$/i.test(name.split(".")[0].trimEnd()));
}

export function validTask(text: string) {
  return !!text.trim() && bytes(text) <= 8192 && !/[\0\p{Cs}]/u.test(text);
}

export function sameTask(a: CallTask, b: CallTask) {
  return a.source_session_id === b.source_session_id && a.source_event_id === b.source_event_id &&
    a.source_seq_no === b.source_seq_no && a.session_id === b.session_id && a.text === b.text &&
    !!a.edge_read === !!b.edge_read && a.edge_read?.device_id === b.edge_read?.device_id &&
    a.edge_read?.mount_id === b.edge_read?.mount_id && a.edge_read?.path === b.edge_read?.path;
}

// A preview, an accepted operation and a completed answer are different
// proofs. Never infer one from similar text or from the session's latest run.
export function matchesSource(row: CallReview, source: Session, event: HistoryEvent) {
  return row.source_session_id === source.id && row.source_agent_id === source.agent_id &&
    row.source_lineage_revision === source.lineage_revision && row.source_event_id === event.id &&
    row.source_seq_no === event.seq_no && row.modality === event.modality &&
    row.call_id === event.call?.call_id && row.turn_id === event.call?.turn_id &&
    row.source_transcript === event.text && /^[a-f0-9]{64}$/.test(row.action_hash);
}

export function matchesTarget(row: CallReview, target: Session) {
  return row.session_id === target.id && row.agent_id === target.agent_id &&
    row.lineage_revision === target.lineage_revision && Number.isSafeInteger(row.agent_version) && row.agent_version > 0;
}

export function validReceipt(row: CallReceipt) {
  return uuid.test(row.run_id) && uuid.test(row.session_id) && !!row.status && !!Date.parse(row.confirmed_at) &&
    (row.status !== "COMPLETED" || (!!row.result_event_id && uuid.test(row.result_event_id) &&
      Number.isSafeInteger(row.result_seq_no) && (row.result_seq_no ?? 0) > 0));
}

export function matchesAnswer(row: CallReceipt, event: HistoryEvent) {
  return row.status === "COMPLETED" && !!row.result_event_id && event.id === row.result_event_id &&
    event.seq_no === row.result_seq_no && event.session_id === row.session_id && !event.source_session_id &&
    event.role === "assistant" && event.modality === "TEXT";
}

// Keep only opaque pointers for this tab. A hint never proves admission.
export function callRunHints(sourceID: string, update?: [string, string]) {
  const key = "lamp.call-runs." + sourceID;
  const runs = new Map<string, string>();
  try {
    const stored = JSON.parse(sessionStorage.getItem(key) || "[]");
    if (Array.isArray(stored)) for (const entry of stored.slice(-10)) {
      if (Array.isArray(entry) && entry.length === 2 && entry.every(s => typeof s === "string" && uuid.test(s))) {
        runs.set(entry[0], entry[1]);
      }
    }
  } catch {}
  if (update) {
    runs.delete(update[0]);
    if (uuid.test(update[0]) && uuid.test(update[1])) runs.set(...update);
    try { sessionStorage.setItem(key, JSON.stringify([...runs].slice(-10))); } catch {}
  }
  return runs;
}
