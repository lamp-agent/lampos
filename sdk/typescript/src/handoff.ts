import { LamposError } from "./errors.js";

export interface CallRead {
  device_id: string;
  mount_id: string;
  path: string;
}

export interface CallTaskPreview {
  source_session_id: string;
  source_event_id: string;
  source_seq_no: number;
  session_id: string;
  text: string;
  edge_read?: CallRead;
}

export interface CallTaskReview extends CallTaskPreview {
  source_agent_id: string;
  source_lineage_revision: number;
  source_transcript: string;
  call_id: string;
  turn_id: string;
  modality: "AUDIO_CALL" | "VIDEO_CALL";
  agent_id: string;
  agent_version: number;
  lineage_revision: number;
  action_hash: string;
}

export interface CallTaskReceipt extends CallTaskReview {
  run_id: string;
  confirmed_at: string;
  status: string;
  result_event_id?: string;
  result_seq_no?: number;
}

const previewKeys = ["source_session_id", "source_event_id", "source_seq_no", "session_id", "text", "edge_read"];
const reviewKeys = [...previewKeys, "source_agent_id", "source_lineage_revision", "source_transcript",
  "call_id", "turn_id", "modality", "agent_id", "agent_version", "lineage_revision", "action_hash"];
const receiptKeys = [...reviewKeys, "run_id", "confirmed_at", "status", "result_event_id", "result_seq_no"];
const utf8 = new TextEncoder();

export function fields(value: object, allowed: string[]): void {
  if (!value || typeof value !== "object" || Array.isArray(value) || Object.keys(value).some(k => !allowed.includes(k))) {
    throw new TypeError("Unexpected request fields");
  }
}

export function identifier(value: string): string {
  if (typeof value !== "string" || !/^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(value)) {
    throw new TypeError("Expected a lowercase UUID");
  }
  return value;
}

export function sequence(value: number, min = 1): number {
  if (!Number.isSafeInteger(value) || value < min) throw new TypeError("Invalid sequence or revision");
  return value;
}

export function digest(value: string): string {
  if (typeof value !== "string" || !/^[a-f0-9]{64}$/.test(value)) throw new TypeError("Expected a SHA-256 digest");
  return value;
}

export function text(value: string, limit = Infinity): string {
  if (typeof value !== "string" || !value.trim() || /[\0\p{Cs}]/u.test(value) || utf8.encode(value).length > limit) {
    throw new TypeError("Invalid call handoff text");
  }
  return value;
}

function read(value: CallRead): CallRead {
  fields(value, ["device_id", "mount_id", "path"]);
  const { device_id, mount_id, path } = value;
  if (![device_id, mount_id].every(v => typeof v === "string" && /^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$/.test(v)) ||
      typeof path !== "string" || utf8.encode(path).length > 1024 || /[\\:"*?<>|\p{Cc}\p{Cs}]/u.test(path)) {
    throw new TypeError("Invalid device read");
  }
  // Apply api/edge.ValidPath to the exact spelling the owner will approve.
  const parts = path.split("/");
  if (parts.length > 32 || parts.some(part => !part || utf8.encode(part).length > 255 || /[. ]$/.test(part) ||
      /^(CON|PRN|AUX|NUL|CONIN\$|CONOUT\$|CLOCK\$|(?:COM|LPT)[0-9¹²³])$/i.test(part.split(".")[0].replace(/ +$/, "")))) {
    throw new TypeError("Invalid relative file path");
  }
  return { device_id, mount_id, path };
}

function task(row: CallTaskPreview): CallTaskPreview {
  const spec: CallTaskPreview = {
    source_session_id: identifier(row.source_session_id),
    source_event_id: identifier(row.source_event_id),
    source_seq_no: sequence(row.source_seq_no),
    session_id: identifier(row.session_id),
    text: text(row.text, 8192),
  };
  if (Object.hasOwn(row, "edge_read")) spec.edge_read = read(row.edge_read!);
  return spec;
}

export function preview(row: CallTaskPreview): CallTaskPreview {
  fields(row, previewKeys);
  return task(row);
}

function evidence(row: CallTaskReview): CallTaskReview {
  if (row.modality !== "AUDIO_CALL" && row.modality !== "VIDEO_CALL") throw new TypeError("Invalid call modality");
  return {
    ...task(row),
    source_agent_id: text(row.source_agent_id),
    source_lineage_revision: sequence(row.source_lineage_revision, 0),
    source_transcript: text(row.source_transcript),
    call_id: text(row.call_id), turn_id: text(row.turn_id), modality: row.modality,
    agent_id: text(row.agent_id), agent_version: sequence(row.agent_version),
    lineage_revision: sequence(row.lineage_revision, 0), action_hash: digest(row.action_hash),
  };
}

function invalid(): LamposError {
  return new LamposError(502, "Invalid call handoff response", "invalid_response");
}

export function review(row: CallTaskReview, spec: CallTaskPreview): CallTaskReview {
  try {
    fields(row, reviewKeys);
    if (JSON.stringify(task(row)) !== JSON.stringify(spec)) throw invalid();
    return evidence(row);
  } catch {
    throw invalid();
  }
}

export function confirmation(row: CallTaskReview, hash: string) {
  fields(row, reviewKeys);
  const snapshot = evidence(row);
  if (snapshot.action_hash !== digest(hash)) throw new TypeError("Confirm only the reviewed action hash");
  return { snapshot, body: { ...task(snapshot), expected_action_hash: hash } };
}

export function receipt(row: CallTaskReceipt, expected: { review?: CallTaskReview; run?: string; hash?: string }): CallTaskReceipt {
  try {
    fields(row, receiptKeys);
    const current = evidence(row);
    const stamp = row.confirmed_at;
    if (typeof stamp !== "string" || !/^\d{4}-\d\d-\d\dT(?:[01]\d|2[0-3]):\d\d:\d\d(?:\.\d{1,9})?(?:Z|[+-]\d\d:\d\d)$/.test(stamp) ||
        !Number.isFinite(Date.parse(stamp)) || stamp.startsWith("0000") ||
        new Date(stamp.slice(0, 10)).toISOString().slice(0, 10) !== stamp.slice(0, 10) ||
        (expected.review && JSON.stringify(current) !== JSON.stringify(expected.review)) ||
        (expected.run && row.run_id !== expected.run) || (expected.hash && row.action_hash !== expected.hash)) throw invalid();
    identifier(row.run_id);
    if (text(row.status) === "COMPLETED") {
      identifier(row.result_event_id!);
      sequence(row.result_seq_no!);
    } else if ("result_event_id" in row || "result_seq_no" in row) throw invalid();
    return row;
  } catch {
    throw invalid();
  }
}
