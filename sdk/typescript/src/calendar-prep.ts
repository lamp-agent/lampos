import { agent, instruction, positive, uuid } from "./business-events.js";
import { calendarPrepStatuses, type CalendarPrepItem, type CalendarPrepSpec, type CalendarPrepTrigger, type ProactiveInboxItem } from "./types.js";

const fields = new Set(["session_id", "agent_id", "kind", "instruction", "cron", "timezone", "operation_id",
  "snapshot", "misfire_policy", "max_catchup_seconds"]);
const metadata = new Set(["id", "status", "revision", "signed_events", "created_at", "updated_at", "next_fire_at", "pause_reason"]);

export function calendarSpec(spec: CalendarPrepSpec): CalendarPrepSpec {
  if (!spec || spec.kind !== "CRON" || Object.keys(spec).some(k => !fields.has(k))) {
    throw new TypeError("Expected a personal calendar preparation schedule");
  }
  const { snapshot, cron, timezone, operation_id } = spec;
  if (!snapshot || snapshot.kind !== "google_calendar_prep" ||
      Object.keys(snapshot).some(k => !["kind", "connection_id", "prep_connection_id"].includes(k))) {
    throw new TypeError("Expected a calendar preparation snapshot");
  }
  const read = uuid(snapshot.connection_id), write = uuid(snapshot.prep_connection_id);
  if (read === write) throw new TypeError("Choose separate read and approval connections");
  if (typeof cron !== "string" || (!["@hourly", "@daily"].includes(cron) &&
      (cron.trim().split(/\s+/).length !== 5 || cron.includes("=") || cron.startsWith("@"))) ||
      (timezone !== undefined && (typeof timezone !== "string" || !timezone.trim() || timezone === "Local")) ||
      (spec.misfire_policy !== undefined && !["FIRE_ONCE_NOW", "SKIP_MISSED"].includes(spec.misfire_policy))) {
    throw new TypeError("Invalid calendar schedule");
  }
  if (spec.max_catchup_seconds !== undefined) positive(spec.max_catchup_seconds, 2678400);
  if (operation_id !== undefined && (typeof operation_id !== "string" || !operation_id || operation_id.trim() !== operation_id ||
      new TextEncoder().encode(operation_id).length > 256 || /[\p{Cc}\p{Cf}\p{Cs}]/u.test(operation_id))) {
    throw new TypeError("Invalid calendar operation ID");
  }
  return { ...spec, session_id: uuid(spec.session_id), agent_id: agent(spec.agent_id), instruction: instruction(spec.instruction),
    snapshot: { kind: snapshot.kind, connection_id: read, prep_connection_id: write } };
}

export function validTrigger(
  row: CalendarPrepTrigger, id: string, spec?: CalendarPrepSpec, revision?: number,
): boolean {
  try {
    const actual = calendarSpec(Object.fromEntries(Object.entries(row).filter(([key]) => !metadata.has(key))) as CalendarPrepSpec);
    const currentId = uuid(row.id), currentRevision = positive(row.revision);
    if ("pause_reason" in row && (row.pause_reason !== "CONNECTION_UNAVAILABLE" ||
        row.status !== "ACTIVE" || "next_fire_at" in row)) return false;
    return (!id || currentId === id) && row.signed_events === false &&
      ["ACTIVE", "CANCELED", "COMPLETED"].includes(row.status) &&
      (revision === undefined || currentRevision === revision + 1) &&
      [row.created_at, row.updated_at].every(v => typeof v === "string" && v.length > 0) &&
      (!spec || (spec.agent_id === actual.agent_id && spec.session_id === actual.session_id &&
        spec.snapshot.connection_id === actual.snapshot.connection_id &&
        spec.snapshot.prep_connection_id === actual.snapshot.prep_connection_id &&
        (spec.operation_id === undefined || spec.operation_id === actual.operation_id)));
  } catch {
    return false;
  }
}

// Date alone discards sub-millisecond differences in the reviewed interval.
function utcNs(value: unknown): bigint {
  if (typeof value !== "string" || !/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?Z$/.test(value)) {
    throw new TypeError("Expected a UTC timestamp");
  }
  const stamp = value.slice(0, 19) + ".000Z";
  const date = new Date(stamp);
  if (date.toISOString() !== stamp || date.getUTCFullYear() < 1) throw new TypeError("Invalid timestamp");
  return BigInt(date.getTime()) * 1000000n + BigInt(value.slice(20, -1).padEnd(9, "0"));
}

export function isCalendarPrepItem(item: ProactiveInboxItem): item is CalendarPrepItem {
  return item?.action_kind === "calendar_prep" && validItem(item);
}

export function validItem(item: ProactiveInboxItem): boolean {
  if (typeof item?.item_id !== "string" || !item.item_id) return false;
  const prepID = /^prep-[a-f0-9]{64}$/.test(item.item_id);
  if (item.action_kind !== "calendar_prep") return !prepID && !("execution_status" in item);
  const draft = item.draft_payload;
  if (!prepID || item.target_connector !== "gcal" ||
      ("target_account_label" in item && typeof item.target_account_label !== "string") ||
      typeof item.action_hash !== "string" || !/^[a-f0-9]{64}$/.test(item.action_hash) ||
      !draft || Object.keys(draft).length !== 5) return false;
  try {
    uuid(item.session_id);
    uuid(item.source_run_id);
    agent(item.agent_id);
    positive(item.agent_version);
    if (item.status === "APPROVED") {
      if (!item.approval_run_id || !uuid(item.approval_run_id) ||
          !item.execution_status || !calendarPrepStatuses.includes(item.execution_status)) return false;
    } else if (!["PENDING_APPROVAL", "DISMISSED", "EXPIRED"].includes(item.status) ||
        "execution_status" in item || "approval_run_id" in item) return false;
    const minute = 60000000000n;
    const start = utcNs(draft.start), delta = start - utcNs(draft.previous_start);
    const shift = draft.shift_minutes;
    return typeof shift === "number" && Math.abs(shift) >= 15 && shift === Number(delta / minute) &&
      utcNs(draft.prep_end) === start && utcNs(draft.prep_start) === start - 15n * minute;
  } catch {
    return false;
  }
}
