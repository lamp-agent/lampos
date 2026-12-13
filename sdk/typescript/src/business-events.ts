import { LamposError } from "./client.js";

export interface BusinessEventTrigger {
  id: string;
  session_id: string;
  agent_id: string;
  instruction: string;
  kind: "EVENT_STREAM";
  signed_events: false;
  revision: number;
  status: "ACTIVE" | "CANCELED" | "COMPLETED";
  created_at: string;
  updated_at: string;
  operation_id?: string;
  coalesce_window_ms?: number;
  max_batch_size?: number;
  next_fire_at?: string;
}

export interface BusinessEventReceipt {
  external_event_id: string;
  duplicate: boolean;
}

const runStates = [
  "QUEUED", "RUNNING", "WAITING_REMOTE_JOB", "WAITING_TIMER", "WAITING_SUBAGENTS",
  "WAITING_USER_INPUT", "WAITING_APPROVAL", "COMPLETED", "COMPLETED_SUPPRESSED",
  "FAILED", "CANCELED", "QUARANTINED_POISON_PILL",
] as const;
const reviewStates = ["OPEN", "REVIEWED", "CLOSED", "INELIGIBLE"] as const;
export type BusinessEventReviewState = typeof reviewStates[number];

export interface BusinessEventStatus {
  status: "BUFFERED" | typeof runStates[number];
  /** Both batch fields are absent before dispatch, including cancellation while buffered. */
  run_id?: string;
  batch_size?: number;
  /** Present only for a completed batch when includeReview was requested. */
  review_state?: BusinessEventReviewState;
}

export function batchStatus(value: unknown, includeReview: boolean): BusinessEventStatus {
  const row = value as BusinessEventStatus;
  try {
    if (!row || typeof row !== "object" || Array.isArray(row) || !Object.hasOwn(row, "status")) throw new TypeError();
    if (Object.hasOwn(row, "run_id")) {
      const review = includeReview && (row.status === "COMPLETED" || row.status === "COMPLETED_SUPPRESSED");
      if (row.status === "BUFFERED" || !runStates.includes(row.status) || !row.run_id || !row.batch_size ||
          !Object.hasOwn(row, "batch_size") || Object.keys(row).length !== (review ? 4 : 3)) {
        throw new TypeError();
      }
      if (review && (!Object.hasOwn(row, "review_state") || !row.review_state || !reviewStates.includes(row.review_state))) {
        throw new TypeError();
      }
      uuid(row.run_id);
      positive(row.batch_size, 32);
    } else if (Object.keys(row).length !== 1 || (row.status !== "BUFFERED" && row.status !== "CANCELED")) {
      throw new TypeError();
    }
  } catch {
    throw new LamposError(502, "Invalid event batch status", "invalid_response");
  }
  return row;
}

export type BusinessEventPayload = { [key: string]: JSONValue };
type JSONValue = string | number | boolean | null | JSONValue[] | BusinessEventPayload;

const utf8 = new TextEncoder();

export function checkOptions(options: object, allowed: string[]) {
  if (Object.keys(options).some(key => !allowed.includes(key))) throw new TypeError("Unknown event trigger option");
}

export function uuid(value: string): string {
  if (typeof value !== "string" || !/^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$/i.test(value)) {
    throw new TypeError("Expected a trigger or session UUID");
  }
  return value.toLowerCase();
}

export function agent(value: string): string {
  if (typeof value !== "string" || value.length > 64 || !/^(?:sys\.)?[a-z][a-z0-9]*(?:-[a-z0-9]+)*$/.test(value) ||
      /^(?:sys\.)?(?:aux|con|nul|prn|(?:com|lpt)[0-9])$/.test(value)) throw new TypeError("Invalid Agent ID");
  return value;
}

export function positive(value: number, maximum = Number.MAX_SAFE_INTEGER): number {
  if (!Number.isSafeInteger(value) || value < 1 || value > maximum) throw new TypeError("Invalid trigger revision, limit or batch setting");
  return value;
}

export function instruction(value: string): string {
  if (typeof value !== "string" || !value.trim() || /[\0\p{Cs}]/u.test(value) || utf8.encode(value).length > 8192) {
    throw new TypeError("Expected a nonblank instruction of at most 8192 UTF-8 bytes");
  }
  return value;
}

// Preserve JSON values across retries. Reject silent JSON.stringify coercions
// such as NaN into null or a Date into an ISO string.
function canonical(value: JSONValue, path: Set<object>): JSONValue {
  if (value === null || typeof value === "boolean" ||
      (typeof value === "number" && Number.isFinite(value)) ||
      (typeof value === "string" && !/[\0\p{Cs}]/u.test(value))) return value;
  if (!value || typeof value !== "object" || path.has(value)) throw new TypeError("Expected a JSON value");
  path.add(value);
  try {
    if (Array.isArray(value)) return Array.from(value, item => canonical(item, path));
    const proto = Object.getPrototypeOf(value);
    if (proto !== Object.prototype && proto !== null) throw new TypeError("Expected a plain JSON object");
    const result: BusinessEventPayload = Object.create(null);
    for (const key of Object.keys(value).sort()) {
      if (/[\0\p{Cs}]/u.test(key)) throw new TypeError("Invalid JSON object key");
      result[key] = canonical(value[key], path);
    }
    return result;
  } finally {
    path.delete(value);
  }
}

export function post(body: BusinessEventPayload): RequestInit {
  if ("payload" in body && (!body.payload || typeof body.payload !== "object" || Array.isArray(body.payload))) {
    throw new TypeError("Event payload must be a JSON object");
  }
  const encoded = JSON.stringify(canonical(body, new Set()));
  if (utf8.encode(encoded).length > 65536) throw new TypeError("Event request exceeds 64 KiB");
  return { method: "POST", body: encoded, headers: { "Content-Type": "application/json" } };
}

export function trigger(value: unknown, binding: Record<string, string>): BusinessEventTrigger {
  const row = value as BusinessEventTrigger;
  try {
    if (!row || row.kind !== "EVENT_STREAM" || row.signed_events !== false ||
        !["ACTIVE", "CANCELED", "COMPLETED"].includes(row.status) ||
        "hmac_secret_ref" in row || "snapshot" in row || "adapter" in row ||
        typeof row.created_at !== "string" || !row.created_at || typeof row.updated_at !== "string" || !row.updated_at ||
        Object.entries(binding).some(([key, expected]) => row[key as keyof BusinessEventTrigger] !== expected)) {
      throw new TypeError();
    }
    uuid(row.id);
    uuid(row.session_id);
    agent(row.agent_id);
    instruction(row.instruction);
    positive(row.revision);
    if (row.coalesce_window_ms !== undefined) positive(row.coalesce_window_ms, 86400000);
    if (row.max_batch_size !== undefined) positive(row.max_batch_size, 32);
  } catch {
    throw new LamposError(502, "Expected an unsigned event trigger for this binding", "invalid_response");
  }
  return row;
}
