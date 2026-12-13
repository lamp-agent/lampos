import { GatewayError, jsonBody, request, type HistoryEvent, type Me, type Session } from "./gateway";
import type { AssistantTurn, Transcript } from "./view";

const pageSize = 200;
type Display = "text" | "pulse" | "voice" | "media" | "activity";
type Message = HistoryEvent & { message_id: string; im_seq: number; display: Display };
type Page = { session_id: string; lineage_revision: number; cursor: number; more: boolean; messages: Message[] };
export type ConversationEvent = HistoryEvent & Partial<Pick<Message, "message_id" | "im_seq" | "display">>;
export class TimelineChanged extends Error {}
export type Activity = { id: string; label: string; computer: boolean };
type Receipt = { ID: string; Name: string };

// Only the committed IM row can attribute feedback. A projected turn ID,
// neighboring receipt or identical answer is never enough. The recent runs
// window is paginated and cannot establish ownership for an older reply.
const runID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
export function feedbackRun(viewer: Pick<Me, "user" | "dot">, session: Session, event: ConversationEvent) {
  if (!viewer.user.id || !viewer.user.tenant_id || viewer.user.tenant_id.startsWith("app.") ||
      viewer.dot.user_id !== viewer.user.id || !viewer.dot.id || session.dot_id !== viewer.dot.id ||
      !session.id || session.status !== "ACTIVE" || session.app_id || session.parent_session_id ||
      (session.kind !== "PRIMARY_DOT" && session.kind !== "TASK_SUBSESSION")) return;
  if (!event.message_id || !Number.isSafeInteger(event.im_seq) || !event.im_seq || event.im_seq < 1 ||
      event.session_id !== session.id || (event.source_session_id && event.source_session_id !== session.id) ||
      event.role !== "assistant" || event.modality !== "TEXT" || event.display !== "text" ||
      event.call || event.personal_pulse || event.subtype || event.tool ||
      typeof event.run_id !== "string" || !runID.test(event.run_id)) return;
  return event.run_id;
}

export const feedbackReasons = ["incorrect_answer", "wrong_tool", "missed_context", "incomplete_task", "slow_response"] as const;
export type FeedbackReason = (typeof feedbackReasons)[number];

export async function reportReply(run: string, reason: FeedbackReason | undefined, signal: AbortSignal) {
  if (!runID.test(run) || (reason !== undefined && !feedbackReasons.includes(reason))) {
    throw new Error("Invalid feedback selection.");
  }
  const response = await request("/runs/" + encodeURIComponent(run) + "/feedback", {
    ...jsonBody({ rating: "negative", reason }), signal, redirect: "error",
  });
  if (response.status !== 204) {
    await response.body?.cancel();
    throw new Error("Feedback was not confirmed.");
  }
}

// A committed answer may arrive before its view, or vice versa. Join on
// immutable identity, never on matching text (two identical replies are valid).
export function joinMessages(events: ConversationEvent[], turns: Transcript, revised: boolean, activeRuns: Set<string>) {
  const byEvent = new Map<string, ConversationEvent>();
  const byRun = new Map<string, ConversationEvent>();
  for (const event of events) {
    byEvent.set(event.id, event);
    if (event.role !== "assistant" || event.modality === "TOOL") continue;
    if (event.run_id) byRun.set(event.run_id, event);
  }
  const anchored = new Map<string, AssistantTurn>();
  const unanchored: AssistantTurn[] = [];
  for (const turn of turns.values()) {
    const event = turn.eventId ? byEvent.get(turn.eventId) : byRun.get(turn.id);
    if (event && (event.role !== "assistant" || event.modality === "TOOL" ||
        (event.run_id && event.run_id !== turn.id) || event.personal_pulse || event.call ||
        (event.source_session_id && event.source_session_id !== event.session_id))) continue;
    if (!turn.plan && !turn.swarms?.length && !turn.previews?.length && !turn.checkpoints?.length &&
        !turn.expiredSteers?.length && !turn.steps.some(step => step.blocks.length)) continue;
    if (event) anchored.set(event.id, turn);
    else if (!revised || activeRuns.has(turn.id)) unanchored.push(turn);
  }
  return { anchored, unanchored };
}

// IDs from a model can recur on a later step or in a different conversation.
// A projected receipt covers one occurrence only. Older ledgers omit run_id,
// so use the next committed answer in the same user turn as their anchor.
export function joinReceipts(session: string, events: ConversationEvent[],
  anchored: Map<string, AssistantTurn>, unanchored: AssistantTurn[]) {
  const projected = new Map<string, number>();
  const results = new Map<string, number>();
  const receipts = new Map<string, Receipt[]>();
  const historical: Activity[] = [], live: Activity[] = [];
  const computer = /computer|terminal|browser|sandbox|desktop/i;
  const key = (source: string, run: string | number, call: string, name = "") => JSON.stringify([source, run, call, name]);
  function take(index: Map<string, number>, id: string) {
    const count = index.get(id) || 0;
    if (count) index.set(id, count - 1);
    return count > 0;
  }
  for (const turn of [...anchored.values(), ...unanchored]) {
    for (const step of turn.steps) for (const block of step.blocks) {
      if (block.type !== "tool") continue;
      const id = key(session, turn.id, block.id, block.name === "Tool" ? "" : block.name);
      projected.set(id, (projected.get(id) || 0) + 1);
      if (computer.test(block.name)) live.push({
        id: turn.id + "/" + step.step + "/" + block.id, computer: true,
        label: block.name.replace(/[_.]/g, " ") + " · " + block.status.toLowerCase(),
      });
    }
  }
  // Bind an open tail only when there is a single plausible projection.
  // Failed turns may also have committed tool steps without a final answer.
  const pending = unanchored.filter(t => t.steps.some(s => s.blocks.some(b => b.type === "tool")));
  let inferred = pending.length === 1 ? pending[0].id : "";
  // A numeric boundary cannot collide with a string run ID. Results with
  // no run attribution must still stay within their own conversation turn.
  let boundary = events.length;
  for (let i = events.length - 1; i >= 0; i--) {
    const event = events[i];
    if (event.session_id !== session) continue;
    const source = event.source_session_id || event.session_id;
    if (event.modality !== "TOOL") {
      if (event.call || event.personal_pulse || event.subtype === "STEER") continue;
      if (event.role === "assistant" || event.role === "user") boundary = i;
      if (event.role === "assistant") inferred = event.run_id || anchored.get(event.id)?.id || "";
      if (event.role === "user") inferred = "";
      continue;
    }
    if (!event.tool) continue;
    const run = event.run_id || inferred || boundary;
    if (event.tool.ToolCallID) {
      const id = key(source, run, event.tool.ToolCallID);
      results.set(id, (results.get(id) || 0) + 1);
    }
    const remaining: Receipt[] = [];
    const calls = event.tool.ToolCalls || [];
    for (let index = calls.length - 1; index >= 0; index--) {
      const call = calls[index];
      const id = key(source, run, call.ID);
      const finished = take(results, id);
      // Never consume a different tool that reused the same ID on another
      // step. A completion-only projection can lack the original tool name.
      if (take(projected, key(source, run, call.ID, call.Name)) || take(projected, id)) continue;
      remaining.push(call);
      if (computer.test(call.Name)) historical.push({
        id: event.id + "/" + call.ID, computer: true,
        label: call.Name.replace(/[_.]/g, " ") + (finished ? " · finished" : " · requested"),
      });
    }
    if (remaining.length) receipts.set(event.id, remaining.reverse());
  }
  return { receipts, logs: [...historical.reverse(), ...live].slice(-64) };
}

function position(value: number) {
  return Number.isSafeInteger(value) && value >= 0;
}

// One reader lives for one authenticated thread. Only its IM cursor travels
// to /im. The canonical seq_no still addresses fork and rewind operations.
export class MessageReader {
  private readonly path: string;
  private cursor = 0;
  private legacy = false;
  private started = false;
  private readonly events = new Map<string, string>();
  private readonly messages = new Map<string, string>();

  constructor(private readonly id: string, private revision?: number) {
    this.path = "/sessions/" + encodeURIComponent(id);
  }

  async next(signal: AbortSignal): Promise<{ rows: ConversationEvent[]; more: boolean; replace: boolean }> {
    let replace = false;
    let response: Response | undefined;
    if (!this.legacy) {
      const path = (after = this.cursor) => this.path + "/im?after_seq=" + after + "&limit=" + pageSize +
        (this.revision == null ? "" : "&lineage_revision=" + this.revision);
      try {
        response = await request(path(), { signal });
      } catch (error) {
        if (!(error instanceof GatewayError)) throw error;
        if (!this.started && error.status === 404 && !error.code) {
          // A pre-IM BFF only has /events. Never treat denial or temporary
          // unavailability as an invitation to switch history sources.
          this.legacy = true;
        } else if (error.status === 409 && error.code === "invalid_im_cursor" && this.cursor > 0) {
          // An ephemeral BFF was replaced. Ask it to rebuild from committed
          // events, and replace the old page only after a successful read.
          response = await request(path(0), { signal });
          replace = true;
        } else throw error;
      }
    }
    response ??= await request(this.path + "/events?after_seq=" + this.cursor + "&limit=" + pageSize, { signal });
    const header = response.headers.get("X-Lineage-Revision");
    const body = await response.json();
    signal.throwIfAborted();
    const page: Page | undefined = this.legacy ? undefined : body;
    if (!this.legacy && (!page || page.session_id !== this.id || !position(page.lineage_revision))) {
      throw new Error("Unexpected message timeline.");
    }
    const revision = page?.lineage_revision ?? (header === null ? undefined : Number(header));
    if (revision !== undefined) {
      if (!position(revision) || (header !== null && header !== String(revision))) throw new Error("Invalid timeline revision.");
      if (this.revision !== undefined && revision !== this.revision) throw new TimelineChanged("Timeline changed.");
    }

    const rows: ConversationEvent[] = page ? page.messages : body;
    if (!Array.isArray(rows) || rows.length > pageSize) throw new Error("Invalid message page.");
    const after = replace ? 0 : this.cursor;
    let last = after;
    const accepted: ConversationEvent[] = [];
    const events = new Map<string, string>();
    const messages = new Map<string, string>();
    for (const row of rows) {
      const seq = page ? row.im_seq : row.seq_no;
      if (row.session_id !== this.id || !row.id || typeof row.id !== "string" || !position(row.seq_no) || !row.seq_no ||
          seq == null || !position(seq) || seq <= last || (row.text != null && typeof row.text !== "string")) {
        throw new Error("Invalid message position or session.");
      }
      if (page && (typeof row.message_id !== "string" || !row.message_id ||
          !["text", "pulse", "voice", "media", "activity"].includes(row.display || ""))) {
        throw new Error("Invalid message identity.");
      }
      last = seq;
      const key = row.message_id ?? row.id;
      const prior = events.get(row.id) ?? (replace ? undefined : this.events.get(row.id));
      const source = messages.get(key) ?? (replace ? undefined : this.messages.get(key));
      if (prior || source) {
        if (prior !== key || source !== row.id) throw new Error("Conflicting message identity.");
        continue;
      }
      events.set(row.id, key);
      messages.set(key, row.id);
      accepted.push(row);
    }
    // An IM page may also cover skipped internal events with no visible row.
    const cursor = page ? page.cursor : last;
    const more = page ? page.more : rows.length === pageSize;
    if (!position(cursor) || cursor < last || typeof more !== "boolean" || (more && cursor === after)) {
      throw new Error("Invalid message cursor.");
    }
    if (replace) { this.events.clear(); this.messages.clear(); }
    for (const [id, key] of events) { this.events.set(id, key); this.messages.set(key, id); }
    this.cursor = cursor;
    this.revision ??= revision;
    this.started = true;
    return { rows: accepted, more, replace };
  }
}
