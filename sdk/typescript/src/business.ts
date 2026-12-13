import * as events from "./business-events.js";
import type { BusinessEventPayload, BusinessEventReceipt, BusinessEventStatus, BusinessEventTrigger } from "./business-events.js";
import { LamposClient, LamposError, readJSON } from "./client.js";
import type { EvalEventDecision } from "./creator.js";
import type { FeedbackReason, RunRecord, SessionEvent, SessionSummary, StreamEvent, StreamOptions } from "./types.js";

export type { BusinessEventPayload, BusinessEventReceipt, BusinessEventReviewState, BusinessEventStatus,
  BusinessEventTrigger } from "./business-events.js";

const api = "/v1/agent-api";
const utf8 = new TextEncoder();

export type ActorType = "HUMAN" | "AGENT" | "SYSTEM";
export type DeliveryMode = "TRIGGER_RUN" | "INGEST_ONLY";
export type BriefingContentVerdict = "correct" | "incorrect";
export type LamposBusinessOptions = {
  baseUrl: string;
  actorId?: string;
  actorType?: ActorType;
  displayName?: string;
  fetchImpl?: typeof fetch;
} & ({ appKey: string; userId: string; accessToken?: never } | { accessToken: string; userId?: never; appKey?: never });

export interface AppToken {
  access_token: string;
  token_type: "Bearer";
  expires_in: number;
}

export interface BusinessSession extends SessionSummary {
  app_id: string;
  viewer: { app_id: string; tenant_id: string; user_id: string; actor_id: string; actor_type: ActorType };
  external_session_key?: string;
  topology?: "DIRECT" | "GROUP";
}

export interface ExternalMessageOptions {
  externalMessageId: string;
  deliveryMode?: DeliveryMode;
  replyToExternalMessageId?: string;
  botHopCount?: number;
}

export type ExternalReceipt = {
  session_id: string;
  stream_url: string;
  event_id: string;
  seq_no: number;
  duplicate: boolean;
} & ({ delivery_mode: "TRIGGER_RUN"; run_id: string } | { delivery_mode: "INGEST_ONLY"; run_id?: never });

export interface BusinessWebhook {
  event_id: string;
  app_id: string;
  agent_id: string;
  session_id: string;
  external_session_key: string;
  trigger_external_message_id: string;
  run_id: string;
  event_type: string;
  payload: { status: string; text?: string; delegated?: boolean; bot_hop_count?: number; [k: string]: unknown };
  created_at: string;
}

/** Authenticate the exact POST bytes. Commit deduplication by (app_id, event_id) before returning 2xx. */
export async function verifyBusinessWebhook(body: Uint8Array, params: {
  signature: string; eventId: string; appId: string; secret: string;
}): Promise<BusinessWebhook> {
  const key = utf8.encode(params.secret);
  if (key.length < 32 || key.length > 1024 || !params.eventId || !params.appId ||
      !(body instanceof Uint8Array) || !/^sha256=[a-f0-9]{64}$/.test(params.signature)) {
    throw new TypeError("Invalid webhook credentials or signature");
  }
  const raw = new Uint8Array(body);
  const sig = Uint8Array.from(params.signature.slice(7).match(/../g)!, s => parseInt(s, 16));
  const hmac = await crypto.subtle.importKey("raw", key, { name: "HMAC", hash: "SHA-256" }, false, ["verify"]);
  if (!(await crypto.subtle.verify("HMAC", hmac, sig, raw))) throw new Error("Invalid webhook signature");
  let event: BusinessWebhook;
  try {
    event = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(raw));
  } catch {
    throw new Error("Invalid webhook JSON");
  }
  if (!event || event.event_id !== params.eventId || event.app_id !== params.appId ||
      [event.agent_id, event.session_id, event.external_session_key, event.trigger_external_message_id,
        event.run_id, event.event_type, event.created_at, event.payload?.status].some(v => typeof v !== "string")) {
    throw new Error("Unexpected webhook envelope");
  }
  return event;
}

function external(id: string): string {
  if (typeof id !== "string" || !id || id.trim() !== id || utf8.encode(id).length > 256 || /[\p{Cc}\p{Cf}\p{Cs}]/u.test(id)) {
    throw new TypeError("Invalid external identifier");
  }
  return id;
}

function segment(value: string): string {
  if (typeof value !== "string" || !/^[A-Za-z0-9][A-Za-z0-9_.-]*$/.test(value)) throw new TypeError("Invalid Agent API identifier");
  return value;
}

class AppTransport extends LamposClient {
  async review(runId: string, decision: EvalEventDecision, contentVerdict?: BriefingContentVerdict): Promise<void> {
    const response = await this.rawFetch(api + "/runs/" + segment(runId) + "/briefing-review", {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ expected_decision: decision, content_verdict: contentVerdict }),
    });
    if (response.status !== 204) throw new LamposError(502, "Expected a briefing review receipt", "invalid_response");
  }

  async eventRequest(suffix: string, init: RequestInit, status: number): Promise<unknown> {
    const response = await this.rawFetch(api + "/triggers" + suffix, init);
    if (response.status !== status) throw new LamposError(502, "Unexpected trigger response status", "invalid_response");
    if (status !== 204) return readJSON(response);
  }

  async request<T>(path: string, init: RequestInit, keys: (keyof T)[]): Promise<T> {
    return readJSON<T>(await this.rawFetch(api + path, init), keys);
  }
}

/** Construct one server-side client per acting participant. */
export class LamposBusinessClient {
  readonly #http: AppTransport;
  readonly #usesKey: boolean;
  readonly #participant?: { actor_id: string; actor_type: ActorType; display_name: string };

  constructor(options: LamposBusinessOptions) {
    const url = new URL(options.baseUrl);
    if ((url.protocol !== "https:" && !(url.protocol === "http:" && /^(localhost|127(?:\.\d+){3}|\[::1\])$/.test(url.hostname)))
        || url.username || url.password || url.search || url.hash || url.pathname !== "/") {
      throw new TypeError("Expected an HTTPS Gateway origin or loopback HTTP");
    }
    const { appKey, userId, accessToken, actorType = "HUMAN", displayName } = options;
    if ((appKey === undefined) === (accessToken === undefined) || !["HUMAN", "AGENT", "SYSTEM"].includes(actorType)) {
      throw new TypeError("Choose one application credential and a valid actor type");
    }
    this.#usesKey = appKey !== undefined;
    const actor = options.actorId ?? userId;
    const auth: Record<string, string> = {};
    if (appKey !== undefined) {
      if (appKey.length < 32 || appKey.length > 1024 || !userId || utf8.encode(userId).length > 255) {
        throw new TypeError("An app key requires a valid userId");
      }
      auth["X-Lamp-App-Key"] = appKey;
      auth["X-Lamp-User-ID"] = external(userId);
      auth["X-Lamp-Actor-ID"] = external(actor!);
      auth["X-Lamp-Actor-Type"] = actorType;
    } else {
      if (!accessToken || userId !== undefined) throw new TypeError("A service bearer carries its own user identity");
      auth.Authorization = "Bearer " + accessToken;
    }
    if (Object.values(auth).some(v => !/^[ -~]+$/.test(v) || v.trim() !== v)) throw new TypeError("Invalid application header");
    if (actor !== undefined) {
      this.#participant = { actor_id: external(actor), actor_type: actorType, display_name: external(displayName ?? actor) };
    } else if (displayName !== undefined || actorType !== "HUMAN") {
      throw new TypeError("An explicit participant requires actorId");
    }
    const request = options.fetchImpl ?? globalThis.fetch.bind(globalThis);
    this.#http = new AppTransport({ baseUrl: url.origin, fetchImpl: (target, init) => {
      if (typeof target !== "string" || !target.startsWith(url.origin + api + "/")) throw new TypeError("Expected Agent API");
      const headers = new Headers(init?.headers);
      for (const [name, value] of Object.entries(auth)) headers.set(name, value);
      return request(target, { ...init, headers, redirect: "error", credentials: "omit" });
    } });
  }

  async exchangeToken(): Promise<AppToken> {
    if (!this.#usesKey) throw new TypeError("Token exchange requires an application key");
    return this.#http.request<AppToken>("/auth/token", { method: "POST" }, ["access_token", "token_type", "expires_in"]);
  }

  async getSession(sessionId: string): Promise<BusinessSession> {
    return this.#http.request<BusinessSession>(`/sessions/${segment(sessionId)}`, {}, ["id", "app_id", "viewer", "agent_id"]);
  }

  /** Bind an unsigned EVENT_STREAM to an existing application session. */
  async createEventTrigger(agentId: string, opts: {
    sessionId: string; instruction: string; operationId: string; coalesceWindowMs?: number; maxBatchSize?: number;
  }): Promise<BusinessEventTrigger> {
    events.checkOptions(opts, ["sessionId", "instruction", "operationId", "coalesceWindowMs", "maxBatchSize"]);
    const binding = {
      agent_id: events.agent(agentId), session_id: events.uuid(opts.sessionId), operation_id: external(opts.operationId),
    };
    const body: BusinessEventPayload = { ...binding, kind: "EVENT_STREAM", instruction: events.instruction(opts.instruction) };
    if (opts.coalesceWindowMs !== undefined) body.coalesce_window_ms = events.positive(opts.coalesceWindowMs, 86400000);
    if (opts.maxBatchSize !== undefined) body.max_batch_size = events.positive(opts.maxBatchSize, 32);
    return events.trigger(await this.#http.eventRequest("", events.post(body), 201), binding);
  }

  async getEventTrigger(triggerId: string): Promise<BusinessEventTrigger> {
    const id = events.uuid(triggerId);
    return events.trigger(await this.#http.eventRequest("/" + id, {}, 200), { id });
  }

  async listEventTriggers(agentId: string, opts: {
    sessionId: string; after?: string; limit?: number;
  }): Promise<BusinessEventTrigger[]> {
    events.checkOptions(opts, ["sessionId", "after", "limit"]);
    const binding = { agent_id: events.agent(agentId), session_id: events.uuid(opts.sessionId) };
    const limit = opts.limit === undefined ? 50 : events.positive(opts.limit, 200);
    const query = new URLSearchParams({ ...binding, kind: "EVENT_STREAM", limit: String(limit) });
    if (opts.after !== undefined) query.set("after", events.uuid(opts.after));
    const rows = await this.#http.eventRequest("?" + query, {}, 200);
    if (!Array.isArray(rows) || rows.length > limit) throw new LamposError(502, "Invalid event trigger list", "invalid_response");
    return rows.map(row => events.trigger(row, binding));
  }

  async cancelEventTrigger(triggerId: string, opts: { revision: number }): Promise<void> {
    events.checkOptions(opts, ["revision"]);
    const match = `"${events.positive(opts.revision)}"`;
    // Check the kind and signature requirement, but keep the caller's pinned revision.
    const trigger = await this.getEventTrigger(triggerId);
    await this.#http.eventRequest("/" + trigger.id, { method: "DELETE", headers: { "If-Match": match } }, 204);
  }

  async pushEvent(triggerId: string, payload: BusinessEventPayload, opts: {
    externalEventId: string; triggerRevision: number;
  }): Promise<BusinessEventReceipt> {
    events.checkOptions(opts, ["externalEventId", "triggerRevision"]);
    const id = external(opts.externalEventId);
    const init = events.post({ external_event_id: id, trigger_revision: events.positive(opts.triggerRevision), payload });
    const row = await this.#http.eventRequest("/" + events.uuid(triggerId) + "/events", init, 202) as BusinessEventReceipt;
    if (row.external_event_id !== id || typeof row.duplicate !== "boolean") {
      throw new LamposError(502, "Invalid trigger event receipt", "invalid_response");
    }
    return row;
  }

  #requireBusinessHuman(): void {
    if (!this.#usesKey || this.#participant?.actor_type !== "HUMAN") {
      throw new TypeError("Expected the application key and original human participant");
    }
  }

  /** Resolve a receipt and optionally check review eligibility for a completed batch. */
  async getEventStatus(triggerId: string, externalEventId: string, options: {
    includeReview?: boolean;
  } = {}): Promise<BusinessEventStatus> {
    this.#requireBusinessHuman();
    if (!options || typeof options !== "object" || Array.isArray(options)) throw new TypeError("Invalid lookup options");
    events.checkOptions(options, ["includeReview"]);
    const { includeReview = false } = options;
    if (typeof includeReview !== "boolean") throw new TypeError("includeReview must be a boolean");
    const path = "/" + events.uuid(triggerId) + "/event-status";
    const body: BusinessEventPayload = { external_event_id: external(externalEventId) };
    if (includeReview) body.include_review = true;
    return events.batchStatus(await this.#http.eventRequest(path, events.post(body), 200), includeReview);
  }

  async sendAgentMessage(agentId: string, text: string, options: ExternalMessageOptions & {
    externalSessionKey: string; topology?: "DIRECT" | "GROUP";
  }): Promise<ExternalReceipt> {
    const topology = options.topology ?? "DIRECT";
    if (!["DIRECT", "GROUP"].includes(topology)) throw new TypeError("Invalid room topology");
    return this.#submit(`agents/${segment(agentId)}`, text, options, {
      external_session_key: external(options.externalSessionKey), topology, upsert_session: true,
    });
  }

  async sendMessage(sessionId: string, text: string, options: ExternalMessageOptions): Promise<ExternalReceipt> {
    return this.#submit(`sessions/${segment(sessionId)}`, text, options);
  }

  async #submit(target: string, text: string, opts: ExternalMessageOptions, room = {}): Promise<ExternalReceipt> {
    const { deliveryMode = "TRIGGER_RUN", botHopCount, replyToExternalMessageId } = opts;
    if (external(opts.externalMessageId).startsWith("lamp:event:") || !["TRIGGER_RUN", "INGEST_ONLY"].includes(deliveryMode) ||
        (botHopCount !== undefined && (!Number.isInteger(botHopCount) || botHopCount < 0 || botHopCount > 65535))) {
      throw new TypeError("Invalid external message");
    }
    if (replyToExternalMessageId !== undefined && !this.#participant) throw new TypeError("A reply needs an explicit participant");
    const receipt = await this.#http.request<ExternalReceipt>(`/${target}/messages`, {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ ...room, text, external_message_id: opts.externalMessageId, delivery_mode: deliveryMode,
        participant: replyToExternalMessageId === undefined ? this.#participant :
          { ...this.#participant, reply_to_external_message_id: external(replyToExternalMessageId) }, bot_hop_count: botHopCount }),
    }, ["session_id", "stream_url", "event_id", "seq_no", "duplicate", "delivery_mode"]);
    if (!["TRIGGER_RUN", "INGEST_ONLY"].includes(receipt.delivery_mode) ||
        (receipt.delivery_mode === "TRIGGER_RUN" ? !receipt.run_id : "run_id" in receipt)) {
      throw new LamposError(502, "Invalid external receipt", "invalid_response");
    }
    return receipt;
  }

  async getRun(runId: string): Promise<RunRecord> {
    return this.#http.getRun(segment(runId));
  }

  async getSessionEvents(sessionId: string, options?: { afterSeq?: number; limit?: number }): Promise<SessionEvent[]> {
    return this.#http.getSessionEvents(segment(sessionId), options);
  }

  /** List recent authorized runs, newest first. Omit status to include suppressed runs. */
  async listSessionRuns(sessionId: string, options: {
    limit?: number; status?: "WAITING_USER_INPUT" | "WAITING_APPROVAL";
  } = {}): Promise<RunRecord[]> {
    const id = events.uuid(sessionId);
    const { limit = 50, status } = options;
    if (status !== undefined && status !== "WAITING_USER_INPUT" && status !== "WAITING_APPROVAL") {
      throw new TypeError("Invalid run status filter");
    }
    const query = new URLSearchParams({ limit: String(events.positive(limit, 200)) });
    if (status !== undefined) query.set("status", status);
    const rows = await this.#http.request<RunRecord[]>("/sessions/" + id + "/runs?" + query, {}, []);
    if (!Array.isArray(rows) || rows.length > limit || rows.some(row =>
      !row?.id || row.session_id !== id || !row.status || (status && row.status !== status))) {
      throw new LamposError(502, "Invalid session runs", "invalid_response");
    }
    return rows;
  }

  async negativeFeedback(runId: string, reason?: FeedbackReason): Promise<void> {
    await this.#http.negativeFeedback(segment(runId), reason);
  }

  /** Record a decision and optionally assess an expected, published brief. */
  async reviewBriefing(runId: string, expectedDecision: EvalEventDecision, contentVerdict?: BriefingContentVerdict): Promise<void> {
    this.#requireBusinessHuman();
    if (expectedDecision !== "publish" && expectedDecision !== "suppress") throw new TypeError("Expected publish or suppress");
    if (contentVerdict !== undefined &&
        (expectedDecision !== "publish" || (contentVerdict !== "correct" && contentVerdict !== "incorrect"))) {
      throw new TypeError("Only an expected publication accepts a correct or incorrect content verdict");
    }
    await this.#http.review(runId, expectedDecision, contentVerdict);
  }

  async cancelRun(runId: string): Promise<RunRecord> {
    return this.#http.cancelRun(segment(runId));
  }

  async approveHitl(...[runId, ...rest]: Parameters<LamposClient["approveHitl"]>): Promise<RunRecord> {
    return this.#http.approveHitl(segment(runId), ...rest);
  }

  async respondToQuestion(...[runId, ...rest]: Parameters<LamposClient["respondToQuestion"]>): Promise<RunRecord> {
    return this.#http.respondToQuestion(segment(runId), ...rest);
  }

  streamRun(receipt: ExternalReceipt, options: StreamOptions = {}): AsyncGenerator<StreamEvent> {
    if (receipt.delivery_mode !== "TRIGGER_RUN" || !receipt.run_id) throw new TypeError("No run was scheduled for this message");
    segment(receipt.session_id);
    return this.#http.streamRun(receipt, options);
  }
}
