import * as events from "./business-events.js";
import type { BusinessEventPayload, BusinessEventReceipt, BusinessEventStatus, BusinessEventTrigger } from "./business-events.js";
import { LamposClient, LamposError, readJSON } from "./client.js";
import type { EvalEventDecision } from "./creator.js";
import { businessOutcomes, type BusinessOutcome } from "./types.js";
import type {
  CallAccess,
  FeedbackReason,
  HitlDecision,
  MemoryEvidencePage,
  MemoryItem,
  MemoryPage,
  RunRecord,
  SessionEvent,
  SessionSummary,
  SteerItem,
  StreamEvent,
  StreamOptions,
} from "./types.js";

export type { BusinessEventPayload, BusinessEventReceipt, BusinessEventReviewState, BusinessEventStatus,
  BusinessEventTrigger } from "./business-events.js";

const api = "/v1/agent-api";
const utf8 = new TextEncoder();

export type ActorType = "HUMAN" | "AGENT" | "SYSTEM";
export type DeliveryMode = "TRIGGER_RUN" | "INGEST_ONLY";
export type BriefingContentVerdict = "correct" | "incorrect";
export type EventContextMode = "ISOLATED" | "SESSION_MEMORY";
export type MemoryScope = "USER_GLOBAL" | "AGENT_SCOPED";
export type MemoryInputKind = "FACT" | "SEMANTIC" | "PROCEDURAL";
export type CallModeInput = "VOICE_ONLY" | "VIDEO_CALL" | "voice" | "audio" | "video";
export type CallTransport = "websocket" | "livekit" | "auto";

export interface CanvasSelection {
  canvas_id: string;
  base_revision: number;
  start_line: number;
  end_line: number;
  selected_text: string;
}

export interface UploadedAttachment {
  attachment_id: string;
  media_type: string;
}

export interface ArtifactReference {
  artifact_id: string;
  artifact_uri: string;
  mime_type: string;
  size_bytes: number;
  line_count: number;
  sha256: string;
  [k: string]: unknown;
}

export interface ArtifactAccess {
  url: string;
  expires_at: string;
}

export interface CanvasDocument {
  canvas_id: string;
  session_id: string;
  agent_id: string;
  title: string;
  kind: string;
  language: string;
  content: string;
  current_revision: number;
  updated_by: string;
  created_at: string;
  updated_at: string;
}

export interface CanvasRevision {
  revision: number;
  author_type: string;
  author_id: string;
  patch_summary: string;
  hunks: Record<string, unknown>[];
  created_at: string;
}

export interface CanvasRevisionPage {
  revisions: CanvasRevision[];
  next_before?: number;
}

export interface CoreMemorySlots {
  identity: string;
  preferences: string;
  active_projects: string;
  communication_style: string;
  constraints: string;
}

export interface CoreMemory {
  scope: string;
  agent_id: string;
  content: string;
  version: number;
  token_count: number;
  max_tokens: number;
  core_slots: CoreMemorySlots;
}

export interface SessionPlan {
  session_id: string;
  run_id: string;
  plan: Record<string, unknown> | null;
}

export interface QueueItem {
  id: string;
  session_id: string;
  position: number;
  text: string;
  status: string;
  attachment_count: number;
}

export interface PreviewAccess {
  url: string;
  expires_at: string;
}

export interface ComputerState {
  id: string;
  state: string;
}

export interface ComputerStatus extends ComputerState {
  active_lease_count: number;
}

export interface ComputerLeaseAccess {
  url: string;
  lease_id: string;
  expires_at: string;
  ticket_expires_at: string;
  ticket: string;
  subprotocols: string[];
}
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
  attachmentIds?: string[];
  canvasSelection?: CanvasSelection;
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

function resourceSegment(value: string): string {
  if (typeof value !== "string" || !/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,254}$/.test(value)) {
    throw new TypeError("Invalid Agent API resource identifier");
  }
  return value;
}

function contentTypeHeader(value: string): string {
  if (typeof value !== "string" || !value.trim() || !/^[ -~]+$/.test(value) || value.includes("\r") || value.includes("\n")) {
    throw new TypeError("Invalid content type");
  }
  return value.trim();
}

function idempotencyHeader(value?: string): Record<string, string> {
  if (value === undefined) return {};
  if (typeof value !== "string" || !value.trim() || utf8.encode(value).length > 200) {
    throw new TypeError("Invalid idempotency key");
  }
  return { "Idempotency-Key": value };
}

class AppTransport extends LamposClient {
  readonly #origin: string;

  constructor(origin: string, fetchImpl: typeof fetch) {
    super({ baseUrl: origin, fetchImpl });
    this.#origin = origin;
  }

  async report(runId: string, kind: "briefing-review" | "business-outcome", body: object): Promise<void> {
    const response = await this.rawFetch(api + "/runs/" + segment(runId) + "/" + kind, {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    if (response.status !== 204) throw new LamposError(502, "Expected a business report receipt", "invalid_response");
  }

  async eventRequest(suffix: string, init: RequestInit, status: number): Promise<unknown> {
    const response = await this.rawFetch(api + "/triggers" + suffix, init);
    if (response.status !== status) throw new LamposError(502, "Unexpected trigger response status", "invalid_response");
    if (status !== 204) return readJSON(response);
  }

  async request<T>(path: string, init: RequestInit, keys: (keyof T)[]): Promise<T> {
    return readJSON<T>(await this.rawFetch(api + path, init), keys);
  }

  async requestArray<T>(path: string, init: RequestInit = {}): Promise<T[]> {
    const value: unknown = await (await this.rawFetch(api + path, init)).json().catch(() => undefined);
    if (!Array.isArray(value)) throw new LamposError(502, "Expected array response", "invalid_response");
    return value as T[];
  }

  async uploadBytes<T>(path: string, data: Uint8Array, contentType: string, keys: (keyof T)[]): Promise<T> {
    if (!(data instanceof Uint8Array) || data.byteLength === 0) {
      throw new TypeError("Upload data must be non-empty bytes");
    }
    const body = new Uint8Array(data);
    return readJSON<T>(await this.rawFetch(api + path, {
      method: "POST",
      headers: { "Content-Type": contentTypeHeader(contentType) },
      body,
    }), keys);
  }

  async downloadBytes(rawUrl: string): Promise<Uint8Array> {
    if (typeof rawUrl !== "string" || !rawUrl.trim()) {
      throw new LamposError(502, "Invalid artifact download URL", "invalid_response");
    }
    if (rawUrl.startsWith("/") && (rawUrl.startsWith("//") || rawUrl.includes("\\"))) {
      throw new LamposError(502, "Unsafe artifact download URL", "invalid_response");
    }
    let resolved: URL;
    try {
      resolved = rawUrl.startsWith("/") ? new URL(rawUrl, this.#origin) : new URL(rawUrl);
    } catch {
      throw new LamposError(502, "Invalid artifact download URL", "invalid_response");
    }
    if ((resolved.protocol !== "http:" && resolved.protocol !== "https:")
        || resolved.origin !== this.#origin
        || resolved.username || resolved.password || resolved.hash
        || !resolved.pathname.startsWith(api + "/")) {
      throw new LamposError(502, "Artifact download URL must match the Gateway origin", "invalid_response");
    }
    let decodedPath: string;
    try {
      decodedPath = decodeURIComponent(resolved.pathname);
    } catch {
      throw new LamposError(502, "Unsafe artifact download URL", "invalid_response");
    }
    if (decodedPath.includes("\\") || decodedPath.split("/").includes("..")) {
      throw new LamposError(502, "Unsafe artifact download URL", "invalid_response");
    }
    const res = await this.rawFetch(resolved.pathname + resolved.search, { method: "GET" });
    return new Uint8Array(await res.arrayBuffer());
  }

  async deleteNoContent(path: string, message: string): Promise<void> {
    const res = await this.rawFetch(api + path, { method: "DELETE" });
    if (res.status !== 204) throw new LamposError(502, message, "invalid_response");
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
    this.#http = new AppTransport(url.origin, (target, init) => {
      if (typeof target !== "string" || !target.startsWith(url.origin + api + "/")) throw new TypeError("Expected Agent API");
      const headers = new Headers(init?.headers);
      for (const [name, value] of Object.entries(auth)) headers.set(name, value);
      return request(target, { ...init, headers, redirect: "error", credentials: "omit" });
    });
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
    contextMode?: EventContextMode;
  }): Promise<BusinessEventTrigger> {
    events.checkOptions(opts, ["sessionId", "instruction", "operationId", "coalesceWindowMs", "maxBatchSize", "contextMode"]);
    if (opts.contextMode !== undefined && opts.contextMode !== "ISOLATED" && opts.contextMode !== "SESSION_MEMORY") {
      throw new TypeError("Invalid event trigger contextMode");
    }
    const binding = {
      agent_id: events.agent(agentId), session_id: events.uuid(opts.sessionId), operation_id: external(opts.operationId),
    };
    const body: BusinessEventPayload = { ...binding, kind: "EVENT_STREAM", instruction: events.instruction(opts.instruction) };
    if (opts.coalesceWindowMs !== undefined) body.coalesce_window_ms = events.positive(opts.coalesceWindowMs, 86400000);
    if (opts.maxBatchSize !== undefined) body.max_batch_size = events.positive(opts.maxBatchSize, 32);
    if (opts.contextMode !== undefined) body.context_mode = opts.contextMode;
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
    const { deliveryMode = "TRIGGER_RUN", botHopCount, replyToExternalMessageId, attachmentIds, canvasSelection } = opts;
    if (external(opts.externalMessageId).startsWith("lamp:event:") || !["TRIGGER_RUN", "INGEST_ONLY"].includes(deliveryMode) ||
        (botHopCount !== undefined && (!Number.isInteger(botHopCount) || botHopCount < 0 || botHopCount > 65535))) {
      throw new TypeError("Invalid external message");
    }
    if (replyToExternalMessageId !== undefined && !this.#participant) throw new TypeError("A reply needs an explicit participant");
    const payload: Record<string, unknown> = {
      ...room,
      text,
      external_message_id: opts.externalMessageId,
      delivery_mode: deliveryMode,
      participant: replyToExternalMessageId === undefined ? this.#participant :
        { ...this.#participant, reply_to_external_message_id: external(replyToExternalMessageId) },
      bot_hop_count: botHopCount,
    };
    if (attachmentIds !== undefined) payload.attachment_ids = attachmentIds;
    if (canvasSelection !== undefined) payload.canvas_selection = canvasSelection;
    const receipt = await this.#http.request<ExternalReceipt>(`/${target}/messages`, {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    }, ["session_id", "stream_url", "event_id", "seq_no", "duplicate", "delivery_mode"]);
    if (!["TRIGGER_RUN", "INGEST_ONLY"].includes(receipt.delivery_mode) ||
        (receipt.delivery_mode === "TRIGGER_RUN" ? !receipt.run_id : "run_id" in receipt)) {
      throw new LamposError(502, "Invalid external receipt", "invalid_response");
    }
    return receipt;
  }

  // Multimodal & Artifacts

  async uploadAttachment(data: Uint8Array, contentType: string): Promise<UploadedAttachment> {
    return this.#http.uploadBytes<UploadedAttachment>("/attachments", data, contentType, ["attachment_id", "media_type"]);
  }

  async uploadArtifact(sessionId: string, data: Uint8Array, contentType: string): Promise<ArtifactReference> {
    return this.#http.uploadBytes<ArtifactReference>(
      `/sessions/${segment(sessionId)}/artifacts`,
      data,
      contentType,
      ["artifact_id", "artifact_uri", "mime_type", "size_bytes", "line_count", "sha256"],
    );
  }

  async getArtifact(sessionId: string, ref: string): Promise<ArtifactReference> {
    return this.#http.request<ArtifactReference>(
      `/sessions/${segment(sessionId)}/artifacts/${resourceSegment(ref)}`,
      {},
      ["artifact_id", "artifact_uri", "mime_type", "size_bytes", "line_count", "sha256"],
    );
  }

  async getArtifactAccess(sessionId: string, ref: string): Promise<ArtifactAccess> {
    return this.#http.request<ArtifactAccess>(
      `/sessions/${segment(sessionId)}/artifacts/${resourceSegment(ref)}/access`,
      {},
      ["url", "expires_at"],
    );
  }

  async downloadArtifact(sessionId: string, ref: string): Promise<Uint8Array> {
    const access = await this.getArtifactAccess(sessionId, ref);
    return this.#http.downloadBytes(access.url);
  }

  // Collaborative Canvas

  async getCanvas(canvasId: string, sessionId: string, options: { revision?: number } = {}): Promise<CanvasDocument> {
    const query = new URLSearchParams({ session_id: segment(sessionId) });
    if (options.revision !== undefined) query.set("revision", String(events.positive(options.revision)));
    return this.#http.request<CanvasDocument>(
      `/canvases/${segment(canvasId)}?${query}`,
      {},
      ["canvas_id", "session_id", "agent_id", "title", "kind", "language", "content", "current_revision", "updated_by", "created_at", "updated_at"],
    );
  }

  async updateCanvas(
    canvasId: string, sessionId: string, content: string, expectedRevision: number,
    options: { idempotencyKey?: string } = {},
  ): Promise<CanvasDocument> {
    if (typeof content !== "string") throw new TypeError("Canvas content must be a string");
    const rev = events.positive(expectedRevision);
    const query = new URLSearchParams({ session_id: segment(sessionId) });
    return this.#http.request<CanvasDocument>(
      `/canvases/${segment(canvasId)}?${query}`,
      {
        method: "PUT",
        headers: {
          "Content-Type": "application/json",
          "If-Match": `"${rev}"`,
          ...idempotencyHeader(options.idempotencyKey),
        },
        body: JSON.stringify({ content, expected_revision: rev }),
      },
      ["canvas_id", "session_id", "agent_id", "title", "kind", "language", "content", "current_revision", "updated_by", "created_at", "updated_at"],
    );
  }

  async listCanvasRevisions(
    canvasId: string, sessionId: string, options: { before?: number; limit?: number } = {},
  ): Promise<CanvasRevisionPage> {
    const query = new URLSearchParams({ session_id: segment(sessionId) });
    if (options.before !== undefined) query.set("before", String(events.positive(options.before)));
    if (options.limit !== undefined) query.set("limit", String(events.positive(options.limit, 200)));
    return this.#http.request<CanvasRevisionPage>(`/canvases/${segment(canvasId)}/revisions?${query}`, {}, ["revisions"]);
  }

  // Scoped User Memory

  async getCoreMemory(agentId?: string): Promise<CoreMemory> {
    const suffix = agentId !== undefined ? "?" + new URLSearchParams({ agent_id: events.agent(agentId) }) : "";
    return this.#http.request<CoreMemory>(
      `/memory/core${suffix}`,
      {},
      ["scope", "agent_id", "content", "version", "token_count", "max_tokens", "core_slots"],
    );
  }

  async updateCoreMemory(options: {
    content?: string;
    coreSlots?: Partial<CoreMemorySlots>;
    agentId?: string;
    expectedVersion?: number;
  } = {}): Promise<CoreMemory> {
    const { content = "", coreSlots, agentId, expectedVersion } = options;
    if (expectedVersion !== undefined && (!Number.isSafeInteger(expectedVersion) || expectedVersion < 0)) {
      throw new TypeError("expectedVersion must be a non-negative integer");
    }
    if (!content && coreSlots === undefined) throw new TypeError("Supply content or coreSlots");
    const body: Record<string, unknown> = {};
    if (content || coreSlots === undefined) body.content = content;
    if (coreSlots !== undefined) body.core_slots = coreSlots;
    if (agentId !== undefined) body.agent_id = events.agent(agentId);
    if (expectedVersion !== undefined) body.expected_version = expectedVersion;
    return this.#http.request<CoreMemory>(
      "/memory/core",
      { method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) },
      ["scope", "agent_id", "content", "version", "token_count", "max_tokens", "core_slots"],
    );
  }

  async listMemories(options: {
    q?: string;
    kind?: string;
    limit?: number;
    history?: boolean;
    agentId?: string;
  } = {}): Promise<MemoryPage> {
    const query = new URLSearchParams();
    if (options.q !== undefined) query.set("q", options.q);
    if (options.kind !== undefined) {
      if (!["ALL", "FACT", "SEMANTIC", "PROCEDURAL"].includes(options.kind)) {
        throw new TypeError("Invalid memory kind");
      }
      query.set("kind", options.kind);
    }
    if (options.limit !== undefined) query.set("limit", String(events.positive(options.limit, 100)));
    if (options.history !== undefined) {
      if (typeof options.history !== "boolean") throw new TypeError("history must be a boolean");
      query.set("history", options.history ? "true" : "false");
    }
    if (options.agentId !== undefined) query.set("agent_id", events.agent(options.agentId));
    const suffix = query.size ? "?" + query : "";
    return this.#http.request<MemoryPage>(`/memory/items${suffix}`, {}, ["items", "evidence_time_available"]);
  }

  async createMemory(fact: string, options: {
    kind?: MemoryInputKind;
    scope?: MemoryScope;
    agentId?: string;
    salience?: number;
  } = {}): Promise<MemoryItem> {
    const { kind = "FACT", agentId, salience = 3 } = options;
    if (typeof fact !== "string" || !fact.trim() || utf8.encode(fact).length > 2048) {
      throw new TypeError("Memory fact must be 1..2048 UTF-8 bytes");
    }
    if (!["FACT", "SEMANTIC", "PROCEDURAL"].includes(kind)) throw new TypeError("Invalid memory kind");
    if (!Number.isInteger(salience) || salience < 1 || salience > 10) {
      throw new TypeError("Memory salience must be an integer between 1 and 10");
    }
    const checkedAgent = agentId !== undefined ? events.agent(agentId) : undefined;
    const expectedScope: MemoryScope = checkedAgent ? "AGENT_SCOPED" : "USER_GLOBAL";
    const resolvedScope: MemoryScope = options.scope ?? expectedScope;
    if (resolvedScope !== "USER_GLOBAL" && resolvedScope !== "AGENT_SCOPED") {
      throw new TypeError("Memory scope must be USER_GLOBAL or AGENT_SCOPED");
    }
    if (resolvedScope !== expectedScope) {
      throw new TypeError(`Memory scope must be ${expectedScope} for the given agentId`);
    }
    const body: Record<string, unknown> = { fact, kind, scope: resolvedScope, salience };
    if (checkedAgent !== undefined) body.agent_id = checkedAgent;
    return this.#http.request<MemoryItem>(
      "/memory/items",
      { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) },
      ["id", "scope", "agent_id", "kind", "fact", "salience", "valid_from", "ingested_at"],
    );
  }

  async deleteMemory(memoryId: string): Promise<void> {
    await this.#http.deleteNoContent(`/memory/items/${segment(memoryId)}`, "Expected a memory deletion receipt");
  }

  async listMemoryEvidence(memoryId: string): Promise<MemoryEvidencePage> {
    const page = await this.#http.request<MemoryEvidencePage>(`/memory/${segment(memoryId)}/evidence`, {}, ["items"]);
    if (!Array.isArray(page.items)) throw new LamposError(502, "Invalid evidence list", "invalid_response");
    return page;
  }

  // Session-Bound Realtime Calls

  async startCall(sessionId: string, options: {
    mode?: CallModeInput;
    transport?: CallTransport;
    syncCallContext?: boolean;
    binaryAudio?: boolean;
  } = {}): Promise<CallAccess> {
    const { mode = "voice", transport = "websocket", syncCallContext, binaryAudio = false } = options;
    const modeMap: Record<string, "VOICE_ONLY" | "VIDEO_CALL"> = {
      voice: "VOICE_ONLY",
      audio: "VOICE_ONLY",
      VOICE_ONLY: "VOICE_ONLY",
      video: "VIDEO_CALL",
      VIDEO_CALL: "VIDEO_CALL",
    };
    const wireMode = modeMap[mode];
    if (!wireMode) throw new TypeError("Invalid call mode");
    if (!["websocket", "livekit", "auto"].includes(transport)) throw new TypeError("Invalid call transport");
    if (syncCallContext !== undefined && typeof syncCallContext !== "boolean") {
      throw new TypeError("syncCallContext must be a boolean");
    }
    if (typeof binaryAudio !== "boolean") throw new TypeError("binaryAudio must be a boolean");
    const body: Record<string, unknown> = { mode: wireMode, transport, binary_audio: binaryAudio };
    if (syncCallContext !== undefined) body.sync_call_context = syncCallContext;
    return this.#http.request<CallAccess>(
      `/sessions/${segment(sessionId)}/calls`,
      { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) },
      ["call_id", "signaling_url", "token", "expires_at", "transport", "sync_call_context"],
    );
  }

  async endCall(sessionId: string, callId: string): Promise<void> {
    await this.#http.deleteNoContent(
      `/sessions/${segment(sessionId)}/calls/${segment(callId)}`,
      "Expected a call termination receipt",
    );
  }

  // Autonomous Plan, Steer, Queue, HITL & Sandbox

  async getSessionPlan(sessionId: string, options: { runId?: string } = {}): Promise<SessionPlan> {
    const suffix = options.runId !== undefined ? "?" + new URLSearchParams({ run_id: segment(options.runId) }) : "";
    return this.#http.request<SessionPlan>(
      `/sessions/${segment(sessionId)}/plan${suffix}`,
      {},
      ["session_id", "run_id", "plan"],
    );
  }

  async steerSession(sessionId: string, text: string, options: { idempotencyKey?: string } = {}): Promise<SteerItem> {
    const key = options.idempotencyKey ?? crypto.randomUUID();
    return this.#http.request<SteerItem>(
      `/sessions/${segment(sessionId)}/steer`,
      {
        method: "POST",
        headers: { "Content-Type": "application/json", ...idempotencyHeader(key) },
        body: JSON.stringify({ text }),
      },
      ["id", "session_id", "run_id", "text", "status"],
    );
  }

  async listQueue(sessionId: string): Promise<QueueItem[]> {
    return this.#http.requestArray<QueueItem>(`/sessions/${segment(sessionId)}/queue`);
  }

  async decideHitl(
    runId: string,
    decision: HitlDecision,
    options: {
      interactionId: string;
      callId: string;
      modifiedArgs?: Record<string, unknown>;
      feedback?: string;
      optionIds?: string[];
      freeform?: string;
    },
  ): Promise<RunRecord> {
    if (!["APPROVE", "MODIFY_AND_APPROVE", "REJECT"].includes(decision)) throw new TypeError("Invalid HITL decision");
    if (!options?.interactionId || !options?.callId) {
      throw new TypeError("interactionId and callId are required for a HITL decision");
    }
    if (options.feedback && decision !== "REJECT") throw new TypeError("Feedback requires REJECT");
    if ((decision === "MODIFY_AND_APPROVE") !== (options.modifiedArgs != null)) {
      throw new TypeError("Supply modifiedArgs only for MODIFY_AND_APPROVE");
    }
    const body: Record<string, unknown> = {
      interaction_id: options.interactionId,
      call_id: options.callId,
      decision,
    };
    if (options.modifiedArgs !== undefined) body.modified_args = options.modifiedArgs;
    if (options.feedback !== undefined) body.feedback = options.feedback;
    if (options.optionIds !== undefined) body.option_ids = options.optionIds;
    if (options.freeform !== undefined) body.freeform = options.freeform;
    return this.#http.request<RunRecord>(
      `/runs/${segment(runId)}/hitl`,
      { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) },
      ["id", "session_id", "dot_id", "status"],
    );
  }

  async openPreview(sessionId: string, runId: string, previewId: string | number): Promise<PreviewAccess> {
    const ref = String(previewId);
    if (!/^[1-9][0-9]*$/.test(ref)) throw new TypeError("previewId must be a positive integer sequence");
    return this.#http.request<PreviewAccess>(
      `/sessions/${segment(sessionId)}/runs/${segment(runId)}/previews/${ref}/open`,
      { method: "POST" },
      ["url", "expires_at"],
    );
  }

  async computerStatus(sessionId: string): Promise<ComputerStatus> {
    return this.#http.request<ComputerStatus>(
      `/sessions/${segment(sessionId)}/computer`,
      {},
      ["id", "state", "active_lease_count"],
    );
  }

  async startComputer(sessionId: string): Promise<ComputerState> {
    return this.#http.request<ComputerState>(`/sessions/${segment(sessionId)}/computer/start`, { method: "POST" }, ["id", "state"]);
  }

  async stopComputer(sessionId: string): Promise<ComputerState> {
    return this.#http.request<ComputerState>(`/sessions/${segment(sessionId)}/computer/stop`, { method: "POST" }, ["id", "state"]);
  }

  async pauseComputer(sessionId: string): Promise<ComputerState> {
    return this.#http.request<ComputerState>(`/sessions/${segment(sessionId)}/computer/pause`, { method: "POST" }, ["id", "state"]);
  }

  async viewComputer(sessionId: string): Promise<ComputerLeaseAccess> {
    return this.#http.request<ComputerLeaseAccess>(
      `/sessions/${segment(sessionId)}/computer/view`,
      { method: "POST" },
      ["url", "lease_id", "expires_at", "ticket_expires_at", "ticket", "subprotocols"],
    );
  }

  async takeoverComputer(sessionId: string): Promise<ComputerLeaseAccess> {
    return this.#http.request<ComputerLeaseAccess>(
      `/sessions/${segment(sessionId)}/computer/takeover`,
      { method: "POST" },
      ["url", "lease_id", "expires_at", "ticket_expires_at", "ticket", "subprotocols"],
    );
  }

  async releaseComputerLease(sessionId: string, leaseId: string): Promise<void> {
    await this.#http.deleteNoContent(
      `/sessions/${segment(sessionId)}/computer/leases/${segment(leaseId)}`,
      "Expected a computer lease release receipt",
    );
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

  /**
   * Record the backend's final verdict for an eligible terminal run.
   * Only COMPLETED runs accept succeeded. Check for side effects after
   * cancellation, failure or quarantine. Retry with the same run and outcome.
   */
  async reportBusinessOutcome(runId: string, outcome: BusinessOutcome): Promise<void> {
    this.#requireBusinessHuman();
    if (!businessOutcomes.includes(outcome)) throw new TypeError("Expected a final business outcome");
    await this.#http.report(runId, "business-outcome", { outcome });
  }

  /** Record a decision and optionally assess an expected, published brief. */
  async reviewBriefing(runId: string, expectedDecision: EvalEventDecision, contentVerdict?: BriefingContentVerdict): Promise<void> {
    this.#requireBusinessHuman();
    if (expectedDecision !== "publish" && expectedDecision !== "suppress") throw new TypeError("Expected publish or suppress");
    if (contentVerdict !== undefined &&
        (expectedDecision !== "publish" || (contentVerdict !== "correct" && contentVerdict !== "incorrect"))) {
      throw new TypeError("Only an expected publication accepts a correct or incorrect content verdict");
    }
    await this.#http.report(runId, "briefing-review", {
      expected_decision: expectedDecision, content_verdict: contentVerdict,
    });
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
