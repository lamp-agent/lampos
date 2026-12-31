import { CreatorAPI, suiteReference, type EvalSuiteRef } from "./creator.js";
import * as handoff from "./handoff.js";
import { Downloads, artifact, callMedia, type DownloadedFile, type DownloadOptions } from "./delivery.js";
import { LamposError } from "./errors.js";
import { positive, uuid } from "./business-events.js";
import { calendarSpec, validItem, validTrigger } from "./calendar-prep.js";
import { validInboxMetrics } from "./pulse.js";
import { businessFeedbackReasons, businessOutcomes, feedbackReasons, type BusinessFeedbackReason } from "./types.js";
import type {
  LamposClientOptions,
  TokenPair,
  AccessTokens,
  MeResponse,
  RunReceipt,
  MessageOptions,
  RunRecord,
  SessionEvent,
  SteerItem,
  StreamEvent,
  StreamOptions,
  HitlDecision,
  TimelinePreconditions,
  ForkOptions,
  RewindOptions,
  TimelinePreview,
  TimelineOperation,
  CallOptions,
  CallAccess,
  MemoryItem,
  MemoryPage,
  MemoryUses,
  MemorySearchOptions,
  CreateMemoryEvidenceRequest,
  EvidenceAnchor,
  MemoryEvidencePage,
  InboxStatus,
  CalendarPrepSpec,
  CalendarPrepTrigger,
  InboxPage,
  InboxActionResponse,
  InboxMetrics,
  ConnectorMetadata,
  ConnectorCatalog,
  EvolutionAction,
  EvolutionCampaign,
  FeedbackReason,
} from "./types.js";

const terminalStatuses = new Set(["COMPLETED", "COMPLETED_SUPPRESSED", "FAILED", "CANCELED", "QUARANTINED_POISON_PILL"]);

const memoryID = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
const memoryRevision = /^[0-9a-f]{64}$/;

function preconditions(opts: TimelinePreconditions) {
  return {
    expected_head_seq_no: opts.expectedHeadSeqNo,
    expected_revision: opts.expectedRevision,
    checkpoint_id: opts.checkpointId,
  };
}

export { LamposError };

export async function readJSON<T>(response: Response, required: (keyof T)[] = []): Promise<T> {
  const value: unknown = await response.json().catch(() => undefined);
  if (value === null || typeof value !== "object" || required.some(key => !Object.hasOwn(value, key))) {
    throw new LamposError(502, "Invalid Gateway response", "invalid_response");
  }
  return value as T;
}

function credentials(response: Response) {
  return readJSON<AccessTokens>(response, ["access_token", "refresh_token", "token_type", "expires_in"]);
}

function trialTimestamp(value: unknown): boolean {
  if (typeof value !== "string" || !/^\d{4}-\d{2}-\d{2}T(?:[01]\d|2[0-3]):\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$/.test(value)) return false;
  // Date.parse alone silently moves a February 30 cutoff into March.
  return Number.isFinite(Date.parse(value)) && !value.startsWith("0000") &&
    new Date(value.slice(0, 10)).toISOString().slice(0, 10) === value.slice(0, 10);
}

function checkFeedbackCounts(campaign: EvolutionCampaign): EvolutionCampaign {
  const total = campaign?.business_feedback_count;
  const reasons = campaign?.business_feedback_reasons;
  const invalid = () => new LamposError(502, "Invalid campaign feedback counts", "invalid_response");
  if (!Number.isInteger(total) || total < 0 || total > 64) throw invalid();
  const trial = campaign.trial;
  if (trial?.enrollment_closed_at !== undefined &&
      (trial.outcomes === undefined || !trialTimestamp(trial.enrollment_closed_at) || !trialTimestamp(trial.deadline))) {
    throw new LamposError(502, "Invalid trial enrollment cutoff", "invalid_response");
  }
  if (trial?.outcomes !== undefined) {
    const outcomes = trial.outcomes;
    if (campaign.rollout_status !== "CANARY_ACTIVE" || trial.business_traffic !== true ||
        !outcomes || typeof outcomes !== "object" || Array.isArray(outcomes) || Object.keys(outcomes).length !== 2) {
      throw new LamposError(502, "Invalid business trial outcomes", "invalid_response");
    }
    // Pending runs and final receipts can arrive ahead of the trial's run counters.
    const keys = [...businessOutcomes, "pending"] as const;
    for (const counts of [outcomes.baseline, outcomes.candidate]) {
      if (!counts || typeof counts !== "object" || Array.isArray(counts) ||
          Object.keys(counts).length !== keys.length || keys.some(k => !Number.isSafeInteger(counts[k]) || counts[k] < 0)) {
        throw new LamposError(502, "Invalid trial outcome counts", "invalid_response");
      }
    }
  }
  if (trial?.feedback !== undefined) {
    const feedback = trial.feedback;
    if (campaign.rollout_status !== "CANARY_ACTIVE" || trial.business_traffic !== true ||
        !feedback || typeof feedback !== "object" || Array.isArray(feedback) || Object.keys(feedback).length !== 2) {
      throw new LamposError(502, "Invalid business trial feedback", "invalid_response");
    }
    const keys = [...feedbackReasons, "unclassified"] as const;
    for (const side of ["baseline", "candidate"] as const) {
      const counts = feedback[side];
      const runs = trial[`${side}_runs`];
      if (!Number.isSafeInteger(runs) || !counts || typeof counts !== "object" || Array.isArray(counts) ||
          Object.keys(counts).length !== keys.length ||
          keys.some(k => !Number.isSafeInteger(counts[k]) || counts[k] < 0) ||
          keys.reduce((sum, k) => sum + counts[k], 0) > runs) {
        throw new LamposError(502, "Invalid trial feedback counts", "invalid_response");
      }
    }
  }
  const details = trial?.briefings;
  if (details !== undefined) {
    if (!details || typeof details.requires_publish !== "boolean" || typeof details.requires_suppress !== "boolean" ||
        !(details.requires_publish || details.requires_suppress)) {
      throw new LamposError(502, "Invalid briefing requirements", "invalid_response");
    }
    const keys = ["pending", "failed", "true_positives", "false_positives", "true_negatives", "false_negatives"] as const;
    for (const counts of [details.baseline, details.candidate]) {
      if (!counts || keys.some(k => !Number.isSafeInteger(counts[k]) || counts[k] < 0)) {
        throw new LamposError(502, "Invalid briefing counts", "invalid_response");
      }
      const { content_correct: correct = 0, content_incorrect: incorrect = 0 } = counts;
      if (!Number.isSafeInteger(correct) || !Number.isSafeInteger(incorrect) || correct < 0 || incorrect < 0 ||
          correct + incorrect > counts.true_positives) {
        throw new LamposError(502, "Invalid briefing content counts", "invalid_response");
      }
    }
  }
  if (reasons === undefined) return campaign;
  if (!reasons || Array.isArray(reasons) || typeof reasons !== "object") throw invalid();
  let classified = 0;
  for (const [key, count] of Object.entries(reasons)) {
    if (!businessFeedbackReasons.includes(key as BusinessFeedbackReason) || !Number.isInteger(count) || count < 1) throw invalid();
    classified += count;
  }
  if (classified > total) throw invalid();
  return campaign;
}

export class LamposClient {
  readonly creator: CreatorAPI;
  private readonly baseUrl: string;
  private readonly apiPrefix: string;
  private readonly fetchImpl: typeof fetch;
  private accessToken?: string;
  private refreshToken?: string;
  private refreshing?: Promise<AccessTokens>;
  private accountRevision = 0;
  private readonly downloads = new Downloads();

  constructor(options: LamposClientOptions) {
    this.baseUrl = options.baseUrl.replace(/\/+$/, "");
    this.apiPrefix = (options.apiPrefix ?? "/v1/agent-api").replace(/\/+$/, "");
    this.fetchImpl = options.fetchImpl ?? globalThis.fetch.bind(globalThis);
    this.creator = new CreatorAPI(
      async (path, init, keys) => readJSON(await this.rawFetch(this.apiPrefix + path, init), keys),
      async (path, headers) => {
        const res = await this.rawFetch(this.apiPrefix + path, { method: "DELETE", headers });
        if (res.status !== 204) throw new LamposError(502, "Expected a deletion receipt", "invalid_response");
      },
    );
    this.accessToken = options.accessToken;
    this.refreshToken = options.refreshToken;
  }

  setTokens(tokens: TokenPair): void {
    this.accountRevision++;
    this.refreshing = undefined;
    this.accessToken = tokens.access_token;
    this.refreshToken = tokens.refresh_token;
  }

  getTokens(): Partial<TokenPair> {
    return { access_token: this.accessToken, refresh_token: this.refreshToken };
  }

  async loginPasswordless(params: {
    handle?: string;
    deviceFingerprint?: string;
    bootstrapToken?: string;
  }): Promise<AccessTokens> {
    if (Boolean(params.handle?.trim()) === Boolean(params.deviceFingerprint?.trim())) {
      throw new TypeError("Supply exactly one handle or deviceFingerprint");
    }
    const body: Record<string, string> = {};
    if (params.handle) body.handle = params.handle;
    if (params.deviceFingerprint) body.device_fingerprint = params.deviceFingerprint;
    if (params.bootstrapToken) body.bootstrap_token = params.bootstrapToken;
    const res = await this.rawFetch("/v1/auth/passwordless", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }, false);
    const tokens = await credentials(res);
    this.setTokens(tokens);
    return tokens;
  }

  async refreshSession(): Promise<AccessTokens> {
    if (!this.refreshToken) throw new LamposError(401, "No refresh token available");
    const revision = this.accountRevision;
    this.refreshing ??= this.rotateTokens(revision);
    try {
      return await this.refreshing;
    } finally {
      if (revision === this.accountRevision) this.refreshing = undefined;
    }
  }

  private async rotateTokens(revision: number): Promise<AccessTokens> {
    const res = await this.rawFetch("/v1/auth/refresh", {
      method: "POST",
      redirect: "manual",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ refresh_token: this.refreshToken }),
    }, false);
    const tokens = await credentials(res);
    if (revision !== this.accountRevision) throw new LamposError(401, "Account changed during refresh");
    this.accessToken = tokens.access_token;
    this.refreshToken = tokens.refresh_token;
    return tokens;
  }

  async me(): Promise<MeResponse> {
    return this.json<MeResponse>("/v1/me");
  }

  async sendMessage(sessionId: string, text: string, options: MessageOptions = {}): Promise<RunReceipt> {
    return this.submit(`sessions/${encodeURIComponent(sessionId)}`, text, options);
  }

  async sendAgentMessage(
    agentId: string,
    text: string,
    options: MessageOptions & { sessionId?: string } = {},
  ): Promise<RunReceipt> {
    return this.submit(`agents/${encodeURIComponent(agentId)}`, text, options, options.sessionId);
  }

  private submit(path: string, text: string, opts: MessageOptions, sessionId?: string): Promise<RunReceipt> {
    if ("metadata" in opts) throw new TypeError("The Agent API does not accept message metadata");
    return this.post(`${this.apiPrefix}/${path}/messages`, {
      session_id: sessionId,
      text,
      attachment_ids: opts.attachmentIds,
      mode: opts.mode,
      response_directives: opts.responseDirectives,
      overrides: opts.overrides,
      canvas_selection: opts.canvasSelection,
    }, opts.idempotencyKey);
  }

  async getRun(runId: string): Promise<RunRecord> {
    return this.json(`${this.apiPrefix}/runs/${encodeURIComponent(runId)}`);
  }

  /** Read one canonical history page. This sequence is independent of the SSE cursor. */
  async getSessionEvents(sessionId: string, { afterSeq = 0, limit = 50 }: {
    afterSeq?: number; limit?: number;
  } = {}): Promise<SessionEvent[]> {
    if (!Number.isSafeInteger(afterSeq) || afterSeq < 0 || !Number.isInteger(limit) || limit < 1 || limit > 200) {
      throw new TypeError("Invalid history cursor or limit");
    }
    const path = `${this.apiPrefix}/sessions/${encodeURIComponent(sessionId)}/events?after_seq=${afterSeq}&limit=${limit}`;
    const events = await this.json<SessionEvent[]>(path);
    if (!Array.isArray(events) || events.some(e => !e?.id || !Number.isSafeInteger(e.seq_no) || e.session_id !== sessionId)) {
      throw new LamposError(502, "Invalid session history", "invalid_response");
    }
    return events;
  }

  async negativeFeedback(runId: string, reason?: FeedbackReason): Promise<void> {
    if (reason !== undefined && !feedbackReasons.includes(reason)) throw new TypeError("Invalid feedback reason");
    const res = await this.rawFetch(`${this.apiPrefix}/runs/${encodeURIComponent(runId)}/feedback`, {
      method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ rating: "negative", reason }),
    });
    if (res.status !== 204) throw new LamposError(502, "Expected a feedback receipt", "invalid_response");
  }

  async cancelRun(runId: string, options: { clearQueue?: boolean } = {}): Promise<RunRecord> {
    const query = options.clearQueue ? "?clear_queue=true" : "";
    return this.json(`${this.apiPrefix}/runs/${encodeURIComponent(runId)}/cancel${query}`, { method: "POST" });
  }

  async approveHitl(
    runId: string,
    interactionId: string,
    decision: HitlDecision,
    options: { callId: string; modifiedArgs?: Record<string, unknown>; feedback?: string },
  ): Promise<RunRecord> {
    if (!options?.callId) throw new TypeError("callId is required for a tool decision");
    if (options.feedback && decision !== "REJECT") throw new TypeError("Feedback requires REJECT");
    if ((decision === "MODIFY_AND_APPROVE") !== (options.modifiedArgs != null)) {
      throw new TypeError("Supply modifiedArgs only for MODIFY_AND_APPROVE");
    }
    return this.post(`${this.apiPrefix}/runs/${encodeURIComponent(runId)}/hitl`, {
      interaction_id: interactionId,
      call_id: options.callId,
      decision,
      modified_args: options.modifiedArgs,
      feedback: options.feedback,
    });
  }

  async respondToQuestion(
    runId: string,
    interactionId: string,
    answer: { callId: string; selectedOptionIds?: string[]; freeformText?: string },
  ): Promise<RunRecord> {
    if (!answer?.callId) throw new TypeError("callId is required for a question");
    return this.post(`${this.apiPrefix}/runs/${encodeURIComponent(runId)}/respond`, {
      interaction_id: interactionId,
      call_id: answer.callId,
      option_ids: answer.selectedOptionIds,
      freeform: answer.freeformText,
    });
  }

  async steerSession(sessionId: string, text: string, options: { idempotencyKey?: string } = {}): Promise<SteerItem> {
    return this.post(`${this.apiPrefix}/sessions/${encodeURIComponent(sessionId)}/steer`, { text },
      options.idempotencyKey ?? crypto.randomUUID());
  }

  async forkSession(sessionId: string, opts: ForkOptions): Promise<TimelineOperation> {
    return this.post(`${this.apiPrefix}/sessions/${encodeURIComponent(sessionId)}/fork`, {
      ...preconditions(opts),
      operation_id: opts.operationId,
      seq_no: opts.seqNo,
      fork_workspace: opts.forkWorkspace,
    });
  }

  async previewRewind(sessionId: string, opts: Omit<RewindOptions, "operationId">): Promise<TimelinePreview> {
    return this.post(`${this.apiPrefix}/sessions/${encodeURIComponent(sessionId)}/rewind/preview`, {
      ...preconditions(opts),
      mode: opts.mode,
      target_seq_no: opts.targetSeqNo,
    });
  }

  async rewindSession(sessionId: string, opts: RewindOptions): Promise<TimelineOperation> {
    return this.post(`${this.apiPrefix}/sessions/${encodeURIComponent(sessionId)}/rewind`, {
      ...preconditions(opts),
      operation_id: opts.operationId,
      mode: opts.mode,
      target_seq_no: opts.targetSeqNo,
    });
  }

  async getTimelineOperation(sessionId: string, operationId: string): Promise<TimelineOperation> {
    return this.json(`${this.apiPrefix}/sessions/${encodeURIComponent(sessionId)}/timeline-operations/${encodeURIComponent(operationId)}`);
  }

  /** Review one exact task. This never submits a run. */
  async previewCallHandoff(spec: handoff.CallTaskPreview): Promise<handoff.CallTaskReview> {
    const request = handoff.preview(spec);
    const row = await this.handoffRequest<handoff.CallTaskReview>("/call-handoffs/preview", 200, request);
    return handoff.review(row, request);
  }

  /** Submit only after the owner approved the displayed preview. */
  async confirmCallHandoff(review: handoff.CallTaskReview, expectedActionHash: string): Promise<handoff.CallTaskReceipt> {
    const { snapshot, body } = handoff.confirmation(review, expectedActionHash);
    const row = await this.handoffRequest<handoff.CallTaskReceipt>("/call-handoffs/confirm", 202, body);
    return handoff.receipt(row, { review: snapshot });
  }

  async getCallHandoff(runId: string, options: { expectedActionHash?: string } = {}): Promise<handoff.CallTaskReceipt> {
    handoff.fields(options, ["expectedActionHash"]);
    const hash = options.expectedActionHash === undefined ? undefined : handoff.digest(options.expectedActionHash);
    const path = "/runs/" + handoff.identifier(runId) + "/call-handoff";
    const row = await this.handoffRequest<handoff.CallTaskReceipt>(path, 200);
    return handoff.receipt(row, { run: runId, hash });
  }

  private async handoffRequest<T>(path: string, expected: number, body?: object): Promise<T> {
    const revision = this.accountRevision;
    const response = await this.rawFetch(this.apiPrefix + path, {
      redirect: "manual", cache: "no-store",
      ...(body && { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) }),
    });
    if (response.status !== expected) {
      await response.body?.cancel();
      throw new LamposError(502, "Unexpected call handoff status", "invalid_response");
    }
    const result = await readJSON<T>(response);
    if (revision !== this.accountRevision) throw new LamposError(401, "Account changed during request");
    return result;
  }

  /** Download an owner-authorized file into memory without a preview URL. */
  async downloadArtifact(sessionId: string, artifactId: string, options: DownloadOptions = {}): Promise<DownloadedFile> {
    const path = this.apiPrefix + "/sessions/" + handoff.identifier(sessionId) + "/artifacts/" + artifact(artifactId) + "/download";
    return this.download(path, artifactId, options);
  }

  /** Download one attachment from its exact recorded call event. */
  async downloadCallMedia(event: SessionEvent, uri: string, options: DownloadOptions = {}): Promise<DownloadedFile> {
    const { path, id, mime } = callMedia(event, uri);
    return this.download(path, id, options, mime);
  }

  private async download(path: string, id: string, options: DownloadOptions, mime?: string): Promise<DownloadedFile> {
    const revision = this.accountRevision;
    const file = await this.downloads.receive(signal => this.rawFetch(path, { signal, redirect: "manual", cache: "no-store" }),
      id, options, mime);
    if (revision !== this.accountRevision) throw new LamposError(401, "Account changed during download");
    return file;
  }

  async startCall(opts: CallOptions = {}): Promise<CallAccess> {
    if ("sessionId" in opts) throw new TypeError("Calls always use the owner's primary session");
    const mode = opts.mode ?? "VOICE_ONLY";
    return this.post("/v1/realtime/calls", {
      mode: mode === "audio" ? "VOICE_ONLY" : mode === "video" ? "VIDEO_CALL" : mode,
      transport: opts.transport,
      binary_audio: opts.binaryAudio,
      sync_call_context: opts.syncCallContext,
    });
  }

  /** Search the owner's Memory Bank. History never returns deleted entries. */
  async listMemories(options: MemorySearchOptions = {}): Promise<MemoryPage> {
    const params = new URLSearchParams();
    if (options.query) params.set("q", options.query);
    if (options.sourceTitle !== undefined) params.set("source_title", options.sourceTitle);
    if (options.kind) params.set("kind", options.kind);
    if (options.history) params.set("history", "true");
    if (options.limit !== undefined) params.set("limit", String(options.limit));
    if (options.window) {
      const { axis, from, until } = options.window;
      if (!axis || !from || !until) throw new TypeError("Memory window requires axis, from and until");
      params.set("axis", axis);
      params.set("from", from);
      params.set("until", until);
    }
    const path = this.apiPrefix + "/memory/items" + (params.size ? "?" + params : "");
    return readJSON(await this.rawFetch(path), ["items", "evidence_time_available"]);
  }

  /** Find final answers whose model request included this version of the fact. */
  async listMemoryUses(memoryId: string, options: { history?: boolean } = {}): Promise<MemoryUses> {
    if (!memoryID.test(memoryId) || (options.history !== undefined && typeof options.history !== "boolean")) {
      throw new TypeError("Invalid memory use lookup");
    }
    const path = this.apiPrefix + "/memory/items/" + memoryId + "/uses" + (options.history ? "?history=true" : "");
    return readJSON(await this.rawFetch(path), ["items", "recent_run_limit"]);
  }

  /** Replace the observed version. The previous sources stay with the original fact. */
  async correctMemory(memoryId: string, expectedRevision: string, fact: string): Promise<MemoryItem> {
    if (!memoryID.test(memoryId) || !memoryRevision.test(expectedRevision) || !fact.trim() ||
        /[\0\ud800-\udfff]/u.test(fact) || new TextEncoder().encode(fact).length > 2048) {
      throw new TypeError("Invalid memory correction");
    }
    const item = await this.post<MemoryItem>(`${this.apiPrefix}/memory/items/${memoryId}/correct`, {
      expected_revision: expectedRevision, fact,
    });
    if (!memoryID.test(item.id) || item.id === memoryId || !memoryRevision.test(item.revision ?? "") ||
        item.fact !== fact || item.superseded_at || item.merged || item.corrected) {
      throw new LamposError(502, "Invalid memory correction receipt", "invalid_response");
    }
    return item;
  }

  /** Set history only for the ID of a previous owner-corrected version. */
  async forgetMemory(memoryId: string, options: { history?: boolean } = {}): Promise<void> {
    if (!memoryID.test(memoryId) || (options.history !== undefined && typeof options.history !== "boolean")) {
      throw new TypeError("Invalid memory deletion");
    }
    const path = `${this.apiPrefix}/memory/items/${memoryId}` + (options.history ? "?history=true" : "");
    const result = await this.rawFetch(path, { method: "DELETE" });
    if (result.status !== 204) throw new LamposError(502, "Expected a memory deletion receipt", "invalid_response");
  }

  async createMemoryEvidence(request: CreateMemoryEvidenceRequest): Promise<EvidenceAnchor> {
    const anchor = await this.post<EvidenceAnchor>(this.apiPrefix + "/memory/evidence", request);
    if (!anchor.evidence_id || anchor.memory_id !== request.memory_id || anchor.modality !== request.modality ||
        anchor.artifact_uri !== request.artifact_uri || anchor.content_sha256 !== request.content_sha256.toLowerCase()) {
      throw new LamposError(502, "Invalid evidence receipt", "invalid_response");
    }
    return anchor;
  }

  async listMemoryEvidence(memoryId: string): Promise<MemoryEvidencePage> {
    if (!memoryId?.trim()) throw new TypeError("A memory ID is required");
    const query = new URLSearchParams({ memory_id: memoryId });
    const page = await this.json<MemoryEvidencePage>(this.apiPrefix + "/memory/evidence?" + query);
    if (!Array.isArray(page.items) || page.items.some(a => !a?.evidence_id || a.memory_id !== memoryId)) {
      throw new LamposError(502, "Invalid evidence list", "invalid_response");
    }
    return page;
  }

  /** Reuse the same operation_id when retrying a schedule creation. */
  createCalendarPrepTrigger(spec: CalendarPrepSpec): Promise<CalendarPrepTrigger> {
    return this.calendarTrigger("POST", "", spec);
  }

  async getCalendarPrepTrigger(triggerId: string): Promise<CalendarPrepTrigger> {
    return this.calendarTrigger("GET", uuid(triggerId));
  }

  async replaceCalendarPrepTrigger(
    triggerId: string, spec: CalendarPrepSpec, { revision }: { revision: number },
  ): Promise<CalendarPrepTrigger> {
    return this.calendarTrigger("PUT", uuid(triggerId), spec, positive(revision));
  }

  async cancelCalendarPrepTrigger(triggerId: string, { revision }: { revision: number }): Promise<void> {
    const response = await this.rawFetch(this.apiPrefix + "/triggers/" + uuid(triggerId), {
      method: "DELETE", headers: { "If-Match": `"${positive(revision)}"` },
    });
    if (response.status !== 204) throw new LamposError(502, "Expected cancellation of the schedule", "invalid_response");
  }

  private async calendarTrigger(
    method: "POST" | "GET" | "PUT", id: string, spec?: CalendarPrepSpec, revision?: number,
  ): Promise<CalendarPrepTrigger> {
    const body = method === "GET" ? undefined : calendarSpec(spec!);
    const headers = new Headers();
    if (body) headers.set("Content-Type", "application/json");
    if (revision !== undefined) headers.set("If-Match", `"${revision}"`);
    const response = await this.rawFetch(this.apiPrefix + "/triggers" + (id ? "/" + id : ""),
      { method, headers, body: JSON.stringify(body) });
    const row = await readJSON<CalendarPrepTrigger>(response);
    if (response.status !== (method === "POST" ? 201 : 200) || !validTrigger(row, id, body, revision)) {
      throw new LamposError(502, "Invalid calendar preparation trigger", "invalid_response");
    }
    return row;
  }

  /** Read 30 days of personal inbox decisions across all accessible sessions. */
  async getInboxMetrics(): Promise<InboxMetrics> {
    const response = await this.rawFetch(this.apiPrefix + "/inbox/metrics");
    const row = await readJSON<InboxMetrics>(response);
    if (response.status !== 200 || !validInboxMetrics(row)) {
      throw new LamposError(502, "Invalid inbox metrics", "invalid_response");
    }
    return row;
  }

  async listInbox({ status, limit }: { status?: InboxStatus; limit?: number } = {}): Promise<InboxPage> {
    const params = new URLSearchParams();
    if (status !== undefined) params.set("status", status);
    if (limit !== undefined) {
      if (!Number.isInteger(limit) || limit < 1 || limit > 200) throw new TypeError("Invalid inbox limit");
      params.set("limit", String(limit));
    }
    const path = this.apiPrefix + "/inbox" + (params.size ? "?" + params : "");
    const page = await this.json<InboxPage>(path);
    if (!Array.isArray(page.items) || page.items.some(i => !validItem(i) || (status && i.status !== status))) {
      throw new LamposError(502, "Invalid inbox list", "invalid_response");
    }
    return page;
  }

  /** Retry the reviewed item with the same hash and idempotency key. */
  async approveInboxItem(
    itemId: string, expectedActionHash: string, options: { idempotencyKey?: string } = {},
  ): Promise<InboxActionResponse> {
    if (!/^[a-f0-9]{64}$/.test(expectedActionHash)) throw new TypeError("Invalid action hash");
    const result = await this.post<InboxActionResponse>(`${this.apiPrefix}/inbox/${encodeURIComponent(itemId)}/approve`,
      { expected_action_hash: expectedActionHash }, options.idempotencyKey ?? crypto.randomUUID());
    const { item, session_id, execution_run_id } = result;
    if (!validItem(item) || item.item_id !== itemId || item.status !== "APPROVED" || item.action_hash !== expectedActionHash ||
        !session_id || item.session_id !== session_id || !execution_run_id || item.approval_run_id !== execution_run_id) {
      throw new LamposError(502, "Invalid inbox approval receipt", "invalid_response");
    }
    return result;
  }

  async dismissInboxItem(itemId: string): Promise<InboxActionResponse> {
    const path = `${this.apiPrefix}/inbox/${encodeURIComponent(itemId)}/dismiss`;
    const result = await this.json<InboxActionResponse>(path, { method: "POST" });
    if (!validItem(result.item) || result.item.item_id !== itemId || result.item.status !== "DISMISSED" || result.execution_run_id ||
        !result.session_id || result.item.session_id !== result.session_id) {
      throw new LamposError(502, "Invalid inbox dismissal receipt", "invalid_response");
    }
    return result;
  }

  async connectorCatalog(): Promise<ConnectorCatalog> {
    return readJSON(await this.rawFetch("/v1/connectors"), ["connections", "providers", "configured_providers"]);
  }

  async listConnectors(): Promise<ConnectorMetadata[]> {
    return (await this.connectorCatalog()).connections;
  }

  async triggerEvolution(agentId: string, options: { idempotencyKey?: string; suite?: EvalSuiteRef } = {}): Promise<EvolutionCampaign> {
    if (Object.keys(options).some(k => k !== "idempotencyKey" && k !== "suite")) {
      throw new TypeError("Evolution triggers accept only an idempotencyKey and an optional suite");
    }
    const key = options.idempotencyKey ?? crypto.randomUUID();
    if (!/^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(key)) {
      throw new TypeError("An evolution idempotencyKey must be a lowercase UUID");
    }
    return checkFeedbackCounts(await this.post(`${this.apiPrefix}/agents/${encodeURIComponent(agentId)}/evolution/trigger`,
      options.suite === undefined ? {} : suiteReference(options.suite), key));
  }

  async listEvolutionCampaigns(
    agentId: string, options: { historyDays?: number; before?: string } = {},
  ): Promise<EvolutionCampaign[]> {
    const { historyDays, before } = options;
    const query = new URLSearchParams();
    if (historyDays !== undefined) {
      if (!Number.isInteger(historyDays) || historyDays < 1 || historyDays > 30) {
        throw new TypeError("historyDays must be an integer from 1 to 30");
      }
      query.set("history_days", String(historyDays));
    }
    if (before !== undefined) {
      if (!historyDays || !/^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(before)) {
        throw new TypeError("before requires historyDays and a campaign UUID");
      }
      query.set("before", before);
    }
    const path = `${this.apiPrefix}/agents/${encodeURIComponent(agentId)}/evolution/campaigns`;
    const campaigns = await this.json<EvolutionCampaign[]>(query.size ? path + "?" + query : path);
    if (!Array.isArray(campaigns)) throw new LamposError(502, "Invalid campaign list", "invalid_response");
    return campaigns.map(checkFeedbackCounts);
  }

  async decideEvolution(agentId: string, campaignId: string, action: EvolutionAction): Promise<EvolutionCampaign> {
    if (!["approve", "reject", "rollback", "start-trial"].includes(action)) {
      throw new TypeError("Invalid evolution action");
    }
    const result = await this.json<EvolutionCampaign>(
      `${this.apiPrefix}/agents/${encodeURIComponent(agentId)}/evolution/${encodeURIComponent(campaignId)}/${action}`,
      { method: "POST" });
    return checkFeedbackCounts(result);
  }

  /** Follow only one run. Resume a paused interaction using its journal id. */
  async *streamRun(receipt: RunReceipt, options: StreamOptions = {}): AsyncGenerator<StreamEvent> {
    for await (const ev of this.streamSession(receipt.session_id, options)) {
      if (ev.run_id !== receipt.run_id) continue;
      yield ev;
      if (["agent.run.completed", "agent.run.failed", "agent.run.quarantined"].includes(ev.event)
          || (ev.event === "agent.run.status" && terminalStatuses.has(String(ev.data.status)))) return;
    }
  }

  async *streamSession(sessionId: string, options: StreamOptions = {}): AsyncGenerator<StreamEvent> {
    if (options.afterSeq !== undefined && (!Number.isSafeInteger(options.afterSeq) || options.afterSeq < 0)) {
      throw new TypeError("afterSeq must be a non-negative safe integer. Use lastEventId for a larger cursor");
    }
    const query = options.afterSeq !== undefined ? `?after_seq=${encodeURIComponent(String(options.afterSeq))}` : "";
    const headers: Record<string, string> = { Accept: "text/event-stream" };
    if (options.lastEventId) {
      headers["Last-Event-ID"] = options.lastEventId;
    }
    const res = await this.rawFetch(
      `${this.apiPrefix}/sessions/${encodeURIComponent(sessionId)}/stream${query}`,
      { method: "GET", headers, signal: options.signal },
    );
    if (!res.body || res.headers.get("Content-Type")?.split(";")[0].trim().toLowerCase() !== "text/event-stream") {
      await res.body?.cancel();
      throw new LamposError(502, "Expected a Gateway event stream", "invalid_stream");
    }
    const reader = res.body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    let eventName = "message";
    let eventId: string | undefined;
    let dataLines: string[] = [];

    const flush = (): StreamEvent | null => {
      if (dataLines.length === 0) {
        eventName = "message";
        eventId = undefined;
        return null;
      }
      const raw = dataLines.join("\n");
      dataLines = [];
      let parsed: Record<string, unknown>;
      try {
        parsed = JSON.parse(raw) as Record<string, unknown>;
        if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) throw new Error();
      } catch {
        throw new LamposError(502, "Invalid Gateway event envelope", "invalid_stream");
      }
      const inner =
        parsed.data && typeof parsed.data === "object" && !Array.isArray(parsed.data)
          ? (parsed.data as Record<string, unknown>)
          : {};
      const item: StreamEvent = {
        id: eventId,
        event: typeof parsed.type === "string" ? parsed.type : eventName,
        seq_no: typeof parsed.seq_no === "number" ? parsed.seq_no : undefined,
        session_id: typeof parsed.session_id === "string" ? parsed.session_id : undefined,
        run_id: typeof parsed.run_id === "string" ? parsed.run_id : undefined,
        data: inner,
      };
      eventName = "message";
      eventId = undefined;
      return item;
    };

    try {
      while (true) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });
        let newlineIdx: number;
        while ((newlineIdx = buffer.indexOf("\n")) !== -1) {
          const line = buffer.slice(0, newlineIdx).replace(/\r$/, "");
          buffer = buffer.slice(newlineIdx + 1);
          if (line === "") {
            const emitted = flush();
            if (emitted) yield emitted;
            continue;
          }
          if (line.startsWith(":")) continue;
          const colon = line.indexOf(":");
          const field = colon === -1 ? line : line.slice(0, colon);
          const val = colon === -1 ? "" : line.slice(colon + 1).replace(/^ /, "");
          if (field === "event") eventName = val;
          else if (field === "id") eventId = val;
          else if (field === "data") dataLines.push(val);
        }
      }
      // An interrupted SSE frame has no committed blank-line delimiter.
      // Its id must not become the caller's next resume cursor.
    } finally {
      await reader.cancel().catch(() => {});
      reader.releaseLock();
    }
  }

  private post<T>(path: string, payload: unknown, idempotencyKey?: string): Promise<T> {
    const headers: Record<string, string> = { "Content-Type": "application/json" };
    if (idempotencyKey !== undefined) {
      if (!idempotencyKey.trim() || new TextEncoder().encode(idempotencyKey).length > 200) {
        throw new TypeError("Invalid idempotency key");
      }
      headers["Idempotency-Key"] = idempotencyKey;
    }
    return this.json(path, { method: "POST", headers, body: JSON.stringify(payload) });
  }

  private async json<T>(path: string, init: RequestInit = {}): Promise<T> {
    return readJSON(await this.rawFetch(path, init));
  }

  protected async rawFetch(path: string, init: RequestInit = {}, auth = true): Promise<Response> {
    const send = async (token?: string) => {
      const headers = new Headers(init.headers);
      if (auth && token) {
        headers.set("Authorization", `Bearer ${token}`);
      }
      const url = this.baseUrl + path;
      if (init.redirect !== "manual") return this.fetchImpl(url, { ...init, headers });
      const base = new URL(this.baseUrl);
      const target = new URL(url);
      if (!["http:", "https:"].includes(base.protocol) || base.search || base.hash ||
          target.origin !== base.origin || target.username || target.password || target.hash) {
        throw new TypeError("Expected a request to the configured Gateway origin");
      }
      const res = await this.fetchImpl(url, { ...init, headers });
      if (res.type === "opaqueredirect" || res.redirected || (res.status >= 300 && res.status < 400) ||
          (res.url && new URL(res.url).origin !== base.origin)) {
        await res.body?.cancel().catch(() => {});
        throw new LamposError(502, "Unexpected Gateway redirect", "invalid_response");
      }
      return res;
    };

    const revision = this.accountRevision;
    const issuedWith = this.accessToken;
    let res = await send(issuedWith);
    if (auth && res.status === 401 && this.refreshToken && revision === this.accountRevision) {
      await res.body?.cancel();
      if (issuedWith === this.accessToken) await this.refreshSession();
      if (revision !== this.accountRevision) throw new LamposError(401, "Account changed during retry");
      res = await send(this.accessToken);
    }
    if (!res.ok) {
      const body = (await res.json().catch(() => null) ?? {}) as Record<string, unknown>;
      const msg =
        typeof body.error === "string"
          ? body.error
          : typeof body.message === "string"
            ? body.message
            : typeof body.code === "string"
              ? body.code
              : `LampOS request failed (${res.status})`;
      throw new LamposError(res.status, msg, typeof body.code === "string" ? body.code : undefined, body);
    }
    return res;
  }
}
