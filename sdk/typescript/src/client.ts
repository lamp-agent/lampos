export interface LamposClientOptions {
  baseUrl: string;
  accessToken?: string;
  refreshToken?: string;
  apiPrefix?: string;
  fetchImpl?: typeof fetch;
}

export interface TokenPair {
  access_token: string;
  refresh_token: string;
}

export interface SessionSummary {
  id: string;
  agent_id: string;
  agent_version: number;
  dot_id: string;
  kind: string;
  status: string;
  title?: string;
  active_head_seq_no?: number;
  last_seq_no?: number;
}

export interface MeResponse {
  user: { id: string; tenant_id: string };
  dot: { id: string; user_id: string };
  primary_session: SessionSummary;
}

export interface RunReceipt {
  run_id: string;
  session_id: string;
  stream_url: string;
}

export interface RunRecord {
  id: string;
  session_id: string;
  status: string;
  checkpoint_step: number;
  lease_epoch: number;
  crash_takeover_count?: number;
  last_error?: string;
}

export interface StreamEvent {
  id?: string;
  event: string;
  seq_no?: number;
  session_id?: string;
  run_id?: string;
  data: Record<string, unknown>;
}

export interface StreamOptions {
  afterSeq?: number;
  lastEventId?: string;
  signal?: AbortSignal;
}

export type HitlDecision = "APPROVE" | "MODIFY_AND_APPROVE" | "REJECT";

export interface ForkOptions {
  operationId: string;
  seqNo: number;
  checkpointId?: string;
  forkWorkspace?: boolean;
}

export interface RewindOptions {
  operationId: string;
  mode: "CONVERSATION_ONLY" | "WORKSPACE_ONLY" | "BOTH";
  targetSeqNo: number;
  checkpointId?: string;
}

export interface CallOptions {
  sessionId?: string;
  mode?: "audio" | "video";
  transport?: "livekit" | "websocket";
  syncCallContext?: boolean;
}

export interface ConnectorMetadata {
  connection_id: string;
  provider: string;
  scopes: string[];
  status: string;
  expires_at?: string;
}

export interface EvolutionCampaign {
  id: string;
  agent_id: string;
  status: string;
  generation?: number;
  created_at?: string;
}

export class LamposError extends Error {
  readonly status: number;
  readonly code?: string;
  readonly details?: unknown;

  constructor(status: number, message: string, code?: string, details?: unknown) {
    super(message);
    this.name = "LamposError";
    this.status = status;
    this.code = code;
    this.details = details;
  }
}

export class LamposClient {
  private readonly baseUrl: string;
  private readonly apiPrefix: string;
  private readonly fetchImpl: typeof fetch;
  private accessToken?: string;
  private refreshToken?: string;

  constructor(options: LamposClientOptions) {
    this.baseUrl = options.baseUrl.replace(/\/+$/, "");
    this.apiPrefix = (options.apiPrefix ?? "/v1/agent-api").replace(/\/+$/, "");
    this.fetchImpl = options.fetchImpl ?? globalThis.fetch.bind(globalThis);
    this.accessToken = options.accessToken;
    this.refreshToken = options.refreshToken;
  }

  setTokens(tokens: TokenPair): void {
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
  }): Promise<TokenPair> {
    const body: Record<string, string> = {};
    if (params.handle) body.handle = params.handle;
    if (params.deviceFingerprint) body.device_fingerprint = params.deviceFingerprint;
    if (params.bootstrapToken) body.bootstrap_token = params.bootstrapToken;
    const res = await this.rawFetch("/v1/auth/passwordless", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }, false);
    const tokens = (await res.json()) as TokenPair;
    this.setTokens(tokens);
    return tokens;
  }

  async refreshSession(): Promise<TokenPair> {
    if (!this.refreshToken) {
      throw new LamposError(401, "No refresh token available");
    }
    const res = await this.rawFetch("/v1/auth/refresh", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ refresh_token: this.refreshToken }),
    }, false);
    const tokens = (await res.json()) as TokenPair;
    this.setTokens(tokens);
    return tokens;
  }

  async me(): Promise<MeResponse> {
    return this.json<MeResponse>("/v1/me");
  }

  async sendMessage(
    sessionId: string,
    text: string,
    options?: { idempotencyKey?: string; metadata?: Record<string, unknown> },
  ): Promise<RunReceipt> {
    const headers: Record<string, string> = { "Content-Type": "application/json" };
    if (options?.idempotencyKey) {
      headers["Idempotency-Key"] = options.idempotencyKey;
    }
    return this.json<RunReceipt>(
      `${this.apiPrefix}/sessions/${encodeURIComponent(sessionId)}/messages`,
      {
        method: "POST",
        headers,
        body: JSON.stringify({ text, ...(options?.metadata ? { metadata: options.metadata } : {}) }),
      },
    );
  }

  async sendAgentMessage(
    agentId: string,
    text: string,
    options?: { sessionId?: string; idempotencyKey?: string },
  ): Promise<RunReceipt> {
    const headers: Record<string, string> = { "Content-Type": "application/json" };
    if (options?.idempotencyKey) {
      headers["Idempotency-Key"] = options.idempotencyKey;
    }
    const payload: Record<string, unknown> = { text };
    if (options?.sessionId) payload.session_id = options.sessionId;
    return this.json<RunReceipt>(
      `${this.apiPrefix}/agents/${encodeURIComponent(agentId)}/messages`,
      { method: "POST", headers, body: JSON.stringify(payload) },
    );
  }

  async getRun(runId: string): Promise<RunRecord> {
    return this.json<RunRecord>(`${this.apiPrefix}/runs/${encodeURIComponent(runId)}`);
  }

  async cancelRun(runId: string): Promise<void> {
    await this.rawFetch(`${this.apiPrefix}/runs/${encodeURIComponent(runId)}/cancel`, {
      method: "POST",
    });
  }

  async approveHitl(
    runId: string,
    interactionId: string,
    decision: HitlDecision,
    modifiedArgs?: Record<string, unknown>,
  ): Promise<Record<string, unknown>> {
    return this.json<Record<string, unknown>>(
      `${this.apiPrefix}/runs/${encodeURIComponent(runId)}/hitl`,
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          interaction_id: interactionId,
          decision,
          ...(modifiedArgs ? { modified_args: modifiedArgs } : {}),
        }),
      },
    );
  }

  async respondToQuestion(
    runId: string,
    interactionId: string,
    answer: { selectedOptionIds?: string[]; freeformText?: string },
  ): Promise<Record<string, unknown>> {
    return this.json<Record<string, unknown>>(
      `${this.apiPrefix}/runs/${encodeURIComponent(runId)}/respond`,
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          interaction_id: interactionId,
          ...(answer.selectedOptionIds ? { selected_option_ids: answer.selectedOptionIds } : {}),
          ...(answer.freeformText ? { freeform_text: answer.freeformText } : {}),
        }),
      },
    );
  }

  async steerSession(sessionId: string, text: string): Promise<Record<string, unknown>> {
    return this.json<Record<string, unknown>>(
      `${this.apiPrefix}/sessions/${encodeURIComponent(sessionId)}/steer`,
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ text }),
      },
    );
  }

  async forkSession(sessionId: string, opts: ForkOptions): Promise<Record<string, unknown>> {
    return this.json<Record<string, unknown>>(
      `${this.apiPrefix}/sessions/${encodeURIComponent(sessionId)}/fork`,
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          operation_id: opts.operationId,
          seq_no: opts.seqNo,
          ...(opts.checkpointId ? { checkpoint_id: opts.checkpointId } : {}),
          ...(opts.forkWorkspace !== undefined ? { fork_workspace: opts.forkWorkspace } : {}),
        }),
      },
    );
  }

  async rewindSession(sessionId: string, opts: RewindOptions): Promise<Record<string, unknown>> {
    return this.json<Record<string, unknown>>(
      `${this.apiPrefix}/sessions/${encodeURIComponent(sessionId)}/rewind`,
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          operation_id: opts.operationId,
          mode: opts.mode,
          target_seq_no: opts.targetSeqNo,
          ...(opts.checkpointId ? { checkpoint_id: opts.checkpointId } : {}),
        }),
      },
    );
  }

  async startCall(opts: CallOptions = {}): Promise<Record<string, unknown>> {
    return this.json<Record<string, unknown>>("/v1/realtime/calls", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        ...(opts.sessionId ? { session_id: opts.sessionId } : {}),
        ...(opts.mode ? { mode: opts.mode } : {}),
        ...(opts.transport ? { transport: opts.transport } : {}),
        ...(opts.syncCallContext !== undefined ? { sync_call_context: opts.syncCallContext } : {}),
      }),
    });
  }

  async listConnectors(): Promise<ConnectorMetadata[]> {
    const data = await this.json<{ connections: ConnectorMetadata[] }>("/v1/connectors");
    return data.connections ?? [];
  }

  async triggerEvolution(agentId: string, payload: Record<string, unknown> = {}): Promise<EvolutionCampaign> {
    return this.json<EvolutionCampaign>(
      `${this.apiPrefix}/agents/${encodeURIComponent(agentId)}/evolution/trigger`,
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      },
    );
  }

  async listEvolutionCampaigns(agentId: string): Promise<EvolutionCampaign[]> {
    const res = await this.json<{ campaigns?: EvolutionCampaign[] } | EvolutionCampaign[]>(
      `${this.apiPrefix}/agents/${encodeURIComponent(agentId)}/evolution/campaigns`,
    );
    return Array.isArray(res) ? res : (res.campaigns ?? []);
  }

  async *streamSession(sessionId: string, options: StreamOptions = {}): AsyncGenerator<StreamEvent> {
    const query = options.afterSeq !== undefined ? `?after_seq=${encodeURIComponent(String(options.afterSeq))}` : "";
    const headers: Record<string, string> = { Accept: "text/event-stream" };
    if (options.lastEventId) {
      headers["Last-Event-ID"] = options.lastEventId;
    }
    const res = await this.rawFetch(
      `${this.apiPrefix}/sessions/${encodeURIComponent(sessionId)}/stream${query}`,
      { method: "GET", headers, signal: options.signal },
    );
    if (!res.body) {
      throw new LamposError(500, "Gateway returned an empty SSE body");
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
      } catch {
        parsed = { text: raw };
      }
      const inner =
        parsed.data && typeof parsed.data === "object" && !Array.isArray(parsed.data)
          ? (parsed.data as Record<string, unknown>)
          : parsed;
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
      const trailing = flush();
      if (trailing) yield trailing;
    } finally {
      reader.releaseLock();
    }
  }

  private async json<T>(path: string, init: RequestInit = {}): Promise<T> {
    const res = await this.rawFetch(path, init);
    if (res.status === 204) return undefined as T;
    return (await res.json()) as T;
  }

  private async rawFetch(path: string, init: RequestInit = {}, auth = true): Promise<Response> {
    const send = async (token?: string) => {
      const headers = new Headers(init.headers);
      if (auth && token) {
        headers.set("Authorization", `Bearer ${token}`);
      }
      return this.fetchImpl(`${this.baseUrl}${path}`, { ...init, headers });
    };

    let res = await send(this.accessToken);
    if (auth && res.status === 401 && this.refreshToken) {
      await this.refreshSession();
      res = await send(this.accessToken);
    }
    if (!res.ok) {
      const body = (await res.json().catch(() => ({}))) as Record<string, unknown>;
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
