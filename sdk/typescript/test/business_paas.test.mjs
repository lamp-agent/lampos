import test from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import { LamposBusinessClient, LamposError } from "../dist/index.js";

const APP_KEY = "paas-sdk-test-key-".repeat(3);
const SESSION_ID = "11111111-1111-4111-8111-111111111111";
const RUN_ID = "22222222-2222-4222-8222-222222222222";
const CANVAS_ID = "33333333-3333-4333-8333-333333333333";
const MEMORY_ID = "44444444-4444-4444-8444-444444444444";
const CALL_ID = "55555555-5555-4555-8555-555555555555";
const TRIGGER_ID = "66666666-6666-4666-8666-666666666666";
const LEASE_ID = "lease-1";
const PNG_BYTES = new Uint8Array([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);
const PDF_BYTES = new TextEncoder().encode("%PDF-1.4\nhello");

function createMockServer() {
  const requests = [];
  let accessUrlOverride = null;
  let redirectContent = false;

  const server = http.createServer((req, res) => {
    const chunks = [];
    req.on("data", chunk => chunks.push(chunk));
    req.on("end", () => {
      const raw = Buffer.concat(chunks);
      const url = new URL(req.url, "http://127.0.0.1");
      requests.push({
        method: req.method,
        path: url.pathname,
        query: Object.fromEntries(url.searchParams.entries()),
        headers: req.headers,
        raw,
      });
      const sendJSON = (status, body) => {
        const data = JSON.stringify(body);
        res.writeHead(status, { "Content-Type": "application/json", "Content-Length": Buffer.byteLength(data) });
        res.end(data);
      };

      const p = url.pathname;
      if (p === "/v1/agent-api/attachments" && req.method === "POST") {
        return sendJSON(201, { attachment_id: "att-1", media_type: "image/png" });
      }
      if (p === `/v1/agent-api/sessions/${SESSION_ID}/artifacts` && req.method === "POST") {
        return sendJSON(201, {
          artifact_id: "art:1", artifact_uri: "artifact://art:1", mime_type: "application/pdf",
          size_bytes: raw.length, line_count: 2, sha256: "a".repeat(64),
        });
      }
      if (p === `/v1/agent-api/sessions/${SESSION_ID}/artifacts/art:1` && req.method === "GET") {
        return sendJSON(200, {
          artifact_id: "art:1", artifact_uri: "artifact://art:1", mime_type: "application/pdf",
          size_bytes: PDF_BYTES.length, line_count: 2, sha256: "a".repeat(64),
        });
      }
      if (p === `/v1/agent-api/sessions/${SESSION_ID}/artifacts/art:1/access` && req.method === "GET") {
        const target = accessUrlOverride ?? `/v1/agent-api/sessions/${SESSION_ID}/artifacts/art:1/content?ticket=tok`;
        return sendJSON(200, { url: target, expires_at: "2026-12-31T00:00:00Z" });
      }
      if (p === `/v1/agent-api/sessions/${SESSION_ID}/artifacts/art:1/content` && req.method === "GET") {
        if (redirectContent) {
          res.writeHead(302, { Location: "https://attacker.example/evil" });
          res.end();
          return;
        }
        res.writeHead(200, { "Content-Type": "application/pdf", "Content-Length": PDF_BYTES.length });
        res.end(PDF_BYTES);
        return;
      }
      if (p.endsWith("/messages") && req.method === "POST") {
        return sendJSON(202, {
          session_id: SESSION_ID, run_id: RUN_ID, event_id: "ev-1", seq_no: 1,
          delivery_mode: "TRIGGER_RUN", duplicate: false,
          stream_url: `/v1/agent-api/sessions/${SESSION_ID}/stream`,
        });
      }
      if (p === `/v1/agent-api/canvases/${CANVAS_ID}` && (req.method === "GET" || req.method === "PUT")) {
        const rev = req.method === "PUT" ? 2 : Number(url.searchParams.get("revision") ?? "1");
        return sendJSON(200, {
          canvas_id: CANVAS_ID, session_id: SESSION_ID, agent_id: "assistant-one",
          title: "Plan", kind: "markdown", language: "md", content: "# Hello",
          current_revision: rev, updated_by: "USER",
          created_at: "2026-01-01T00:00:00Z", updated_at: "2026-01-01T00:00:00Z",
        });
      }
      if (p === `/v1/agent-api/canvases/${CANVAS_ID}/revisions` && req.method === "GET") {
        return sendJSON(200, {
          revisions: [{
            revision: 2, author_type: "USER", author_id: "u1", patch_summary: "edit",
            hunks: [], created_at: "2026-01-01T00:00:00Z",
          }],
          next_before: 2,
        });
      }
      if (p === "/v1/agent-api/memory/core" && (req.method === "GET" || req.method === "PUT")) {
        return sendJSON(200, {
          scope: "AGENT_SCOPED", agent_id: "assistant-one", content: "notes",
          version: 3, token_count: 10, max_tokens: 4096,
          core_slots: {
            identity: "id", preferences: "pref", active_projects: "proj",
            communication_style: "concise", constraints: "none",
          },
        });
      }
      if (p === "/v1/agent-api/memory/items" && req.method === "GET") {
        return sendJSON(200, { items: [], evidence_time_available: true });
      }
      if (p === "/v1/agent-api/memory/items" && req.method === "POST") {
        const body = JSON.parse(raw.toString("utf8"));
        return sendJSON(201, {
          id: MEMORY_ID, scope: body.scope, agent_id: body.agent_id ?? "", kind: "SEMANTIC",
          fact: body.fact, salience: body.salience,
          valid_from: "2026-01-01T00:00:00Z", ingested_at: "2026-01-01T00:00:00Z",
        });
      }
      if (p === `/v1/agent-api/memory/items/${MEMORY_ID}` && req.method === "DELETE") {
        res.writeHead(204);
        res.end();
        return;
      }
      if (p === `/v1/agent-api/memory/${MEMORY_ID}/evidence` && req.method === "GET") {
        return sendJSON(200, { items: [] });
      }
      if (p === "/v1/agent-api/triggers" && req.method === "POST") {
        const body = JSON.parse(raw.toString("utf8"));
        return sendJSON(201, {
          id: TRIGGER_ID, session_id: body.session_id, agent_id: body.agent_id,
          operation_id: body.operation_id, instruction: body.instruction,
          kind: "EVENT_STREAM", signed_events: false, revision: 1, status: "ACTIVE",
          created_at: "2026-01-01T00:00:00Z", updated_at: "2026-01-01T00:00:00Z",
        });
      }
      if (p === `/v1/agent-api/sessions/${SESSION_ID}/calls` && req.method === "POST") {
        return sendJSON(201, {
          call_id: CALL_ID, token: "call-tok", signaling_url: "wss://example.test/ws",
          expires_at: "2026-12-31T00:00:00Z", transport: "websocket", sync_call_context: true,
        });
      }
      if (p === `/v1/agent-api/sessions/${SESSION_ID}/calls/${CALL_ID}` && req.method === "DELETE") {
        res.writeHead(204);
        res.end();
        return;
      }
      if (p === `/v1/agent-api/sessions/${SESSION_ID}/plan` && req.method === "GET") {
        return sendJSON(200, {
          session_id: SESSION_ID, run_id: RUN_ID,
          plan: { session_id: SESSION_ID, run_id: RUN_ID, revision: 1, goal: "ship", items: [] },
        });
      }
      if (p === `/v1/agent-api/sessions/${SESSION_ID}/steer` && req.method === "POST") {
        const body = JSON.parse(raw.toString("utf8"));
        return sendJSON(202, {
          id: "st-1", session_id: SESSION_ID, run_id: RUN_ID, text: body.text, status: "PENDING",
        });
      }
      if (p === `/v1/agent-api/sessions/${SESSION_ID}/queue` && req.method === "GET") {
        return sendJSON(200, [{
          id: "q-1", session_id: SESSION_ID, position: 1, text: "next", status: "QUEUED", attachment_count: 0,
        }]);
      }
      if (p === `/v1/agent-api/runs/${RUN_ID}/hitl` && req.method === "POST") {
        return sendJSON(200, {
          id: RUN_ID, dot_id: "d1", session_id: SESSION_ID, status: "RUNNING",
          checkpoint_step: 1, lease_epoch: 1,
          created_at: "2026-01-01T00:00:00Z", updated_at: "2026-01-01T00:00:00Z",
        });
      }
      if (p === `/v1/agent-api/sessions/${SESSION_ID}/runs/${RUN_ID}/previews/42/open` && req.method === "POST") {
        return sendJSON(200, { url: "https://preview.example/p/42", expires_at: "2026-12-31T00:00:00Z" });
      }
      if (p === `/v1/agent-api/sessions/${SESSION_ID}/computer` && req.method === "GET") {
        return sendJSON(200, { id: "sb-1", state: "running", active_lease_count: 1 });
      }
      if (p.startsWith(`/v1/agent-api/sessions/${SESSION_ID}/computer/`) && req.method === "POST") {
        const action = p.split("/").pop();
        if (action === "view" || action === "takeover") {
          return sendJSON(200, {
            url: `/v1/me/computer/stream/${LEASE_ID}`, lease_id: LEASE_ID,
            expires_at: "2026-12-31T00:00:00Z", ticket_expires_at: "2026-12-31T00:00:00Z",
            ticket: "dt-1", subprotocols: ["binary", "lamp-dt-1"],
          });
        }
        return sendJSON(200, { id: "sb-1", state: action });
      }
      if (p === `/v1/agent-api/sessions/${SESSION_ID}/computer/leases/${LEASE_ID}` && req.method === "DELETE") {
        res.writeHead(204);
        res.end();
        return;
      }
      return sendJSON(404, { error: "not found" });
    });
  });

  return {
    server,
    requests,
    setAccessUrl(v) { accessUrlOverride = v; },
    setRedirectContent(v) { redirectContent = v; },
    async start() {
      await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
      const addr = server.address();
      return `http://127.0.0.1:${addr.port}`;
    },
    async close() {
      await new Promise(resolve => server.close(resolve));
    },
  };
}

function assertAuth(req) {
  assert.equal(req.headers["x-lamp-app-key"], APP_KEY);
  assert.equal(req.headers["x-lamp-user-id"], "user-42");
}

test("business PaaS SDK covers artifacts, canvas, memory, triggers, calls, plan, steer, queue, hitl, preview, computer", async () => {
  const srv = createMockServer();
  const baseUrl = await srv.start();
  try {
    const client = new LamposBusinessClient({ baseUrl, appKey: APP_KEY, userId: "user-42", actorId: "user-42" });

    // Attachments & artifacts
    const att = await client.uploadAttachment(PNG_BYTES, "image/png");
    assert.equal(att.attachment_id, "att-1");
    assertAuth(srv.requests.at(-1));
    assert.equal(srv.requests.at(-1).headers["content-type"], "image/png");
    assert.deepEqual(new Uint8Array(srv.requests.at(-1).raw), PNG_BYTES);

    const art = await client.uploadArtifact(SESSION_ID, PDF_BYTES, "application/pdf");
    assert.equal(art.artifact_id, "art:1");
    assert.equal(srv.requests.at(-1).headers["content-type"], "application/pdf");
    assert.deepEqual(new Uint8Array(srv.requests.at(-1).raw), PDF_BYTES);

    assert.equal((await client.getArtifact(SESSION_ID, "art:1")).mime_type, "application/pdf");
    assert.ok((await client.getArtifactAccess(SESSION_ID, "art:1")).url.includes("ticket=tok"));
    const downloaded = await client.downloadArtifact(SESSION_ID, "art:1");
    assert.deepEqual(downloaded, PDF_BYTES);
    assertAuth(srv.requests.at(-1));

    // Message options: attachmentIds + canvasSelection
    const canvasSelection = {
      canvas_id: CANVAS_ID, base_revision: 1, start_line: 1, end_line: 3, selected_text: "hi",
    };
    await client.sendAgentMessage("assistant-one", "review", {
      externalSessionKey: "room-1", externalMessageId: "m-1",
      attachmentIds: ["att-1"], canvasSelection,
    });
    let sent = JSON.parse(srv.requests.at(-1).raw.toString("utf8"));
    assert.deepEqual(sent.attachment_ids, ["att-1"]);
    assert.deepEqual(sent.canvas_selection, canvasSelection);

    await client.sendMessage(SESSION_ID, "followup", {
      externalMessageId: "m-2", attachmentIds: ["att-1"], canvasSelection,
    });
    sent = JSON.parse(srv.requests.at(-1).raw.toString("utf8"));
    assert.deepEqual(sent.attachment_ids, ["att-1"]);
    assert.deepEqual(sent.canvas_selection, canvasSelection);

    // Unsafe artifact URLs & redirects
    for (const unsafe of [
      "https://evil.example/v1/agent-api/sessions/1/artifacts/a/content?ticket=x",
      "//evil.example/v1/agent-api/sessions/1/artifacts/a/content?ticket=x",
      "/v1/agent-api/../admin/secret",
      "/v1/other/path",
      "javascript:alert(1)",
    ]) {
      srv.setAccessUrl(unsafe);
      await assert.rejects(
        client.downloadArtifact(SESSION_ID, "art:1"),
        err => err instanceof LamposError && err.code === "invalid_response",
      );
    }
    srv.setAccessUrl(null);
    srv.setRedirectContent(true);
    await assert.rejects(client.downloadArtifact(SESSION_ID, "art:1"));
    srv.setRedirectContent(false);

    // Canvas
    const doc = await client.getCanvas(CANVAS_ID, SESSION_ID, { revision: 1 });
    assert.equal(doc.current_revision, 1);
    assert.deepEqual(srv.requests.at(-1).query, { session_id: SESSION_ID, revision: "1" });

    const updated = await client.updateCanvas(CANVAS_ID, SESSION_ID, "# Updated", 1, { idempotencyKey: "idem-1" });
    assert.equal(updated.current_revision, 2);
    assert.equal(srv.requests.at(-1).headers["if-match"], '"1"');
    assert.equal(srv.requests.at(-1).headers["idempotency-key"], "idem-1");
    assert.deepEqual(JSON.parse(srv.requests.at(-1).raw.toString("utf8")), {
      content: "# Updated", expected_revision: 1,
    });

    const revPage = await client.listCanvasRevisions(CANVAS_ID, SESSION_ID, { before: 3, limit: 10 });
    assert.equal(revPage.next_before, 2);
    assert.deepEqual(srv.requests.at(-1).query, { session_id: SESSION_ID, before: "3", limit: "10" });

    // Memory
    const core = await client.getCoreMemory("assistant-one");
    assert.equal(core.version, 3);
    assert.deepEqual(srv.requests.at(-1).query, { agent_id: "assistant-one" });

    await client.updateCoreMemory({ coreSlots: { identity: "helper" }, agentId: "assistant-one", expectedVersion: 3 });
    assert.deepEqual(JSON.parse(srv.requests.at(-1).raw.toString("utf8")), {
      core_slots: { identity: "helper" }, agent_id: "assistant-one", expected_version: 3,
    });

    await client.listMemories({ q: "tea", kind: "SEMANTIC", limit: 20, history: true, agentId: "assistant-one" });
    assert.deepEqual(srv.requests.at(-1).query, {
      q: "tea", kind: "SEMANTIC", limit: "20", history: "true", agent_id: "assistant-one",
    });

    const gmem = await client.createMemory("Prefers concise answers");
    assert.equal(gmem.scope, "USER_GLOBAL");
    const amem = await client.createMemory("Uses metric units", { agentId: "assistant-one", salience: 5 });
    assert.equal(amem.scope, "AGENT_SCOPED");
    await assert.rejects(client.createMemory("bad", { scope: "AGENT_ONLY" }), TypeError);
    await assert.rejects(client.createMemory("bad", { scope: "GLOBAL" }), TypeError);
    await assert.rejects(client.createMemory("bad", { scope: "USER_GLOBAL", agentId: "assistant-one" }), TypeError);

    await client.deleteMemory(MEMORY_ID);
    assert.equal(srv.requests.at(-1).method, "DELETE");
    assert.deepEqual((await client.listMemoryEvidence(MEMORY_ID)).items, []);

    // Event trigger contextMode
    await client.createEventTrigger("assistant-one", {
      sessionId: SESSION_ID, instruction: "watch", operationId: "op-1", contextMode: "SESSION_MEMORY",
    });
    assert.equal(JSON.parse(srv.requests.at(-1).raw.toString("utf8")).context_mode, "SESSION_MEMORY");
    await client.createEventTrigger("assistant-one", {
      sessionId: SESSION_ID, instruction: "watch", operationId: "op-2",
    });
    assert.equal("context_mode" in JSON.parse(srv.requests.at(-1).raw.toString("utf8")), false);
    await assert.rejects(client.createEventTrigger("assistant-one", {
      sessionId: SESSION_ID, instruction: "watch", operationId: "op-3", contextMode: "INVALID",
    }), TypeError);

    // Calls
    const call = await client.startCall(SESSION_ID, { mode: "voice", transport: "websocket", syncCallContext: true });
    assert.equal(call.call_id, CALL_ID);
    assert.deepEqual(JSON.parse(srv.requests.at(-1).raw.toString("utf8")), {
      mode: "VOICE_ONLY", transport: "websocket", sync_call_context: true, binary_audio: false,
    });
    await client.startCall(SESSION_ID, { mode: "video" });
    assert.equal(JSON.parse(srv.requests.at(-1).raw.toString("utf8")).mode, "VIDEO_CALL");
    await client.endCall(SESSION_ID, CALL_ID);
    assert.equal(srv.requests.at(-1).method, "DELETE");

    // Plan, steer, queue, HITL, preview, computer
    const plan = await client.getSessionPlan(SESSION_ID, { runId: RUN_ID });
    assert.equal(plan.run_id, RUN_ID);
    assert.deepEqual(srv.requests.at(-1).query, { run_id: RUN_ID });

    const steer = await client.steerSession(SESSION_ID, "focus on tests");
    assert.equal(steer.status, "PENDING");
    assert.ok(srv.requests.at(-1).headers["idempotency-key"]);

    assert.equal((await client.listQueue(SESSION_ID)).length, 1);

    const run = await client.decideHitl(RUN_ID, "MODIFY_AND_APPROVE", {
      interactionId: "int-1", callId: "c-1", modifiedArgs: { x: 2 },
    });
    assert.equal(run.status, "RUNNING");
    assert.deepEqual(JSON.parse(srv.requests.at(-1).raw.toString("utf8")), {
      interaction_id: "int-1", call_id: "c-1", decision: "MODIFY_AND_APPROVE", modified_args: { x: 2 },
    });
    await assert.rejects(
      client.decideHitl(RUN_ID, "APPROVE", { interactionId: "int-1", callId: "c-1", feedback: "no" }),
      TypeError,
    );

    assert.equal((await client.openPreview(SESSION_ID, RUN_ID, 42)).url, "https://preview.example/p/42");
    assert.equal((await client.computerStatus(SESSION_ID)).active_lease_count, 1);
    assert.equal((await client.startComputer(SESSION_ID)).state, "start");
    assert.equal((await client.pauseComputer(SESSION_ID)).state, "pause");
    assert.equal((await client.stopComputer(SESSION_ID)).state, "stop");
    assert.equal((await client.viewComputer(SESSION_ID)).lease_id, LEASE_ID);
    assert.equal((await client.takeoverComputer(SESSION_ID)).lease_id, LEASE_ID);
    await client.releaseComputerLease(SESSION_ID, LEASE_ID);
    assert.equal(srv.requests.at(-1).method, "DELETE");
  } finally {
    await srv.close();
  }
});
