import test from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import { LamposClient } from "../dist/index.js";

function startMockGateway() {
  let refreshed = false;
  const seen = [];

  const server = http.createServer(async (req, res) => {
    const chunks = [];
    for await (const c of req) chunks.push(c);
    const bodyText = Buffer.concat(chunks).toString("utf8");
    const body = bodyText ? JSON.parse(bodyText) : {};
    seen.push({ method: req.method, url: req.url, headers: req.headers, body });

    if (req.method === "POST" && req.url === "/v1/auth/passwordless") {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ access_token: "tok-1", refresh_token: "ref-1" }));
      return;
    }
    if (req.method === "POST" && req.url === "/v1/auth/refresh") {
      refreshed = true;
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ access_token: "tok-2", refresh_token: "ref-2" }));
      return;
    }
    if (req.method === "GET" && req.url === "/v1/me") {
      if (req.headers.authorization === "Bearer tok-1" && !refreshed) {
        res.writeHead(401, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ code: "token_expired" }));
        return;
      }
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({
        user: { id: "u-1", tenant_id: "t-1" },
        dot: { id: "d-1", user_id: "u-1" },
        primary_session: { id: "s-1", agent_id: "dot-default", agent_version: 1, dot_id: "d-1", kind: "PRIMARY_DOT", status: "ACTIVE" },
      }));
      return;
    }
    if (req.method === "POST" && req.url === "/v1/agent-api/sessions/s-1/messages") {
      res.writeHead(202, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ run_id: "r-1", session_id: "s-1", stream_url: "/v1/agent-api/sessions/s-1/stream" }));
      return;
    }
    if (req.method === "GET" && req.url?.startsWith("/v1/agent-api/sessions/s-1/stream")) {
      res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache" });
      res.write(": connected\n\n");
      res.write('id: 11\nevent: agent.message.delta\ndata: {"seq_no":11,"session_id":"s-1","run_id":"r-1","type":"agent.message.delta","data":{"step":1,"text":"Hello "}}\n\n');
      res.write('id: 12\nevent: agent.message.delta\ndata: {"seq_no":12,"session_id":"s-1","run_id":"r-1","type":"agent.message.delta","data":{"step":1,"text":"LampOS"}}\n\n');
      res.write('id: 13\nevent: agent.run.completed\ndata: {"seq_no":13,"session_id":"s-1","run_id":"r-1","type":"agent.run.completed","data":{"step":1,"text":"Hello LampOS"}}\n\n');
      res.end();
      return;
    }
    if (req.method === "POST" && req.url === "/v1/agent-api/runs/r-1/hitl") {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ accepted: true, decision: body.decision }));
      return;
    }
    if (req.method === "POST" && req.url === "/v1/agent-api/sessions/s-1/fork") {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ session_id: "s-2", operation_id: body.operation_id }));
      return;
    }
    if (req.method === "GET" && req.url === "/v1/connectors") {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ connections: [{ connection_id: "conn-gh", provider: "github", scopes: ["repo:read"], status: "ACTIVE" }] }));
      return;
    }
    res.writeHead(404);
    res.end();
  });

  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      const addr = server.address();
      resolve({ server, baseUrl: `http://127.0.0.1:${addr.port}`, seen });
    });
  });
}

test("LamposClient handles auth refresh, SSE streaming, HITL, fork, and connectors", async () => {
  const gw = await startMockGateway();
  try {
    const client = new LamposClient({ baseUrl: gw.baseUrl });
    await client.loginPasswordless({ handle: "alice" });
    const me = await client.me();
    assert.equal(me.primary_session.id, "s-1");
    assert.equal(client.getTokens().access_token, "tok-2");

    const receipt = await client.sendMessage("s-1", "hi", { idempotencyKey: "k-1" });
    assert.equal(receipt.run_id, "r-1");

    const chunks = [];
    for await (const ev of client.streamSession("s-1", { lastEventId: "10" })) {
      chunks.push(ev);
    }
    assert.equal(chunks.length, 3);
    assert.equal(chunks[0].id, "11");
    assert.equal(chunks[0].event, "agent.message.delta");
    assert.equal(chunks[0].data.text + chunks[1].data.text, "Hello LampOS");

    const hitl = await client.approveHitl("r-1", "int-1", "APPROVE");
    assert.equal(hitl.accepted, true);

    const forked = await client.forkSession("s-1", { operationId: "op-1", seqNo: 12, forkWorkspace: true });
    assert.equal(forked.session_id, "s-2");

    const connectors = await client.listConnectors();
    assert.equal(connectors[0].provider, "github");

    const streamCall = gw.seen.find((r) => r.url?.includes("/stream"));
    assert.equal(streamCall.headers["last-event-id"], "10");
  } finally {
    gw.server.close();
  }
});
