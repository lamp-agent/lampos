// Only the local contract suite starts these calls. Feed deterministic PCM
// to the public WebSocket so both clients can use real history and recordings.
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";

const base = process.env.LAMP_SDK_GATEWAY;
assert.match(base, /^http:\/\/127\.0\.0\.1:\d+$/);
for (const handle of ["handoff-python", "handoff-typescript"]) {
  const login = await fetch(base + "/v1/auth/passwordless", {
    method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ handle }),
  });
  assert.equal(login.status, 200);
  const headers = { Authorization: "Bearer " + (await login.json()).access_token };
  const { primary_session } = await (await fetch(base + "/v1/me", { headers })).json();
  const endpoint = base + "/v1/realtime/calls";
  const response = await fetch(endpoint, {
    method: "POST", headers: { ...headers, "Content-Type": "application/json" },
    body: JSON.stringify({ mode: "VOICE_ONLY", transport: "websocket", sync_call_context: true, binary_audio: true }),
  });
  assert.ok(response.ok);
  const access = await response.json();
  assert.equal(access.signaling_url, "/v1/realtime/calls/" + access.call_id + "/ws");
  const ws = new WebSocket(base.replace("http:", "ws:") + access.signaling_url,
    ["lamp.v1", "lamp.ticket." + access.token]);
  ws.binaryType = "arraybuffer";
  try {
    await new Promise((resolve, reject) => {
      const roles = new Set();
      let done = false, bytes = 0;
      const failed = () => reject(new Error("Local call ended before the final transcripts"));
      ws.onerror = failed;
      ws.onclose = failed;
      ws.onopen = () => {
        ws.send(new Int16Array(4800).fill(900));
        ws.send(new Int16Array(9600));
        ws.send(JSON.stringify({ type: "audio.commit" }));
      };
      ws.onmessage = ({ data }) => {
        if (typeof data !== "string") { bytes += data.byteLength; return; }
        const packet = JSON.parse(data);
        if (packet.type === "error") return failed();
        if (packet.type === "transcript.final") roles.add(packet.role);
        if (packet.type === "audio.done") {
          ws.send(JSON.stringify({ type: "client.playback", turn_id: packet.turn_id, played_audio_ms: bytes / 48 }));
          done = true;
        }
        if (done && roles.has("user") && roles.has("assistant")) resolve();
      };
    });
    const end = await fetch(endpoint + "/" + access.call_id, { method: "DELETE", headers });
    assert.equal(end.status, 204);
  } finally {
    ws.close();
  }
  const url = base + "/v1/agent-api/sessions/" + primary_session.id + "/events";
  for (let i = 0; ; ++i) {
    const events = await (await fetch(url, { headers })).json();
    if (events.some(e => e.call?.call_id === access.call_id && e.role === "user" &&
        e.media?.some(m => m.mime === "audio/wav"))) break;
    if (i === 50) throw new Error("Expected a committed personal call recording");
    await delay(100);
  }
}
