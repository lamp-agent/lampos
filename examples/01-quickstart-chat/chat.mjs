import { LamposClient } from "../../sdk/typescript/dist/index.js";

const baseUrl = process.env.LAMPOS_URL ?? "http://127.0.0.1:8080";
const handle = process.env.LAMPOS_HANDLE ?? "developer";

const client = new LamposClient({ baseUrl });
await client.loginPasswordless({ handle });
const me = await client.me();
const sessionId = me.primary_session.id;

const receipt = await client.sendMessage(
  sessionId,
  "Introduce yourself in two concise sentences and list three ways you can help.",
  { idempotencyKey: "quickstart-001" },
);

process.stdout.write(`[run ${receipt.run_id}] `);
for await (const ev of client.streamSession(sessionId, { afterSeq: 0 })) {
  if (ev.event === "agent.message.delta") {
    process.stdout.write(String(ev.data.text ?? ""));
  } else if (ev.event === "agent.run.completed" || ev.event === "agent.run.failed") {
    process.stdout.write(`\n[${ev.event}]\n`);
    break;
  }
}
