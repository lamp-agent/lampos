# `@lampos/sdk`

Official zero-dependency TypeScript/JavaScript client for **LampOS** (`https://github.com/lamp-agent/lampos`).

## Install

```bash
npm install @lampos/sdk
```

## Quickstart

```ts
import { LamposClient } from "@lampos/sdk";

const client = new LamposClient({ baseUrl: "http://127.0.0.1:8080" });
await client.loginPasswordless({ handle: "alice" });
const me = await client.me();

const receipt = await client.sendMessage(
  me.primary_session.id,
  "Summarize the open PRs and check if CI is green.",
  { idempotencyKey: "msg-001" },
);

for await (const ev of client.streamSession(receipt.session_id, { afterSeq: 0 })) {
  if (ev.event === "agent.message.delta") process.stdout.write(String(ev.data.text ?? ""));
  if (ev.event === "agent.run.completed" || ev.event === "agent.run.failed") break;
}
```
