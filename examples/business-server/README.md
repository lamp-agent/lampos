# Your own customer inbox

Run a small text inbox for [Lumi](../lumi/README.md) or another Agent you publish. [server.py](server.py) owns the accounts, room names, message IDs, history and replay cursor. It calls the public Gateway through [LamposBusinessClient](../../sdk/python/lampos_sdk/business.py). The server needs no LampOS database access, creator token or BFF login. [client.py](client.py) only talks to your inbox.

## Try it offline

Use Python 3.10+ from the repository root on Windows or Linux. The checkout includes the SDK. No package installation, model key or running platform is needed for this check.

```sh
python -B examples/business-server/test_server.py -v
```

This runs real local HTTP requests against a simulated Gateway, including lost receipts, concurrent retries, separate accounts, CLI replay, briefing recovery after an upgrade, silent batch reviews and rollback of an inconsistent history page.

## Connect a published Agent

1. In **Agent Hub → Business apps**, create an app for the intended Agent. Keep the one-time key in a backend secret store. Supply the matching ID and key to the server process as `LAMP_APP_ID` and `LAMP_APP_KEY`.
2. Configure `LAMP_GATEWAY` with your trusted Gateway origin (default `http://127.0.0.1:8080`). Set `LAMP_AGENT_ID` to your published ID (default `lumi`). The Agent needs a working chat route. Model calls may incur charges.
3. Give the server and Alice's demo client the same random `DESK_ALICE_TOKEN`. Use 32 random bytes encoded as hex. Optionally give the server a different `DESK_BOB_TOKEN` for a second account. Use a private environment or secret manager. Keep the app key on the server and out of client settings and shell history.
4. Run the server in one terminal. The inbox listens only on `127.0.0.1`. Set `DESK_PORT` in both terminals to override port 8787.

```sh
python -B examples/business-server/server.py
```

Send a synthetic request from a second terminal, then read any messages after the first one. The first command waits up to 30 seconds for the linked reply. You can stop and restart the server before the second command.

```sh
python -B examples/business-server/client.py --room travel --request-id plan-1 --text "Suggest a morning walk."
python -B examples/business-server/client.py --room travel --after 1
```

## Display a proactive briefing

The same inbox accepts proactive notices on an existing DIRECT room. In a backend job, use the authenticated customer's business SDK client and the session from the original submission receipt. [check_stack.py](check_stack.py) shows how to recover the receipt after a restart, register an event trigger, deliver a change with a pinned revision and retry the delivery. This requires a deployment with the scheduler running. The customer API never accepts trigger credentials or platform session IDs.

Poll the usual messages endpoint from your saved cursor. The response adds `kind` and `proactive` to the existing fields.

| `kind` | `role` | `proactive` | `reply_to` | Suggested display |
| --- | --- | --- | --- | --- |
| `message` | `user` | false | null | Customer message |
| `reply` | `assistant` | false | Customer message ID | Answer with rating controls |
| `briefing` | `assistant` | true | null | Separate notice without rating controls |

A briefing gets a stable inbox ID. Only an explicit proactive text event from the room's Agent with the matching platform event identity and no parent qualifies. Repeated delivery keeps the first ID. Identical text from a different event gets a new ID. A briefing never resolves a pending question. A suppressed check produces no inbox message.

**Upgrading an existing inbox.** Upgrade the Gateway to a version that emits `proactive` first. Back up the SQLite file and restart the inbox. Each room resumes a one-time scan of previously consumed history when its authorized customer catches up. Each GET scans at most 50 events. Continue while `more` is true even if the page is empty and the cursor stays unchanged. Recovered notices append after the existing display positions, preserving older IDs, cursors and rating links. Live sync resumes when the scan reaches the previous watermark. Restarting resumes a partial scan. Rows lacking the explicit marker cannot be recovered by guessing from their text.

## Review a briefing or a silent decision

For [business canaries](../../docs/BUSINESS_CANARY.md), enable the app's canary permission at creation, publish an eligible suite with event cases, and enable the Agent's evolution policy before dispatch. The business backend can still display a completed decision from an unenrolled app. Its review state is `INELIGIBLE`.

### Register each accepted event in the backend

Use the same `Inbox` instance passed to `serve`. The order service supplies a short, customer-safe reference for each change. Retain the mapping in your application's job queue until registration succeeds. The example below runs in that trusted job after the customer has opened the room and the backend has created the subscription.

```python
ack = business.push_event(trigger["id"], {"dispatch": "16:30"},
                          external_event_id="dispatch-1", trigger_revision=trigger["revision"])
inbox.register_event("alice", "case-1", trigger["id"], ack["external_event_id"],
                     reference="change-1")
```

Register on both first acceptance and duplicate acknowledgement. Retry the same mapping after an interruption. Each reference belongs to exactly one event in that room. Use 1–64 letters, digits, hyphens or underscores, starting with a letter or digit. Keep customer data, payloads, credentials and platform identifiers out of the reference. The backend rechecks the account, subscription, Agent and room. No customer route accepts registration.

SQLite records the reference, internal IDs and batch bookkeeping. The business service retains the original order changes. The Gateway owns the review. Only a confirmed `COMPLETED` or `COMPLETED_SUPPRESSED` run with all distinct events accounted for appears in the list. An empty inbox never establishes suppression. Reading or reviewing a batch leaves the chat cursor and messages intact.

### Ask the customer once per batch

When one status lookup returns HTTP 503 the list omits that batch and
sets `retry_after_cursor` to the cursor immediately before the first
omission. Keep paging with `cursor` for healthy batches. After a backoff,
request `?after=<retry_after_cursor>` and merge by local batch ID.
Zero is a valid retry cursor. Never use a cached `OPEN` to authorize
submission. If the live check is unavailable, submission returns HTTP 503.

```sh
python -B examples/business-server/client.py --room case-1 --reviews
```

An example response for two changes handled together follows.

```json
{
  "batches": [{
    "id": "8f5d3f33024445818b521e6aaca9a552",
    "references": ["change-1", "change-2"],
    "actual_decision": "suppress",
    "review_state": "OPEN"
  }],
  "cursor": 1,
  "more": false
}
```

Resolve the references against the customer's authorized order details and show all changes together. For `OPEN`, ask whether the Agent **should** have sent a briefing. Offer both choices without a default. A `REVIEWED` decision is final. The customer can still add an optional content assessment when eligible. Keep `CLOSED` and `INELIGIBLE` batches read-only. Send only the customer's explicit choice, using the displayed **batch ID**. For example, if the customer wanted a notification about the suppressed change, run the following command with the real ID.

```sh
python -B examples/business-server/client.py --room case-1 --review BATCH_ID --expect publish
```

Use `--expect suppress` if the customer wanted silence. After a lost acknowledgement, retry with the same batch ID and choice. HTTP 409 means the review is unavailable or the original choice differs. A successful review can contribute to evaluation under the [enrollment and rollout rules](../../docs/BUSINESS_CANARY.md).

### Was a wanted briefing accurate?

Suppose an order moved to 16:30 and the Agent reported 15:30. The customer wanted the alert, so the expected decision is `publish`. Record the incorrect time separately. Only ask about accuracy if the customer wanted the notice **and** the Agent actually published it. The silent example above has no content to assess.

1. Sync the room's messages and use `--reviews` to find the published batch. Substitute its local ID for `BATCH_ID`.
2. Read the exact notice from the customer's inbox. Display the returned `text` as untrusted plain text alongside the authorized order details.

```sh
python -B examples/business-server/client.py --room case-1 --show-briefing BATCH_ID
```

3. If the customer explicitly selects an accuracy verdict, use the returned `message_id` for `MESSAGE_ID`.

```sh
python -B examples/business-server/client.py --room case-1 --review BATCH_ID --expect publish --message-id MESSAGE_ID --content-verdict incorrect
```

Use `correct` for an explicitly confirmed accurate notice. Omit both extra options if the customer skips the question. The customer can submit the decision and verdict together, or add one verdict to an existing `publish` decision while the review window remains open. `REVIEWED` does not reveal the previous decision, verdict or whether the window remains open. The Gateway rechecks eligibility on submission. Retry an uncertain submission with the same IDs and choices. A conflicting change returns HTTP 409.

The server verifies the room, live batch and completed run each time. The [committed event ID](../../api/operation_id.go) for that run's final step identifies the original inbox message, even when two notices have identical text. If it is missing, refresh the inbox. Never substitute another notice. Only the decision and optional verdict go to the Gateway. The local message ID and displayed text stay out of the review payload. This check establishes which message reached the inbox. The application must still display it and collect the customer's own assessment.

## Rate one answer

Only submit feedback when the customer explicitly rates an answer negatively. Copy the `id` of the displayed **reply**. Replace `ANSWER_ID` below with that value. Customer messages and briefings return 404 without submitting a vote.

```sh
python -B examples/business-server/client.py --room travel --negative ANSWER_ID --reason missed_context
```

The optional reason is one of `incorrect_answer`, `wrong_tool`, `missed_context`, `incomplete_task` or `slow_response`. Sending and reading messages never records a rating. After a lost acknowledgement, repeat the command with the same answer and reason. The Gateway accepts a retry with the same reason or no reason. An explicit change returns 409.

## Replace the demo client

Send `Authorization: Bearer <your local login>` with each request. The service maps it to an account and scopes every DIRECT room by that account. Alice and Bob can each open `travel` without sharing messages. A request cannot choose a LampOS owner, actor, session or Agent.

| HTTP request | Contract |
| --- | --- |
| `POST /rooms/travel/messages` | Send `application/json` with `{"request_id":"plan-1","text":"Suggest a morning walk."}`. HTTP 202 returns a stable business `message_id`. Retry an interrupted POST with the identical ID and body. Changed content returns 409. Use a fresh ID for each new message. |
| `GET /rooms/travel/messages?after=0` | Returns `messages`, `cursor` and `more`. Render each `text` as untrusted plain text. Merge by `id`, match an answer via `reply_to`, and save the cursor after consuming the page. Follow `more` even on an empty page. Poll again later if the reply is pending. |
| `POST /rooms/travel/messages/{answer_id}/feedback` | Send `application/json` with `{"rating":"negative","reason":"missed_context"}`. Omit `reason` for an unclassified rating. HTTP 204 confirms acceptance. The inbox rejects free text and client-supplied run IDs. |
| `GET /rooms/travel/briefing-reviews?after=0` | A separate cursor orders batches when complete. Each read checks up to eight pending events and returns up to eight batches with fresh eligibility. Continue with `after=cursor` while `more` is true. Poll later for newly completed batches. Restart at zero to refresh previous review states. |
| `GET /rooms/travel/briefing-reviews/{batch_id}` | Returns `message_id` and `text` from the original projected notice for a published batch. A missing local notice returns 404. A silent batch returns 409. |
| `POST /rooms/travel/briefing-reviews/{batch_id}` | Send `{"expected_decision":"publish"}` or `{"expected_decision":"suppress"}`. To assess a wanted publication, send `{"expected_decision":"publish","message_id":"<local message ID>","content_verdict":"incorrect"}` or use `correct`. HTTP 204 confirms acceptance or an identical retry. This operation does not publish a message. |

SQLite stores private conversation data under `~/.lamp-business-demo/inbox.sqlite3`. The request ID mapping commits before dispatch. Each authorized history page advances a separate Gateway checkpoint in the same transaction as its display messages. Internal steps advance only the checkpoint. A replay validates the current viewer and room before reading cached content. If access is revoked the service fails closed. Preserve the SQLite file across retries and apply your own access, backup and retention controls.

For feedback, the server follows the answer's `reply_to` to the customer's message and the original submission receipt. It checks the authenticated room, completed run and triggering message again for every attempt. The Gateway owns the vote. SQLite stores the run link without copying message text or storing ratings. Messages from older inboxes remain readable. A missing run receipt returns 409 and no vote is sent.

This loopback example assumes one process and dedicated, append-only DIRECT rooms. It does not handle branching, group membership, human approvals, run failure notifications or streaming drafts. For production, integrate your real login and membership checks, use a transactional store with cross-worker serialization, and handle terminal failures and interactions through the [business SDK](../business-sdk/README.md).

## Optional platform check

On a disposable Linux [platform test environment](../../docs/AGENT_PLATFORM.zh-CN.md) configured for `make platform-e2e`, run `python3 -B examples/business-server/check_stack.py`. It starts isolated services, provisions and revokes two managed apps, and checks messaging, event-triggered briefings, ineligible review handling, explicit synthetic ratings and restart retries with both a private specialist and a newly published Lumi companion. The Gateway, Runtime, Scheduler, PostgreSQL and Valkey are real. Model replies use the local fixture.

## More reference apps

All three apps below call only public `/v1/agent-api/...` routes with `X-Lamp-App-Key` and `X-Lamp-User-ID`, and each includes a self-contained offline `verify.py`:

- [Creative Studio](../07-creative-studio/README.md) — multimodal reference upload, media generation, collaborative canvas editing with `If-Match`, revision history, and signed artifact download.
- [Ambient Companion](../08-ambient-companion/README.md) — core & fact memory scoping, context-aware `EVENT_STREAM` triggers (`context_mode: "SESSION_MEMORY"`), and session-bound voice call ticket handshake.
- [Autonomous Workspace](../09-autonomous-workspace/README.md) — structured task plan reads (`/plan`), mid-run `/steer` course correction, deliverable ZIP upload/download with SHA-256 verification, and sandbox `/computer` contract check.
