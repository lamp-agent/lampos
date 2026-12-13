# Lumi conversation storage

Lumi runs as a business application in `lamp-app`. Its browser reads committed messages from `GET /bff/v1/sessions/{session_id}/im`. The [BFF OpenAPI contract](../api/openapi/v1/bff.yaml) defines `LumiIMPage` and `LumiIMMessage`.

The Agent platform owns admission, model context, execution checkpoints, canonical events and access decisions. Lumi owns the display schema, durable message IDs, ordering, plain assistant fallback, activity receipts and presentation stream. The app uses the public authenticated Agent API. Its database role only needs its own application storage.

## Run the application separately

Point `lamp-app` at the public gateway. A local single instance uses a private directory with a Bolt database.

```sh
lamp-app -listen 127.0.0.1:8084 -gateway http://127.0.0.1:8080 -view-dir var/lumi
```

For multiple replicas, supply the same `LAMP_APP_POSTGRES_DSN` to each process through the deployment secret store. The app initializes its own `lamp_app` schema. The IM ledger uses the existing `views` and `events` tables with a distinct versioned key space. No runtime table or platform migration is required. Do not share a Bolt file between replicas.

For owner erasure, use PostgreSQL. Configure `LAMP_ERASURE_ENABLED=true` and `LAMP_ERASURE_BFF=separate` for a dedicated application database. Point the erasure worker at the same app store. The `primary` option uses `LAMP_POSTGRES_DSN` for a shared database. The owner digest covers every actor and historical IM revision. The existing owner fence rejects delayed writes after erasure. Local Bolt storage has no distributed erasure worker.

## Choose a published companion

By default, the original personal primary remains the home conversation. To use a creator-owned Lumi, publish an ordinary `COMPANION` in the Agent registry. Choose `PUBLIC` for other users in the same tenant. Configure all three settings on the consumer process, either `lamp-app` or the combined `lampd`.

| Setting | Value |
| --- | --- |
| `LAMP_APP_LUMI_TENANT_ID` | The creator's `user.tenant_id` from the authenticated current-user response |
| `LAMP_APP_LUMI_CREATOR_ID` | The registry definition's `owner_user_id` |
| `LAMP_APP_LUMI_AGENT_ID` | The published `agent_id`, excluding `dot-default` and reserved `sys.*` agents |

The BFF rejects partial configuration. With all three values set, `GET /bff/v1/me` checks the selected definition and its published revision using the caller's own bearer. An eligible caller receives `lumi_home.agent_id` and `lumi_home.version`. The hint is absent for a different tenant, a different creator, a hidden Agent or a task specialist. A mismatched blueprint, malformed registry response or unavailable registry returns a gateway error. Preserve the original `primary_session` for the user's earlier conversations.

Reading `/me` performs no installation or message submission. First use has three states.

| What the caller sees | Action |
| --- | --- |
| The configured companion is visible and absent from `GET /bff/v1/me/agents` | Review its published version in the Hub. On explicit consent send `POST /bff/v1/me/agents/{agent_id}/install` with the displayed version as `expected_version`. If publication changed, HTTP 409 means reload the version and ask the user to review it again. |
| The caller installed it but has no primary yet | Open it with `POST /bff/v1/agents/{agent_id}/sessions` and an empty JSON object. Reinstalling can overwrite an existing personal override. |
| `lumi_home.primary_session_id` is present | The BFF verified the current owner, Dot, Agent and active primary. Open the session with the caller's bearer. A repeated open returns the same primary. |

If authentication expires during the registry or session check, the BFF returns HTTP 401. A client can renew that same login and retry. On account, tenant, participant or application changes, cancel the previous reads, clear both IM and view bookmarks, and restart at `/me`. Never carry a pending installation or message submission into another login.

## Read and reconnect

1. Start with `/im?after_seq=0&limit=100`. Send the authenticated viewer's bearer. Lumi uses the personal identity of the signed-in viewer. For operator-provisioned tenant apps the BFF can exchange a raw business credential for a scoped bearer. Self-service managed apps use the public Agent API directly and maintain [their own IM projection](../examples/business-server/README.md). They cannot exchange an app key for a Lumi viewer token. Keep application keys on trusted business servers.
2. Verify the returned `session_id`. Pass the returned `cursor` as `after_seq` and include `lineage_revision` on the next read. Follow `more` even if a page contains no messages. A page of internal events can advance the cursor without emitting a bubble. The limit is 1 to 200. Large pages can end earlier at a complete message boundary.
3. Merge by `message_id`. Use `id` to match the committed source event to `ui.run.completed.data.event_id`. Render the IM text when rich stream content is unavailable. A `run_id` is optional. Tool activity contains only receipt IDs and names. Treat all text as untrusted. Personal alerts are always plain text.
4. For edit, fork and rewind controls keep the source `seq_no`, event `id` and any inherited `source_session_id`. Use the normal checkpoint and timeline APIs. A changed revision returns the current revision, an empty page and cursor zero if the submitted revision is stale. Replace the previous timeline. For HTTP 409 reopen once from zero. On loss of authorization, discard the view.
5. Resume rich deltas and cards with their own `/snapshot` and `/stream` cursor. Keep that bookmark separate from IM `cursor`, canonical `seq_no` and the Agent SSE sequence. The legacy `/events` projection remains available during client upgrades.

## Report a problem with a reply

Choose **Report a problem** on a personal assistant reply. Review the optional
reason and confirm once. Closing without submitting sends nothing. When
delivery is uncertain, **Try again** resends the same selection. Each run has
one immutable negative rating. HTTP 204 acknowledges a new vote or a compatible
retry. HTTP 409 means a different choice was already recorded.

![Lumi feedback dialog for a local test conversation](assets/lumi-feedback.png)

The runtime commits the producing run with the final answer. The gateway
projects only the optional `run_id` from that receipt, and the BFF persists it
on the IM row. Two identical answers can therefore receive different ratings.
Lumi hides this action on old messages without a receipt, inherited rows,
delegated tasks, calls, automated alerts and legacy display projections. It
never matches by text or by the newest run. Business servers keep their own
[submission receipts](../examples/business-server/README.md).

The browser sends a negative rating and optionally one of the five
[reason codes](BUSINESS_CANARY.md) to `POST /bff/v1/runs/{run_id}/feedback`.
The server checks the authenticated principal on every request. Responses
and reason codes are excluded from the IM timeline. The personal scheduler
counts an eligible negative vote as one friction signal under the policy for
that Agent. Only opted-in business campaigns receive the business counts.
No vote alone publishes an Agent version.

## Synchronization and privacy

The app derives tenant, owner, application, actor ID and type, Dot, Agent, session, active head and lineage from the authenticated gateway response. A cached page still requires current session authorization. An unavailable authorization service fails closed. The app checks again before committing a new batch and before releasing rows. No request query parameter can select the owner, participant or an old version of the conversation.

While a stream is open, a bounded worker coalesces run, steering and call notifications. Each wake reads up to four missing source pages toward a freshly authorized head within a 12-second budget. A disconnect cancels the worker. Without a live viewer, or after a crash, reads at the IM head repair the missing tail under the reader's authority. Already materialized pages need no history fetch. If the last authorization check sees a new commit during an empty read, the BFF fills a page before returning. An unmaterialized tail still depends on Agent history being available. This design does not accept offline writes or preserve unsent drafts.

The app compares the prior source checkpoint inside the same transaction that allocates IM positions and appends messages. A concurrent replica that loses the race rereads the committed result. Changing lineage opens a fresh projection. Old revisions remain inaccessible through the API and are covered by owner erasure. The IM page targets 8 MiB and stops on record boundaries. The source decoder limits each fetch to 32 MiB and rejects incomplete records.

The display allowlist excludes system prompts, summaries, raw tool arguments and results, private metadata, partial transcripts, provider state, signed access URLs and rich tag attributes. Free text uses the shared credential redactor, which also masks ordinary URLs. Pattern matching cannot identify every secret a person may type. Treat the message store as private user data. Only eligible durable media references survive, and inherited messages omit media references. Resolve media and interactive cards under fresh access checks.

## Verify

Run `go test -race ./app -run TestLumi -count=1`. Set `LAMP_TEST_POSTGRES_DSN` to a disposable database to exercise replica races and erasure. The tests enter through the BFF and cover home selection, binding checks, incremental replay, cold restart, hidden pages, changed authority, viewer isolation, a live stream, redaction and timeline changes.

With a fresh loopback instance and the web application running locally, set
`LAMP_WORKBENCH_TEST_URL` to its browser origin and run
`node web/tests/lumi-im-browser.cjs`. The test exercises two identical replies,
an interrupted submission, a conflicting retry, account changes and a fork.
