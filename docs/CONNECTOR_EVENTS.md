# Personal connectors and signed GitHub feeds

LampOS can turn GitHub issues, pull requests, reviews and failed Actions runs into private updates in an existing personal session. The repository webhook grants no OAuth access. Connecting an account grants no webhook subscription. Both features are off until configured.

## Try the local path

Use a disposable PostgreSQL 17 database with `vector` in `public` and permission to create schemas. For the OAuth test also provide a disposable Valkey instance. From the repository root, with `LAMP_TEST_POSTGRES_DSN` and `LAMP_TEST_VALKEY_ADDR` set to these fixtures, run

```sh
go test -race -count=1 -v -run '^Test(ConnectorGitHub.*|ConnectorPulse.*|ConnectorAccountAuthorization|ConnectorMutationThroughAgentAPI|TelegramChannelPublicIngressAndSignedReply|StudioAndDiscoveryProxyRoutes)$' ./gateway ./app
node --test web/tests/connectors-callback.cjs
```

The Node test uses the dependencies installed by `npm ci` in `web`. The Go tests skip missing database fixtures. Check for `PASS` on each selected test. No external account or provider token is required. The GitHub test creates a trigger through the authenticated Agent API, delivers signed HTTP requests and checks the projected run after a real scheduler tick. The Telegram test uses a loopback model, a signed Outbox callback and a local provider that initially refuses delivery. The Google test replaces the provider transport in process and exercises the full scheduled read through Runtime.

## Get a private GitHub Actions failure alert

To try this path with no GitHub account, set `LAMP_TEST_POSTGRES_DSN` as above and run

```sh
go test -race -count=1 -v -run '^TestConnectorGitHubWorkflowFailures$' ./gateway
```

Check that the test passes. Without PostgreSQL, it skips. The test signs simulated deliveries, replays one, sends a failed rerun and cancels a queued subscription before publication. Only the two distinct failed attempts reach the owner's inbox.

1. Upgrade Gateway, Scheduler and Runtime together. Configure a dedicated Scheduler stream signing key as in [the Issues setup](#bind-a-github-repository) using `ref: ci` and `key_env: LAMP_CI_STREAM`. Use separate random secrets for `LAMP_CI_STREAM` and `LAMP_CI_WEBHOOK`. Set the former on Gateway and Scheduler, and the latter on Gateway and the GitHub repository webhook.
2. As the owner, send `POST /v1/agent-api/triggers` with your personal root session. Keep the stream isolated and dedicate it to one workflow.

```json
{
  "session_id": "6471e47b-3e39-40d9-8fda-ea9b900f534f",
  "agent_id": "dot-default",
  "kind": "EVENT_STREAM",
  "instruction": "Tell me when CI fails.",
  "hmac_secret_ref": "ci",
  "max_batch_size": 1,
  "coalesce_window_ms": 200
}
```

3. Pin the trigger's returned `id` and `revision` on Gateway. Replace the example owner and the three numeric IDs with the values of `repository.owner.id`, `repository.id` and `workflow_run.workflow_id` in a delivery from the intended [GitHub workflow](https://docs.github.com/en/webhooks/webhook-events-and-payloads#workflow_run). The existing `github_issue_hooks` setting defaults to Issues. Select `workflow_run` explicitly for CI.

```yaml
github_issue_hooks:
  - id: work-ci
    event: workflow_run
    repository_owner_id: 100
    repository_id: 42
    workflow_id: 777
    tenant_id: personal-tenant
    user_id: personal-owner
    agent_id: dot-default
    trigger_id: "11111111-2222-3333-4444-555555555555"
    trigger_revision: 1
    webhook_secret_env: LAMP_CI_WEBHOOK
    stream_key_env: LAMP_CI_STREAM
```

4. Deploy the binding and enable the repository's **Workflow runs** webhook. Use `application/json` and `https://<gateway-host>/v1/connectors/github/webhooks/work-ci`. Gateway verifies the raw body signature and the pinned repository owner, repository and workflow. Only a completed run with [conclusion `failure`](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#workflow_run) produces an alert. Other workflows, successful runs and cancellations are ignored.

Read `GET /v1/agent-api/inbox?status=INFO_ONLY`. Each alert carries a `source_events` receipt and the workflow, run and attempt numbers. It also appears in the bound session. The receipt identifies one attempt per subscription, even if the unsigned delivery ID, formatting or title changes. A failed rerun has a new [`run_attempt`](https://docs.github.com/en/rest/actions/workflow-runs). The fixed notification does not call a model, run tools or retry a job. The `trigger.github_failure` adapter is reserved for this verified webhook. Direct events sent to a trigger cannot claim that source. Branch names, commit messages, actor details and URLs stay out of the alert and event buffer.

To stop delivery, send `DELETE /v1/agent-api/triggers/{trigger_id}` with its current quoted `If-Match` revision, then disable the webhook. Cancellation also prevents queued alerts from publishing. A trigger edit invalidates the old binding. On HTTP 412, review the updated trigger, pin its new revision on Gateway and redeliver. If the trigger was canceled, create a fresh subscription. After a repository transfer, verify the new owner ID before updating the binding. Removing a personal OAuth connection has no effect on this independently signed feed.

## Watch pull requests and reviews

The personal inbox can tell you when a pull request opens or a reviewer requests changes. Each notice identifies the pull request by number. A review request is activity in the subscribed repository. Check GitHub to see who was asked to review.

1. Finish upgrading all Gateway, Scheduler and Runtime replicas before enabling these feeds. Older replicas may reject a delivery or fail a queued notification. Use PostgreSQL and the same [signed, single-item trigger setup](#get-a-private-github-actions-failure-alert) as for CI. Create a separate personal root `EVENT_STREAM` for each feed with `max_batch_size: 1`, isolated context and a dedicated signing key. The required instruction can describe the subscription, such as `Tell me when someone requests changes.` It cannot change the notification or select an action.
2. Add one binding per event type to Gateway's existing `github_issue_hooks` list. Replace the owner, repository, trigger IDs and revisions. Omit `workflow_id`. Use a unique random webhook secret per binding and keep it separate from all stream keys. The stream keys must match the corresponding Scheduler signing grants.

```yaml
github_issue_hooks:
  - id: work-pr
    event: pull_request
    repository_owner_id: 100
    repository_id: 42
    tenant_id: personal-tenant
    user_id: personal-owner
    agent_id: dot-default
    trigger_id: "11111111-2222-3333-4444-555555555555"
    trigger_revision: 1
    webhook_secret_env: LAMP_PR_WEBHOOK
    stream_key_env: LAMP_PR_STREAM
  - id: work-review
    event: pull_request_review
    repository_owner_id: 100
    repository_id: 42
    tenant_id: personal-tenant
    user_id: personal-owner
    agent_id: dot-default
    trigger_id: "22222222-3333-4444-5555-666666666666"
    trigger_revision: 1
    webhook_secret_env: LAMP_REVIEW_WEBHOOK
    stream_key_env: LAMP_REVIEW_STREAM
```

3. In the GitHub repository, configure a JSON webhook for [Pull requests](https://docs.github.com/en/webhooks/webhook-events-and-payloads#pull_request) at `https://<gateway-host>/v1/connectors/github/webhooks/work-pr` and a separate one for [Pull request reviews](https://docs.github.com/en/webhooks/webhook-events-and-payloads#pull_request_review) at `https://<gateway-host>/v1/connectors/github/webhooks/work-review`. Select only the matching event on each. Gateway verifies the signature, repository, repository owner and pull request's base repository. A fork can supply the head branch.
4. Read `GET /v1/agent-api/inbox?status=INFO_ONLY` as the owner. The fixed notice also appears in the personal session. Only the source, number and action enter the event payload. Names, account IDs, titles, comments, links and code stay out. The notice invokes no model or tools, sends no messages to GitHub and grants no approval. Changing or canceling the trigger also blocks publication of queued notices pinned to its old revision.

| Signed event | When a new notice is created for this subscription |
| --- | --- |
| `pull_request` · `opened` | Once for the pull request ID. |
| `pull_request` · `reopened`, `ready_for_review`, `review_requested` | Once per pull request ID, action and signed `pull_request.updated_at` instant. Requests for multiple reviewers with the same timestamp share one notice, including same-second updates when GitHub supplies whole seconds. |
| `pull_request_review` · `submitted` with `review.state: changes_requested` | Once per pull request ID and review ID. A second review has its own receipt even when both arrive in the same second. |

Other actions, approvals and ordinary review comments return `204`. Redelivery with a new unsigned delivery header or changed display text produces the same receipt. A new trigger has an independent receipt history. Treat `source_events` as opaque identifiers. All fixed GitHub notifications share the original CI receipt prefix for compatibility. The `trigger.github_pull_request` adapter is reserved for verified deliveries.

Run `go test -race -count=1 -v -run '^TestConnectorGitHubPullRequest' ./gateway` with the [local PostgreSQL fixture](#try-the-local-path) to exercise both feeds, redelivery, cross-repository rejection and cancellation without a GitHub account.

## Bind a GitHub repository

1. Use a PostgreSQL deployment with an active Scheduler and Runtime. Provision distinct random webhook and stream secrets of 32–1024 bytes. Give the webhook secret only to Gateway and GitHub. Give the stream secret only to Gateway and Scheduler. Use a unique webhook secret for each binding.
2. Add a signing grant to the Scheduler settings. Replace `personal-tenant` with the owner's tenant ID. Merge the list into the existing `scheduler` mapping.

```yaml
scheduler:
  stream_signing_keys:
    - ref: private-issues
      tenant_id: personal-tenant
      agent_ids: [dot-default]
      key_env: LAMP_GITHUB_ISSUES_STREAM
```

3. With the personal owner's authorization, create a signed event trigger on their session. Set `GATEWAY_ORIGIN` to the Gateway HTTPS origin, `SESSION_ID` to the session UUID, and `OWNER_HEADERS_FILE` to a private file containing the owner's current authorization header. Use the returned `id` and `revision` below. Check that `signed_events` is true.

```sh
curl -fsS -H "@$OWNER_HEADERS_FILE" -H 'Content-Type: application/json' \
  "$GATEWAY_ORIGIN/v1/agent-api/triggers" --data-binary @- <<JSON
{
  "session_id": "$SESSION_ID",
  "agent_id": "dot-default",
  "kind": "EVENT_STREAM",
  "instruction": "Summarize issues for my review. Mention each issue number and highlight actions I should consider.",
  "hmac_secret_ref": "private-issues",
  "max_batch_size": 8,
  "coalesce_window_ms": 30000
}
JSON
```

4. Add this top-level binding on Gateway and roll out the configuration. Replace the example repository number, personal owner, trigger UUID and revision with the intended values. A binding is pinned to a single repository, owner, Agent and signed trigger revision. After an edit, review the changed trigger before updating the binding. The revision check happens again inside the Scheduler admission transaction.

```yaml
github_issue_hooks:
  - id: work
    repository_id: 12345678
    tenant_id: personal-tenant
    user_id: personal-owner
    agent_id: dot-default
    trigger_id: "11111111-2222-3333-4444-555555555555"
    trigger_revision: 1
    webhook_secret_env: LAMP_GITHUB_ISSUES_WEBHOOK
    stream_key_env: LAMP_GITHUB_ISSUES_STREAM
```

5. Configure an **Issues** webhook on that repository. Use `application/json`, the webhook secret and `https://<gateway-host>/v1/connectors/github/webhooks/work`. Preserve the raw body and the `X-GitHub-Event` and `X-Hub-Signature-256` headers at ingress. Gateway verifies the [GitHub HMAC signature](https://docs.github.com/en/webhooks/using-webhooks/validating-webhook-deliveries) over up to 1 MiB.

| Response | Meaning |
| --- | --- |
| `202` | Pulse stored the receipt or recognized a replay. Check `duplicate`. Processing is asynchronous and a run may suppress an update. |
| `204` | Verified ping or ignored issue action. |
| `401` / `403` | Check the signature, repository ID and trigger grant. |
| `412` | Trigger revision changed. Review the binding before redelivery. |
| `429` / `5xx` | Inspect tenant limits, queue pressure and Scheduler health before redelivery. |

Only `opened`, `reopened` and `closed` are admitted. The task receives the repository name, action, issue number, title and sender login. These are untrusted data. The issue body, links and unrelated fields are discarded. The stable event ID derives from the signed bytes, so changing the unsigned delivery header cannot enqueue a second run. A different byte representation can produce a new receipt. Changing the instruction or HMAC reference with pending events returns `409 trigger_pending_events`. Let Scheduler consume the batch first or explicitly cancel the subscription to discard it. Repository subscription setup, redelivery and backfill remain operator-managed.

## Choose an OAuth account

Use the [connector configuration example](../deploy/configs/lamp.production.example.yaml). With the web client, register `https://<workspace-host>/v1/connectors/<provider>/callback` on the **same origin** as the page that starts sign-in. The Next route forwards the single flow's proof to the BFF at `LAMP_APP_URL`. Exclude OAuth callback query strings from ingress and application access logs. Return to **Connections** to inspect the grant.

Set `account_label` when connecting, for example `Work`. An empty label selects the default. To reconnect an active label via `POST /v1/connectors/{provider}/authorize`, include its current `replace_connection_id` from `GET /v1/connectors`. A successful authorization rotates the connection UUID. Stale replacement requests return `409`. Ordinary token refresh preserves the UUID.

Personal connector tools accept an exact `account_label` or `connection_id`. If supplied together they must match. With multiple active accounts, mutations require an explicit selector. Reads without a selector prefer the eligible default or the sole eligible account. A pending run cannot silently move to a different account after reauthorization. An account change for that provider or an old checkpoint without bindings requires a fresh personal turn. Scheduled and event-driven runs cannot borrow these personal OAuth grants.

## Create a read-only personal briefing

Migrate PostgreSQL through [0044](UPGRADE_0044.md). Finish upgrading Scheduler and **all** Runtime workers before enabling snapshots on Gateway. A mixed fleet can misinterpret a new firing. Use the standard Google OAuth and API endpoints. A custom relay is ineligible for background reads. The `pulse_personal_snapshots` capability indicates deployment support for at least one template.

Use a separate Google connection with only the read scopes you need. The entire grant must consist of the full OAuth scope URLs below. A token that includes a write scope or any additional scope is ineligible. The current Agent must allow the corresponding tool and the entire account grant in `tool_policy.connector_scopes.google`. If the deployment lists the tool in `requires_approval`, that template stays disabled for unattended use.

| Template | Required Google scope | Required tool | Evidence given to the model |
| --- | --- | --- | --- |
| `gmail_unread_counts` | `https://www.googleapis.com/auth/gmail.readonly` | `gmail_list_messages` | [Inbox label](https://developers.google.com/workspace/gmail/api/reference/rest/v1/users.labels/get) unread message and thread counts |
| `google_calendar_next_24h` | `https://www.googleapis.com/auth/calendar.events.readonly` or `https://www.googleapis.com/auth/calendar.readonly` | `gcal_list_events` | Up to ten [primary-calendar events](https://developers.google.com/workspace/calendar/api/v3/reference/events/list) overlapping the next 24 hours, with truncated titles, start and end times, and an indication of further results |

Choose a template and an exact account when creating a personal recurring automation. To use the Agent API instead, send a body like this to `POST /v1/agent-api/triggers` under the owner's bearer authorization. Substitute the actual personal root session, Agent and connection ID. Omitting `snapshot` disables the read. Include it when replacing a trigger if the new revision should still read that account.

```json
{
  "session_id": "11111111-2222-3333-4444-555555555555",
  "agent_id": "brief-reader",
  "kind": "CRON",
  "cron": "0 8 * * 1-5",
  "timezone": "Asia/Shanghai",
  "instruction": "Give me a concise agenda for the next day.",
  "snapshot": {
    "kind": "google_calendar_next_24h",
    "connection_id": "00000000-1111-2222-3333-444444444444"
  }
}
```

Scheduler pins the trigger revision on each firing. Runtime rechecks the live firing, membership, Agent, lease and account before releasing data. Editing the trigger or rotating the connection UUID invalidates the outstanding read. Select the new connection explicitly to resume. The read is one fixed GET per execution attempt, with token refresh if required. A worker recovering from a crash may repeat that GET using the original firing time for the calendar window.

The title is untrusted external evidence. The model cannot choose a URL, supply arguments, follow a page token or fetch again. It may publish a private report or suppress output. The raw response and projected snapshot stay out of canonical history and checkpoints. The resulting report may quote a title or count and becomes part of private history.

## Opt in to channel reminders

An app channel can separately enable `proactive_notifications: true` on its Telegram, WhatsApp, Feishu or Slack binding. Discord and email reject this setting. A verified, triggering inbound message establishes the room and thread for seven days. A new triggering message renews that route. Passive messages cannot opt a room in.

An eligible `proactive.message` sends a fixed reminder without the generated content. The Gateway checks the signed event, current app policy, target and completed proactive run. It returns success after provider acknowledgement or a previously recorded receipt. Disabled, expired or failed deliveries return a non-success status to the Outbox. Monitor exhausted retries. Provider acceptance followed by a lost receipt can still result in a duplicate reminder.
