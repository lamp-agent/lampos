# MCP tools in LampOS

LampOS discovers and calls approved tools over Streamable HTTP or newline-delimited stdio. Gateway configuration defaults to `protocol_version: auto`. A read-only `server/discover` probe selects the [2026-07-28 protocol](https://modelcontextprotocol.io/specification/2026-07-28/basic/versioning) or falls back to the [2025-11-25 handshake](https://modelcontextprotocol.io/specification/2025-11-25/basic/lifecycle). Pin either quoted version when the server requires it. A recognized modern protocol error stops negotiation. A failed tool invocation is never reposted. The public Gateway's separate inbound MCP adapter retains its own version contract.

For modern HTTP, LampOS mirrors method and tool name and declares the same version in the header and request metadata. Set `mirror_parameter_headers: true` only after reviewing the endpoint and its intermediaries. Otherwise LampOS excludes tools that require parameter mirroring. Invalid [header annotations](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http) also exclude that tool. The client accepts complete tool results. It does not advertise sampling, elicitation or roots.

The registry runs up to eight discoveries concurrently and retains at most 32 idle transports. Checkouts serialize traffic per server and owner. A session or Agent revision change, changed registration generation, failed exchange, shutdown or one minute of inactivity closes the previous transport. Legacy catalogs default to a 30-second TTL. Modern catalogs honor the earliest page expiry, cap freshness at five minutes and treat missing or nonpositive TTLs as immediately stale. Each owner receives independent schemas even when a server marks a catalog public. A list change notification invalidates the local snapshot.

## Owner-controlled activation

Operator grants stay static by default. To require explicit personal activation, apply migration `0032` and set `require_install: true` on a matching catalog ID and transport in the runtime deployment.

```yaml
mcp:
  - name: github
    transport: streamable_http
    protocol_version: auto
    require_install: true
    url: https://api.githubcopilot.com/mcp/
    timeout: 15s
    grants:
      - tenant_id: example
        user_id: personal
        tools: [get_me]
        token_env: LAMP_PERSONAL_GITHUB_TOKEN
```

1. Add `github` to the authorized Agent's `tool_policy.allowed_mcp_servers`. If a deployment tool ceiling is configured, include `mcp_github__get_me` in that ceiling.
2. In **Connections → Plugins & MCP**, choose the Agent and enable GitHub. API clients can POST `{"activate":true,"agent_ids":["reader"]}` to `/v1/agent-api/mcp/catalog/github/install`. Omitting the Agent list selects Lumi. Omitting `activate` saves an inactive preference.
3. Check `GET /v1/agent-api/mcp/catalog`. A `registered` record is a preference. `needs_agent` means no selected Agent currently grants this server. `policy_ready` identifies an eligible published policy. The actual tool list is verified in the next authorized personal run. The legacy `installed` flag can also indicate a deployment or package and conveys no runtime authority.
4. DELETE the same install path to revoke the registration. Repeating an unchanged activation preserves the generation. Removing and re-enabling it rotates the generation, so old tool approvals cannot dispatch against the replacement.

Only approved deployment endpoints are dialed. A registration never supplies executable code or credentials. Activation is limited to leased personal user turns. Background events, delegated tasks and untrusted protocol calls cannot inherit the grant. Results from these servers are always treated as untrusted. Each replica checks current registration and policy at dispatch. Existing pre-migration preferences require explicit activation. During a legacy checkpoint rollout, runs without pinned bindings cannot use owner-activated servers.

Operators can rehearse [PostgreSQL row security for personal MCP registrations](../../docs/OWNER_MCP_RLS.md)
after upgrading all readers and writers.

## Delegate a personal HTTPS connection

Apply migration `0033`. Configure the same MCP entry on Gateway and Runtime. Runtime needs PostgreSQL and `LAMP_ENVELOPE_KEYS`. Gateway needs shared Valkey. The following example assumes an operator has registered a public client and approved one scope and one tool.

```yaml
mcp:
  - name: workspace-docs
    transport: streamable_http
    require_install: true
    url: https://docs.example.com/mcp
    oauth:
      issuer: https://id.example.com
      authorize_url: https://id.example.com/authorize
      token_url: https://id.example.com/token
      client_id: lamp-docs
      redirect_url: https://lamp.example.com/v1/connectors/mcp.workspace-docs/callback
      scopes: [pages:read]
    grants:
      - tenant_id: example
        user_id: personal
        tools: [find_page]
    tool_effects: {find_page: READ_ONLY}
```

Private server IDs use `[a-z][a-z0-9-]{0,19}`. Only owners with a deployment grant see a new private service. Forward the exact callback path to the Web app on the workspace origin. With Helm, include custom IDs in `ingress.mcpOAuthServers`, for example `[workspace-docs]` without the `mcp.` prefix.

A confidential client can supply `client_secret_env` for Runtime's form-based token exchange. A public client may use its operator-hosted HTTPS client metadata document as `client_id` on the callback origin when the issuer advertises CIMD. Leave all static `token_env` fields unset.

1. Choose **Connect** in **Connections → Plugins & MCP**. The Gateway checks [MCP authorization metadata](https://modelcontextprotocol.io/specification/2026-07-28/basic/authorization) at the resource and issuer's well-known paths. The resource must exactly match the deployment URL. Authorization and token endpoints must match configuration and share the issuer origin. Missing S256 support, a different issuer or a redirect stops the flow. Only preapproved endpoints and scopes are eligible.
2. After sign-in, choose the Agent and enable the registration. The Agent also needs `workspace-docs` in its MCP policy. Personal OAuth is separate from ordinary connector accounts. LampOS supports one active delegated identity per owner and server. A new authorization, changed client or changed destination invalidates old access. The vault supplies a short-lived bearer lease per exchange and refreshes expiring grants. Failed tool calls are never retried automatically.
3. Remove the registration to disable Agent access. **Revoke** clears the local encrypted grant. An owner may revoke detached grants under **OAuth Connectors**. Upstream revocation is managed separately with the issuing service. Before rolling back migration 0033, revoke all active MCP grants.

Run the full local fixture with `LAMP_TEST_POSTGRES_DSN` and `LAMP_TEST_VALKEY_ADDR` pointing at disposable instances. It covers a simulated TLS issuer, metadata validation, PKCE, grant refresh, cross-tenant isolation, approval, reconnection and revocation.

```sh
go test -race ./gateway -run TestMCPHubActivatesAndRevokesAgentTools/postgres-oauth -count=1
```

## Run the isolated stdio example

The supplied worker image contains a read-only `utc_time` tool. Each WebSocket connection starts a fresh copy of that fixed stdio command in the worker container. The worker binds its credential to one tenant and user. Compose drops Linux capabilities, mounts a read-only root filesystem and publishes the worker port on local loopback.

From the repository root in PowerShell, use a Go 1.24+ toolchain, Docker Compose with a running Linux engine, and an OpenAI-compatible chat model that supports tool calls. Change `providers.endpoints.text` in the example to match your chat server.

```powershell
$env:LAMP_MCP_WORKER_TOKEN = [guid]::NewGuid().ToString("N")
$env:LAMP_USER_TOKEN = Read-Host "Choose a development user token"
docker compose -f computer/images/mcp-worker/compose.yaml up --build -d
go run ./cmd/lampd --config deploy/configs/lamp.mcp.dev.yaml --roles=all
```

This loopback, in-memory configuration generates separate workload keys for one launch and keeps user access on the configured bearer credential.

Open a second shell, enter the same user token, and ask the agent to call the clock.

```powershell
$headers = @{ Authorization = 'Bearer ' + (Read-Host 'Development user token') }
$base = 'http://127.0.0.1:8080'
$dot = Invoke-RestMethod -Method Post -Headers $headers "$base/v1/me/bootstrap"
$body = @{ text = 'Use the MCP UTC time tool and report the timestamp.' } | ConvertTo-Json
Invoke-RestMethod -Method Post -Headers $headers -ContentType application/json -Body $body "$base/v1/me/dot/messages"
Invoke-RestMethod -Headers $headers "$base/v1/sessions/$($dot.primary_session.id)/history"
```

The server's tool events record the call when the model chooses `mcp_clock__utc_time`. Remove the sample worker with `docker compose -f computer/images/mcp-worker/compose.yaml down`. To deploy another stdio service, build an owner-dedicated worker image containing the fixed MCP executable and replace the image's command with its absolute path and operator-chosen arguments. The worker accepts authenticated MCP frames at `/mcp/stdio` and strips its control credentials from the subprocess environment. Use WSS behind a private TLS ingress when the worker is on a different host.

## Connect a Streamable HTTP service

Add a server entry to the config used by the turn and realtime runtimes. The example assumes your calendar service implements the named tool.

```yaml
mcp:
  - name: calendar
    transport: streamable_http
    url: https://calendar-mcp.example.com/mcp
    timeout: 15s
    tool_effects: {list_events: READ_ONLY}
    untrusted_output: true
    grants:
      - tenant_id: example
        user_id: personal
        tools: [list_events]
        token_env: LAMP_PERSONAL_CALENDAR_TOKEN
```

Set the named credential in the runtime environment. For a service with private user data, map each owner's grant to a bearer credential scoped to that owner by the upstream service. A server-level `token_env` provides a default for its grants. An upstream that allows anonymous HTTP requests can omit both credential fields.

Set `tool_effects` using upstream tool names. The default `EXTERNAL_MUTATION` pauses a durable run for reconciliation if the runtime loses the result of an already dispatched call. Declare `READ_ONLY` for an operator-verified query that can safely run again. The generic MCP adapter accepts those two classes. It ignores upstream tool annotations when deciding how to recover.

Set `untrusted_output: true` when the server returns third-party content, such as calendar invitations. For a server with mixed sources, use `untrusted_tools: [list_events]` to mark specific upstream names. The registry applies this policy across aliases and both transports. Read-only operations can still return external content.

Durable invocations carry the operation key in JSON-RPC `tools/call` parameter `_meta["lamp.ai/idempotency-key"]` on both transports. An upstream service can use it to find its receipt during reconciliation. It remains the same across lease changes and stays outside the model's tool arguments.

Grant the model-facing name `mcp_calendar__list_events` in the appropriate primary or worker profile's `tool_names`. An owner's grant controls upstream visibility and invocation, and the effective run profile restricts the tools available within that run. MCP tools participate in deferred tool search. Unlisted server tools are filtered from discovery and refused at invocation. A dotted or long upstream name uses the stable alias returned by `mcp.Alias(server, tool)`.

Use the clock worker test to exercise WebSocket, authentication, stdio and tool execution with a local fixture process. No model service is needed for the tests.

```sh
go test -race ./harness/mcp ./cmd/lamp-mcp-worker ./gateway -run 'MCP|Stdio|RepeatedCursor|CancellationPreserves'
```
