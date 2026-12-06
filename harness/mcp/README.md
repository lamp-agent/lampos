# MCP tools in lamp

lamp discovers and calls operator-configured MCP servers over Streamable HTTP or newline-delimited stdio. Each discovery or invocation opens a separate session for the authenticated tenant and user. The client negotiates MCP revision `2025-11-25`, sends `notifications/initialized`, follows `tools/list` cursors and invokes `tools/call`. The HTTP client reads JSON responses and SSE streams returned by POST. Servers must support this session-based revision. The client handles server pings and advertises no optional sampling, elicitation or roots capabilities. [Lifecycle](https://modelcontextprotocol.io/specification/2025-11-25/basic/lifecycle) · [Transports](https://modelcontextprotocol.io/specification/2025-11-25/basic/transports) · [Tools](https://modelcontextprotocol.io/specification/2025-11-25/server/tools)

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
