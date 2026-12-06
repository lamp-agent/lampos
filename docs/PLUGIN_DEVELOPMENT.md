# Develop a lamp plugin

Choose a compiled adapter when you control the service binary and need a Go interface. Choose a runtime package for remote business tools, card lookups or event projections that should change on the next request. An operator approves service destinations before installation. A package author can then change bindings without restarting any daemon.

| Requirement | Compiled Go plugin | Runtime package |
| --- | --- | --- |
| Scope | One service registry per process | One authenticated tenant and either a personal Agent or a business application |
| Activation | Build and roll out the owning binary | Install a complete YAML or JSON document through the Agent API |
| Code | Trusted native Go in the host process | Bounded JSON projections in fresh goja VMs |
| Publication | Register before startup | Replace or remove a package by ID |
| Diagnostics | Live lifecycle and health checks | Installed binding metadata and host call telemetry |

The host retains lease epochs, Ed25519 delegation, quotas, IFC, prefix canonicalization and W3C trace propagation. No public hook receives a facility to turn off these checks. Review compiled code like any other dependency of the host. Native Go has process privileges. Use the declarative path for tenant-supplied definitions.

## Build a custom runtime

This example counts the tool calls proposed by a model step. It logs only the count and takes a validated threshold. The same registration callback can come from a separate imported Go module.

From a lamp checkout with Go 1.24 or later, create a separate distribution module. These commands use a POSIX shell.

```sh
lamp_root=$(pwd)
work=$(mktemp -d)
cd "$work"
go mod init example.com/order-runtime
go mod edit -replace github.com/lamp-agent/lampos="$lamp_root"
```

Save this file as `main.go` in that directory.

```go
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/lamp-agent/lampos/gateway"
	"github.com/lamp-agent/lampos/harness/middleware"
	"github.com/lamp-agent/lampos/pkg/plugin"
)

type counter struct {
	plugin.Base
	middleware.Hooks
	Minimum int `json:"minimum"`
}

var _ middleware.HarnessMiddleware = (*counter)(nil)

func (p *counter) Init(_ context.Context, h plugin.HostContext) error {
	var cfg struct {
		Minimum int `json:"minimum"`
	}
	if err := json.Unmarshal(h.Config, &cfg); err != nil {
		return err
	}
	p.Minimum = cfg.Minimum
	return nil
}

func (p *counter) OnAfterModelTurn(ctx context.Context, e middleware.Event) error {
	if e.ToolCalls >= p.Minimum {
		slog.InfoContext(ctx, "model proposed tools", "count", e.ToolCalls)
	}
	return nil
}

func register(r *plugin.Registry) error {
	p := &counter{Base: plugin.Base{
		Name: "acme.count", Release: "1.0.0", Slot: plugin.SlotHarnessMiddleware,
		Schema: json.RawMessage(`{"type":"object","properties":{"minimum":{"type":"integer","minimum":1}},"required":["minimum"],"additionalProperties":false}`),
	}}
	return r.Register(p, json.RawMessage(`{"minimum":1}`),
		plugin.WithFailurePolicy(plugin.FailOpen),
		plugin.WithHookTimeout("after_model_turn", 50*time.Millisecond))
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	err := gateway.RunWithPlugins(ctx, os.Args[1:], slog.Default(), os.Stderr, register)
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		slog.Error("runtime stopped", "error", err)
		os.Exit(1)
	}
}
```

```sh
go mod tidy
CGO_ENABLED=0 go build -o order-runtime .
./order-runtime -help
```

Use `./order-runtime -roles harness -config /path/to/runtime.yaml` for an independently deployed Runtime with shared storage and its service identity. `LAMP_CONFIG` sets the default file. To try the combined Gateway, Runtime and Realtime roles locally, run the following from the distribution directory. This distribution does not embed the development Hands or BFF fixture.

```sh
sed 's/dev_mock_hands: true/dev_mock_hands: false/' "$lamp_root/deploy/configs/lamp.loopback.yaml" > local.yaml
./order-runtime -roles all -config local.yaml
```

Keep this passwordless memory profile on loopback. Sign in locally and check that the authenticated plugin inventory shows `acme.count` as `healthy`. In production, pin the reviewed lamp dependency and build a binary per target. No shared object loader is involved.

### Registration and lifecycle

[The registry](../pkg/plugin/registry.go) accepts a unique ID, one of six kinds, a version, a JSON Schema and configuration. Embedding `plugin.Base` implements the lifecycle defaults. `Register` validates the configuration before any `Init` and rejects remote schema loads. Empty configuration means `{}`. Use `plugin.WithDependencies("acme.base")` for dependencies in the same process. The host checks the entire graph for missing nodes and cycles before starting any plugin. It initializes and starts dependencies first. Startup failure rolls back the attempted prefix. Shutdown stops admissions, drains outstanding calls and closes in reverse order.

Use `plugin.Invoke` for results and `Registry.Call` for error-only hooks. They bound the caller's wait and recover panics. Pass immutable values or private copies to asynchronous callbacks. A timed-out callback can still run until it honors cancellation and retains a concurrency permit while running. `CallSync` is cooperative for borrowed buffers and live fences. `Open` uses the stream owner's lifetime. Native operations must propagate cancellation to their own I/O.

The default hook budget is 30 seconds. `WithTimeout` sets a plugin default and `WithHookTimeout` changes one hook. An earlier caller deadline wins. Failures propagate by default. `FailOpen` is restricted to optional middleware and BFF enrichment. A failed optional invocation yields the zero result and records its failure. Lifecycle validation, cancellation and locked kernel operations still propagate errors.

### Choose the owning slot

Pass an unstarted registry or a registration callback to the service that executes the plugin. Leave startup and shutdown to that service.

| Go slot | Typed interface and host |
| --- | --- |
| `SlotProvider` | Register [providers.ProviderPlugin](../providers/plugins.go) for chat, `providers.EmbeddingPlugin`, `providers.RealtimePlugin`, [mediagen.ProviderPlugin](../providers/mediagen/plugins.go) or [search.ProviderPlugin](../providers/search/search.go). Configure routing in the same host. |
| `SlotSandboxDriver` | Implement [drivers.SandboxDriverPlugin](../computer/drivers/plugin.go) or use `drivers.Factory` with `OpenDriver` semantics. Register `sandbox.acme` in [cluster.ServeFileWithPlugins](../computer/cluster/serve.go), then set `node.driver` or `node.worker_driver` to `acme`. |
| `SlotHarnessMiddleware` | Embed [middleware.Hooks](../harness/middleware/pipeline.go) and override the hooks you need. The distribution above registers this slot in Runtime. |
| `SlotToolAndPack` | Implement [tools.ToolAndPackPlugin](../harness/tools/plugins.go). `Tools` publishes typed definitions with a JSON argument schema and side-effect class. `InvokeTool` receives the owner and approved call. Grant the name in the Agent's tool policy. |
| `SlotTriggerAdapter` | Register [adapters.TriggerAdapter](../scheduler/adapters/adapters.go) in [scheduler.MainWithPlugins](../scheduler/main.go). `Normalize` receives a private JSON payload and returns up to 64 KiB of JSON within one second. |
| `SlotBFFEnricher` | Implement [enrichers.BFFEnricherPlugin](../app/enrichers/registry.go) with `CardType` and `Enrich`. Register on `plugin.NewRegistry()` and pass it in `app.Config.Plugins` to `app.Open`. Return a typed UI payload from authorized references. |

For a chat plugin named `acme.chat`, merge this fragment into the existing provider configuration and preserve the other role routes.

```yaml
providers:
  endpoints:
    custom: {protocol: plugin-chat, plugin_id: acme.chat, model: orders, timeout: 30s, max_concurrency: 4}
  routes:
    dot.chat: [custom]
```

Embedding, realtime and media protocols are `plugin-embeddings`, `plugin-realtime` and `plugin-media`. Video also requires `media_idempotent: true` and a backend that actually honors repeated operation IDs. Search uses `plugin-search` with `plugin_id` in `web_tools.providers`. The isolated `security.verifier` route rejects external provider plugins. Keep model transports inside provider adapters and preserve the host's canonical prefix and usage receipts.

The computer node supports `firecracker`, `docker_dev`, `gvisor` and `mock` as configured. A node factory receives the lane image. A driver that provisions a guest obtains the credential for the specific instance with `drivers.ProvisionToken(ctx, spec)` inside `Boot`. The paired `sandbox.edge_tunnel` belongs to the authorized Gateway route. It cannot be selected as a node hypervisor. The host retains fencing and storage ownership during native calls. Tool adapters for Go, CAS skills, MCP, HTTP and gRPC share discovery, approval, quota and journaling controls. An installed definition alone cannot expand a deployment grant.

### Order and ablate middleware

The five hooks are `OnBeforeContextBuild`, `OnAfterModelTurn`, `OnBeforeToolExec`, `OnAfterToolExec` and `OnRunComplete`. Entry hooks run in ascending priority and ID order. Exit hooks unwind in reverse. External priorities range from 1 to 10,000. The default is 500. External events carry metadata without prompts, tool arguments, mutable execution state or a continuation.

An optional `middleware.ContextEnricher` implements `ContextData(context.Context, middleware.Event) (string, error)`. For turn projections it can supply up to 2 KiB of UTF-8 text per plugin and 8 KiB in aggregate. The kernel marks that data as `UNTRUSTED_EXTERNAL` and keeps it outside the static system prefix.

| Priority | Registered middleware | Can be disabled |
| --- | --- | --- |
| −300 | `middleware.taint_ifc` | No |
| −200 | `middleware.skill_two_phase_barrier` | No |
| −100 | `middleware.artifact_offload` | No |
| 100 | `middleware.memory_recall` | Yes |
| 200 | `middleware.tail_pin_plan_and_canvas` | Yes |
| 300 | `middleware.speculative_cache` | Yes |

The reserved `SYSTEM_SECURITY_BAND` ends at zero. Guards execute at their respective kernel boundaries. An observer cannot reorder a guard, forge its ID or skip the operation it protects. A run may disable only optional features or external fail-open middleware by exact ID. Set `disabled_middleware` in the run overrides or an evaluation matrix variant.

```json
{"variants":[{"name":"default"},{"name":"no-recall","disabled_middleware":["middleware.memory_recall"]}]}
```

The equivalent CLI comparison from the lamp checkout is `go run ./cmd/lamp-eval run --suite lamp-personal-bench --variants default,disable:middleware.memory_recall`. Check per-variant results and costs before changing a default.

## Install a runtime package

Apply PostgreSQL [migration 0019](../deploy/postgres/migrations/0019_extension_packages.up.sql) after 0018. Point Runtime and Scheduler at the same writable primary. The memory store is for a single process and loses installations when it exits. Use the authenticated Gateway for management. The browser uses the BFF under `/bff/v1`.

### Prepare the destinations once

Assume an application `orders` has access to `orders-agent`. This example uses two different business services. Replace both example origins with services under your control. Configure the tool endpoint on Runtime under `remote_tools`. Put the HMAC key in the environment variable `ORDER_HMAC` through your secret manager. The manifest names only its deployment reference `ORDERS`.

```yaml
remote_tools:
  endpoints:
    - url: https://orders.example/read
      allowed_agent_ids: [orders-agent]
      allowed_app_ids: [orders]
      side_effect_class: READ_ONLY
      untrusted_output: true
      secrets: {ORDERS: ORDER_HMAC}
```

For personal Agent use, omit `allowed_app_ids` on the designated personal endpoint. Include the exact scheme, host, path and port that the manifest uses. An application-scoped tool can be eligible for a subset of the application's Agents. Runtime checks the current intersection again at execution. Use a side-effect classification at least as restrictive as the operator's minimum.

Set `LAMP_APP_CARD_DESTINATIONS` on the BFF to the following JSON array. The registry key includes the deployment ID and the authenticated scope. In a personal deployment use `tenant_id` and `agent_id` together in place of `app_id`.

```json
[{"id":"orders","type":"HTTP_WEBHOOK","url":"https://cards.example/detail","app_id":"orders"}]
```

A gRPC card binding uses `"type":"GRPC_DYNAMIC"`, a target such as `"url":"https://cards.example:443"` and a pinned `"method":"/partner.Cards/Lookup"`. The unary method accepts and returns `google.protobuf.Struct`. The BFF sends a [BusinessQuery](../app/enrichers/business.go) including the acting participant, tenant, user, session, Agent, run, type and reference where applicable. The service must check that the participant may view that resource. It returns data for a typed card. The gateway bearer and app key do not travel to the card destination.

Changing deployment trust or adding a new destination requires deploying host configuration. Binding a package to already approved services takes effect live.

### Write the manifest

Save the following document as `lamp-extension.yaml`. Raw JSON with the same field names is equivalent. The [manifest parser](../pkg/plugin/extension/manifest.go) accepts one document up to 256 KiB, a package ID of up to 64 ASCII slug characters, a semantic version and 1–32 total contributions. It rejects unknown fields, duplicate keys, YAML aliases, conflicting contribution names and remote schema references.

```yaml
id: order-lookup
version: 1.0.0
tools:
  - type: HTTP_WEBHOOK
    name: order_status
    description: Read one order
    parameters_schema:
      type: object
      properties:
        id: {type: string}
      required: [id]
      additionalProperties: false
    endpoint_url: https://orders.example/read
    signing_secret: ORDERS
    side_effect_class: READ_ONLY
    transform: '({order_label: input.status})'
enrichers:
  - tag: lamp-card
    card_type: order
    type: HTTP_WEBHOOK
    destination: orders
    transform: '({title: input.name, description: input.summary})'
triggers:
  - source: release
    transform: '({result: input.action})'
```

Tool fields follow [api.RemoteToolSpec](../api/remote_tool.go). For gRPC tools use `GRPC_DYNAMIC` with `grpc_target`, `full_method`, the appropriate `tls_enabled` setting and an optional `descriptor_set_base64`. The deployment pins the complete method destination. An HTTP webhook requires `endpoint_url` and a signing reference. Keep credentials out of manifests. Use deployment-managed secret references for credential headers.

The [transformer](../pkg/plugin/extension/transform.go) accepts a single JavaScript projection expression. `input` is the remote tool response, card response or incoming event payload. A tool transform cannot rewrite approved arguments. A transformed external result remains untrusted. Omit `transform` to preserve a tool or card response. Trigger projections require it.

Use literals, static field paths, literal array indices, object or array construction and conditional expressions. Calls, functions, loops, spreads, assignments, computed object keys, arithmetic and other globals are rejected. Each invocation starts a fresh VM without filesystem or network bindings. Represent long numeric identifiers as strings to preserve precision.

| Bound | Limit |
| --- | --- |
| Source | 2 KiB, 128 expression nodes, 12 levels and 16 input references |
| JSON input | 32 KiB, 2,048 values and 16 levels |
| Projected result | 32 KiB |
| VM execution | 100 ms including admission, at most 8 concurrent VMs per process |

The bounded expression language limits allocation and work before execution. The Go heap is shared with the service. There is no separate process memory quota for each VM.

### Use the public API

Run these commands from a trusted backend shell with `GATEWAY` set to the HTTPS Gateway origin and `APP_KEY` supplied by the deployment. Keep shell tracing disabled. The user and actor IDs below are example business identities. Use the authenticated IDs in your application.

```sh
base="$GATEWAY/v1/agent-api/plugins"
orders() {
  curl --fail-with-body -sS \
    -H "X-Lamp-App-Key: $APP_KEY" \
    -H 'X-Lamp-User-ID: account' \
    -H 'X-Lamp-Actor-ID: publisher' \
    -H 'X-Lamp-Actor-Type: HUMAN' "$@"
}
orders -H 'Content-Type: application/yaml' --data-binary @lamp-extension.yaml \
  "$base/install?app_id=orders"
orders "$base?app_id=orders"
```

For a personal Agent, the authenticated creator uses `Authorization: Bearer …` and `?agent_id=orders-agent`. A shared SYSTEM Agent cannot be changed this way. Supply exactly one management scope for install and removal. Do not combine app-key and bearer authentication. The body is the manifest itself. Use `application/json` for JSON.

A successful installation returns the package summary. Reinstalling the same ID replaces the complete package atomically. A scope accepts up to 32 packages. Each tool name, card type and event source must be unique within its scope. Avoid names already occupied by built-ins, published tools or MCP. Retain the approved source document for rollback because inventory omits scripts and destinations.

1. Send the next message to `orders-agent` in the same authorized room. When the Agent calls `order_status` with `{"id":"42"}` and the service returns `{"status":"shipped","detail":"internal"}`, the projected tool result is `{"order_label":"shipped"}`. The remote invocation keeps the original approved arguments, scoped passport, signing and stable idempotency key. Runtime rechecks the installed binding before dispatch.
2. Emit `<lamp-card type="order" ref="42" />` in a business response. The BFF resolves the current session's binding before hydration. For the example transform, return `{"name":"Order 42","summary":"Shipped"}` from the card service. The card contract supports `title`, `description` and `fields` with label/value pairs.
3. For an existing event trigger, POST `{"external_event_id":"release-1","adapter":"extension.release","payload":{"action":"published"}}` to `/v1/agent-api/triggers/{trigger_id}/events`. Include the ordinary caller identity and any configured `X-Lamp-Signature-256` signature over the original body. Scheduler projects the payload to `{"result":"published"}`. The package supplies a normalizer. It does not create a scheduled trigger.

Built-in event adapters include `trigger.generic`, `trigger.github` and `trigger.slack`. Cron uses `trigger.cron` automatically. Reserve the `extension.` prefix for installed event sources.

To remove the package and verify the new inventory, reuse the authenticated helper.

```sh
orders -X DELETE "$base/order-lookup?app_id=orders"
orders "$base?app_id=orders"
```

Removal prevents subsequent resolution. It cannot undo a remote action already accepted by a business service. Never repeat a mutation solely because processing its response failed.

## Verify and operate

`GET /v1/agent-api/plugins` returns the compiled inventory available to the authenticated caller. Add an authorized scope to include runtime contributions and package summaries. The Studio inspector uses the same inventory through the BFF. Plugin versions, public config schemas and health belong here. `installed` confirms a binding exists. It does not promise a remote service is reachable. Process snapshots expire and replica health is merged per plugin ID, kind and version. Active BFF enrichers are included on the BFF path.

To include a separate BFF's health in direct Gateway responses, set `LAMP_APP_PLUGIN_INVENTORY=true` on `lamp-app` and supply the Gateway's public verification key through `LAMP_IDENTITY_JWKS_FILE` or `LAMP_IDENTITY_JWKS`. Set `app_plugin_url` or `LAMP_APP_PLUGIN_URL` on Gateway to the private BFF HTTPS origin without a path. Keep `GET /internal/v1/plugins` on the internal service network. The BFF verifies the Gateway workload identity with the app audience. If the configured lookup fails, Gateway returns its remaining inventory and sets `X-Lamp-Plugin-Inventory-Partial` to `app`.

Enable telemetry through the [service configuration](ARCHITECTURE.md#inspect-a-local-trace). Look for `lamp.plugin.call` spans, `lamp_plugin_duration_ms` and `lamp_plugin_failures_total`. Use stable plugin IDs and hook names. Never put prompts, actor names, credential values or signed links in them.

From the lamp checkout, run the focused checks followed by the platform gates.

```sh
go test -race ./pkg/plugin/... ./internal/archtest
go test -race -run Plugin ./gateway ./app/... ./providers/... ./scheduler/... ./computer/... ./harness/...
go test -race ./...
make cross-build
make eval-smoke
```

The [compiled plugin test](../gateway/plugin_compiled_test.go) follows a custom chat provider, middleware and card through a split service turn. The [live install test](../gateway/plugin_tools_test.go) keeps one session alive before installation, after activation and after removal. [Card tests](../app/plugins_test.go) exercise BFF resolution. [Projection tests](../pkg/plugin/extension/extension_test.go) cover invalid documents, unsupported code, resource limits and concurrent isolation. See [ADR 0025](adr/0025-first-class-plugin-microkernel-and-middleware-chain.md) for ownership and trust boundaries.
