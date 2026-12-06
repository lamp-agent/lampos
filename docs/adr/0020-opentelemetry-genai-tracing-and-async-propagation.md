# ADR 0020 · GenAI tracing across asynchronous execution

## Decision

Each lamp process owns a single OpenTelemetry SDK lifecycle. The shared `pkg/telemetry` package supplies typed metadata, propagation, private metric registries and trace exporters. Business code retains responsibility for the point at which an operation starts, completes or commits. Identity, tenancy, lease fencing, idempotency keys and quotas remain independent of trace context.

The default exporter is `none`. Local instrumentation takes an inert path, and valid incoming W3C context can still cross an internal hop. The `memory` mode provides a synchronous span recorder and manual metric reader for tests. The `otlp_grpc` and `otlp_http` modes send batched traces to the configured collector. A service stops intake and drains work before flushing the SDK with a fresh timeout after cancellation. The ten hosts are `lamp-app`, `lamp-gateway`, `lamp-runtime`, `lamp-scheduler`, `lamp-computerd`, `lamp-guestd`, `lamp-edge`, `lamp-realtime`, `lamp-evolved` and the development host `lampd`. [Bootstrap](../../pkg/telemetry/provider.go) · [Service lifecycle](../../pkg/telemetry/service.go)

## Trace ownership

| Boundary | Parentage and recovery |
| --- | --- |
| Browser to BFF and Gateway | The BFF creates a server span and propagates the context over its authenticated HTTP client and reverse proxy. `bff.tag_enricher` times asynchronous slot hydration. Gateway forwards the resulting context to the selected service after rebuilding the permitted headers. |
| Durable runs | PostgreSQL commits the admission `trace_parent` and `trace_state` with the run. Every claim restores that original parent, even after a human wait, timer, remote job or worker change. Each claim gets a distinct `invoke_agent` span. A lease-fenced write records the active invocation separately so that a later claim cannot change the admission parent. |
| Scheduled work | Trigger creation and individual event arrivals retain their own context. A coalesced batch follows its first traced event and links other producers. Scheduler stores the firing context with the resulting run. A missed queue hint does not change that context. |
| Specialist and swarm dispatch | Child admission captures the dispatch context. The parent reads only its own barrier members in order. The `lamp.swarm.resume` span and the parent's synthesis invocation link the recorded child invocations, including when another replica ran them. A member that never executed has no invocation to link. |
| Remote computers | Each node or guest HTTP exchange and each paired-device yamux request carries its own context. Detached jobs retain parentage while obeying worker cancellation. A multiplexed connection can serve unrelated traces concurrently. |
| Business notifications | A database trigger freezes the producing invocation on the outbox row within the originating transaction. Retry attempts each create `outbox.deliver` under that frozen parent. The receiver gets W3C headers with the signed business payload and event identity intact. |

Apply [PostgreSQL migration 0014](../../deploy/postgres/migrations/0014_trace_context_propagation.up.sql) before starting the services. Empty fields represent an untraced operation. The notification writer and dispatcher use the same database contract. [Run storage](../../harness/store/run_trace.go) · [Scheduler](../../scheduler/fire.go) · [Reversal](../../deploy/postgres/migrations/0014_trace_context_propagation.down.sql)

## Payload and metric policy

Span names are stable operations. The user, tool and model payloads stay out of spans by default. Record sizes, approved tool identifiers, error categories, validated model identifiers and finish reasons alongside token receipts. `lamp.app_id`, `lamp.agent_id`, `lamp.agent_version`, `lamp.session_id`, `lamp.run_id` and `lamp.step_no` identify the execution. Baggage travels only on trusted service hops. Queue rows, device frames, guest calls and outbound webhooks carry trace context alone.

Set `telemetry.content_capture_mode: REDACTED_SAMPLED` and configure a sample ratio or a debug allowlist to send selected text through the shared secret and personal-data redactor. The capture helper drops oversized or invalid UTF-8 text and masks credential headers. Audio, video and signed links are excluded from content instrumentation. Treat any collector storing enabled text as a sensitive data store. [Capture policy](../../pkg/telemetry/content.go) · [GenAI fields](../../pkg/telemetry/span.go)

The streaming provider records one timestamped `gen_ai.first_token` event at the first usable text, summary or tool fragment. A metadata-only frame does not stop the clock. Voice records the first output audio frame once per response. Cumulative provider frames contribute one usage receipt. Cached input is already included in input.

| Prometheus series | Measurement |
| --- | --- |
| `lamp_gen_ai_ttft_ms`, `lamp_realtime_ttfa_ms` | Histograms of first token and first audio latency in milliseconds |
| `lamp_gen_ai_tokens_total` | Tokens by `agent_id` and `type` of `input`, `cached_input` or `output` |
| `lamp_prefix_cache_hit_ratio` | Total cached input divided by total input for this process |
| `lamp_sandbox_wake_duration_ms` | Wake latency by starting tier and driver, with `unknown` for unavailable driver metadata |
| `lamp_agent_runs_total` | Committed terminal transitions by Agent, origin and terminal status |
| `lamp_outbox_deliveries_total` | Delivery attempts by resulting status, including retries |

An enabled process exposes Prometheus text at `/metrics` on a direct local health listener where available. Set `LAMP_METRICS_LISTEN` to bind a dedicated private scrape address, especially for guest or edge processes. Give co-located services unique ports. Scheduler retains JSON pulse statistics when requested as `application/json`. Use rates across counter resets and sum input and cached-input rates across replicas before computing a fleet ratio. [Instruments and label bounds](../../pkg/telemetry/metrics.go)

## Configuration and verification

Gateway-family, scheduler and evolved configurations accept the following settings. `LAMP_TELEMETRY_EXPORTER` overrides the exporter for any binary. Set `OTEL_EXPORTER_OTLP_ENDPOINT` to the collector origin. The development profile uses HTTP on 4318 and gRPC on 4317.

```yaml
telemetry:
  exporter: none
  content_capture_mode: NONE
```

Start the loopback collector with `make infra-tracing-up`. The architecture guide describes opening the trace and stopping the profile. [Local inspection](../ARCHITECTURE.md#inspect-a-local-trace)

Run `go test -race ./pkg/telemetry/...` to verify SDK shutdown, redaction, timestamps, metric readers and disabled allocations. With `LAMP_TEST_POSTGRES_DSN` set to the test primary, run `go test -race -count=1 ./gateway -run '^TestPostgresTelemetryWaterfall$'`. The test uses a local streaming model, real SQL, separate HTTP handlers and a replacement worker. It verifies exact parent IDs, links to two children, guest execution, an HTTP webhook receiver, private-content absence and measured usage. [Waterfall test](../../gateway/telemetry_waterfall_test.go) · [Scheduled firing and timer recovery](../../scheduler/trace_test.go)
