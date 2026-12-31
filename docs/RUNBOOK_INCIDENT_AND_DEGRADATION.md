# LampOS Incident Response & Degradation Runbook

## Check a change in model tier

When smart routing is enabled, a fresh automatic turn can move to a healthy standard or economy route. Look for `telemetry_failover` in the route decision. Each Runtime keeps up to 32 observations per tenant and logical model role for one minute, with room for 1,024 such pairs. Four observations are required, and at least half must be bad. The history is local to the process and disappears on restart.

By default, only transient upstream failures count against a route. To include slow responses, choose a first-token threshold from your deployment's latency budget.

```yaml
providers:
  smart_routing:
    enabled: true
    slow_first_token: 6s
```

The timer starts at the provider call. A role announcement or usage frame does not count as the first generated token. Caller cancellation, downstream write failures, admission rejections and drill traffic are excluded. One logical stream contributes at most one sample even if its provider tries more than one endpoint.

An in-flight request stays on its current route. A checkpointed route still follows authorization, emergency limits and the existing one-step escalation rule. Escalation after repeated tool failures skips a degraded destination. A forced tier and a budget restriction take precedence over the health window on new turns. If all permitted alternatives are unavailable, the configured route retains its normal admission and circuit checks.

Use `go test -race -run '^TestSmartRouterLearnsFromAuthenticatedTurns$' ./gateway` to reproduce the switch across seven authenticated requests. Route health measures provider availability. Compare verified task outcomes and usage separately before changing the model behind a tier.

## Select a response

Read the affected replica's `lamp_resilience_defcon_level`, the operator API snapshot and the latest `resilience_defcon` security audit event. The effective level applies to subsequent admissions. Record the time, service, revision, incident owner and observed symptom in the incident log.

| Symptoms and evidence | Response | Recovery check |
| --- | --- | --- |
| First-token latency rises in `lamp_gen_ai_ttft_ms`, or Go memory approaches the configured limit. Foreground turns still succeed. | Use level 1. Speculative reads and prewarming stop. Background weaving and evolution pause. | Confirm first-token latency and memory use recover while ordinary text turns finish. |
| Repeated model failures, slow sandbox wakes in `lamp_sandbox_wake_duration_ms`, rising `lamp_cache_degraded_total`, or slow card hydration. | Use level 2. Eligible dialog turns use the configured degraded role. Memory recall uses lexical search, swarm fan-out is capped at two, and the BFF gives enrichers at most 100 ms. Non-urgent cron work pauses. | Check that usable text still arrives, cards return a degraded slot on timeout, and the primary model, cache and sandbox each pass a bounded health check. |
| The writable primary or quota ledger is unreliable, or the incident commander needs to stop new side effects. | Use level 3. New write runs, external mutations and sandbox allocations return a capacity error. Live callbacks await recovery with their retry budget intact. Clients respect `Retry-After`. | Verify authorized history reads, write fences, SQL lease health and billing consistency. Monitor the callback backlog as delivery resumes. |
| Replicas disagree on revisions or report `control_unavailable`. | Inspect Valkey primary availability, authentication and the configured sampling profile. An affected replica applies its local level 3 fence until it can validate shared state. | Compare direct per-replica snapshots and gauges after reconnect. Confirm the shared manual setting and automatic level before changing either. |

A failed conversation cache read can recover from authorized SQL under a bounded fallback budget. Sustained fallbacks or fallback limits are level 2 signals. The independent DEFCON register at `lamp:{defcon}:state` in `LAMP_DEFCON_VALKEY_URL` holds the cluster's authoritative state and revision. A running replica that cannot read or update that register enters local level 3.

Each replica enforces level 3 after it observes the transition, at its next claim, step checkpoint or outbound dispatch check. A remote service can still complete a previously accepted job, RPC or payment. Reconcile it against the receiver using the original event ID or idempotency key before taking further action.

## Set and release a manual level

List the authorized personal tenant and user under `resilience.operators`. Set `resilience.defcon.enabled` on the gateway and distribute the same `LAMP_DEFCON_VALKEY_URL` and sampling settings to every participating service. Use a writable Valkey database dedicated to this deployment. Set `providers.degraded_model_role` to a configured `dot.economy` or `subagent.worker` role. Collect the security audit segments from `LAMP_AUDIT_DIR`.

A new empty cluster register starts at manual level 3. Verify the writable primary, quota ledger, model route and sandbox health and release it to automatic mode before directing foreground writes to a new deployment.

Set `GATEWAY_ORIGIN` to the authenticated gateway origin. Set `OPERATOR_HEADERS_FILE` to a private file containing a current `Authorization: Bearer …` header for the allowlisted principal. Run these commands individually. The second command pins level 3 and the third releases the pin.

```sh
control="${GATEWAY_ORIGIN%/}/v1/agent-api/admin/resilience/defcon"
curl --fail-with-body -sS -H "@$OPERATOR_HEADERS_FILE" "$control"
curl --fail-with-body -sS -H "@$OPERATOR_HEADERS_FILE" -H 'Content-Type: application/json' -X PUT --data '{"mode":"manual","level":3}' "$control"
curl --fail-with-body -sS -H "@$OPERATOR_HEADERS_FILE" -H 'Content-Type: application/json' -X PUT --data '{"mode":"auto"}' "$control"
```

Check `level`, `automatic_level`, `manual` and `revision` after each update. An automatic level can change under a manual pin. Releasing the pin immediately adopts the current automatic level. By default the sampler runs every 2 s. Two consecutive samples confirm pressure or brownout. A critical sample escalates immediately. Recovery steps down one level per sustained 1 min cooldown. Check the audit trail and the metrics on every role after releasing the pin. For a control-plane failure, restore the Valkey primary and consistent profile before retrying the API.

## Run a GameDay

Run the hermetic scorecard from the repository root. The CLI creates isolated synthetic fixtures and loopback receivers. It exits nonzero when a check fails. Preserve the generated scorecard with the incident record.

```sh
go run ./cmd/lamp-eval drill --format json --out resilience-scorecard.json
go run ./cmd/lamp-eval drill --format markdown --out resilience-scorecard.md
```

Review all four suites, verifying that modeled mutation receipts match expected tool execution while live downstream sentinel request counts remain zero.

For the integration gate, provision disposable PostgreSQL 17 through migration 0027, Valkey and an S3-compatible bucket. Export `LAMP_TEST_POSTGRES_DSN`, `LAMP_TEST_VALKEY_ADDR`, and the `LAMP_TEST_S3_` variables `ENDPOINT`, `REGION`, `BUCKET`, `ACCESS_KEY` and `SECRET_KEY`. Run `make resilience-e2e` to exercise the CLI, storage receipts, erasure, runtime and gateway controls, and multi-replica DEFCON.

The default erasure test validates the six-minute upload drain, then advances the job's eligible time in its private database. To observe that full interval elapse before the object deletion, run `LAMP_TEST_REAL_ERASURE_DRAIN=true go test -race -count=1 -run '^TestExpiredDrillErasureAcrossStores$' ./scheduler` with the same fixtures.

## Check isolation and retention

### Provision an offline drill issuer

On the trusted Linux provisioning host, use a fresh directory outside the checkout. The following example generates a dedicated Ed25519 key and signs a 60-second grant for the business tenant `app.drill_orders` and user `drill_operator`. Each output path must be new. Windows operators can run these commands in WSL on its native Linux filesystem.

```sh
go run ./deploy/identity drill-keygen --out /secure/lamp-drill-keys
go run ./deploy/identity drill-token --key /secure/lamp-drill-keys/drill.seed.pem \
  --tenant app.drill_orders --user drill_operator --ttl 60s \
  --faults llm.http_503,storage.valkey_unavailable \
  --out /secure/lamp-drill-keys/orders-launch.token
```

Supply only the JSON contents of `drill.jwks.json` through `LAMP_DRILL_PUBLIC_JWKS` on the gateway. Keep the 0600 private seed on the provisioning host. The ordinary workload verifier uses its own JWKS. For rotation, publish both drill public keys until all gateways accept the new key, then retire the old public key after its last grant expires. The signer accepts lifetimes from one second through two minutes. Omit `--faults` to verify isolation without injecting a fault.

Use the ordinary authenticated session of the exact synthetic owner. Have the drill client read the grant file directly and set `X-Lamp-Chaos-Token`, `X-Lamp-Drill-Run: drill_orders` and `X-Lamp-Traffic-Class: DRILL_SHADOW` on that request. The client must keep the token out of command arguments, URLs and logs. The private key and token files each use mode 0600 in a 0700 directory.

- The optional gateway fault path requires `resilience.chaos_enabled: true`, independent Ed25519 public keys in `LAMP_DRILL_PUBLIC_JWKS`, an authenticated synthetic principal, and a short-lived signed grant in `X-Lamp-Chaos-Token`. A business compartment uses `app.drill_<id>` and a `drill_*` user. Bind the grant to the same owner and drill. Mixing a real principal with a drill marker returns HTTP 403 and `POLICY_VIOLATION`. Keep signed tokens out of URLs and incident logs.
- For a personal drill, configure a `principals` entry with the synthetic `tenant_id`, synthetic `user_id` and a bearer secret supplied through `token_env`. An offline issuer uses `identity.NewChaosSigner` and `MintChaosToken` with a compartment derived by `traffic.ForOwner`, the authorized fault rules and a lifetime of at most two minutes. Send the bearer and signed drill header to `POST /v1/me/bootstrap`. Use the returned `primary_session.id` at `POST /v1/agent-api/sessions/{session_id}/messages`. Gateways sharing Valkey can serve the next turn or resume the journal on any replica. The checkpoint expires after `drill_retention_ttl` (15 minutes by default). An unavailable Valkey fences shared drill traffic. A memory-only gateway keeps drill sessions in its own process. Each replica admits 16 drill compartments per retention window.
- The public drill host exposes a bounded subset of text, run, history and event-stream operations. It uses a private in-memory harness, a loopback model and the configured shadow tool catalog. Its lifetime is controlled by `resilience.drill_retention_ttl`, default 15 min. The dedicated scorecard exercises business callbacks through the transactional outbox.
- To verify clean sandbox storage, submit a job to `POST /v1/agent-api/sessions/{session_id}/drill-sandbox/jobs` on an authorized synthetic session. Write and read a fixture file in one job, then check a second job starts empty. Each job owns an ephemeral in-memory filesystem.
- `HERMETIC` is the default `resilience.drill_readonly_mode`. The kernel records attempted mutations and returns the configured cassette. `PASSTHROUGH_READONLY` allows a deployment-registered read twin. Under `resilience.drill_tools.<tool>`, set `read_twin_url` to an HTTPS URL on a literal loopback address with an explicit port. Set `read_twin_spki_sha256` to the lowercase hex SHA-256 of the twin leaf certificate's DER-encoded SubjectPublicKeyInfo. The twin receives `X-Lamp-Traffic-Class: drill-shadow`. Give each twin a dedicated key and synthetic data. Use ephemeral sandbox storage for drills. Keep user workspace snapshots and paired devices out of the drill.
- For storage-backed drills, enable the scheduler's erasure worker with `LAMP_ERASURE_ENABLED=true`. Set `LAMP_DRILL_RETENTION_TTL` for the SQL compartment lifetime, default 24 h. Configure the worker's computer, object, cache and BFF bindings as described in [the production checklist](PRODUCTION_READINESS_CHECKLIST.md). Verify a completed erasure receipt for a synthetic owner. A retired namespace stays reserved so delayed work cannot recreate it.
- Merge the bucket rules in [the drill lifecycle policy](../deploy/minio/drill-lifecycle.json) into the existing S3-compatible bucket lifecycle. Read the configuration back and verify the enabled rules are restricted to `quarantine-drill/`. The scheduler also erases an owner's objects and Valkey keys through the fenced multi-plane erasure coordinator.

To inspect an active storage-backed drill, bind psql variable `drill_id` to the synthetic namespace. These read-only queries show metadata and counts. Detailed receipts remain within the drill compartment.

```sql
SELECT drill_id, created_at, retired FROM drill_compartments WHERE drill_id = :'drill_id';
SELECT tool_name, count(*) FROM drill_intercepted_calls WHERE drill_id = :'drill_id' GROUP BY tool_name;
SELECT event_type, count(*) FROM drill_webhook_receipts WHERE drill_id = :'drill_id' GROUP BY event_type;
SELECT state, count(*) FROM outbox_events WHERE traffic_class = 'DRILL_SHADOW' AND drill_id = :'drill_id' GROUP BY state;
```

On a suspected isolation failure, stop issuing grants, disable the drill path on each gateway and retain the scoped receipts and scorecard. Verify receiver and credential-lookup counts, the authenticated owner and the committed event class. Restore the affected boundary, rerun the four suites and the integration gate, and confirm the scheduled erasure completes before re-enabling drills.
