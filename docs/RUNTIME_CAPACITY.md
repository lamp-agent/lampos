# LampOS Runtime capacity and crash recovery

Use the [capacity runner](../deploy/tests/runtime_capacity.py) to compare how many signed business replies reach two tenants when 1, 2, 4 or 8 Runtime processes compete for the same durable queue. Use the [production checklist](PRODUCTION_READINESS_CHECKLIST.md) for deployment qualification.

## Run locally

Use Linux, Python 3.11+ with SQLite, the repository Go toolchain and a local Docker engine on a Unix socket. Allow space for temporary binaries, logs and databases. Cache the Go dependencies and the `pgvector/pgvector:pg17` and `valkey/valkey:8-alpine` images before an offline run. Run from the repository root.

```sh
export GOMAXPROCS=3
python3 deploy/tests/test_runtime_capacity.py
python3 deploy/tests/runtime_capacity.py --replicas 1,2 --runs 15 --rate 8 --timeout 30 > smoke.jsonl
```

The runner generates temporary service identities and per-app signing secrets. It starts its own loopback PostgreSQL and Valkey containers, applies the migrations and discards the containers after each replica count. Existing test database bindings are ignored. The model endpoint, skill object store, signed webhook receiver and mutation sink all run locally. No model subscription or app credentials are needed.

For a comparison, keep the offered load, machine allocation, worker count per process and model delay fixed. Run several rounds. Each new round reverses the order of the previous round to reduce warm-host bias.

```sh
python3 deploy/tests/runtime_capacity.py \
  --replicas 1,2,4,8 --rounds 3 --runs 200 --rate 16 \
  --clients 16 --workers 2 --model-ms 180 --timeout 90 \
  --require-all-workers > matrix.jsonl
```

Each round starts one Gateway, one Scheduler and the requested number of independent Runtime processes per trial. All admissions enter the same Runtime through the Gateway. Every Runtime can claim work on the shared primary. The model records the calling replica. Compare `per_worker_model_calls` with the requested replica count before attributing a speedup to extra workers. At low demand some replicas may stay idle.

## What the measurements cover

[The sender](../deploy/tests/runtime_capacity_load.py) uses the authenticated Gateway route `POST /v1/agent-api/agents/dot-default/messages` with two different app keys and the same user ID. Each offer has a fresh external room and message ID. Five warm-up offers establish the apps and check that neither app can read the other's run. They are excluded from latency and throughput.

Each block of five slots has four offers from the busy tenant and one from the quiet tenant in seeded order. Compare `stimulus_sha256` across trials for the same window. The sender uses a monotonic schedule independent of response speed. A full client pool counts as `client_overflow` and the sender never retries an admission. The local streaming model holds each request for `--model-ms` before returning a reply tied to that ticket.

The Scheduler delivers the signed `run.completed` webhook. The receiver verifies the tenant's webhook signature, event ID, app, Agent, room, session, run, triggering message and expected reply. An identical redelivery counts once. A conflicting duplicate, a second model invocation for one ticket or an unexpected delivery fails the gate. The runner checks the PostgreSQL run and outbox rows for accepted messages after each window, then audits total row counts including warm-up. An offer dropped by a full sender pool fails the window even when every accepted message passes the database audit.

Standard output is JSON Lines with protocol `lamp-runtime-capacity-v1`. Preserve `config` with the flags and binary hashes, `stack` with the PostgreSQL settings, each `window`, `audit`, the separate `recovery` result and `summary`. Keep stderr separate. Require both exit code zero and a final passing summary. A partial file cannot establish success.

| Window field | Interpretation |
| --- | --- |
| `offered`, `sent`, `accepted`, `confirmed` | Scheduled slots, HTTP attempts, valid 202 responses and matched successful deliveries |
| `confirmed_per_s` | Confirmations divided by elapsed time including all slots and the final drain |
| `send_lag_ms`, `admission_ms` | Scheduled time to HTTP start, then HTTP start to 202 |
| `to_model_ms`, `end_to_end_ms` | Scheduled time to first model request and to successful signed delivery |
| `errors`, `error_fraction` | Failure reasons and failed share of **all** offers, including client overflow and missing callbacks |
| `per_tenant`, `within_slo_fraction` | The same counts and latencies per app, with on-time successes divided by offers |
| `jain_within_slo` | For the two on-time fractions `a` and `b`, `(a+b)² / (2(a²+b²))`. Null when both are zero. Equal poor results also score 1. Inspect each tenant. |
| `sampled_peak`, `final_sample` | PostgreSQL client backends excluding the observer, active queries, lock waiters, queued and running runs, pending outbox rows, and aggregate RSS by service role |
| `wal_bytes`, `service_cpu_s` | PostgreSQL WAL position change and summed Gateway, Runtime and Scheduler CPU time during the window |
| `valkey` | Connected service clients excluding the observer, memory bytes and cumulative server command and keyspace counters after warm-up and each window. Command counts include probes. |

Percentiles use nearest rank at P50, P95 and P99. Empty samples are null. End-to-end percentiles cover successful deliveries, so always check failure counts. Compare whole windows across rounds and avoid averaging their percentiles. Sampling every 250 ms can miss short spikes. The six-connection setting limits a transaction pool. Dedicated lock connections and other pools can increase the process total.

Correctness checks are mandatory. Latency is measured by default with a 2,000 ms threshold. To enforce a service objective, add e.g. `--slo-ms 2000 --min-on-time 95`. This requires **each** tenant to reach 95% within each window. Set a realistic gate for the target deployment and run a separate overload sweep at increasing rates. Inspect sender lag, queued runs, worker distribution and undelivered events to locate the bottleneck.

## Crash at a committed side effect

By default a [separate two-Runtime exercise](../deploy/tests/runtime_capacity_recovery.py) runs once after the comparison. An authorized test owner approves an MCP credit. The sink commits seven units in its own SQLite transaction and withholds the response. The runner sends `SIGKILL` to the dispatching Runtime. The survivor must claim the next lease epoch, pause for a fresh `uncertain_side_effect_recovery` decision, reject another principal and avoid automatic replay.

The test operator checks the committed ledger, then approves replay with the same operation ID. Passing requires two wire attempts, one committed credit and the original receipt consumed by the survivor. This guarantee depends on receiver-side idempotency. `to_recovery_review_ms` ends when the fresh review is visible. The exercise uses a three-second lease and a local RPC switch. `--skip-recovery` explicitly marks the exercise as skipped.

## Bounded soak

```sh
python3 deploy/tests/runtime_capacity.py \
  --replicas 4 --soak-seconds 259200 --runs 100 --rate 2 \
  --model-ms 180 --timeout 90 > soak.jsonl
```

A soak keeps the same services and databases for consecutive windows, including their drains. It requires one replica count, one round and a budget of at most 72 hours and two million scheduled offers. The last window finishes in full, so wall time also allows for that window, setup, recovery and teardown. A failed window stops the soak. `--timeout` bounds the callback drain after HTTP submissions finish. Check disk headroom with a shorter run first. Inspect RSS, connection counts, queue depth and both tenants' tail latencies over `live_seconds`. Idle memory weaving is deferred during this workload.

The topology is `single_host_loopback`. CPU, disk, the load generator and the model fixture share a host. For a multi-node capacity claim, repeat the same offered mix in an isolated deployment with separate load generators, fixed pod resources, actual ingress and database routing, recorded image digests, network latency, node-loss tests and per-node resource telemetry. Publish the deployment evidence separately from these local measurements.
