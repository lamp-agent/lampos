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
python3 deploy/tests/summarize_runtime_capacity.py matrix.jsonl
```

The second command checks the round order, identical task mix, tenant totals, worker participation, SQL audit and any requested takeover. It prints a Markdown table and a digest of the input file. Preserve the original JSONL, including failed trials. A complete passing matrix is required for the table. Use individual window records to diagnose overload and missing receipts. A short run does not qualify as a soak.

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

## Continuous soak

Use a single Runtime replica count and a single round. Try a one-minute diagnostic on the intended host first. Run in Bash so that a failing pipeline stage fails the command. Keep the unmodified JSONL file outside the checkout.

```sh
set -euo pipefail
export GOMAXPROCS=2
python3 deploy/tests/test_runtime_soak.py
profile=(--replicas 2 --rate 1 --workers 2 --clients 8 --model-ms 180
         --timeout 90 --slo-ms 5000 --min-on-time 95 --skip-recovery)
python3 deploy/tests/runtime_capacity.py "${profile[@]}" --soak-seconds 60 --runs 15 \
  | tee /tmp/lamp-short.jsonl \
  | python3 deploy/tests/verify_runtime_soak.py - --watch --allow-short
```

A diagnostic can pass its checks and still has `qualified_72h=false`. Run the [crash exercise](#crash-at-a-committed-side-effect) separately when using `--skip-recovery`. Keep a final report on durable storage with enough headroom for the test. Disable sleep, suspend and automatic restarts during a real measurement.

```sh
# Use the same shell and profile as above. Choose a fresh output directory.
reports="$(mktemp -d "$HOME/lampos-soak.XXXXXXXX")"
python3 deploy/tests/runtime_capacity.py "${profile[@]}" --soak-seconds 259200 --runs 300 \
  | tee "$reports/soak.jsonl" \
  | python3 deploy/tests/verify_runtime_soak.py - --watch > "$reports/witness.json"
python3 deploy/tests/verify_runtime_soak.py "$reports/soak.jsonl"
```

The example uses 864 five-minute windows, 259,200 scheduled turns and five additional warm-up admissions. Each window has 240 busy and 60 quiet offers. The sample objective requires at least 95% of each tenant's replies within five seconds in **every** window. Change the profile before starting a new experiment. Compare matching rates, window sizes, limits, model delays, binary hashes and host allocations. The runner also accepts shorter durations, one to seven offers per second at 72 hours, and at most two million scheduled offers overall. Complete windows round the slot count up to a multiple of `--runs`.

### Inspect a running measurement

From another terminal, point `reports` at the same directory. Leave the original sender and witness connected.

```sh
python3 deploy/tests/verify_runtime_soak.py "$reports/soak.jsonl" --status
```

The command validates the chain up to the last complete record. An unfinished measurement exits with code 2 and reports `complete=false`, `qualified_72h=false` and the next expected record. A prefix digest identifies only the bytes seen so far. A stopped writer can also leave a valid prefix. Check that the window count advances. A partial line or a failed check exits with code 1. If the writer was appending a line, read the file again.

Only a completed measurement with its final audit and summary can qualify. Use `--status --sha256 HEX` for a completed run with a separately recorded digest. For a finished diagnostic, include `--allow-short`. The usual verifier and the live witness always reject incomplete files.

The report shows the lowest fraction within the time objective and the highest window P99 for each tenant. A maximum of window P99s is different from a percentile of all requests. Worker calls are totals, and resource peaks are maxima across observed samples. The CPU and WAL counters sum the sampled intervals within each window. They exclude setup and can miss work between samples.

### Check resource growth

After 36 complete windows, `--status` includes `resource_comparison`. It skips the first 12 windows to let services warm up. It compares the median final sample in windows 13–24 with the median in the last 12 windows. Each block spans an hour on the five-minute profile. The output gives both inclusive ranges and the change from the earlier block. Shorter reports show `null`. Valkey usage is included when every sample in both blocks records it.

Read the combined Runtime RSS alongside the Gateway, Scheduler and load generator. Check pending work and PostgreSQL clients before attributing growth to a process. The storage readings come from the corresponding window checks. PostgreSQL keeps the full history and Valkey retains quota records. Their storage can grow even when application memory is steady. A persistent increase in RSS warrants a profile under the same load. RSS alone cannot establish a leak. These comparisons have no effect on qualification.

### What a pass means

- [The sender](../deploy/tests/runtime_capacity_soak.py) assigns every slot from one monotonic origin. It sends the next window while checking the previous window's callbacks and SQL rows. Boundaries never wait for an earlier reply. Pending receipts and verification work have finite limits. Exceeding them fails the run.
- `scheduled_seconds` covers all offered slots. `measured_seconds` ends at the last injection boundary and includes the sample taken there. Setup, final drain, the full database audit, optional crash recovery and teardown are excluded. `offered_per_s` uses the measured duration. Per-window `confirmed_per_s` includes each window's own trailing receipts, so adjacent measurements can overlap.
- Each service must remain in its original process generation. The monitor checks liveness on each sample and all readiness endpoints about every five seconds. It checks the PostgreSQL primary, postmaster and observer connection, Valkey generation, host boot, monotonic time, database time and cache uptime. A sender delay above two seconds, sample gap above five seconds, readiness gap above 15 seconds, suspended clock, cache eviction or unexpected reset invalidates the measurement. Brief outages between probes may escape detection.
- A full pass requires 259,200 requested seconds and at least that much measured coverage, all scheduled offers, every original Runtime serving at least once, each tenant gate and matching final SQL counts. Add `--require-all-workers` to require every replica in every window. Any interruption requires a new run. Separate reports cannot be added together.
- The [reader](../deploy/tests/verify_runtime_soak.py) checks the record chain, unique exercise, ordered windows, seeded stimulus, clocks, generation, counts, latencies and final summary. Its default mode rejects short reports. `--watch` also compares each arriving window with the reader's own elapsed time, rejecting a rapid replay of a saved file. Retain the witness on a separately trusted system and pass its digest as `--sha256 HEX` to verify the exact original bytes later. A local checksum alone cannot authenticate a host or an operator who controls both the runner and the evidence.

### Storage and memory planning

The soak keeps all canonical PostgreSQL rows in one private anonymous Docker volume through the final audit. It never restarts the database or trims history between windows. Check both physical host space and the Docker volume. Virtual disk free space can exceed physical capacity. Reserve roughly 64 KiB per offer plus several GiB for WAL, indexes, temporary files and growth until a longer pilot establishes the workload's actual slope. This planning allowance suggests about 24 GiB at one offer per second and 40 GiB at two. Inspect `database_bytes`, periodically refreshed `volume_free_bytes` and `wal_bytes`. Cumulative WAL traffic differs from retained WAL space. The volume guard stops below 512 MiB free.

The disposable Valkey instance disables persistence and eviction. Its budget is 4 KiB per scheduled offer plus 256 MiB with a 512 MiB minimum, about 1,269 MiB at one offer per second and 2,281 MiB at two. Account for allocator overhead, PostgreSQL, the runner, Go processes and host page cache separately. The soak sets the session cache TTL to five minutes for this fresh-room workload. The normal quota ledger retains per-run charges for 90 days, so its keys still accumulate. Static fixture app keys and generated service signing keys remain available throughout. The daily token quota is one billion per app.

The runner retains one window of samples at a time and records peak and final RSS including the Python sender. Soak processes discard ordinary output, use a private temporary security audit directory and cap Docker logs. Containers, anonymous volumes and service files are removed on normal or handled exit. The operator keeps the report. Inspect resource trends over time before making a capacity claim.

The topology is `single_host_loopback`. CPU, disk, the load generator and the model fixture share a host. For a multi-node capacity claim, repeat the same offered mix in an isolated deployment with separate load generators, fixed pod resources, actual ingress and database routing, recorded image digests, network latency, node-loss tests and per-node resource telemetry. Publish the deployment evidence separately from these local measurements.
