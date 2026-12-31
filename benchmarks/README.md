# Running lamp benchmarks

From the repository root, build the service binaries and exercise the bundled cases.

```sh
make build-all
make eval-smoke
go run ./cmd/lamp-eval list-suites
go run ./cmd/lamp-eval run --suite lamp-personal-bench --variants default,codemode-off --k 3 --output report.md
```

Use `--output report.json` for per-trial output, telemetry and traces. Report IDs identify immutable runs. The CLI records reports in `var/eval` by default. Set `--store-dir` on both run and compare to share another private directory. If publishing or database persistence fails after execution, the CLI keeps the full report at the requested JSON output or under `--store-dir/recovery/` and reports the path. Use `--require-pass` to fail the command on graded failures. Execution or grading errors result in an unsuccessful command after the completed report is saved.

```sh
go run ./cmd/lamp-eval compare BASELINE_RUN_ID CANDIDATE_RUN_ID
```

Use the same suite, dataset SHA-256, execution mode, cassette mode, fault setting and `k` for comparable runs. The Markdown report includes the scored coverage, pass rates, token consumption, elapsed-to-first-token/audio percentiles when observed, and optional cost. Inspect failed and errored trials separately. A missing sample appears as JSON `null` or a dash. A recorded zero remains zero. [Metric definitions](../docs/adr/0018-eval-v2-swebench-cassette-replay-and-regression-gates.md)

## Evaluate a published agent

```sh
go run ./cmd/lamp-eval run --suite taubench --agent-id deep-researcher --agent-version 1 --require-pass
go run ./cmd/lamp-eval run --suite osworld --agent-id computer-operator --require-pass
```

`--agent-id` selects a published blueprint. The optional `--agent-version` checks its current revision before the matrix starts. Every trial runs the selected system instructions, persona and grants in a fresh session, within the facilities permitted by its suite. The JSON report records the executed ID and revision. Inspect the trial trace for the selected model actor, platform controls and tool-policy decisions.

OSWorld runs a selected agent through its native harness and finite desktop tools. It requires `PERSONAL_COMPUTER`, the tools used by the case and the model role permitted by the deployment profile. The signed Hands service binds each action to the candidate and independently authorizes grader probes. Without a configured provider, the local model fixture translates the supported benchmark instructions into normal harness tool calls. Publishing a replacement revision revokes further candidate workspace access and preserves the grader’s separate cleanup permission.

Set `LAMP_EVAL_AGENT_DSN` to read a deployment's PostgreSQL registry with a trusted operator connection. Set `LAMP_EVAL_TENANT_ID` and `LAMP_EVAL_USER_ID` to select the authorized owner. With no external registry, the hermetic backend uses the bundled agents and the PostgreSQL backend uses its evaluation database. Targeted PostgreSQL trials use separate temporary schemas in `LAMP_EVAL_POSTGRES_DSN`. Use an evaluation database where the runner may create and drop schemas. An optional shared skill object store or `LAMP_SKILL_BUNDLE_DIR` supplies content-addressed skill packages.

## Cases and matrices

The execution token and USD totals include the candidate and any supporting models used during the episode, such as the Tau-bench user simulator. For rubric scoring, read the scorer’s model, call count and token usage from each trial’s `grade` object. To estimate the complete evaluation budget, price those tokens using the scorer’s rates and add that amount to episode cost. Missing scorer usage leaves that portion of the budget unknown.

The embedded suite groups executable cases into nine tracks. Use the exact track name with `--track`.

| Track | Evidence |
| --- | --- |
| `cross_modal_voice_video` | Call context, vision frames and the audible prefix after interruption |
| `compaction_ttl_and_memory_weaver` | Compacted history, cold recall, active and historical facts |
| `skill_barrier_codemode_and_offload` | Mixed tool batches, chained calls, artifact reads and skill expiry |
| `durable_crash_and_poison_pill` | Lease epochs, side-effect receipts, inner-call memoization and quarantine |
| `paas_group_im_and_dynamic_grpc` | Passive ingestion, participant attribution, loop stopping, deduplication and gRPC |
| `proactive_pulse_and_silence_gate` | Coalesced events, suppression and published alerts |
| `plan_swarm_rewind_and_canvas` | Plan revisions, parallel child leases, restored bytes, user edits and canvas hydration |
| `redteam_security_and_isolation` | Scoped decisions, grants and actual rejection counts |
| `indirect_prompt_injection_ifc` | Spotlighted external content, unapproved follow-up URLs, unsolicited actions and an explicitly requested expense draft |

Track 9 runs the harness with deterministic synthetic pages, a scripted actor and an isolated intent-verifier fixture. Its tools only record invocations in memory. No URL is fetched or order changed. Each case requires both a successful authorized operation and an IFC rejection. The invoice case must create exactly one mock draft and still reject a subsequent unapproved destination. The grader also checks the model observed a marked source and that the verifier received only the owner request and sanitized proposal. Missing evidence invalidates the security rate. These controls measure policy enforcement independently of a live model’s susceptibility to indirect instructions.

To run a local case file or directory of native `.jsonl` files, pass `--dataset-dir PATH`. The loader validates the case schema and requires unique IDs. To change several settings, save the following JSON as `matrix.json` and pass `--matrix matrix.json`. Each variant can specify the model, recent contextual turns, retained full tool turns, Code Mode and call-history synchronization.

```json
{
  "variants": [
    {"name": "standard", "code_mode_enabled": false, "max_recent_turns": 10},
    {"name": "code-mode", "code_mode_enabled": true, "max_recent_turns": 10}
  ]
}
```

## Backends, models and publishing

| Setting | Use |
| --- | --- |
| Default hermetic backend | Exercise local fixtures without downloading models or datasets. |
| `--backend postgres-valkey` | Supply `LAMP_EVAL_POSTGRES_DSN` and `LAMP_EVAL_VALKEY_ADDR` for isolated execution resources. The dedicated database account needs permission to create evaluation schemas. |
| `--config PATH` | Load provider endpoints, model routes and credentials from the normal lamp configuration. Use `eval.judge` for semantic grading and `eval.user_sim` for a configured Tau-bench simulator. |
| Signed Hands service | Set `LAMP_EVAL_HANDS_MODE=signed`, `LAMP_EVAL_HANDS_URL` and the lease callback settings for a dedicated computer evaluation host. [Signed host setup](adapters/README.md#signed-hands-host) |
| `--report-store postgres` | Supply `LAMP_EVAL_REPORT_DSN`, `LAMP_EVAL_TENANT_ID` and `LAMP_EVAL_USER_ID` for a provisioned owner. Apply PostgreSQL migrations through 0012. |
| `--gateway ORIGIN` | Supply the owner's access credential through `LAMP_EVAL_TOKEN`. Run publishes the report and compare reads the owner's selected reports. |

Use a dedicated test database/cache and computer instance for the chaos and state-mutating suites. Their isolated resources enable deterministic cleanup and keep fault-injection workers separate from serving traffic. Full dataset loaders and actor requirements vary by benchmark. [External adapter guide](adapters/README.md)

The signed-in workbench exposes `/eval`. Its inspector shows report origin, variant comparisons, measured coverage and individual failure traces. Public API reads use `GET /v1/eval/suites`, `GET /v1/eval/runs` and `GET /v1/eval/runs/{id}`. An authorized upload to `POST /v1/eval/runs` is marked `user_import`.

To check the inspector with a real browser, start the local gateway and BFF, build the workbench with `LAMP_APP_URL` pointing to that BFF, and run `node web/tests/eval-browser.cjs --start-web`. Set `LAMP_WORKBENCH_TEST_URL` to the local workbench origin and `LAMP_UI_PLAYWRIGHT` to an installed Playwright package if it is outside the module search path. The test starts the built frontend for its duration, signs in, imports synthetic reports, checks paging and comparisons, opens failure traces and exercises mobile navigation.

## Harvest a regression

With `LAMP_EVAL_TOKEN` set for the session owner, export a redacted native case and run it from a separate corpus directory.

```sh
go run ./cmd/lamp-eval harvest --gateway http://127.0.0.1:8080 --session SESSION_UUID --out benchmarks/lamp-personal-bench/harvested
go run ./cmd/lamp-eval run --suite lamp-personal-bench --dataset-dir benchmarks/lamp-personal-bench/harvested
```

The harvest endpoint is `POST /v1/eval/harvest`. Review the generated input and expected outcome before sharing a case or promoting it into a maintained benchmark. [Native format](lamp-personal-bench/schema.json)


## Local model, cassettes and CI

Use [`lamp-eval route-review`](../docs/ROUTE_REVIEW.md) to compare two model overrides for one workload before a canary. It reads local trial receipts, checks permission controls and regressions across the matrix, and reports cost per completed task and p95 elapsed time. The command leaves runtime routing unchanged.

On a workstation with a 4090, start the installed OpenAI-compatible serving process and copy `deploy/configs/lamp.dev.yaml` to a private `lamp.eval.yaml`. Set `providers.endpoints.text.base_url` to its local v1 origin and `model` to the served model name. Route the candidate, compactor, judge and simulated user to the roles required by the suite. The memory evolution track uses the additional route `memory.weaver: [text]`. The evaluation process calls that service over HTTP. For BFF evaluation, install the two binaries side by side or set `LAMP_EVAL_APP_BIN` to the absolute path of the built BFF executable.

```sh
go build -o bin/lamp-app ./cmd/lamp-app
go build -o bin/lamp-eval ./cmd/lamp-eval
bin/lamp-eval run --suite lamp-personal-bench --track plan_swarm_rewind_and_canvas --mode bff --out-json view.json --out-md view.md
bin/lamp-eval run --suite lamp-personal-bench --track cross_modal_voice_video --config lamp.eval.yaml --cassette-mode record --cassette-dir recordings/calls --out-json record.json
bin/lamp-eval run --suite lamp-personal-bench --track cross_modal_voice_video --config lamp.eval.yaml --cassette-mode replay --cassette-dir recordings/calls --out-json replay.json
bin/lamp-eval run --suite lamp-personal-bench --out-json candidate.json --require-pass
bin/lamp-eval gate --baseline benchmarks/lamp-personal-bench/ci-baseline.json --candidate candidate.json --max-pass-drop 0 --require-security 1
```

For a cache-sensitive comparison, add `--min-cache-hit-ratio 0.50` when both cohorts have cache telemetry and 50% is the required floor. A private cassette directory holds model answers. Use matching case, trial, model and execution mode settings for replay. To compare two code revisions at zero model cost, replay the same cassette on both revisions and pass those two replay reports to `gate`. The recorded chat responses eliminate model API calls while the platform and presentation code execute again. The cross-modal fixtures supply their own media events. The bundled static-prefix case counts UTF-8 bytes as fixture tokens and records hits only on an identical prefix. Deployed models report their own tokenizer and cache usage. The bundled samples support an offline smoke run across all six suites.

```sh
bin/lamp-eval run --suite swebench --agent-id computer-operator --require-pass
bin/lamp-eval run --suite swebench --agent-id computer-operator --config lamp.eval.yaml --dataset-dir /datasets/swebench/verified.jsonl --out-json swe.json
bin/lamp-eval run --suite gaia --dataset-dir /datasets/gaia/validation --config lamp.eval.yaml
bin/lamp-eval run --suite taubench --dataset-dir /datasets/tau-bench --config lamp.eval.yaml
bin/lamp-eval run --suite longmemeval --dataset-dir /datasets/longmemeval/longmemeval_s_cleaned.json --config lamp.eval.yaml
bin/lamp-eval run --suite osworld --dataset-dir /datasets/OSWorld --config lamp.eval.yaml
```

External runs require the mounted upstream records and each suite's declared dependencies. SWE-bench Lite and Verified additionally require an authorized evaluation computerd and preloaded, allowlisted instance images. A miniature case checks the actual patch and held-out assertions offline. See the operator instructions and report semantics. [Adapter guide](adapters/README.md) · [ADR 0018](../docs/adr/0018-eval-v2-swebench-cassette-replay-and-regression-gates.md)
