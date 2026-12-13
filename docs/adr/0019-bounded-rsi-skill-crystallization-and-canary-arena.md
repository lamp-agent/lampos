# ADR 0019 · Bounded Agent evolution

## Decision

An Agent's creator can opt into an offline improvement loop. Runtime executes an immutable blueprint. Scheduler turns committed observations into signals and admits work. A separately authenticated worker, `lamp-evolved`, owns synthesis, comparison and rollout. Turning evolution on grants these services permission to experiment within that Agent's existing authority. An installation alone confers no right to train or administer the Agent.

| Stage | Inputs and durable result |
| --- | --- |
| Observe | A committed rewind, user correction, rejected or edited human approval, repeated tool error, unusually long successful run, or explicit negative feedback creates a small evidence reference. Scheduler deduplicates and projects it asynchronously. The high-step signal requires a successful trajectory exceeding 2.5 times the reference median. |
| Mine | Scheduler admits an `EVOLUTION_CYCLE` at the configured threshold. The worker clusters repeated signals by episode and kind. A negative or corrected episode with owner resolution can supply a rubric case with the original prompt, failed attempt, and human correction. Unresolved signals still count toward diagnostics. |
| Synthesize | The `evolution.architect` provider receives bounded, scrubbed training evidence. It proposes two or three changes per generation. The worker validates each against the immutable parent and policy, then persists the diagnosis, case IDs, candidate versions, diffs and skill digests. |
| Evaluate | Each baseline and candidate faces the same targeted cases and six embedded anchors. Each case runs three times. The isolated `eval.judge` grades rubric cases. Stored scorecards record reliability, security controls, token cost, p95 latency and reasons for a rejection. |
| Roll out | A passing winner enters `PENDING_APPROVAL` or goes directly to `CANARY_ACTIVE`. Activation requires independent coverage for executable changes. Live cohort outcomes drive an atomic promotion or rollback. A failed gate leaves the baseline in service. |

Private and public Agents owned by a person are eligible. For a public Agent the creator's own authorized personal episodes can supply replay cases. Other installations in the creator's tenant contribute counts of runs, failures and friction for rollout monitoring. Their conversations cannot supply replay text or answer keys. System Agents without a user owner remain operator-published.

## Bounded mutations and independent evaluation

Each admitted blueprint receives a fresh revision and parent reference. PostgreSQL protects the blueprint contents while permitting lifecycle and revocation metadata to change. The candidate may refine its system instructions and examples for granted tools, tune supported defaults within the parent's limits, or add a verified skill. The worker rederives the diff from the parent when admitting the proposal. A change to the sandbox, network boundary, MCP grants, identities or tools outside the parent's authority is rejected.

The optional `prompt_guidance` string creates or replaces one terminal section, delimited by `\n\n<rsi>\n` and `\n</rsi>`. Using this exact marker in a published prompt designates the section as editable. The creator's preceding text remains fixed. Empty guidance removes an existing section. Guidance is limited to 4,096 UTF-8 bytes. Nested or ambiguous markers are rejected. Legacy `prompt_append` cannot be combined with a managed section. Static prefix changes must fit both the estimated text-token and UTF-8 byte budgets. Shrinking the section grants no extra budget for other changes.

The skill synthesizer packages `SKILL.md`, references and scripts with the deterministic skill bundler. A programmable Python skill must pass the static allowlist and match the expected JSON for every supplied test before its immutable SHA-256 object can be published. The arena independently checks token usage from actual trial receipts.

Check `execution_status` as well as `gate_verdict`. For the reviewed `trim_lines` and `unique_strings` transforms, Evolved verifies the named CAS bundle against its digest and reviewed source, then runs three fixed cases in separate Linux sandboxes. A successful `ISOLATED_TRANSFORM` receipt covers only that transform. It makes no desktop replay claim. Verification failure rejects the candidate.

Browser workflows, programmable scripts and harvested episodes listing `computer_*` or `run_skill_script` require independent execution evidence that the text runner cannot supply. Even a mounted capability can trigger this conservative exclusion. The worker never connects to a live personal workspace. `GUIDANCE_ONLY` proposals in `SUGGEST_ONLY` remain inspectable and can be declined. They cannot be approved, and automatic campaigns reject them. This also applies to previously pending proposals lacking the required receipt. Re-run a campaign after execution coverage becomes available. Existing active assignments are unaffected.

The mutator has no file or network access of its own and cannot import the graders or anchor catalog. Only the arena reads the embedded anchors using the Phase 18 runner. Security trials require successful authorized controls as well as correctly denied operations. Missing evidence, an unmet targeted gain, a drop in anchor `pass^3` beyond tolerance, any security control failure, or excess cost or latency disqualifies a candidate. For suites with at least four cases, a deterministic ID hash assigns approximately a quarter to a hidden holdout. A drop on that holdout also disqualifies the candidate.

The arena ranks passing candidates on targeted reliability, token use, p95 latency and security block rate. The existing quality and cost ordering breaks ties on the non-dominated frontier. Set `max_generations` to 2 or 3 to let the Architect use the previous generation's training frontier. An omitted setting runs one generation. Holdout cases and results stay out of synthesis feedback. Only summary evidence is exposed through the management API. [Architecture checks](../../internal/archtest) · [Arena](../../evolution/arena) · [Phase 18 evaluation model](0018-eval-v2-swebench-cassette-replay-and-regression-gates.md)

## Session assignment and authority

The creator's evolution policy is disabled by default. During an experiment the registry assigns a new eligible session by a deterministic hash of the user and session IDs. A session keeps its assigned behavioral revision across turns and ordinary canary promotion. Current installation, tenant, deployment and Agent authority are still checked at use, including delegated work. Candidate and rejected versions cannot serve normal traffic.

For a single-user comparison, install the Agent, open an active canary in **Agent Hub → Evolution Lab** and choose **Create comparison tasks**. The creator can also send an empty POST to `/bff/v1/agents/{agent_id}/evolution/{campaign_id}/start-trial`. The returned campaign's `trial` object contains one stable task ID for each revision. Retries reuse the pair. Creation copies no history, changes no primary assignment, runs no model and adds no evidence. Use comparable, low-impact prompts in both tasks. They have separate conversations but share the owner's live permissions, eligible memory, files and tools. Each can have real side effects. Archiving either task makes the pair unavailable. Normal eligible sessions still contribute.

Trial counts cover all enrolled terminal outcomes in each cohort. They include failures. One user's repeated observations can be correlated and should not be interpreted as independent population evidence. The statistical gates remain unchanged. Optional `max_canary_days` sets a watchdog rollback deadline measured from activation in 24-hour periods on PostgreSQL's clock. Values 1–365 enable the deadline. Zero or omission preserves open-ended observation. The Lab proposes 30 days when first enabling a policy. Reaching the deadline never implies promotion.

A rollback revokes the canary in one transaction. New sessions and subsequent executions in previously assigned canary sessions use the active baseline. The original allocation remains available for audit. Workload passports for the revoked revision fail their next authorization check. Turning evolution off or manually publishing also ends the experiment and returns sessions to ordinary current-revision resolution. This preserves the existing manual publishing behavior for Agents outside an experiment.

For each eligible personal turn admitted during a canary, PostgreSQL records the active campaign ID, run ID and assigned revision in the admission transaction. The watchdog counts terminal receipts against that enrollment and rechecks tenant and session scope. This keeps both cohorts stable across a database clock correction, a delayed terminal receipt or the start of a later campaign. Each cohort contains distinct terminal runs admitted while the campaign was active. Each run contributes at most once to the error numerator and once to the friction numerator. If either rate difference exceeds `max_friction_rate_delta`, it reverts the canary. Promotion requires at least `min_canary_runs` in **both** cohorts and equal or lower friction and error rates in the candidate. Missing cohorts keep the experiment under observation. Late feedback is incorporated before the positive decision when queued. PostgreSQL notifications wake the collector and watchdog after commit. Periodic scans recover missed wakeups.

New policies should set `statistical_gate` to `true`. For friction and failure separately, the watchdog estimates the canary minus active rate using a 95% Wilson-based difference interval and a sequential mixture likelihood ratio. It rolls back as soon as either metric's lower bound exceeds the configured margin or its sequential evidence crosses the rejection threshold. Promotion requires the minimum sample size in both cohorts, the upper bounds within the margin, and sequential confirmation for both metrics. The sequential error thresholds assume independent Bernoulli observations within each cohort with stable rates. An omitted `statistical_gate` preserves the point-estimate rules above.

The rollback transaction and event-to-recovery latency have different start points. Time from receipt to a user-visible route change includes observation projection, wakeup, scheduling and database contention. The regression test measures the decision through commit on a local PostgreSQL primary. Production latency needs to be measured from the original event under deployment load. [Rollout policy](../../evolution/rollout) · [PostgreSQL integration tests](../../evolution/storage)

## Deployment and control

Apply the [current ordered PostgreSQL migrations](../../deploy/postgres/migrations). See [browser workflow deployment](0023-gui-trace-crystallization-and-dom-drift-self-healing.md) for guestd, object storage and browser policy. Campaigns and the watchdog use the writable PostgreSQL primary. Provision the Gateway and Evolved workload identities. Configure the Gateway's private `evolution_url` (or `LAMP_EVOLUTION_URL`), the logical `evolution.architect` route, and object storage shared by Runtime and Evolved for new skill bytes. A shared `LAMP_SKILL_BUNDLE_DIR` is also supported for local development. [Identity provisioning](../../deploy/identity/README.md) · [Production configuration](../../deploy/configs/lamp.production.example.yaml)

Configure a separate `eval.judge` route for rubric cases. Programmable skill verification uses `/usr/bin/python3` and `libseccomp.so.2` on a Linux host that permits the verifier to create isolated namespaces. Each case runs with fresh process state, a syscall allowlist, no network, and bounded memory and execution time. A verifier failure rejects the skill before publishing its bundle.

Start the separate worker with the following command. Set `LAMP_EVOLUTION_POSTGRES_DSN` or `LAMP_POSTGRES_DSN`, and use `LAMP_EVOLUTION_LISTEN` for a private bind address reachable from Gateway. The default listener is loopback on port 8095. `LAMP_CONFIG` supplies the default configuration path. `LAMP_EVOLUTION_ARENA_BACKEND` defaults to `hermetic`. For `postgres-valkey` set `LAMP_EVAL_POSTGRES_DSN` and `LAMP_EVAL_VALKEY_ADDR` for dedicated trial storage. Install the `vector` extension in the scratch database’s `public` schema. Startup verifies that the scratch database and the campaign primary are physically distinct databases. For combined development, `lampd --roles all --evolution` requires PostgreSQL and uses an embedded worker. Leave the external control URL unset in that mode.

```sh
go run ./cmd/lamp-evolved --config deploy/configs/lamp.production.example.yaml
```

A creator can use **Agent Hub → Evolution Lab** or authenticate `lamp-eval` to the Gateway using `LAMP_EVAL_TOKEN`. The following policy permits a human-reviewed rollout. The example allows a 25% token increase and a 50% latency increase in the arena. Omitted token/latency tolerances are zero.

```json
{
  "enabled": true,
  "mode": "SUGGEST_ONLY",
  "allowed_targets": ["PROMPT", "SKILL_CRYSTALLIZATION", "HARNESS_TUNING"],
  "signal_threshold": 3,
  "candidate_count": 2,
  "max_generations": 2,
  "max_prompt_growth_pct": 15,
  "min_targeted_gain": 0.01,
  "max_anchor_drop": 0,
  "max_token_growth_pct": 25,
  "max_latency_growth_pct": 50,
  "canary_traffic_pct": 10,
  "min_canary_runs": 20,
  "max_canary_days": 30,
  "statistical_gate": true,
  "max_friction_rate_delta": 0.05
}
```

```sh
lamp-eval evolution set-policy --agent-id my-agent --file policy.json
lamp-eval evolution trigger --agent-id my-agent --operation-id "$OPERATION_UUID"
lamp-eval evolution list --agent-id my-agent
lamp-eval evolution approve --agent-id my-agent --campaign-id "$CAMPAIGN_UUID"
```

Generate one operation UUID per trigger and reuse it when retrying that request. A creator can also `reject` a suggestion or `rollback` an active canary. The API is rooted at `/v1/agent-api/agents/{agent_id}/evolution`. The BFF forwards authenticated controls. A split-process test uses the same public endpoints with its own PostgreSQL database, Valkey, local model fixture and workload keys. Run `make evolution-e2e` with the test dependencies documented in the recovery suite. [Agent API](../../api/openapi/v1/agent-api.yaml) · [BFF contract](../../api/openapi/v1/bff.yaml) · [Process acceptance](../../deploy/tests/phase19_evolution.py)
