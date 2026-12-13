# ADR 0023 · Browser demonstration, replay and repair

Accepted for lamp Phase 23

## Decision

A successful personal browser run can teach an opted-in Agent a short workflow on one site. The owner supplies variable values in a trusted message. The browser daemon owns the tab and operates the controls. The offline compiler selects typed parameters and builds an immutable skill. Runtime can invoke the skill once, inspect a structured result and continue interactively if the site has changed.

For example, an owner asks for an export for `2026-Q3`. The Agent navigates, fills the quarter, clicks twice and extracts the result. After evaluation and rollout, another request can invoke `run_skill_script` with the mounted skill name and the following argument shape.

```json
{
  "skill": "<mounted workflow name>",
  "script": "scripts/replay_workflow.py",
  "stdin": {"quarter": "2026-Q4"}
}
```

The planner may still call a text model, load the skill and request approval. The replay itself uses no vision model. The number of page actions, elapsed time, approval latency and site availability remain workload dependent.

## Evidence and authority

1. The interactive tool path supplies the authenticated session, Agent revision, run and operation. Within the selected tab, guestd records navigation, click, fill, select, keypress, download and extraction. A locator prefers accessible role and name, then stable attributes, label or text, and structural CSS. Ambiguity, contradictory anchors and unmet postconditions stop replay. Pixel coordinates carry no authority.
2. The recorder observes same-origin XHR and Fetch responses within a bounded action window. A method, URL template without query or fragment, media type and status may corroborate a step. Timing alone cannot prove causality. The network record has no fields for headers, request bodies or response bodies. Sensitive controls are excluded. The recorder suppresses echoed values and binds eligible text to the run with a domain-separated SHA-256 digest. Low-entropy digests are guessable, so these records remain private.
3. The default guest journal lives at `/home/lamp/workspace/.lamp/traces/<run_id>.jsonl`. A private, scoped `GetBrowserTrace` call uses `POST /v1/browser/trace`. An operation ID deduplicates delivery. Journal limits are 256 steps and 1 MiB per run, 4,096 runs and 32 MiB in total. Session purge removes its journal. Exhausting a recording budget must never cause a completed click to be repeated.
4. Runtime checkpoints authorized actions and receipts under the current lease, including results from Code Mode. PostgreSQL stores them in `browser_action_traces` and `browser_workflow_receipts`. The sticky `agent_runs.browser_trace_incomplete` flag survives takeover. Missing evidence, unconfirmed effects and loss of eligibility exclude the run from compilation. Eligibility requires a successful, direct personal run of the installed creator-owned Agent with active skill crystallization consent. Business rooms and delegated tasks cannot supply examples.
5. Scheduler projects committed evidence once. At least four steps on the same domain can produce `BROWSER_WORKFLOW_READY`. A successful recovery can produce `CRYSTALLIZED_SKILL_DRIFT` with the Agent, broken digest, failed step and recovery run. A failed run supplies no automatic repair. Scheduling follows the configured evolution mode and campaign admission rules.

## Compiler and release

`lamp-evolved` accepts 4–32 steps on a single exact HTTPS host. Loopback is reserved for the explicitly enabled fixture. The crystallizer locally matches input digests against `TRUSTED_OWNER` text. The `evolution.architect` role selects step, name and format from constrained choices. The compiler rejects unsupported bindings, extra properties, invalid values and inconsistent source evidence. Required string formats are quarter, date, query, ID and filter, bounded to 512 characters or the tighter schema limit.

The Phase 8 bundler creates a deterministic `sha256:` object with `SKILL.md`, `references/workflow.json` and the fixed LF-normalized `scripts/replay_workflow.py` executable (0555). The guide records the skill kind, target domains, schema, trace references and drift policy. Verification reconstructs the authorized package and checks the exact bytes and digest. Model-generated code, arbitrary helpers and custom destinations are outside this format.

A staged candidate has no live execution authority. The Phase 19 Arena compares targeted and fixed trials under the same controls, including cost, latency and security checks. It uses isolated skill guidance and model evaluation. A proposal with no targeted gain fails. The Chromium fixture independently tests the replay mechanism. It produces no execution receipt for an individual creator's target site. The current Arena labels those candidates `GUIDANCE_ONLY`. While per-candidate isolated browser execution is unavailable, `SUGGEST_ONLY` allows inspection and rejection, and `AUTO_CANARY` rejects these changes. Approval is also blocked for previously pending workflows without independent evidence. See [the execution gate](0019-bounded-rsi-skill-crystallization-and-canary-arena.md#bounded-mutations-and-independent-evaluation).

Existing active verified mounts can continue to run. Manual publishing can retain one with the expected revision. It cannot introduce an arbitrary workflow digest or restore a revoked mount. Repair creates a new digest from the verified completed prefix and the successfully demonstrated suffix. Existing objects remain immutable.

## Replay and failure semantics

Runtime checks current skill and computer grants, every required browser tool, input schema, IFC destination policy, human decisions and execution authority. The authenticated computer service passes the verified bundle and operation identity to guestd. Python runs in isolated mode and exchanges only step ordinals and acknowledgments with its parent. guestd holds the tab selected by `LAMP_SESSION_ID`, validates locators, performs the actions and checks URL, status or DOM landmarks. The script never receives a browser endpoint or profile secrets. Keep deployment network isolation in force for all guest processes. Tab controls alone do not implement machine-wide egress policy.

| Observation | Runtime decision |
| --- | --- |
| Verified completion | Return the result as untrusted page content and account for `fast_success`. |
| Verified exit 75 and a matching drift receipt | Return `FALLBACK_TO_INTERACTIVE_BROWSER` with the confirmed prefix, one-based failed step, redacted current URL, DOM hint and available diagnostic path. Keep the same tab. Inspect it before completing the suffix. |
| Action sent, result unknown | Check the page for evidence of completion. Ask the user if the effect cannot be resolved. Never blindly repeat the action or train on this episode. |
| Ordinary script exits 75, invalid receipt, changed grant or execution error | Apply normal validation, failure and reconciliation rules. A process exit code alone cannot grant a fallback. |

The guest diagnostic at `.lamp/drift/<hash>.png` shows a sanitized layout. Raw page pixels could expose form contents. The tool result can shorten diagnostics to fit its inline budget. A destroyed tab, a lost guest or a site requiring a new human decision can interrupt recovery.

## Deployment and observation

Apply all [PostgreSQL migrations](../../deploy/postgres/migrations) in order, including `0017_browser_trace_crystallization`. Number 0016 belongs to speculative generations. Use the same writable primary for Runtime, Scheduler and Evolved. Provision service identities and the `evolution.architect` route as in [ADR 0019](0019-bounded-rsi-skill-crystallization-and-canary-arena.md).

Use `lamp-computerd --cluster-config` with a [guestd-backed node](../../computer/README.md), a personal computer image with Chromium and Python 3, a configured `LAMP_GUEST_BROWSER_URL` and a private skill installation directory. Configure the same S3-compatible skill object store for Evolved, Runtime and the computer node. The mock and standalone Docker CLI drivers reject restricted replay. Allow the intended site through the deployment's filtered egress path. For example, with a Docker development node use `control.personal_security.egress_mode="filtered"`, restrict the node's `egress_origins` to `["https://reports.example.com"]` and the Agent's `allowed_egress_domains` to `["reports.example.com"]`.

Opt into the tool set in the [production example](../../deploy/configs/lamp.production.example.yaml) only on the intended profile. Enable computer access, the Agent's `PERSONAL_COMPUTER` policy, allowed tools and skill grants, and the appropriate IFC policy. To inspect proposed workflows, enable `SKILL_CRYSTALLIZATION` in `SUGGEST_ONLY` for the creator. Leave it off for unrelated Agents.

Evolution Lab uses `GET /bff/v1/agents/{agent_id}/evolution/browser-workflows` backed by the neutral `/v1/agent-api` route and authenticated evolution RPC. The creator sees at most 100 distinct digests, each with its latest candidate revision, state, domains and committed counts. Hit rate is successes divided by successes plus drift fallbacks for that digest. The rate is null with no observations. A previously rejected or rolled-back candidate can appear in the list without any live authority.

`lamp_crystallized_workflow_runs_total` uses the bounded outcomes `fast_success` and `dom_drift_fallback`. `lamp_crystallized_workflow_saved_tokens_total` and `lamp_crystallized_workflow_saved_latency_ms` compare successful replays with available source measurements. These are estimates relative to the demonstration. Do not extrapolate a site's savings from a local fixture. Keep selectors, user inputs, URLs and receipt contents out of metrics and traces.

## Verification

- [Recorder tests](../../computer/guestd/browser_trace_test.go) check the scoped RPC, ranked anchors, filtering of seeded headers and values, private files and quota behavior.
- [Harness tests](../../harness/engine/browser_workflow_test.go) cover direct and durable dispatch, narrowed grants and drift. [Campaign tests](../../evolution/storage/browser_pipeline_test.go) exercise the worker, isolated Arena and PostgreSQL, including rejection on missing evidence or insufficient gain.
- Run `make browser-workflow-e2e` as root in a disposable Linux test environment with `/usr/bin/python3`, an executable `LAMP_TEST_GUEST_CHROMIUM` and `LAMP_TEST_POSTGRES_DSN` pointing at a disposable PostgreSQL database with pgvector and schema creation permission. Chromium and the script run as separate unprivileged users. The [test](../../internal/browserflowtest/workflow_linux_test.go) creates its own schema and portal, uses a fixture planner and checks exact approvals. It installs validated proposals through an internal registry fixture to test both page versions. Step 3 changes on the second page. The test checks a single export, a fresh repair digest and a subsequent zero-vision replay.
- `make evolution-e2e` exercises the independent public approval, canary and rollback path across services. The [web test](../../web/tests/evolution-browser.cjs) checks target domains and distinguishes an unobserved workflow from a measured 0% rate.
