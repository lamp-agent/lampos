# ADR 0006. Composite evaluation and benchmark adapters

## Context

A correct answer, a durable external effect and compliance with a tool grant are different properties. Repeating a case also distinguishes a configuration that occasionally succeeds from one that consistently succeeds. To investigate a regression, the operator needs the inputs' identity, effective variant, per-trial evidence and the denominator behind each aggregate.

## Decision

The runner executes each case once per trial and variant with bounded parallelism. A loader supplies the case ID, input and grading oracle. The episode driver receives the input, selected variant and trial identity. The grader receives the recorded result and the oracle after execution. The matrix result preserves ordering and distinguishes a graded failure from a driver, verifier or judge error. Its dataset SHA-256 identifies the loaded cases. Compare reports for the same suite, dataset and trial count, and retain the upstream data revision when publishing results.

Outcome graders check structured values and normalized answers. Trajectory graders inspect observed events such as a committed operation, lease transition or deferred tool call. A sandbox grader reads independent state evidence from the case's isolated computer. An optional provider routed as `eval.judge` grades rubric criteria and records its rationale. Composite grades combine the declared components and retain evidence for each. Operators can inspect failures before relying on a composite score.

For a case with `k` scored repetitions and `c` successes, the empirical metrics are `pass@1 = c/k`, `pass@k = 1[c > 0]` and `pass^k = 1[c = k]`. The report averages these quantities over cases with all repetitions scored and reports that case count alongside the total. A case with an errored trial reduces coverage. For two successes in three trials the case contributes 2/3, 1 and 0 respectively. These are observed rates for this matrix and its chosen k.

Telemetry retains measured zero and missing samples separately. Reported totals require complete samples for that field. Latency percentiles use the reported observations and include their counts. Costs can be estimated from observed prompt/completion usage and operator-supplied prices per million tokens. A synthetic provider's measured values describe that fixture.

The execution budget includes candidate inference and supporting calls made during the episode, including compaction, workers and the Tau-bench user simulator. The runner prices each reported model step at its own rate. The separately routed rubric scorer records its model, call count and reported tokens in the trial’s `grade.judge_model`, `grade.judge_calls` and `grade.usage` fields. Composite grading reports token totals only when every scorer call supplied usage. To estimate combined spend, add the rubric model’s charge to the execution estimate using the scorer’s own rates. An errored grading call can incur a provider charge without producing a graded usage record.

The run header records a UTC start timestamp and derives its finish timestamp from monotonic elapsed time. Adjusting the host wall clock during an episode preserves the measured run duration.

## Storage and trust

The standalone CLI writes a private report directory. An installation can save results to PostgreSQL for a provisioned identity, or publish through an authenticated Gateway. PostgreSQL migration 0003 retains earlier evaluation records, keeps one matrix header per run, and stores each trial and trace once inside its case evidence. The `eval_case_trials` view exposes trial status and typed telemetry. Case rows and the run header commit atomically. Equivalent retries for the same report ID succeed, while changed contents conflict. A caller can read, page and compare only its own reports.

The Gateway marks public report uploads as `user_import` and recomputes aggregate metrics from the uploaded trials. The source records provenance. Successful import establishes ownership of the supplied evidence. Standalone runner output records `local_runner`. The browser inspector displays origin, coverage, measurements and trial detail.

The production runtime and the benchmark harness share engine contracts. Destructive fault scenarios run against dedicated evaluation resources with scoped run, workspace and operation IDs. Fixtures can replace inference, business records and remote effects. PostgreSQL/Valkey mode exercises real persistence and cache paths. Desktop grading uses a separate trusted computer service when configured. These modes measure different parts of the deployment and are identified when interpreting results.

## Consequences

A dataset adapter can add an episode without adding a provider protocol to the runner. The application supplies provider clients, official-data runtimes and narrowly scoped computer operations. Unsupported task operations and unavailable services yield visible errors and coverage counts. Rules, fixture behavior, measured backend, input split and model selection should accompany published benchmark figures. [Benchmark guide](../../benchmarks/README.md) · [Dataset adapters](../../benchmarks/adapters/README.md)
