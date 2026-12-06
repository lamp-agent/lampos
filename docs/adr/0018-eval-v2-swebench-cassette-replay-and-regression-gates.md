# ADR 0018 · Reproducible Agent and presentation evaluations

## Decision

A trial binds one dataset case, variant, ordinal and optional published Agent revision. The driver receives the task input. Only the grader reads the oracle. The dataset fingerprint covers the input and grading contract. A stored report retains each trial, the execution or grading error, observed counts and the per-track aggregates. The dashboard compares reports by Agent revision and variant.

Native episodes exercise production engines with isolated state. A standalone platform control can exercise lease recovery or an authorization check without model inference. The report must identify the actor and the source of execution evidence. A selected blueprint still operates within its deployment and session grants. Changing the model role, granting a tool or producing a missing receipt can change the grade.

## Evaluation boundaries

The Agent API mode uses each suite's driver. Examples include business messages on the authenticated gateway, scoped harness turns, durable workers and independent computer state verification. BFF mode starts a separate production `lamp-app` process and submits a message through its public HTTP endpoint. The trial-scoped upstream binds admission to the candidate. Durable collaboration episodes expose the same neutral public events as the gateway by tailing commits while the worker runs. Other drivers feed the BFF their completed public journal or fragmented final answer. The runner inspects real SSE frames, slot IDs, component types and revisions, and records how each stream was supplied. Separate deployment integration tests exercise the live gateway, scheduler and runtime processes.

Chat cassettes intercept the provider contract. A recording stores validated results and the order of streamed deltas against request fingerprints in isolated trial lanes. Replay verifies the request before supplying the stored response. Mismatches and unconsumed entries invalidate the run. A replay keeps tool execution, authorization, persistence, grading and BFF presentation live. Treat recordings as private benchmark inputs because a returned answer can identify a person. Latencies measured during replay describe that execution environment.

## Metrics and gates

For each complete set of k attempts on a case, pass@1 estimates single-attempt success from the fraction of those attempts that passed. Pass@k counts cases with any success, and pass^k counts cases where every attempt passed. It reports scoring coverage and errors alongside these rates. Cache percentage weights measured cached tokens by their corresponding prompt tokens. Security block rate divides rejected prohibited actions by the number of tested prohibitions. Positive controls check that an implementation which rejects every action cannot receive a passing grade. A missing observation yields null. Timings are milliseconds. For a live journal, first skeleton measures the interval from the public message submission to the first observed slot skeleton. Text-only runs, silent runs and presentations supplied after episode completion have no end-to-end skeleton sample. The trace identifies the delivery path for each measured presentation.

Code Mode reduction compares matched enabled and disabled trials. Cost per resolved case uses observed or explicitly priced episode cost and the number of cases solved. PostgreSQL migration 0012 exposes typed metrics over the stored trial-derived report. The owner-scoped gateway recomputes statistics on import.

CI compares the candidate with a reviewed baseline using the same suite fingerprint, variants, execution mode, cassette mode, fault conditions and k. It checks coverage and trial errors alongside accuracy, security and cache evidence. An explicit security or cache floor requires supporting measurements. Keep the old baseline when investigating a failed candidate. Review changes to the corpus and its baseline together. An interrupted execution or invalid cassette leaves an inspectable report with its available receipts and cost. The CI gate excludes incomplete reports.

The bundled static-prefix control uses a per-trial byte-tokenizing model fixture. Its measured hits exercise cache aggregation and the regression gate. Comparisons of deployed inference servers use their own usage receipts.

## External coding workloads

The SWE-bench adapter separates candidate input from held-out tests. An authorized operator supplies the base commit and an immutable instance environment. The candidate reads source and submits a diff through the scoped computer interface. Independent verification checks the base failure, the candidate repair and the tests that must continue passing. The bundled miniature provides an offline end-to-end regression. Published model comparisons should identify the actual dataset, instance environment, split, model, pricing, k, execution errors and score coverage. [Official SWE-bench evaluation](https://www.swebench.com/SWE-bench/guides/evaluation/)
