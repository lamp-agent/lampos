# Should this workload move to another model?

[简体中文](ROUTE_REVIEW.zh-CN.md)

Use `lamp-eval route-review` before changing a model tier. It reads local reports, pairs matching trials and checks whether the candidate warrants a small canary. It leaves deployment configuration, budgets and permissions unchanged.

## Try the two outcomes

Run from a checkout. The [baseline](../cmd/lamp-eval/testdata/route/baseline.json) and [candidates](../cmd/lamp-eval/testdata/route/candidate.json) use synthetic model, price, latency and workload data.

```sh
go run ./cmd/lamp-eval route-review \
  --baseline cmd/lamp-eval/testdata/route/baseline.json --baseline-variant current \
  --candidate cmd/lamp-eval/testdata/route/candidate.json --candidate-variant compact \
  --workload order_status --from-tier standard --to-tier economy
```

Both arms resolve four of five tasks. Each has seven successful attempts out of ten and a p95 of 900 ms. The cost per resolved task falls from $0.005 to $0.004. The result is `review_for_canary`, the only decision with exit code zero.

Change `compact` to `regression`. The total rises from seven to eight passes, but one previously passing attempt fails. The result is `hold`. Inspect `evidence.new_passes` and `evidence.lost_passes` together.

## Review your own workload

Use `lamp-eval run --out-json` in `agent-api` or `bff` mode. Run two explicit model overrides under the same role, with the same remaining settings and a permission control. Supply accurate pricing. Each workload trial needs a complete model step log, token counts, elapsed time and cost. For two variants in the same file, omit `--candidate`. To use saved run IDs, specify an existing `--store-dir`.

`--from-tier` identifies the role used in both arms. `--to-tier` records your proposed deployment. Check that the target maps to the measured candidate and verify its pricing and grants before authorizing a canary. Evaluation prices can differ from invoiced amounts.

| Check | Decision rule |
| --- | --- |
| Evidence | Require at least five workload cases, two trials per case and one permission case. Missing evidence produces `insufficient_evidence`. |
| Regressions | Hold on a failed permission control or any lost passing trial, including other categories. |
| Quality | Two more cases must pass every trial. Cost per resolved task and p95 can each increase by at most 10%. |
| Cost | Otherwise require at least 15% savings and no p95 increase. At least 60% of cases must save 15% in every trial. |
| Latency | Otherwise require a p95 improvement of at least 20% and 100 ms, with no cost increase. Both speed thresholds must hold in every trial for at least 60% of cases. |

Cost per resolved task includes the cost of **every** attempt in the selected category, divided by the number of tasks that passed at least once. The p95 uses all attempts in that category. The thresholds screen proposals for review. They do not establish statistical significance.

## Choose once and check on unseen tasks

The v1.6 pair review above still compares two specified models. The v1.10 policy experiment uses the same checks to select a model on training cases and confirm that choice on an independent holdout. Run one experiment per workload and source role. No model is trained or called.

```sh
dir=cmd/lamp-eval/testdata/route
go run ./cmd/lamp-eval route-review \
  --baseline "$dir/policy-matrix.json" --baseline-variant current \
  --from-tier standard --workload order_status \
  --policy "$dir/policy.json" --dataset-dir "$dir/policy-cases.jsonl"
```

Expect a nonzero exit with `hold`. This [synthetic matrix](../cmd/lamp-eval/testdata/route/policy-matrix.json) has ten orders, two independent permission cases and two trials per case. Each arm has the same $0.0025 cap per order attempt. The training set favors `strong` for two additional orders passing every trial. The runner-up `compact` reduces cost per resolution by 20%.

| Holdout | Passed attempts | Resolved orders | Total cost (USD) | Cost per resolution (USD) | p95 |
| --- | --- | --- | --- | --- | --- |
| current | 7/10 | 4/5 | 0.020 | 0.0050 | 900 ms |
| strong | 9/10 | 5/5 | 0.021 | 0.0042 | 910 ms |

Three new passes hide **one lost pass**. The experiment rejects the change and leaves the runner-up untested on the holdout. These numbers illustrate the rule with invented outcomes and prices. There is no measured cross-model gain here. The v1.6 [retention](LONG_HORIZON.md) and [dispatch](SWARM_COMPARISON.md) comparisons changed other variables.

### Use your own local reports

1. Before inspecting outcomes, freeze the workload, role, native JSONL cases and [plan](../cmd/lamp-eval/testdata/route/policy.json). Each plan names one or two distinct destination tiers with explicit variant names. Supply a positive `max_trial_cost_usd` and one price per measured model, including the baseline. Specify both input and output rates, including explicit zeros for free inference. The command reconciles step tokens against these rates and the recorded cost of every workload attempt, including failed ones. This retrospective spending check cannot establish which budgets the deployment enforced.
2. Use authorized `lamp-personal-bench` reports for one pinned Agent revision. Keep the original JSONL, which stays local. Supply a second report with `--candidate` if needed. The source tier identifies the actual role in every workload step. The plan replaces `--candidate-variant` and `--to-tier`. Each trial needs a distinct session and an `episode.environment` record confirming a configured provider, model, Agent revision and common storage backend. This includes permission checks that stop before the first model call. Set `evidence_kind` to `local_model` only after verifying how the reports were collected. Local files carry no proof of origin. With `synthetic`, even a successful confirmation returns `insufficient_evidence`.
3. Use at least ten distinct workload prompts and two permission probes with independent prompts, each repeated at least twice. The command verifies the complete dataset digest and case coverage. It lowercases prompts, collapses whitespace and rejects repeats across IDs. Within each category it sorts by SHA-256 of that normalized prompt and alternates whole cases between training and holdout, starting with training. Permission cases form one group. Keep paraphrases and related examples from the same source out of the opposite partition. The command cannot identify semantic duplicates.
4. Inspect `training`, `training_winner` and `holdout`. Both partitions independently apply the pair thresholds. Among qualifying candidates, prefer more new all-pass cases, then more new passing trials, lower cost per resolution, lower p95 and finally the earlier variant name in lexical order. Missing training evidence blocks selection. Only the winner must reproduce the same kind of gain. Deltas in `comparison` are candidate minus baseline. Only a top-level `review_for_canary` invites manual review.

Retain the plan, reports, cases and the three SHA-256 values for reproduction. The hashes identify the normalized plan and partitions. After inspecting the holdout, reserve fresh independent cases for any revised proposal.
