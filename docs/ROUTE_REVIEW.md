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
