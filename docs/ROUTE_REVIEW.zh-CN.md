# 何时值得给一类任务换模型

[English](ROUTE_REVIEW.md)

`lamp-eval route-review` 读取本地评测报告，按任务逐次对照两种模型。只有 `review_for_canary` 返回成功，含义是值得人工审查一次小流量灰度。命令不连接模型、数据库或 Gateway，不修改路由、预算或权限。

## 本地试跑

在仓库根目录执行。下面的[基线报告](../cmd/lamp-eval/testdata/route/baseline.json)和[候选报告](../cmd/lamp-eval/testdata/route/candidate.json)使用合成记录，演示裁决规则。模型名、价格、耗时和数据集标识都用于示例。

```sh
go run ./cmd/lamp-eval route-review \
  --baseline cmd/lamp-eval/testdata/route/baseline.json --baseline-variant current \
  --candidate cmd/lamp-eval/testdata/route/candidate.json --candidate-variant compact \
  --workload order_status --from-tier standard --to-tier economy
```

这两组都完成了 5 个查单任务中的 4 个，10 次尝试中有 7 次通过。每个完成任务的费用从 0.005 美元降到 0.004 美元，p95 仍为 900 毫秒。另有 1 个权限任务，重复 2 次。结果为 `review_for_canary`，原因为 `lower_cost_per_resolution`。

将上面的 `--candidate-variant compact` 改成 `--candidate-variant regression` 再运行，命令会返回非零退出码。该候选多通过 2 次，却失去 1 次原有通过记录。总通过次数从 7 升到 8，结果仍为 `hold`。可核对 `evidence.new_passes` 和 `evidence.lost_passes`。

## 如何审查自己的评测

使用同一数据集、同一 Agent 修订和同一执行模式的 `lamp-eval run --out-json` 报告。矩阵中显式指定每个变体的 `model` 和相应价格，保持其他设置相同，保留权限题。比较同一文件中的两个变体可省略 `--candidate`。也可在 `--store-dir` 指定已存在的本地目录，用运行 ID 代替文件路径。

`--workload` 指定报告中的任务类别。两个变体都要在 `--from-tier` 对应的同一角色上实测。每次尝试都需要完整的 `model.step`、token、费用和耗时记录。`--to-tier` 是运维人员提出的目标层级。评审前核对目标层级实际绑定的模型、可用权限和计价口径。报告中的费用可能来自评测时配置的单价，无法证明最终账单。

| 优先级 | 裁决条件 |
| --- | --- |
| 证据 | 至少 5 个该类任务，每题至少 2 次，至少 1 个独立权限题。逐题逐次核对两边的任务、判分、权限正负对照。错配、缺失、回放、注入故障、混合模型或无法计算单完成费用时，不建议灰度。 |
| 停线 | 任一权限检查失败，或被比较的整个矩阵中任一原先通过的尝试失败，均保留现状。其他类别的退化计入 `other_workload_lost_passes`。 |
| 质量 | 至少新增 2 个所有重复都通过的任务。每个完成任务的费用和 p95 耗时各最多上浮 10%。超过任一上限即停。 |
| 成本 | 未达到质量门槛时，单完成费用至少降 15%，p95 不增加。至少 60% 的任务每次都省下 15% 或更多费用。 |
| 延迟 | 若未满足前两项收益条件，p95 至少降 20% 且至少降 100 毫秒，单完成费用不增加。至少 60% 的任务每次都满足这两个提速门槛。 |

单完成费用等于该类任务**所有尝试的费用之和**除以**至少通过一次的任务数**，包含失败和重复尝试的开销。p95 取同一批完整尝试的 `elapsed_ms`。`pass_at_1`、`pass_at_k`、`pass_hat_k` 分别表示单次通过率、至少一次通过的任务占比和全部重复均通过的任务占比。

输出中的 `limits` 列明门槛，`evidence` 保留运行 ID、数据集摘要、修订、模型和配对数，方便回查原始报告。`insufficient_evidence` 表示证据不足，`hold` 表示已有证据触发停线或收益不足。固定门槛用于筛选灰度提案，不提供统计显著性保证。
