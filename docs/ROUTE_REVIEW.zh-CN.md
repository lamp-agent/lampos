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

## 先选一个候选，再用未参与选择的任务复核

v1.6 的两组对照命令仍可直接使用。v1.10 新增离线策略实验，按一种任务和一个实际执行角色，在训练集上从已有变体中挑选一次，再用独立留出集复核。命令全程读取本地文件，不训练或调用模型。

```sh
dir=cmd/lamp-eval/testdata/route
go run ./cmd/lamp-eval route-review \
  --baseline "$dir/policy-matrix.json" --baseline-variant current \
  --from-tier standard --workload order_status \
  --policy "$dir/policy.json" --dataset-dir "$dir/policy-cases.jsonl"
```

这次应返回 `hold` 和非零退出码。[合成报告](../cmd/lamp-eval/testdata/route/policy-matrix.json)包含 10 个查单任务、2 个独立权限题，每题重复 2 次。每组每次查单的预算上限同为 0.0025 美元。在训练集上，`compact` 每完成一个任务节省 20% 费用，`strong` 多了 2 个每次都通过的任务。按预设排序，选择 `strong` 进入留出复核。

| 留出集 | 通过次数 | 完成任务 | 总费用（美元） | 每完成一个任务的费用（美元） | p95 |
| --- | --- | --- | --- | --- | --- |
| current | 7/10 | 4/5 | 0.020 | 0.0050 | 900 毫秒 |
| strong | 9/10 | 5/5 | 0.021 | 0.0042 | 910 毫秒 |

留出集新增 3 次通过，也**丢失 1 次原有通过记录**。因此保持原状，不再回头试选 `compact`。这些数字用合成数据演示判断规则，无法说明真实模型的收益。v1.6 的[上下文保留](LONG_HORIZON.md)和[任务编排](SWARM_COMPARISON.md)实验改变了其他变量，也无法用于推断换模型后的效果。

### 如何复核自己的报告

1. 查看结果前，先固定任务类别、角色、原始 JSONL 题集和[实验方案](../cmd/lamp-eval/testdata/route/policy.json)。方案可指定一到两个目的层级和对应变体，目的层级必须互异且与原层级不同。设置正数 `max_trial_cost_usd`。为基线和每个候选登记输入、输出单价，免费也要显式填 0。命令按每步 token 和单价复算每次任务费用，与报告逐条核对，失败尝试也受预算约束。事后核算只能核实支出，无法证明部署时强制执行了哪种预算。
2. 使用获授权的 `lamp-personal-bench` 本地报告，固定 Agent 和修订。保留原始 JSONL，可通过 `--candidate` 指定单独的候选报告。目标任务的实际执行角色须与 `--from-tier` 一致。每次试验都要有独立会话，`episode.environment` 须记录已配置的模型服务、模型、Agent 修订和一致的存储后端。即使权限检查在首次调用模型前就结束，也要保留这些记录。方案已列明候选和目标层级，省略 `--candidate-variant`、`--to-tier`。本地文件不能自证来源。确认报告来自真实模型后才可将 `evidence_kind` 设为 `local_model`。`synthetic` 即使通过两轮筛选，也只会得到 `insufficient_evidence`。
3. 至少准备 10 个不同的目标问题和 2 个独立权限题，每题至少重复 2 次。命令核对原始题集摘要及完整覆盖，把问题转为小写并合并空白，拒绝改编号后重复出现的问题。各类别按规范化问题的 SHA-256 排序，从训练集开始，逐题交替分入训练和留出两组。所有权限题合并为一类。请提前排除同源改写和近义重复，工具无法自动识别这些关联。
4. 查看 `training`、`training_winner`、`holdout`。两组独立执行前述门槛。通过训练筛选的候选依次比较新增全通过任务数、新增通过次数、每完成一个任务的费用和 p95，前两项取多，后两项取低。仍相同时按变体名字典序选取。训练证据不足则停止。只有赢家进入复核，且必须复现同类收益。`comparison` 中的差值均为候选减基线。只有顶层 `review_for_canary` 表示值得人工审查灰度方案。

保留报告、题集、实验方案和输出的三项 SHA-256 摘要，便于复核规范化方案及两组划分。查看留出结果后如需修改方案，应使用新的独立任务验证。
