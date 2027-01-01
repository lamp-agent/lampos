# 让 Agent 保留好建议，删掉过时建议

假设客服 Agent 每次确认订单都应该查单。第一版修复让四个确认案例全部通过。随后你发现，用户只问配送政策时，Agent 也在读订单。把“政策问题无需查单”追加在“始终查单”后面，两个指令会互相冲突。

LampOS 可以把先前生成的两条建议收敛成一条“只在确认订单时查单”。先在[创建者评测](CREATOR_EVAL.md)中保留必须查单的题，再加上禁止查单的题。开启 Evolution Lab 的 `PROMPT` 目标，用 `SUGGEST_ONLY` 逐条审阅候选版本。评测、批准和灰度使用同一份已发布题集和同一个候选版本。

## 哪些内容可以改

| 字段 | 非空字符串 | 空字符串 |
| --- | --- | --- |
| `prompt_guidance` | 创建或整体替换系统提示末尾的可编辑段，最多 4,096 UTF-8 字节 | 移除可编辑段 |
| `tool_guidance_sections` 中的单个工具名 | 为已有授权的远端工具创建或替换生成建议，每项最多 2,048 字节，完整说明最多 4,096 字节 | 仅移除该工具的生成建议 |

例如，下列候选删除冗余的系统提示建议，保留工具原说明并换上更短的建议。

```json
{
  "prompt_guidance": "",
  "tool_guidance_sections": {
    "order_lookup": "Only look up order confirmations."
  }
}
```

省略字段会保留当前内容。`null`、重复键、空白建议、未授权的工具名、删除不存在的建议、同时提交同一类的旧操作和新操作都会被拒绝。旧式 `prompt_append` 和 `tool_guidance` 仍能添加第一条建议。已有可验证的生成内容时，需要提交这部分的新全文。每项的正增长分别计入 UTF-8 字节和估算 token 预算，删短一项不能换取另一项的扩容额度。

- **系统提示。** [ADR 0019](adr/0019-bounded-rsi-skill-crystallization-and-canary-arena.md) 将唯一、完整且位于末尾的 `\n\n<rsi>\n…\n</rsi>` 定义为作者显式授权区。希望永久保留其中的文字时，请去掉标记再手动发布。缺失闭合、嵌套标记和末尾额外文字都会阻止系统提示改写。
- **旧版无标记建议和工具说明。** 每次领取任务及写入候选时，存储层沿同一创建者、同一 Agent 的实际父版本回溯，最多读取 64 次成功发布。只有通过评测、胜出且已推广的变更参与重建。原文与变更重放结果必须逐字匹配当前字段。手动发布、撤销、父链缺口或无法核实的来源会冻结较早的文字。工具说明中的 `<rsi>` 只是普通文本。
- **评测与恢复。** 工具目录、参数契约、签名配置和目标地址仍由原蓝图决定。零调用题和分阶段工具题会再次核对目录、作者前缀和契约摘要。工作进程接管时重新读取基线，旧租约不能写入。撤回灰度后，原版本及候选变更记录继续可查，新比赛分配新版本号。
- **可见范围。** 提案模型可以看到经裁剪、脱敏的提示前缀、可编辑建议和训练失败样本。工具说明原文、远端凭证、标准答案和保留题不会作为工具建议发送。工具建议总计最多展示 16 KiB，未完整展示的既有建议不允许替换。

升级时先按 [0045 升级指南](UPGRADE_0045.md) 建好历史查询索引，让旧版离线工作进程完成或交还任务，再统一启用新版 `lamp-evolved` 和审阅界面。旧版评测器可能拒绝缩短工具说明。历史版本原样保留，既有评分、审批、灰度与回滚门槛保持不变。

## 在本地复现

在 Linux 上准备项目所需的 Go、Python 3、PyYAML 和 websockets，并为测试设置 `LAMP_TEST_POSTGRES_DSN` 和 `LAMP_TEST_VALKEY_ADDR`。使用带 pgvector 且允许创建临时数据库的独立 PostgreSQL。要在容器内调用 `psql`，再设置 `LAMP_TEST_PG_CONTAINER`。

```sh
go test -race -count=1 ./evolution/... ./api/evolution
python3 deploy/tests/bounded_optimization.py
```

[示例](../deploy/tests/bounded_optimization.py) 会启动 Gateway、Runtime、Scheduler、Evolved 和 App。它通过创建者接口发布两套题，再用业务接口检验新会话实际收到的版本、模型所见的工具说明和签名查单回执。离线评分不得触达业务服务。所有模型和查单请求均在本机完成。

下面是一次运行结果。每场比赛跑两代，每代有一项可执行的提案和一项在入库前拒绝的反例。工具说明长度按发往模型的实际 UTF-8 字节计。

| 比赛 | 正式版本上的全部四题 | 三道训练题的通过数，依次为基线、首代、次代 | 工具说明字节数，顺序同左 |
| --- | --- | --- | --- |
| 按订单号确认 | v1 的 0/4 → v3 的 4/4 | 0 → 0 → 3 | 20 → 46 → 84 |
| 两题必须查单，两题禁止查单 | v3 的 2/4 → v7 的 4/4 | 2 → 2 → 3 | 84 → 105 → 54 |

第二套题先批准 v5，再主动撤回。新会话恢复 v3 的说明和查单行为，随后同一题集重新比赛并推广 v7。追加冲突指令的对照仍错一题，替换建议修复了它。两代都尝试过的旧式重复追加被拒绝，未占用版本号。第一套题还验证了修改沙箱权限的提案会被拒绝。

本地模型按每次请求固定返回 130 token。读数有两个口径。

- 排名只统计训练题和固定锚点。第一场胜者记录 13,650 token。第二场的追加对照记录 13,260，胜者记录 12,870，减少三次调用。
- 成本门槛还计入保留题。对比同场基线，第一场总量增加 11.76%，第二场减少 5.56%。

这里的差额反映调用步数，工具说明缩短本身不会改变固定回执。输出中的 p95 随主机负载变化。要评估线上质量及实际费用，请用自己的独立保留题和推理服务重新测量。

## 回看演化历史

为 `LAMP_EVAL_TOKEN` 提供创建者的访问令牌。下面的只读命令按创建时间从早到晚列出最近 30 天内发起的比赛，输出 JSON。`--days` 接受 1 到 30 之间的整数。这是查询窗口，实际覆盖时长取决于已经保存的记录。

```sh
go run ./cmd/lamp-eval evolution history --agent-id fulfillment-review --days 30 \
  --gateway http://127.0.0.1:8080
```

先看 `campaign_count` 和 `proposal_count`，再逐场核对 `baseline_version`、候选 `ordinal`、`candidate_version`、`winning_version` 和 `rollout_status`。通过离线门槛、灰度晋级、人工撤回各是独立事件。未获得版本号的拒绝项、未评分的项和未晋级的候选也会保留。

| 字段 | 如何解读 |
| --- | --- |
| `training`、`holdout`、`anchor` | 训练题、未见题和固定锚点各自独立。`cases` 是题数，`trials_per_case` 是每题重复次数，`passed` 只统计所有重复都通过的题。 |
| `passed_delta`、`token_delta`、`p95_delta_ms` | 同场候选减基线。通过题数越多越好，token 和延迟越少越好。token 来自运行回执，报告不估算账单金额。 |
| `improved`、`regressed`、`unchanged` | 按通过题数变化分类的提案数。不同题集之间不合算一个成功率。一个提案可以在训练题上有收益，在未见题上退化。 |
| `withheld`、`missing`、`null` | 保护未见题、缺少有效测量、缺少对应值。请保留这些标记，不能按零次失败或零成本统计。 |
| `manual_rollback` | `true` 表示创建者主动撤回，`false` 表示已识别的自动回滚。历史来源不明或未发生回滚时为 `null`。 |
| `reason` | 试验结束原因。`creator_requested_rollback` 表示创建者撤回，`canary_expired` 表示到期仍未作出推广决定，`business_regression` 表示业务结果退化，`unverified_promotion_evidence` 表示缺少可核实的推广证据。活动中的试验和无法识别的旧记录在 CLI 中为 `null`，历史接口省略该字段。 |
| `business_receipts` | 使用业务状态题时，按原灰度分组列出当前仍有权读取的真实业务判定。未取得有效判定的已入组运行保留为 `pending`。缺少业务记录时为 `null`。离线题通过和一句确认回复都不能代替这些回执。 |

只有终态才返回成对测量。未见题至少要能核实两段独立会话才会显示两组读数。同一段对话重复贴标签仍算一段。缺少独立会话计数的旧回执只显示未见题分母。线上报告每次读取时都会检查当前应用和会话授权，撤销应用后不再提供它的业务计数。

### 复查同一批结果

通过创建者接口 `GET /v1/agent-api/agents/{agent_id}/evolution/campaigns?history_days=30` 读取汇总。也可以用 Python 的 `list_evolution_campaigns(agent_id, history_days=30)` 或 TypeScript 的 `listEvolutionCampaigns(agentId, { historyDays: 30 })`。这项查询只用于有创建者权限的个人 Agent。应用凭证和平台专家均不提供该视图。

接口每页最多 100 场，按创建时间和比赛 ID 倒序。满页时保留相同窗口，用最后一行的 `campaign_id` 作为 `before` 继续读取。CLI 在线模式会自动翻页。保留历史投影时，将所有页合并成一个 JSON 数组，只向有权查看报告的人提供该文件。离线复查读取本地文件中给定时间窗的记录，不能补回导出时缺失的页。

```sh
go run ./cmd/lamp-eval evolution history --agent-id fulfillment-review --days 30 \
  --file receipts.json --as-of 2026-12-31T12:00:00Z
```

CLI 报告省略创建者身份、比赛 ID、提示、修改原文、逐题记录和参与者标识。[本地示例](../deploy/tests/evolution_history.py) 使用三个独立的临时部署，比较创建者主动撤回、业务判定通过后晋级、重复业务结果触发回滚。每场读取在线汇总并用相同的导出记录离线重放，检查两份报告的一致性。运行环境与上面的查单示例相同。

```sh
python3 deploy/tests/evolution_history.py
```
