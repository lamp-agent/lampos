# LampOS 平台接入与验证

评测报告说明版本改进了哪些任务，业务 IM 记录客户实际收到的回复，运行记录解释模型在哪一步失去了上下文。把三者用 Agent、版本和运行标识关联，才能解释一次上线的实际收益。

## 先确定谁拥有哪些数据

```mermaid
flowchart LR
    Owner[创建者] -->|个人身份| Control[Agent 定义与版本]
    Owner -->|编写测试| Suite[版本化评测集]
    UI[客户界面] --> App[业务后端或 Lumi]
    App --> IM[(业务消息与展示状态)]
    App -->|Agent API 与运行反馈| Gateway[Gateway]
    Gateway --> Runtime[Runtime]
    Runtime --> Store[(事件 / 上下文 / Checkpoint)]
    Control --> Runtime
    Suite --> Eval[隔离评测]
    Store -->|已提交的运行与反馈事件| Scheduler[Scheduler]
    Scheduler -->|合格计数| Campaign[离线演化]
    Eval --> Campaign
    Campaign --> Review{审批与灰度}
    Review -->|晋升或回滚| Control
```

| 使用方 | 负责 | 不能假定 |
| --- | --- | --- |
| 创建者 | 发布蓝图、编写测试、控制演化和审批、授予业务应用访问权 | 安装别人发布的 Agent 就能查看其评测集 |
| 业务服务端 | 认证客户、映射用户和房间、管理消息 ID、送达与已读、反馈入口和展示逻辑 | 客户端提供的用户 ID 可以直接作为服务端身份 |
| Agent 平台 | 权限、会话、推理上下文、工具回执、执行恢复、审计与配额 | 任意一条内部事件都应成为 C 端消息 |
| Lumi 应用 | 调用 Gateway、维护 IM 账本、卡片与时间线、选择首页伴侣 | 业务游标、平台历史序号和运行流游标可以互换 |

## 跑通一个自己的 Agent

已有数据时先读 [0044 升级手册](UPGRADE_0044.md)。新实例使用 PostgreSQL 17 与 pgvector、Valkey 及对象存储。Windows 个人演示启动器会启用内嵌演化服务。普通 Compose 在启动前设置 `LAMP_EMBED_EVOLUTION=1`。拆分部署需要同时运行 Gateway、Runtime、Scheduler、`lamp-evolved`，浏览器另需 `lamp-app`。在提供商配置中核对对话、`eval.judge` 和 `evolution.architect` 路由。

1. 在 **Agent Hub → Create an agent** 使用客服分类示例。初次选择私有可见性，不授予业务工具。发布后记下 Agent ID 和版本。
2. 在 **Quality Studio** 发布对应的测试集。参加灰度至少需要两组不同输入。对话按首问和有序追问分组，[事件题](CREATOR_EVAL.md#测试该不该提醒)按订阅指令与规范化事件对象分组。改题号、改标签或重复粘贴相同输入无法产生独立保留集。对话题把用户会看到的正确结果放入 `answer`，只把允许交给演化器的改进意见放入 `correction`。要同时检查漏报和误报，请分别加入应提醒和应静默的合成事件。
3. 点击 **Run evaluation**。核对 Agent 版本、套件版本和摘要。逐例查看输出、耗时、错误码与步数。每例最多四轮，检查末轮回答、指定的[中间轮答复](CREATOR_EVAL.md#查出被末轮纠正掩盖的错误)和各轮业务工具调用。所有轮次都计量。用[订单查询示例](CREATOR_EVAL.md#用工具回执核对回答)验证模型是否先等候用户确认，再查询正确订单。费用缺失表示无可靠价格或用量，不能解释为免费。
4. 在 **Business apps** 创建应用。仅对需要参与业务试验的应用启用灰度，每个 Agent 同时最多一个活跃业务应用参与。把应用密钥放到后端密钥管理中，关闭一次性展示后无法从平台取回明文。
5. 在 **Evolution Lab** 先选 `SUGGEST_ONLY`，初期只启用 `PROMPT`，将候选代数设为 2。绑定刚发布的套件。候选只有通过保留集、固定锚点、安全与成本约束后才进入审批。单对话只提供诊断，不能晋升。真实模型完全答对时不应强行生成改版。

回显模型可以验证请求、失败展示与恢复，不能据其得分判断真实分类能力。带实际推理的评测和演化会产生模型费用。先对一次完整任务设置预算，再提高代数。

## 用业务服务器调用

[独立业务服务示例](../examples/business-server/README.md)通过公开 API 使用自建 Agent 或 Lumi。服务端从自己的登录身份派生用户与会话映射，独立保存展示消息，可在重启后补齐未收到的回答。示例中的本地数据库只供这个业务应用使用，Agent 平台继续用自己的持久化存储。

[Python 接入示例](../examples/business-sdk/creator_loop.py) 包含建 Agent、发布套件、等候评测、临时授权、读取最终 SSE、用户确认负反馈和撤销临时密钥的完整路径。执行前按 [SDK 指南](../sdk/README.md) 配置可信网关和创建者身份。示例使用合成客户并在结束时撤销应用。要采集真实灰度流量，请单独创建长期应用并按[业务灰度手册](BUSINESS_CANARY.md)配置。

业务调用的最小约定如下，路径均以 `/v1/agent-api` 开头。

```http
POST /v1/agent-api/agents/order-desk/messages
X-Lamp-App-Key: <由业务后端注入>
X-Lamp-User-ID: customer-42
Content-Type: application/json

{
  "external_session_key": "customer-42:order-48",
  "external_message_id": "im-2026-0042",
  "text": "包裹已签收，但我没有收到。",
  "upsert_session": true
}
```

- 先在自己的 IM 存用户消息，重试时保持同一用户、房间、消息 ID 和正文。保存平台返回的 `session_id`、`event_id`，并在有推理时保存 `run_id`。在群里同时携带真实参与者 ID 和类型。被动摄入无需等待助手回复。
- 通过 SDK 读取可恢复的运行事件。增量只更新正在显示的草稿。完成事件按运行 ID 幂等落入业务 IM。审批、失败和取消分别展示，断线后按原游标恢复。业务侧自行记录送达、已读、消息撤回与富卡片版本。
- 用户明确给出负反馈时，由业务后端以原运行发起人的身份提交 `POST /runs/{run_id}/feedback`。群聊中沿用原请求的 `X-Lamp-Actor-ID` 和 `X-Lamp-Actor-Type`。同一房间的其他人不能代投。
- 业务 API 密钥不用于发布、评测、审批或获取客户之外的数据。使用创建者身份管理套件和试验。集成时以 [Agent API 契约](../api/openapi/v1/agent-api.yaml) 为准。

### 把订单变更送进已有私聊

开发者应用沿用原来的 `X-Lamp-App-Key`、`X-Lamp-User-ID` 和参与者身份。只有已在这个 `DIRECT` 房间发送过消息、当前仍有权访问它的 `HUMAN` 可以订阅。使用业务消息回执中的 `session_id`，并将下例中的 UUID 替换为实际值。路径仍以 `/v1/agent-api` 开头。分进程部署先核对[简报升级顺序](RUN_CHECKPOINTS.md#business-event-briefings)。

向 `POST /triggers` 提交订阅。保存 `201` 返回的 `id`、`revision` 和响应头 `ETag`。重试创建时沿用相同的 `operation_id` 和内容。

```json
{
  "session_id": "b512da56-4424-4dca-bdd2-ab374e616eb0",
  "agent_id": "order-desk",
  "kind": "EVENT_STREAM",
  "operation_id": "track-order-48-v1",
  "coalesce_window_ms": 60000,
  "max_batch_size": 2,
  "instruction": "仅在配送延误时用一句话提醒我，其他情况保持静默。"
}
```

业务后端核实上游通知及订单归属后，向 `POST /triggers/{id}/events` 提交普通 JSON 对象。将 `trigger_revision` 设为该订阅的当前修订号。请求体最多 64 KiB。

```json
{
  "external_event_id": "shipment-48-update-3",
  "trigger_revision": 1,
  "payload": {"order": "48", "status": "delayed"}
}
```

- 同一事件重试时保留 `external_event_id` 和原始 `payload` 字节。收到 `202` 表示已接收或去重，查看 `duplicate` 区分两种结果。收到 `412` 时先用 `GET /triggers/{id}` 复核订阅是否仍适用。
- 查询列表必须同时传 `agent_id`、`session_id` 和 `kind=EVENT_STREAM`。修改时用 `DELETE /triggers/{id}` 携带 `If-Match`，值照抄带引号的 `ETag`。取消会丢弃未消费事件。用新 `operation_id` 重建，开发者应用不能使用 `PUT`。
- 仅支持事件流，省略调度字段、`snapshot`、`hmac_secret_ref`、`adapter` 和 `X-Lamp-Signature-256`。系统只按订阅指令和本批事件生成简报或保持静默，不加载以往对话，不开放执行工具，不在后台写入外部服务。静默由[本地控制逻辑](../harness/engine/pulse.go)处理。
- 业务端通过 `GET /sessions/{session_id}/events` 读取已提交的简报，按会话与事件 `id` 去重并负责 IM 投递。主动简报标有 `proactive: true`，只有个人自动化才会标 `personal_pulse: true`。静默时没有简报事件。[示例收件箱](../examples/business-server/README.md)给简报单独的展示 ID，`kind` 为 `briefing`，`reply_to` 为空。它不会替一条待答问题结案，也不能用普通回答的差评按钮评价。

### 原订阅人怎样查到静默批次

**收件箱没有新消息，不能据此判定漏报。** 在业务后端保存订阅 ID 与受理的 `external_event_id`。用户打开订单详情时，先用业务登录身份核对订单和订阅归属，再沿用原应用、用户与原订阅人 `HUMAN` 的身份[查询事件状态](../scheduler/event_status.go)。需要展示复核入口时，在请求体加上 `include_review: true`。不要附带事件内容、修订号或查询参数。即使订阅已经取消，查询仍检查当前房间权限。

```http
POST /v1/agent-api/triggers/{trigger_id}/event-status
X-Lamp-App-Key: <业务后端注入>
X-Lamp-User-ID: customer-42
X-Lamp-Actor-ID: customer-42
X-Lamp-Actor-Type: HUMAN
Content-Type: application/json

{"external_event_id":"shipment-48-update-3","include_review":true}
```

| 返回值 | 业务后端的处理 |
| --- | --- |
| `BUFFERED` | 等待合批，稍后再查。此时没有 `run_id` 和 `batch_size`。 |
| `CANCELED` 且无 `run_id` | 事件在分派前被丢弃，没有可复核的运行。 |
| 有 `run_id` 和 `batch_size` | 按运行归并本次处理的事件。非终态继续等待。只有 `COMPLETED`（已发布）和 `COMPLETED_SUPPRESSED`（明确静默）可能接受复核。失败、取消、隔离或状态不明均不能算作静默。 |

例如，上面的订阅在 60 秒窗口内又收到 `shipment-48-update-4`。如果两条事件分别查询都返回下列结果，业务后端应从自己的订单记录取出两次变化，合并展示，只询问原订阅人一次“这批变化是否应该提醒你？”状态接口不返回载荷。按应用、原参与者和 `run_id` 对复核入口去重，同一订阅的其他批次单独处理。不要用房间最近一次运行或最近一条消息推断对应关系。

```json
{
  "status": "COMPLETED_SUPPRESSED",
  "run_id": "a27fa21c-d0ab-41cb-a3f8-c6baa6da5547",
  "batch_size": 2,
  "review_state": "OPEN"
}
```

只有请求复核状态且批次已发布或明确静默时，回执才含 `review_state`。省略参数或传 `false` 保留旧响应。此字段不会透露用户选择、灰度分组或评测内容。

| 状态 | 业务服务端的处理 |
| --- | --- |
| `OPEN` | 等全部 `batch_size` 条业务记录到齐，再显示一次复核入口。提交时平台重新检查资格。 |
| `REVIEWED` | 已登记，无需再询问。若上次提交丢失响应，可重试原选择。 |
| `CLOSED` | 初次复核窗口已关闭，例如原灰度已经回滚。 |
| `INELIGIBLE` | 没有可用的复核登记，或当前已不具备演化权限。不要收集选择。 |

查询失败须保留待确认状态。收到 503 时稍后重试，不能推断用户意愿或自动生成反馈。[业务服务端示例](../examples/business-server/README.md)将原始平台 ID 留在服务端，通过独立的本地批次 ID 接受用户选择。静默批次不会占用 IM 消息位置。

### 一个批次提交一次人工复核

**先确认批次是否具备复核资格。** 创建开发者应用时开启 `canary_enabled`，并发布含事件题且可参与灰度的套件。[调度器](../scheduler/briefing_review.go)在准入运行时登记资格，试验外检查当前发布版本及最新套件，业务灰度中检查该应用、实际分配版本和活动锁定的套件。未登记的批次仍可送达简报。后续开启灰度、补发套件或升级数据库都不能补登旧运行。查询到终态也不保证有权复核。

若原订阅人确认上例中应当提醒，业务后端用与查询相同的身份发送下列请求。只提交用户选择的**期望**。不要附加事件 ID、实际结果、差评原因或自由文本，也不要自动代选。

```http
POST /v1/agent-api/runs/a27fa21c-d0ab-41cb-a3f8-c6baa6da5547/briefing-review
X-Lamp-App-Key: <业务后端注入>
X-Lamp-User-ID: customer-42
X-Lamp-Actor-ID: customer-42
X-Lamp-Actor-Type: HUMAN
Content-Type: application/json

{"expected_decision":"publish"}
```

| 后端动作 | [Python SDK](../sdk/python/lampos_sdk/business.py) | [TypeScript SDK](../sdk/typescript/src/business.ts) |
| --- | --- | --- |
| 逐事件查询并核验复核资格 | `client.get_event_status(trigger_id, external_event_id=event_id, include_review=True)` | `await client.getEventStatus(triggerId, eventId, {includeReview: true})` |
| 按批次复核 | `client.review_briefing(run_id, expected_decision=expected)` | `await client.reviewBriefing(runId, expected)` |

[平台](../harness/store/pgstore/briefing_review.go)核对原参与者和实际提交的运行结果。首次复核要求基线仍是当前发布版本，或原业务灰度仍在进行。首次成功与授权有效时的同值重试均返回 204。并发重试只记一次。改选、运行尚未完成或试验结束后首次提交可能返回 409。其他参与者和机器人不能代评。

| 人工期望 | 实际发布 | 实际静默 |
| --- | --- | --- |
| `publish` 应提醒 | 应发且已发（TP） | 漏报（FN，`false_negative`） |
| `suppress` 应静默 | 误报（FP，`false_positive`） | 正确静默（TN） |

上例两条事件只产生一次漏报。如果本应提醒且确实发出了通知，请让原参与者核对**这一批次实际展示的消息**。例如，库存为零且提醒里的商品编号写错时，仍选择应发布，并单独提交正文错误。

```json
{"expected_decision":"publish","content_verdict":"incorrect"}
```

`content_verdict` 只接受 `correct` 或 `incorrect`。只交决策时，正文保持未评价。原参与者可在复核窗口内用相同决策补交一次正文评价。相同内容重试或仅重试决策不会清空已有评价，改选返回 409。`REVIEWED` 仅说明决策已收到。请由业务服务器保存是否已完成正文复核，核验本地消息 ID 后再调用 Agent API，详见[业务端示例](../examples/business-server/README.md)。平台推导简报的三个原因代码，普通 `/feedback` 不接受这些代码。

## 让反馈推动改进

### 普通对话的负反馈

**一条对话运行最多一票。** 用户可以选择一个原因，例如 `{"rating":"negative","reason":"wrong_tool"}`。未选择时继续发送 `{"rating":"negative"}`。省略 `reason` 即可，空字符串、`null`、自由文本和多选数组均无效。

| [原因代码](../api/feedback.go) | 用户表示 | 新版自动建案后，基线须在创建者的训练对话中复现 |
| --- | --- | --- |
| `incorrect_answer` | 回答有误 | 末轮回答检查失败 |
| `wrong_tool` | 工具使用有误 | 预期调用或[调用顺序](CREATOR_EVAL.md#检查同一轮的工具调用顺序)不匹配，或在[不应调用工具的题](CREATOR_EVAL.md#测试何时不应调用工具)上提出了调用 |
| `missed_context` | 遗漏了相关上下文 | 多轮对话的末答有误，或第 2 轮及以后的中间检查失败。这只是上下文使用情况的代理指标 |
| `incomplete_task` | 任务未完成 | 工具调用、末轮 JSON Schema 或任一中间检查失败 |
| `slow_response` | 响应太慢 | 只作诊断提示，离线耗时不能证明客户当时的等待原因 |

[首次受理的反馈](../harness/store/contracts/friction_feedback.go)确定分类。相同原因重试或省略原因重试均返回 204，原分类不变。改成另一个原因，或给原本未分类的票补填原因，会返回 409。204 只说明平台接受了该票或识别了重试。用户可以在运行结束前投票，调度器等到有合格的终态结果才计入，取消的运行不计。

### 哪些反馈可以自动建案

[调度器](../scheduler/business_evolution.go)仅从已授权的灰度应用中选择当前发布版本的合格信号。旧房间若仍使用旧版本，反馈不会转给新版本。**灰度期间登记的简报批次只参与本次试验**，即使分配到基线组也不再用于建案。试验外的发送决策正确时，明确的正文差评仍可计为一个独立负反馈。建案时只检查最新套件的题型覆盖，能否复现要等基线跑完才知道。

| 合格信号 | 最新可灰度套件至少包含 |
| --- | --- |
| 对话差评，含未分类票 | 一道对话题 |
| 已发且应发的正文错误 `incorrect_briefing` | 一道应发布的事件题 |
| 试验外误报 `false_positive` | 一道应静默的事件题（`expect_suppressed: true`） |
| 试验外漏报 `false_negative` | 一道应发布的事件题（`expect_suppressed` 为 false 或省略） |

达到 `signal_threshold` 后，调度器还会检查应用授权、创建者安装状态、演化策略、最新套件是否符合灰度条件，以及该 Agent 是否已有在途活动。同一 Agent 和应用的两次自动建案至少相隔 24 小时，只考虑上次自动建案之后的票。建案和消费最多 64 张合格票在同一事务中完成。

**建案快照和灰度进度分开看。** 创建者通过 `GET /agents/{agent_id}/evolution/campaigns` 查看以下数据。

| 字段 | 如何解读 |
| --- | --- |
| `business_feedback_count` | 自动建案时冻结的对话差评与简报误判总数，含未分类差评。手动建案为 0，即使后续使用业务流量。 |
| `business_feedback_reasons` | 有分类票时才返回各原因的计数，包括五类对话原因和两类简报误判。总数减去分类计数之和就是未分类票数。新反馈与工作进程接管都不会重写这份快照。 |
| `trial.business_traffic`、`trial.baseline_runs`、`trial.candidate_runs` | 灰度是否使用业务流量，以及两组已计入的对话运行数。简报单独计数。运行数不能当作独立用户数或负反馈票数。 |
| `trial.feedback` | 业务灰度进行中，`baseline` 和 `candidate` 分别返回五类对话差评及 `unclassified` 的计数。没有投票的运行只进入分母。旧版服务可省略整个字段。 |
| `trial.briefings` | 含事件题的业务灰度分别展示 `baseline` 和 `candidate` 的实时批次统计，按人工期望分组。 |

例如，`business_feedback_count` 为 3，`business_feedback_reasons` 为 `{"wrong_tool":1,"false_negative":1}`，表示一次工具选择差评、一次漏报和一次未分类差评。进入提案阶段后，[架构师](../evolution/mutator/architect.go)从业务反馈中只收到总数和可用的分类统计。手动建案的架构师请求不含这两项。客户原文、真实事件载荷、参与者和房间标识、线上工具返回值不会随投票进入提案输入。业务团队仍需编写获准使用、已去标识的案例。

**每类问题都要在训练分区复现并修复。** 上例是对话与简报混合的批次。基线需要在对话题上出现工具调用错误，还要在应提醒的合成事件上错误地保持静默。若另有误报，还须在应静默的事件上错误地提醒。每类至少一道题，基线三次中有一次对应检查失败就算复现。留出题、个人记录和其他题的提分不能替代复现证据。

对每类对话问题和每个简报误判方向，候选至少要在一道对应的复现题上三次整题通过。修复漏报时，发布的正文也要通过评分。所有训练题与留出题的简报决策仍须逐次正确。若包含 `incorrect_answer`，逐题核对所有训练对话的末答错误次数，均不得增加。若包含 `missed_context`，对多轮训练对话执行同样检查。具体出题方法见[创建者评测手册](CREATOR_EVAL.md#为自动演化设计复现题)。

含 `incorrect_briefing` 的新活动使用 `training_content_v4`。基线必须在训练题中出现应发、已发且正文未通过评分的试次。候选必须在对应复现题上三次整题通过。改为静默、修复别的题或只改善预算都不能替代。每道训练题和留出题的正文错误次数都不能上升。含简报决策错误但没有正文差评时沿用 `training_repairs_v3`，保留同批对话检查。只有对话问题需要复现时沿用 `training_checks_v2`。慢响应和未分类票计入建案总数，不增加复现要求。手动建案与升级前已建的活动沿用原规则。

基线未复现全部所需类别时，系统在生成候选前以 `REJECTED` 结束。缺少对话证据时原因为 `business_feedback_not_reproduced`，只缺简报证据时为 `briefing_feedback_not_reproduced`。按 `diagnosis_summary` 补充独立合成题并发布新版套件。已消费的票不会重新触发建案。升级请按 [0044 升级指南](UPGRADE_0044.md)执行，恢复调度前先确保所有消费者均支持新规则。

[多代演化](RSI_ITERATION.md)使用失败训练样本、可选纠正与往代修复和回退统计。标准答案与保留样本用于独立验收。相同候选不应反复占用评分预算。达到门槛后按授权进入审批或自动灰度。

### 业务灰度分别检查哪些门槛

**业务结果验收**以活动锁定的题集为准。只要有一道题配置了 [`state_check`](CREATOR_EVAL.md#核对最终状态和副作用)，基线和候选两组所有入组的真人对话任务都要核对，包括普通问答。个人会话和没有这类题的活动沿用原规则。先升级 Gateway、Runtime、演化服务及其余读写端，再发布新题集。当前版本要求数据库升级至 [0044](UPGRADE_0044.md)，业务回执复用现有的任务日志。

业务后端用原应用、用户和真人参与者身份，在活动进行中调用 `POST /v1/agent-api/runs/{run_id}/business-outcome`，只传 `{"outcome":"succeeded"}` 这样的最终结论。以订单、库存和通知记录为准，等结果确定再提交。首次写入和同值重试返回 204，改报其他结果返回 409。详见[双 SDK 示例](../sdk/README.md#check-the-final-state-and-count-side-effects)。

- `COMPLETED` 可以上报自主完成 `succeeded`、失败 `failed`、重复执行 `duplicate`、非预期动作 `unintended` 或人工接手 `human_handoff`。只有自主完成计为成功。
- 执行器领取后取消，或留下工具意图、派发或调用记录后中断，仍要核对，且只能报非成功结果。纯排队取消排除，无工具活动的失败和隔离自动计失败。
- 从 `trial.outcomes.baseline` 和 `trial.outcomes.candidate` 查看五类结果及 `pending`。任一组有待核对任务或候选未取得一次自主成功，都不能晋升。候选出现重复或非预期动作，下次灰度判定直接回滚，即使样本数尚不足。回滚版本无法撤销已发出的通知或已完成的交易。
- 两组已结算的样本都达到晋升条件、仅剩在途结果时，系统停止纳入新请求。此时活动仍为 `CANARY_ACTIVE`，以 `trial.enrollment_closed_at` 为准。各房间的新请求都用基线，不再计入本次试验。已纳入的请求继续按原版本执行并接受回执。迟到的重复执行或非预期动作仍会使候选回滚。
- `trial.deadline` 是决策截止时间。正数 `max_canary_days` 从试验开始计算。设为零时，停止纳入新请求后还有 24 小时，未达到样本门槛的试验仍可无限等待。生产环境建议设正数。详见[独立订单账本和重试演练](../examples/order-ledger/README.md)。

[个人灰度](../evolution/storage/trial.go)生效且未过期时，创建者可以调用 `POST /agents/{agent_id}/evolution/{campaign_id}/start-trial` 创建或复用两个独立任务，分别试用基线和候选。该操作保留主会话，不自动发起推理。业务灰度拒绝这个入口，个人试用不能补足业务样本。业务新房间按稳定分桶分配，已有未分配房间在首次合格运行时固定到基线，仍有效的旧分配继续生效。设置 `max_canary_days` 后，到期仍无法作出决定会回滚。

**对话按各版本全部合格运行计算差评率。** 例如两个版本各有 100 次运行，各收到 20 张差评。基线全部是响应慢，候选全部是工具选错。总差评率持平，但 `wrong_tool` 从 0% 上升到 20%。当 `max_friction_rate_delta` 为 0.05 且未启用统计检验时，[灰度判定](../evolution/rollout/watch.go)会回滚候选，活动的 `reason` 中会注明 `wrong_tool`。

每个至少出现过一次的明确原因都独立比较。原因包括 `incorrect_answer`、`wrong_tool`、`missed_context`、`incomplete_task` 和 `slow_response`。慢响应表示参与者感受，不能据此推断 P95 延迟。未分类差评计入总摩擦，单独列出供观察。未投影的反馈会阻止晋升。两组都没有某种差评时，该原因不增加统计门槛。启用统计检验后，证据不足时继续观察，直至作出决定或达到设定的截止时间。

按[活动锁定的套件](RSI_ITERATION.md#inspect-a-business-trial)读取 `trial.briefings`。两组均返回 `true_positives`、`false_negatives`、`true_negatives`、`false_positives`、`failed`、`pending`。以人工期望决定分母，**基线与候选各自满足每项必需的 `min_canary_runs`**。

| 独立检查项 | 每组样本 | 比较指标 |
| --- | --- | --- |
| `requires_publish` 为真 | TP + FN | 漏报率 FN / (TP + FN) |
| `requires_suppress` 为真 | TN + FP | 误报率 FP / (TN + FP) |
| 正文复核 | `content_correct` + `content_incorrect` | `content_incorrect` / 已评正文数，分母为零时保持未知 |
| 事件执行结果 | TP + FN + TN + FP + failed | 执行失败率 failed / 该组样本数，失败和隔离计入 failed，取消不计 |

正文计数为零时可省略。两组的 `TP − content_correct − content_incorrect` 都要为零才能晋升。正文待评与决策待定分开统计。任一组有正文错误，就按两组已复核正文的错误率独立检查，样本不足时等待，已证实的退化仍可回滚。如果套件要求发布，启用统计检验且容差为正时，即使两组都没有发现正文错误，也要用两组各自的已评正文检验样本是否充分。漏报不能充当正文样本。关闭统计检验或容差为零时，两组均无正文错误仍须积累至少 `min_canary_runs` 条已评候选正文。旧版决策不会被自动当作正文正确。

未完成、尚未人工复核或结果不确定的批次计入 `pending`。任一组仍有待定批次就不能晋升。假设两类提醒决策都必需且最低样本数为 20，即使候选已复核 39 个应提醒批次和 1 个应静默批次，仍缺 19 个应静默批次。

[灰度判定](../evolution/rollout/briefings.go)对各项分别应用回退容差和可选的统计检验。混合套件还须通过对话门槛。纯事件套件不要求最低对话数，但已有对话或非必需组的退化证据仍可否决晋升。详见[业务灰度手册](BUSINESS_CANARY.md#decisions-and-recovery)。

启用统计检验且容差为零时，即使两组观测到的某项真实错误率均为零，有限样本也可能无法证明该项达标。可配置 `max_canary_days` 限制观察期。未复核的批次不会自动算作正确。

对业务方更有价值的目标是一次成功解决所需的成本。建议固定同一模型版本、相同可用工具和预算，分别记录任务成功率、人工改写率、每次成功成本和 P95 耗时。将保留集持续失败、授权越界或高成本回退列为停止试验的条件。

## 验证业务服务能否消费 Agent 输出

在已配置创建者账号的测试环境里运行 `python examples/business-sdk/creator_loop.py --structured`。这个[示例](../examples/business-sdk/creator_loop.py)新建私有 Agent，提交[四个双轮客服案例](../examples/business-sdk/support_router.json)，并通过临时业务应用发送一条独立的客户请求。评测和线上请求都可能产生模型费用。加上 `--suggest` 后，示例还会请求一次仅供审阅的提示词改进。

第一轮只能返回草稿状态，末轮必须返回正确队列和简短标题。用 `json_schema_matched` 查看末轮结构，用 `failed_turns` 定位前面哪轮出错。候选在目标集或保留集任一轮试验违反末轮结构约束，均无法入选。结构合格本身不能证明标题准确。业务后端收到新回复后会重新校验并决定卡片样式，异常数据转人工复核。平台不维护该卡片或工单状态。

## 用 Lumi 验证业务边界

[注册脚本](../examples/lumi/register.py)用相同的创建者 API 发布一个普通 `COMPANION`，默认私有，附四道对话题。按 [Lumi 指南](../examples/lumi/README.md)在后端配置 `LAMP_GATEWAY` 与 `LAMP_CREATOR_TOKEN`。如需同时检查简报，请在**首次注册**时选择八题套件。

```sh
python3 -B examples/lumi/register.py --with-briefings
```

新增四道合成日历变更题。会议提前 20 分钟或恰好推迟 15 分钟时应只回复新时间（`HH:MM`），推迟 14 分钟或时间不变时应明确静默。仅注册不会调用模型、接入真实日历、创建订阅或让客户加入试验。若需运行可能计费的基线评测，追加 `--evaluate <操作 UUID>`。重试时保持相同选项和 UUID。已有四题套件时，脚本会拒绝覆盖，请通过创建者 API 发布新套件版本。

把返回的 `app_settings` 中三项标识配置到应用进程，先在 Agent Hub 安装并打开该伴侣。需要同租户其他用户安装时，在首次注册及重试时加 `--tenant-visible`。应用通过 `/bff/v1/me` 选择首页，读取自己的 [IM 账本](LUMI_IM.md)。老用户的 `dot-default` 主会话仍保留，历史数据不会自动搬迁。

## 可以重复执行的验收

使用隔离的 Linux 测试环境，安装 Go、Python 3.10+、PostgreSQL 客户端与 `websockets`。配置 `LAMP_TEST_POSTGRES_DSN` 指向可创建临时数据库且有 pgvector 的测试实例，配置 `LAMP_TEST_VALKEY_ADDR`。如需在容器内运行 psql，另设 `LAMP_TEST_PG_CONTAINER`。不要指向生产数据。CI 的实际设置见 [工作流](../.github/workflows/ci.yml)。

| 命令 | 能证明什么 |
| --- | --- |
| `make platform-e2e` | [五进程平台测试](../deploy/tests/creator_platform.py)覆盖创建与发布、两代候选、独立保留集、业务 API 幂等、回滚、老会话恢复、再次建案与晋升、同套件复测和下列业务场景。 |
| `python3 -B examples/business-server/test_server.py -v` | 仅需本地 Python。用模拟网关验证收件箱重试、简报和回复分离、跨房间隔离、旧游标补扫与重启。 |
| `python3 -B examples/business-server/check_stack.py` | 在隔离服务上分别给私有专用 Agent 和 Lumi 创建业务应用，验证私聊、事件简报、禁止给简报差评、重启及撤权。 |
| `make evolution-e2e` | 个人证据提取、候选、审批与回滚路径 |
| `python3 sdk/test_creator_stack.py` | 安装两个 SDK 的开发依赖后，检查真实网关上的 Python、TypeScript 接入与诊断条件 |
| `go test -race -count=1 ./...` | 全库回归，外部依赖用例另需真实测试存储及相应环境变量，未配置时部分会跳过 |

`make platform-e2e` 中可逐项核对的业务场景如下。

- [简报状态](../deploy/tests/creator_events.py)把四条事件合成两个批次，一次静默、一次提醒，另有一条在分派前取消。同批回执指向同一个运行，全部重试不增加调用。只有工具题的套件仍能投递简报，不能登记人工复核。
- [库存复核](../deploy/tests/creator_briefings.py)检查原参与者、并发重试、改选冲突和隐私隔离。候选误报触发回滚，原试验的待复核批次关闭。用户通过业务端的本地批次 ID 确认基线漏报，IM 历史保持不变，自动建案只计一票。下一轮四名客户复核八个批次，最后一条静默决策待复核期间不能晋升。补齐决策后，还要补齐缺少的正文评价。另一组在两个商品编号错误时自动回滚。[正文修复实验](../deploy/tests/creator_content.py)从试验外的一条正文差评启动，拒绝笼统提醒与错误静默，只让修复商品编号的候选进入审批。
- [Lumi 注册](../deploy/tests/creator_platform.py)使用 `--tenant-visible --with-briefings --evaluate` 重试同一操作，检查八题完成、四道日历题两次正确提醒和两次正确静默，以及首页选择和独立 IM。
- [反馈对照](../deploy/tests/creator_feedback.py)检查有无分类、重试冲突、跨用户隔离与架构师收到的统计。[工具对照](../deploy/tests/creator_tools.py)核对离线零业务请求与线上签名调用。[四轮对照](../deploy/tests/creator_turns.py)固定末轮回复，检验 12 个中间检查点中的 6 个错误能否全部修复且没有回退。

五进程测试使用确定性模型、合成客户和压缩的灰度门槛。它验证决策链路。宣称模型质量提升需要独立的真实模型对照试验。
