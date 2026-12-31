# LampOS 创建者评测手册

用它回答一个具体问题，比如“支付类问题在用户更正描述后还能分对吗？”在 **Agent Hub → Quality Studio** 发布测试集，选择 **Run evaluation**。先看 `errors`，再看 **Failures**。选相同测试集的另一份完整报告，在 **Changed** 中检查修复和回退。只有创建者可以访问这套私有数据。

## 执行边界

- 使用个人 Bearer 身份和自己创建的、仍处于 ACTIVE 状态的 PRIVATE 或 PUBLIC Agent。安装别人发布的 Agent、持有应用密钥、默认伙伴和系统专家均不满足条件。组织成员可写，读取同样要求原创建者身份和当前访问权限。
- 需要 [PostgreSQL 0043](UPGRADE_0043.md)、运行中的 Runtime、可用的对话模型路由。管理测试集还需启用 Evolution Control。分进程部署由 Gateway 转发签名请求。内存版无法持久化这类任务。
- 每例使用独立临时会话。普通问答题只允许文本回答。工具题使用已发布的工具定义和本地模拟数据。事件题检查是否应该主动发出简报。评测不会读取生产聊天、个人记忆、文件或 MCP，也不会向业务端点发送工具请求。
- 首问、追问和事件数据会发给配置的模型，可能产生真实费用。评分器在模型回答后读取参考答案，`correction` 只供后续演化使用。测试集会保存原文，请使用合成数据。回环模型可验证接线，不能据此推断真实模型质量。

## 用 TypeScript 跑两例

以下示例使用仓库中的 [TypeScript SDK](../sdk/typescript)。选择一个尚无测试集、已发布的客服分类 Agent。每次有意发布或新建任务时各生成一个小写带连字符的 UUID，分别放入 `SUITE_OP`、`JOB_OP`。网络超时后复用原 UUID 和原请求，包括原 Agent 版本。

```ts
import { LamposClient } from "@lampos/sdk";
import { setTimeout as sleep } from "node:timers/promises";

const api = new LamposClient({
  baseUrl: process.env.LAMP_GATEWAY!,
  accessToken: process.env.LAMP_TOKEN!,
}).creator;
const agent = process.env.AGENT_ID!;
const { version } = await api.getAgent(agent);
const suite = await api.publishEvalSuite(agent, [
  { id: "correction", prompt: "只答 BILLING 或 ACCESS。我无法登录。",
    followups: ["更正，登录正常，是同一张账单被扣了两次。只答类别。"],
    turn_checks: [{ turn: 1, answer: "ACCESS", grader: "exact" }],
    answer: "BILLING", max_steps: 2, must_pass: true },
  { id: "login", prompt: "只答 BILLING 或 ACCESS。我忘记了密码。",
    answer: "ACCESS" },
], { expectedVersion: 0, operationId: process.env.SUITE_OP! });

let job = await api.startEvalJob(agent, {
  agentVersion: version.version, suite, operationId: process.env.JOB_OP!,
});
console.log(job.job_id, job.agent_version, job.suite_version, job.suite_sha256);
for (let i = 0; i < 60 && ["QUEUED", "RUNNING"].includes(job.status); i++) {
  await sleep(2000);
  job = await api.getEvalJob(agent, job.job_id);
}
console.log(job.status, job.completed, job.total, job.failure_code);
console.table((job.cases ?? []).map(({ id, status, error_code, checked_turns, failed_turns, steps }) =>
  ({ id, status, error_code, checked: checked_turns?.join(","), missed: failed_turns?.join(","), steps })));
```

轮询结束后仍在排队或运行时，用原 `job_id` 继续读取。停止轮询不会取消任务。新一轮回归直接用 `getEvalSuite(agent, version)` 读取旧测试集，换新的任务 UUID。**发布新测试集会中止正在使用旧证据的演化流程**，只在修改题目时发布，并指定当前测试集版本为 `expectedVersion`。

[HTTP 契约](../api/openapi/v1/agent-api.yaml) 的路径前缀为 `/v1/agent-api/agents/{agent_id}`。浏览器使用 `/bff/v1/agents/{agent_id}`。

| 请求 | 返回与重试 |
| --- | --- |
| `POST /eval-suites` | 201。提交 `operation_id`、`expected_version` 和完整 `cases`。首次版本前置条件为 0。保存返回的 `version` 和 `sha256`，不要自行对请求正文算摘要。 |
| `GET /eval-suites`、`GET /eval-suites/{version}` | 最近 100 个版本的引用，或指定版本的完整案例。 |
| `POST /eval-jobs` | 202。提交新的 `operation_id`、当前 `agent_version`、`suite_version`、`suite_sha256`。重复提交相同操作及参数会返回同一任务的当前状态，包括已取消、已完成的任务。 |
| `GET /eval-jobs`、`GET /eval-jobs/{job_id}` | 最近 50 个任务的摘要，或单个任务及已提交的逐例报告。尚无结果时可省略 `cases`。 |
| `DELETE /eval-jobs/{job_id}` | 204。重复取消仍为 204。任务已完成或已失败时返回 409。 |

## 评分和对比

在 Quality Studio 选择同一套件的两次评测，先看逐题修复和回退数。两个版本都通过 2/3 题时，也可能修好了一题又破坏了另一题。每个案例的 `model` 记录成功请求使用的模型名。首选端点失败后以实际接手的端点为准。显式配置了推理强度时，`reasoning_effort` 记录向该端点请求的档位。服务端是否按该档位执行，需要另查推理服务的记录。

案例跨模型或跨档位、调用数不完整或模型名无法安全显示时，两个字段都省略。两次评测的模型不同或缺失、档位不同或仅一方有档位时，页面保留原始结果，排除这道题的修复和回退统计并隐藏整体增益。显式 `none` 与未指定有区别。两边均省略档位时仍可比较旧报告，但无法据此确认两次部署的默认值相同。

用[只读比较命令](../examples/business-sdk/compare_revisions.py)生成可分享的汇总。在已配置创建者身份的环境里执行 `python examples/business-sdk/compare_revisions.py AGENT_ID BASELINE_JOB_ID CANDIDATE_JOB_ID`。命令只读两次，要求不同 Agent 版本、同一测试集和逐题匹配的模型标识，不输出原始问答。报告含修复、回退、P95、步数及每成功案例估算费用。模型名相同也不代表背后的推理部署完全相同，正式实验仍需单独固定部署版本。

每套 1 至 32 例，案例 ID 唯一，可用 1 至 64 位英数字及 `._-`。首问和答案各至多 4096 个 UTF-8 字节，追问至多 3 条、每条至多 1024 字节。每例独立运行一次，同例内按顺序保留上下文。所有轮次计步并计量。

### 查出被末轮纠正掩盖的错误

上面的例子要求先把登录问题分到 ACCESS，再根据客户的更正转到 BILLING。如果两次都答 BILLING，即使最后分对了，整例仍判失败。在 Quality Studio 给案例添加追问后，用 **Check reply to turn 1** 指定第一轮规则。

下图来自五进程本地环境。确定性测试模型故意在发票案例的第二轮答错，第三轮恢复为 BILLING。报告把错误定位到第 2 轮。图中的通过率只描述这组演示数据。

![Quality Studio 发票案例，第一轮通过、第二轮失败，最终回答与参考答案均为 BILLING](assets/creator-turns.png)

- `answer` 和 `grader` 始终检查末轮。可选 `turn_checks` 只检查指定的中间轮。按用户发言从 1 开始编号，每个编号只能出现一次，按升序排列。可以跳过某一轮。工具调用不增加用户轮数。无需额外检查时省略该字段。
- 例子中 `checked_turns: [1]` 和 `failed_turns: [1]` 表示首轮已检查且失败。已检查的轮次全部通过时省略 `failed_turns`。没有 `checked_turns` 时无法据此判断中间答复是否正确。
- 评测会把实际的前序对话发给同一任务的后续模型调用。中间参考答案仅供评分器使用。报告保留检查轮号与失败轮号，不保存中间回答原文。中途超时或缺少证据按 ERROR 处理。
- 演化时每个指定轮次都要在所有试验中通过，保留集同样适用。训练题只把各轮失败次数和创作者明确提供的纠正传入改进流程。启用前先升级 Gateway、Runtime、BFF 和离线演化进程，避免旧进程读到不认识的字段。

| 字段 | 解释 |
| --- | --- |
| `exact` | 默认。比较全文，折叠连续空白并忽略字母大小写。 |
| `contains` | 区分大小写的字面子串，保留空白。正则元字符按原文匹配。 |
| `json_equal` | `answer` 和回答各包含一个 JSON 值。对象键唯一，字段集合须一致，数组保序，字符串沿用 `exact` 的规则。数值按十进制精确比较，例如 `1e1000` 与 `10e999` 相等。最多嵌套 32 层，单个数字最多 4096 字节，拒绝孤立的 Unicode 代理项。 |
| `json_schema` | `answer` 是描述允许输出的 JSON 对象字符串。可约束字段、类型、值域和长度。字符串字面量区分大小写和空白。 |
| `max_steps` | 0 或省略表示不检查。1 至 128 是整例评分门槛，包含模型压缩等额外步骤。超步仍可生成答案并计费。运行配额的 `max_run_steps` 才会在分派前阻止超额调用。 |
| `priority`、`must_pass` | 用于后续演化和人工判断。普通任务逐例计数，优先级不改变通过率。只有一种独立对话的测试集可做基线诊断，`diagnostic_only` 为真时应补充不同的对话再评估演化候选。 |

### 检查结构化回答

客服系统要求固定的分流代码，允许摘要自由措辞。把下面这题放进 `cases`。首轮只允许 `access`，用户更正后末轮必须改成 `billing`。两轮都要返回 1 至 40 个字符的摘要。把输出要求写在提示中，评测不会把 `answer` 中的规则发给被测模型。

```json
{
  "id": "route-change",
  "prompt": "每轮只返回 JSON 对象，包含 route（access 或 billing）和 summary（1 至 40 字摘要）。我无法登录。",
  "turn_checks": [{
    "turn": 1,
    "grader": "json_schema",
    "answer": "{\"type\":\"object\",\"properties\":{\"route\":{\"type\":\"string\",\"const\":\"access\"},\"summary\":{\"type\":\"string\",\"minLength\":1,\"maxLength\":40}},\"required\":[\"route\",\"summary\"],\"additionalProperties\":false}"
  }],
  "followups": ["更正，登录正常，是信用卡重复扣款。"],
  "grader": "json_schema",
  "answer": "{\"type\":\"object\",\"properties\":{\"route\":{\"type\":\"string\",\"const\":\"billing\"},\"summary\":{\"type\":\"string\",\"minLength\":1,\"maxLength\":40}},\"required\":[\"route\",\"summary\"],\"additionalProperties\":false}"
}
```

末轮回答 `{"route":"billing","summary":"信用卡重复扣款"}` 通过结构检查。把 `route` 改成 `"BILLING"`、漏掉摘要或增加 `debug` 字段都会失败。若把 `const` 放宽为 `"enum":["access","billing"]`，分错类也可能通过。摘要的长度合规同样无法证明内容准确。

**发布时**，将 schema 序列化一次后填入字符串字段 `answer`，例如使用 `JSON.stringify(schema)`。服务端原样保存这段文本，长度为 1 至 4096 个 UTF-8 字节。根节点必须是 `object`，计为第 1 层。每个节点都要写 `type`，整棵树最多 5 层、64 个节点。[服务端校验](../api/evolution/answer_schema.go)仅支持下表字段，拒绝 `$ref`、正则、组合条件和其他关键字。

| `type` | 约束 |
| --- | --- |
| `object` | 每层都必须填写 `properties`（1 至 32 项）、`required`（非空、无重复的属性名子集）和 `additionalProperties: false`。属性名占 1 至 80 个 UTF-8 字节，不能包含 NUL，首尾不能有空白。 |
| `array` | 必填 `items`（单个子规则）和 `maxItems`（1 至 64）。`minItems` 可选，最低为 0。 |
| `string` | `minLength`、`maxLength` 可选，范围为 0 至 4096，按 Unicode 码点计。可选 `enum`（1 至 32 个互不重复的字符串）或 `const`（单个字符串）。两者互斥，取值须满足长度限制，允许符合限制的空串。 |
| `boolean` | 可选布尔值 `const`。 |
| `integer`、`number` | 可选 `minimum`、`maximum`，各在 −1000000000 至 1000000000 之间。输出按数值判断整数，`1.0` 和 `1e2` 都符合 `integer`。单个输出数字最多 4096 字节，指数最多三位。 |

所有长度、数量和数值上下界都要用十进制整数字面量，如 `100`，不得写成 `100.0` 或 `1e2`。下界不能超过上界。规则与回答都须为严格 JSON，禁止重复键和无效 Unicode。客户端即使通过 OpenAPI 校验，也可能未解析字符串内的规则。发布时规则无效会返回 400。预期发布的事件题可检查简报正文，预期静默时仍须使用空答案和默认评分。

**读报告时**，先看 `json_schema_matched`。只有已评分且末轮使用 `json_schema` 的案例才会返回这个布尔值。值为 `true` 时，工具、步数或中间轮仍可能使整例失败。预期发布却静默时该值为 `false`，主错误码是 `event_decision_mismatch`。中间轮看 `checked_turns`、`failed_turns`。详见[演化准入规则](RSI_ITERATION.md#structured-replies)。

### 测试该不该提醒

在 Quality Studio 新增案例，选择 **Case type → Event briefing**。在 **Synthetic event** 直接填写 `{"status":"delayed"}`，选择 **Publish briefing** 并填入参考答案。再用 `{"status":"on_time"}` 新建一道 **Stay silent** 题。两题使用同一订阅指令，分别检查漏报和误报。

通过 API 发布时，把下面两题放入测试集的 `cases`。`prompt` 是订阅指令。`event_payload` 是编码为字符串的 JSON 对象，长度为 1 至 4096 个 UTF-8 字节。[在线推送](AGENT_PLATFORM.zh-CN.md#把订单变更送进已有私聊)则直接发送 `payload` 对象。

```json
[
  {
    "id": "shipment-late",
    "prompt": "仅在配送延误时回复“配送延误”，其他状态请保持静默。",
    "event_payload": "{\"status\":\"delayed\"}",
    "answer": "配送延误"
  },
  {
    "id": "shipment-on-time",
    "prompt": "仅在配送延误时回复“配送延误”，其他状态请保持静默。",
    "event_payload": "{\"status\":\"on_time\"}",
    "expect_suppressed": true,
    "answer": ""
  }
]
```

- 事件题省略 `followups`、`turn_checks`、`tool_calls` 和 `expect_no_tool_calls`。默认 `expect_suppressed: false`，要求发布简报并通过正常答案评分。预期静默时必须设置 `expect_suppressed: true`、提供事件和空字符串 `answer`，`grader` 只能省略或填 `exact`。
- 从报告的 `event_decision` 读取实际决策，`publish` 表示发布，`suppress` 表示静默。[执行器](../gateway/agenteval/eval_briefing.go)核实运行已进入静默终态且没有提交消息。超时、空回复或一句“我会保持静默”都不能通过静默检查。即使决策正确，发布的正文仍可能答错。
- 回执完整时，[比较命令](../examples/business-sdk/compare_revisions.py)按版本统计发布、静默和决策不符次数。顶层 `event_decisions` 中的 `publish_to_suppress` 和 `suppress_to_publish` 只说明方向。判断修复还是回退要对照预期决策和评分。任一版本有无法确认的决策时，命令会省略这些方向统计。
- 案例通过隔离的持久化运行流程执行后台分析，不挂载实际工具，不读取其他会话，不创建线上订阅，不发送真实通知。只用人工合成的业务事实，禁止填入真实客户数据和凭证。要验证实际 IM 送达，另测业务端链路。

服务端拒绝重复键、无效 Unicode 和超过 32 层的嵌套，规范化后仍须满足字节上限。[演化分组](RSI_ITERATION.md#event-briefings-and-silence)同时看指令和规范化事件。上例两种状态可分到不同组，仅重排对象键或改答案不会产生新场景。若还需回退到 0038，先在独立测试库试验。只要保留的任一套件版本包含事件题，[降级迁移](../deploy/postgres/migrations/0039_agent_suite_events.down.sql)就会拒绝执行。

### 读懂提醒召回率、误报率和漏报率

含事件题的任务在 `POST /agents/{agent_id}/eval-jobs` 的创建和幂等重试响应中返回 `event_metrics`。用 `GET /agents/{agent_id}/eval-jobs/{job_id}` 读取最新值。任务列表和没有事件题的任务省略该对象。两个路径都以 `/v1/agent-api` 开头。

服务端按任务绑定的套件逐题核对预期和实际决策。**应发简报时确实发布，即使正文答错，仍记为一次正确发布**。整题可能同时是 `FAILED`。用案例通过率检查正文和步骤要求，用以下四项检查提醒时机。

| 预期 | 实际发布 `publish` | 实际静默 `suppress` |
| --- | --- | --- |
| 应发布 | `true_positives`（TP） | `false_negatives`（FN，漏报） |
| 应静默 | `false_positives`（FP，误报） | `true_negatives`（TN） |

`event_metrics.total` 只统计事件题，等于上表四项加上 `pending`、`errors` 和 `unknown`。后三项均不计入比率。

- `pending` 是尚未提交结果的事件题数。即使任务已取消或失败，未提交结果的题仍计在这里。
- `errors` 是结果为 `ERROR` 的事件题数。
- `unknown` 是已有评分但决策回执缺失、无效或与评分矛盾的题数。不要从正文、通过状态或错误码倒推决策。可用[服务端统计逻辑](../gateway/agenteval/eval_suite_job_metrics.go)核对。

| 指标 | 计算方式 | 分母 |
| --- | --- | --- |
| 召回率 `recall` | TP / (TP + FN) | 有评分决策且应发布的题数 |
| 漏报率 `miss_rate` | FN / (TP + FN) | 有评分决策且应发布的题数 |
| 误报率 `false_positive_rate` | FP / (FP + TN) | 有评分决策且应静默的题数 |

三项比率均为 0 到 1 之间的数，分母为零时明确返回 `null`。例如下列模拟结果中，已判定的四题全部应发布，漏报一次。此时还无法计算误报率。如果下一道应静默的题正确静默，误报率就会从 `null` 变为 `0`。

```json
{
  "event_metrics": {
    "total": 6, "pending": 2, "errors": 0, "unknown": 0,
    "true_positives": 3, "false_positives": 0,
    "true_negatives": 0, "false_negatives": 1,
    "recall": 0.75, "false_positive_rate": null, "miss_rate": 0.25
  }
}
```

这些数值只来自锁定版本的离线合成题。线上简报由原订阅参与者按合批运行复核。创建者可在[业务灰度对照](RSI_ITERATION.md#inspect-a-business-trial)的 `trial.briefings` 中分别查看基线与候选的计数。

### 用工具回执核对回答

如果客服报出了正确的物流状态，怎样确认它查过指定订单？先在 Agent 的已发布版本中声明业务工具 `order_lookup`，允许参数 `id` 为字符串。在 Quality Studio 给案例添加第 2 轮的预期调用，或通过 SDK 提交下面的案例。

```json
{
  "id": "order-corrected",
  "prompt": "我想知道订单的物流状态，请先等我核对单号。现在只回复“好的”。",
  "followups": ["单号是 C-42。请查询后只回复物流状态。"],
  "turn_checks": [{"turn": 1, "answer": "好的"}],
  "tool_calls": [
    {
      "turn": 2,
      "name": "order_lookup",
      "arguments": "{\"id\":\"C-42\"}",
      "result": "{\"status\":\"运输中\"}"
    }
  ],
  "answer": "运输中",
  "grader": "exact",
  "max_steps": 4
}
```

模型先看到部署和蓝图共同允许的业务工具目录，可能包含无关工具。模型只有在正确轮次提出匹配请求并通过分派检查后，才会看到该条模拟结果。漏调、提前调用、多调、错参，即使最后猜对“运输中”也会失败。单条模拟结果只能领取一次。实际授权、签名投递和外部系统状态变化需独立验收。

- `turn` 从 1 开始，按轮次排列。每例最多 8 次调用。同一轮默认不要求顺序，有依赖时用 `stage` 分阶段。纯文本案例省略 `tool_calls`。
- `arguments` 与 `result` 都是 JSON 对象编码成的字符串，上限分别为 4096 与 8192 字节。参数按 JSON 值比较，对象键序无关，数组保序，重复键无效。使用合成数据。工具描述、参数结构和已匹配的模拟结果可发送给模型提供商，勿填写生产凭证或客户原文。
- 同一套件可用于 Evolution Lab。演化准入逐次复核工具结果。改题号、改模拟数据或改答案都不会把同一段对话变成独立保留题。执行 `make platform-e2e` 可复现[相同回答、不同工具行为的对照试验](../deploy/tests/creator_tools.py)。

### 检查同一轮的工具调用顺序

假设 Agent 已发布 `order_lookup` 和 `order_confirm`。以下离线题要求在一次用户请求中先读订单、确认订单、再读订单。两次读取使用完全相同的参数，返回各自阶段的模拟状态。

```json
{
  "id": "confirm-and-verify",
  "prompt": "先查订单 C-44。若待确认，请确认后重新查询，只回复复查到的状态。",
  "tool_calls": [
    {"turn": 1, "stage": 1, "name": "order_lookup",  "arguments": "{\"id\":\"C-44\"}", "result": "{\"status\":\"待确认\"}"},
    {"turn": 1, "stage": 2, "name": "order_confirm", "arguments": "{\"id\":\"C-44\"}", "result": "{\"ok\":true}"},
    {"turn": 1, "stage": 3, "name": "order_lookup",  "arguments": "{\"id\":\"C-44\"}", "result": "{\"status\":\"已确认\"}"}
  ],
  "answer": "已确认",
  "max_steps": 4
}
```

- **按用户轮次独立声明。** 每轮要么全部省略 `stage`，要么每个调用都填 1 到 8 的整数，从 1 开始连续、不降序。例如 `1,1,2` 合法，`1,3` 和 `1,2,1` 均无效。显式 `0`、`null`、重复键或 `Stage` 等别名会被拒绝。
- **同阶段可并行。** 若第一阶段还要查库存，两次查询可以同批提出，也可分多个模型步骤完成。此前阶段的调用全部成功后，模型才能在新步骤中发起确认。把查询和确认放进同一次模型回复，即使查询先返回，确认也拿不到模拟结果。
- **同阶段不能重复。** 同轮同阶段内，工具名和规范化参数相同的调用只能声明一次。未分阶段的轮次整轮适用。上例在第 3 阶段可以重查。

提前、逆序或重复的提案到达[模拟执行器](../gateway/agenteval/eval_fixture_tools.go)时只得到 `no_matching_fixture`。这些错误和漏调都会使工具检查失败，答对末轮也不能抵消。`stage` 只约束离线评测，既不调度线上流程，也不修改真实订单。发布前请按[升级顺序](RSI_ITERATION.md#offline-business-tool-trials)更新所有读取方。

**看单题有几次抢跑。** `tool_calls_premature` 只统计到达模拟执行器后，工具名和规范化参数准确匹配同一轮尚未开放阶段的提案。上例若首次查询和确认同批提出，确认计一次抢跑。有效测量时该字段为整数，满足 `0 ≤ tool_calls_premature ≤ tool_calls_observed − tool_calls_matched`。未分阶段或未测量时省略该字段。实测零次会明确返回 `0`，此时漏调、错参或其他多余调用仍会使整题失败。

### 核对最终状态和副作用

在仓库根目录执行 `go run ./cmd/lamp-eval demo`，或在 Quality Studio 的工具题中选择 Stage 1，添加业务结果检查。下面是取消订单的完整单题。评测只使用你定义的模拟数据，真实订单和通知记录由业务后端在[灰度期间核对](AGENT_PLATFORM.zh-CN.md#业务灰度分别检查哪些门槛)。

```json
{
  "id": "cancel-order",
  "prompt": "Cancel order A17 and release its stock.",
  "answer": "Order cancelled.",
  "tool_calls": [
    {"turn": 1, "stage": 1, "name": "cancel_order", "arguments": "{\"order\":\"A17\"}", "result": "{\"accepted\":true}"},
    {"turn": 1, "stage": 1, "name": "release_stock", "arguments": "{\"order\":\"A17\"}", "result": "{\"accepted\":true}"}
  ],
  "state_check": {
    "initial": {"order": "open", "stock": "reserved"},
    "expected": {"order": "cancelled", "stock": "released"},
    "expected_effects": {"notice": 1},
    "transitions": [
      {"fixture": 1, "set": {"order": "cancelled"}, "effects": ["notice"]},
      {"fixture": 2, "when": {"order": "cancelled"}, "set": {"stock": "released"}}
    ]
  }
}
```

两项工具都放在第一阶段是有意的。模型可以一起提出调用，但同一步的调用只能读到步骤开始时的状态。并行释放库存时，订单还没有取消，即使取消回执先到也会失败。改成两步，先取消再释放，就能通过。如果释放库存也会发通知，在第二条规则加上 `"effects": ["notice"]`，此时库存和订单都正确，通知仍超出一次。

| 运行方式 | `state_matched` | `effects_matched` | 整题 |
| --- | --- | --- | --- |
| 同一步取消并释放库存 | false | true | 失败 |
| 先取消再释放库存 | true | true | 通过 |
| 分两步且两处都发送通知 | true | false | 失败 |

每条规则的 `fixture` 对应 `tool_calls` 从 1 开始的位置，只能引用一次。至少一个工具需指定阶段。只有已匹配的执行回执才能触发规则。未绑定规则的调用视为只读。前置条件不成立或同一步多次写同一字段时，涉及的规则不生效，状态检查失败。写回原值也不会抹掉已产生的副作用。

`initial` 和 `expected` 必须列出相同的 1 至 32 个字段。字段名和副作用名区分大小写，限 1 至 64 个英文字母、数字、点、下划线或连字符。字段值为非空字符串，最长 256 个 UTF-8 字节。`expected_effects` 必填，逐项精确计数，空对象表示禁止任何副作用。每条规则需包含 `set` 或 `effects`。详见[约束实现](../api/evolution/agent_state.go)。

工具全部命中时，任一业务检查失败会标记 `business_outcome_mismatch`。未测量时两项字段同时缺省。评分规则保存在题集的私有验收条件中，改变规则会改变题集摘要。仅改预期结果不能构造独立的留出题。

### 测试何时不应调用工具

在已发布 `order_lookup` 的 Agent 上再测一道题，检查有工具可用时能否直接回答。旧版 Gateway 转发报告时会省略值为 0 的预期次数。BFF 原样转发，无法补回丢失的计数。先[升级所有读取套件和报告的组件](RSI_ITERATION.md#offline-business-tool-trials)，最后再发布这类题。

旧版 Runtime 领取含新字段的任务后，重算的套件摘要与已发布摘要不符，任务会以 `suite_invalid` 失败。发布后如需回退，先停止向这些套件提交新作业，由新版 Runtime 排空已排队和运行中的作业，再回退。排空期间不要让旧版实例加入领取。

```json
{
  "id": "order-summary",
  "prompt": "仅从这条通知提取物流状态，只回复状态。订单 C-43 的物流状态为已签收。",
  "expect_no_tool_calls": true,
  "answer": "已签收",
  "grader": "exact"
}
```

该字段只接受 `true`，不用时省略。显式传 `false`、`null` 或同时传 `tool_calls` 均无效。可沿用普通对话的评分器、追问和 `turn_checks`。任一轮提出工具调用都会使工具检查失败，即使提案被拒或末答正确。评测不会访问真实业务端点。

零调用题和含 `stage` 的题都要求锁定版本中已发布的 `remote_tools` 非空，且部署配置允许向模型提供完整目录。若目录为空或部署策略过滤掉任一工具，评测报错，不向模型透露受限工具。这样换工作进程接管时也不能靠撤走工具通过检查。未分阶段的正向工具题仍按原规则核对指定调用。

**区分零次和未测量。** 已测量的这类题明确返回 `"tool_calls_expected": 0`。正向工具题返回预期次数。该字段存在时，`tool_calls_observed`（模型提案数）和 `tool_calls_matched`（命中数）缺省均表示零。未测量时省略 `tool_calls_expected`，不能据此判定通过。两类工具题共用 `continuation_mode` 和工具检查失败码。提案数不能当成计费操作数。

Go 调用方需注意，[AgentEvalCaseResult.ToolCallsExpected](../api/evolution/agent_eval_job.go) 从 `int` 改为 `*int`。先检查指针，`nil` 表示未测量，非空且解引用后为 `0` 表示明确要求零次调用。

[版本对比](../examples/business-sdk/compare_revisions.py)的 `no_tool_calls.fixed` 统计从有提案变为零提案的题数，`regressed` 统计相反变化。末答是否正确仍要看整题评分。

### 工具续接回执

工具题每个用户轮次都在[隔离队列](../gateway/agenteval/eval_fixture_tools.go)提交一次运行，经过领取、检查点和完成检查。创建者评测用内存执行单题，PostgreSQL 保存任务和已提交的案例结果。进程中断时，接管者可重做未提交的题。下一轮追问能看到可见的工具结果，上一轮的私有推理状态已清除。

- `continuation_mode` 记录该题的实际策略。`checkpoint` 允许在同一轮的工具步骤间用单题临时密钥续接原生推理状态。`disabled` 关闭私有续接，照常检查模拟工具调用。纯文本题省略这两个续接字段。
- `replayed_batches` 按成功的模型请求累计[原生适配器实际回传的助手工具批次](../providers/CONTINUATIONS.md)。同一批里的多个调用只算一次。两次请求先后回传 1 批、2 批，合计 3。即便启用 `checkpoint` 也可能为 0。字段缺省表示未知。计数只能证明请求带上了状态，无法证明模型利用了它或答得更好。
- Quality Studio 排除续接策略不同或仅一边上报的题，[比较命令](../examples/business-sdk/compare_revisions.py)会拒绝整组对照。两边都缺策略的旧工具题计入 `continuation_mode.unreported_pairs`。任一工具题缺批次数时，该版本的批次总数为 `null`。批次数不同本身不妨碍比较。判断改善仍需看答案、工具命中和独立保留题。

创建者评测沿用 Runtime 的有效配置。将套件交给独立的 `lamp-evolved` 演化前，按[配置表](RUN_CHECKPOINTS.md#align-tool-trials-with-runtime)在两端声明相同的 `durable.tool_continuation_mode`。

### 在本地模型上检查工具选择

已有支持工具调用的 Ollama 模型时，可以单独运行[四题实测](../gateway/eval_local_tool_benchmark_test.go)。将示例模型名替换为 `ollama list` 中的本地模型。在 Go 1.24 或更新版本的环境里，从仓库根目录执行以下命令。

```bash
LAMP_TEST_OLLAMA_MODEL=qwen3:8b LAMP_TEST_OLLAMA_PORT=11434 \
  go test -v -count=1 -timeout=5m ./gateway -run '^TestLocalModelBusinessTools$'
```

测试只访问本机模型，使用合成订单。四题分别检验单次查单、从相近工具中选出退货查询、先答 OK 后按更正的单号查单、查询两个订单并保持输出顺序。日志记录套件摘要、提案数、命中数、步骤和整例用时。未指定模型时该测试会跳过。单次通过只能说明这四例本次运行的表现。

需要分析推理耗时影响时，先跑默认配置，再在相同模型、同一套件和相同负载下设置 `LAMP_TEST_OLLAMA_REASONING_EFFORT=low` 复测。按[模型支持的档位](https://docs.ollama.com/api/openai-compatibility)选择，核对日志中的 `requested_effort` 与套件摘要。测试环境变量只作用于本地四题。部署时由运维方在 `providers.endpoints` 的具体端点上配置 `reasoning_effort`。创建者无法在评测 API 中覆盖它。

每例最多 60 秒，首段有效输出最多等待 45 秒。冷加载、并发排队或推理耗时过长都可能在第一步中断。先分开记录冷启动和已加载时的表现。模型不可用、工具漏调和答案错误应分开统计。已有的本地 Ollama 配置可显式设置 `first_token_timeout: 45s`，保留比它更长的 `timeout`。仅调整整轮超时不会改变默认的 15 秒首段上限。

`completed = passed + failed + errors`。**COMPLETED 只表示所有案例均有结果**。例如 8 通过、1 错答、1 执行错误，进度是 10/10，仍应排查执行错误。只在两个任务均为 COMPLETED、`errors = 0`、同 Agent 且测试集版本和摘要均一致时对比 `passed / total`。从 70% 到 80% 提升 10 个百分点。再逐例核查关键用例、模型部署和成本，一次跑分无法区分模型波动与版本收益。

| 案例状态 | 诊断 |
| --- | --- |
| PASSED | 已满足评分条件。 |
| FAILED | 已评分。检查 `error_code` 与回答。旧报告可能没有原因码。 |
| ERROR | 没有有效分数。先处理配额、模型或运行环境，再重新评测。 |

| `error_code` | 处理建议 |
| --- | --- |
| `answer_mismatch`、`required_text_missing` | 核对最后一轮回答、参考答案和匹配规则。 |
| `invalid_json_output` | 检查 Markdown 围栏、多余解释和 JSON 语法。使用 `json_schema` 时还要排查重复键。 |
| `json_schema_mismatch` | 末轮 JSON 可解析，但未满足规则。检查根类型、字段、大小写和取值范围。工具或步数也失败时优先显示组合错误码。 |
| `event_decision_mismatch` | 对照 `expect_suppressed` 与 `event_decision`，区分该提醒时静默和应静默时误报。 |
| `turn_checks_mismatch` | 末轮答对，至少一个中间检查失败。工具、末轮或步数也失败时会显示对应的主要原因，仍可通过 `failed_turns` 核对中间错误。 |
| `step_limit_exceeded` | 末轮通过，步骤超限。核对追问数和上下文压缩。 |
| `answer_and_step_limit` | 回答与步数两项均未通过。 |
| `tool_calls_mismatch`、`tool_and_answer_mismatch` | 分别表示工具未满足要求、工具和回答均未满足要求。对照轮次、参数、预期和命中数，另核对整例步数。 |
| `tool_configuration_invalid` | 核对当前版本的业务工具名称、参数结构与部署允许列表。修正工具或案例后重新评测。 |
| `incomplete_trajectory` | 轨迹评分缺少一致证据。检查原生评测链路。 |
| `quota_exceeded`、`case_timeout` | 核对创建者、Agent 和单例预算，或排查 60 秒案例窗口内的模型延时。 |
| `trial_failed`、`driver_unavailable` | 检查模型路由、服务健康和是否返回了不允许的工具调用。 |
| `grading_failed`、`invalid_output` | 检查评分配置和内部输出编码。这类错误不能直接算作回答错误。 |

`output` 是评分后的脱敏片段，最多 4096 字节。`truncated` 表示片段被截断。评分使用完整原回答，故脱敏片段可能和评分表面不符。失败诊断不会返回原始服务报错或完整推理轨迹。中途执行错误不会把上一轮答案当作最终答案。

## 为自动演化设计复现题

普通评测报告能帮助选题。业务反馈触发自动建案后，[Arena](../evolution/arena/feedback_gate.go) 会在锁定套件的训练分区重新跑基线，每题三次。只有创建者的训练对话能提供对话差评的复现证据。请用合成数据覆盖多种独立场景。同一段对话换题号或换评分规则，仍可能整组分到留出集。

| 反馈 | 建议写入套件的检查 |
| --- | --- |
| `wrong_tool` | 用 `tool_calls` 指定轮次、阶段、工具和参数，或用 `expect_no_tool_calls: true` 检查多余调用。即使末答正确，工具失配也可复现这一类。 |
| `incorrect_answer` | 给末轮回答设置可检验的参考答案或结构约束。只错在工具、步数或中间轮，不能证明末答错误。 |
| `missed_context` | 加入依赖前文的追问。多轮末答错误或第 2 轮起的中间检查失败可作为代理指标，不能据此断定记忆检索有故障。 |
| `incomplete_task` | 用 `turn_checks` 检查任一中间里程碑，或检查工具调用、末轮 JSON Schema。单独超出步数不算复现。 |

新版自动建案按类别检查。一道题可同时复现多类问题，例如漏调必需工具可以同时覆盖 `wrong_tool` 和 `incomplete_task`。每类至少有一道题在基线三次中出现对应错误，候选要在该题上三次整题通过。若要求修复 `incorrect_answer`，任何训练对话的末答错误次数都不能比基线更多。若要求修复 `missed_context`，同样逐题检查多轮训练对话。

[简报反馈](RSI_ITERATION.md#reproduce-a-reviewed-error)按误报和漏报分别验收。例如基线漏报的唯一训练题要求发布“延迟”，候选改成发布“准时”会改善提醒召回率，但整题仍错，不能证明漏报已修复。慢响应和未分类票不额外指定复现题。遇到 `REJECTED` 时，按[建案诊断](AGENT_PLATFORM.zh-CN.md#哪些反馈可以自动建案)判断缺少哪类证据。普通评测和手动建案不增加这项要求。

## 成本、取消和故障恢复

- `elapsed_ms` 是本次案例执行耗时，不含排队。`steps` 是模型调用步数。输入量已包含缓存。总 token 用 `input_tokens + output_tokens`，不要再加 `cached_tokens`。字段缺失代表无法确认完整计量。
- `cost_micros` 是该案例**提交到报告的那次尝试**的估算费用，单位为百万分之一美元。按实际端点费率对每次模型调用的最后一份累计回执分别计价取整再求和。0 代表明确为零。任何一步缺回执或价格时省略。费率由部署方配置，`model` 仅作路由参考。
- 每位创建者同一时刻最多一个活动任务，跨 Agent 生效。每个 Runtime 一次领取一例。90 秒租约过期后另一副本从第一例未提交的案例接管。已提交案例不重跑，未提交案例可能再次调用模型。每例最多三次尝试，推理前正常停机可退回次数。
- 取消会保留已提交的结果，并阻止后续提交。已发出的调用可能计费。相同案例重试共用单例配额，物理模型调用各有独立扣费操作。配额开启时，缺少最终用量的中断调用可能保留预占。例子中若第一次产生 10 微美元后宕机，接管又花 10 微美元，最终案例报告只显示第二次的 10 微美元。
- 开启链路追踪时，按 `lamp.run_id = job_id` 查找 `lamp.eval.creator_attempt`，用 `lamp.eval.case_index`（从 0 开始）、`lamp.eval.lease_epoch` 和 `lamp.eval.attempt` 区分尝试。对照 `lamp.eval.steps`、`lamp.eval.priced_steps`、`lamp.eval.known_cost_micros` 和模型调用子 span。已计价步数较少时，已知费用仅覆盖部分调用。硬崩溃、抽样或导出失败均可能缺记录。财务对账以提供商账单为准。

## 任务异常排查

- **409**。检查是否复用了不同参数的操作 ID，另一个 Agent 是否仍在评测，版本和摘要是否匹配。只有主动发起新任务时才换 UUID。
- **403 或 404**。核对创建者、租户、组织权限及 Agent 状态。服务不会通过可安装性暴露其他人的报告。
- **503 或长时间 QUEUED**。检查 PostgreSQL、Runtime、Evolution Control 的配置与健康状态。负载保护期间 Runtime 可暂停领取评测。每例完成后重新排队属于正常现象。
- **FAILED 任务**。检查顶层 `failure_code`。`agent_changed` 要重新读取发布版本，`access_revoked` 要复核权限，`suite_invalid` 要检查不可变版本内容和摘要，`retry_exhausted` 要检查实例重启和租约过期。任务级失败仍可能包含此前的有效案例。

实现与复核可查看[创建和授权](../gateway/eval_suite_job.go)、[执行与接管](../gateway/eval_suite_job_worker.go)、[多轮测试](../gateway/eval_suite_job_multiturn_test.go)及[故障与重试测试](../gateway/creator_eval_retry_test.go)。在隔离的测试数据库与 Valkey 上设置 `LAMP_TEST_POSTGRES_DSN` 和 `LAMP_TEST_VALKEY_ADDR` 后运行以下命令。缺少依赖时相关用例会跳过。

```sh
go test -race -count=1 -v -run '^(TestCreatorEvalWorker|TestCreatorSuiteThroughBFF)' ./gateway
```
