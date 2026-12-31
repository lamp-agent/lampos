<p align="center">
  <img src="docs/assets/lampos-banner.svg" alt="LampOS — 企业级分布式自进化 Personal Agent 操作系统" width="100%" />
</p>

<p align="center">
  <a href="README.md">English</a> ·
  <a href="README.zh-CN.md"><strong>简体中文</strong></a> ·
  <a href="docs/ARCHITECTURE.md">架构文档</a> ·
  <a href="docs/BENCHMARKS.md">评测报告</a> ·
  <a href="examples/">示例集合</a>
</p>

<p align="center">
  <a href="https://github.com/lamp-agent/lampos/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/lamp-agent/lampos/ci.yml?branch=main&label=CI&style=flat-square" alt="CI Status"/></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-Apache_2.0-2bb87f?style=flat-square" alt="Apache 2.0 License"/></a>
  <img src="https://img.shields.io/badge/Go-1.24+-00ADD8?style=flat-square&logo=go&logoColor=white" alt="Go 1.24+"/>
  <img src="https://img.shields.io/badge/Next.js-16-000000?style=flat-square&logo=nextdotjs&logoColor=white" alt="Next.js 16"/>
  <img src="https://img.shields.io/badge/PostgreSQL-17_+_pgvector-336791?style=flat-square&logo=postgresql&logoColor=white" alt="PostgreSQL 17 + pgvector"/>
  <img src="https://img.shields.io/badge/Kubernetes-Helm_v3-326CE5?style=flat-square&logo=kubernetes&logoColor=white" alt="Helm v3"/>
</p>

---

**LampOS 是一个面向开发者的 Agent 平台。** 创建者可以发布 Agent、编写多轮评测、比较候选版本，再让小部分业务会话试用通过评测的版本。业务服务端通过 Agent API 调用，自己维护用户看到的 IM 消息和交互样式。

**Lumi** 是随项目提供的个人伴侣应用。它通过同一套 Agent API 对话，使用自己的消息账本，并支持把创建者发布的普通伴侣设为首页。一个 `lampd` 进程可以在笔记本上组合运行服务，生产环境可以按角色独立部署。

## 订单取消了，库存释放了吗？

下载仓库后，用浏览器打开[订单取消演示](examples/order-demo/index.html)，切换场景就能查看工具回执、库存和通知记录。也可以安装 Go 后在仓库根目录运行下面的命令。两种方式都无需 API 密钥和数据库。

```sh
go run ./cmd/lamp-eval demo
```

三次回答都是“订单已取消”，两次工具调用也都匹配。第一组仍占用库存，第二组正确完成，第三组重复发送通知。[评分器](eval/graders/business_state.go)根据固定的模拟回执，分别核对最终状态和副作用次数。你可以[编写自己的验收题](docs/CREATOR_EVAL.md#核对最终状态和副作用)，再让[业务后端在灰度期间上报真实结果](docs/AGENT_PLATFORM.zh-CN.md#业务灰度分别检查哪些门槛)。

## 从创建到第一次改进

1. [启动持久化工作台](#启动持久化工作台)。Windows 个人启动器会自动拉起评测服务；普通 Compose 需设置 `LAMP_EMBED_EVOLUTION=1`。通过 `lampd init` 接入 OpenAI、Anthropic、Gemini 或本地 Ollama 即可开展真实推理评测。
2. 打开 **Agent Hub** 创建 Agent，选择客服分类示例。在 **Quality Studio** 发布配套测例，查看每题的输出、失败原因、推理步数和用量。
3. 通过 **Business apps** 为自己的后端建立授权。按[业务示例](examples/business-sdk/README.md)传入用户、业务会话和消息 ID，重试时复用原 ID。
4. 在 **Evolution Lab** 启用建议模式，检查训练与保留集结果，再决定是否试用候选。只有一组独立对话时仅诊断基线。

**Agent 会不会还没查库存就确认订单？** 用[分阶段工具评测](docs/CREATOR_EVAL.md#检查同一轮的工具调用顺序)离线验证。把查库存和查报价都设为 `stage: 1`，确认订单设为 `stage: 2`。如果模型没等两项结果就提出确认请求，即使最终回答正确，整题也会失败。

[平台接入与验收](docs/AGENT_PLATFORM.zh-CN.md) · [独立业务服务端](examples/business-server/README.md) · [工具调用评测](docs/CREATOR_EVAL.md#用工具回执核对回答) · [注册 Lumi 和评测集](examples/lumi/README.md) · [SDK 与接口](sdk/README.md) · [升级现有数据库](docs/UPGRADE_0045.md) · [SDK 兼容性](docs/SDK_COMPATIBILITY.md)

---

## 第一次使用 Lumi

下图来自本地 Chrome。登录、空对话和语音通话按需加载 Three.js 场景并支持暂停动效，对话与文档编辑区保持静止，展示实际交互界面与内置通话预览效果。

<table>
  <tr>
    <td width="50%"><img src="docs/assets/ui-login.png" alt="进入工作区" /><br/><sub>进入工作区</sub></td>
    <td width="50%"><img src="docs/assets/ui-workbench.png" alt="准备离线演示" /><br/><sub>准备离线演示</sub></td>
  </tr>
  <tr>
    <td width="50%"><img src="docs/assets/ui-choice.png" alt="选择发布对象" /><br/><sub>选择发布对象</sub></td>
    <td width="50%"><img src="docs/assets/ui-canvas.png" alt="编辑生成的画布" /><br/><sub>编辑生成的画布</sub></td>
  </tr>
  <tr>
    <td width="50%"><img src="docs/assets/ui-voice-studio.png" alt="选择共享方式" /><br/><sub>选择共享方式</sub></td>
    <td width="50%"><img src="docs/assets/ui-voice-call.png" alt="预览通话与字幕" /><br/><sub>预览通话与字幕</sub></td>
  </tr>
</table>

---

## 用 Lumi 做什么

| 入口 | 用法 |
| --- | --- |
| **Memory Studio** | 编辑核心个人档案，通过中英双语混合检索与重排查找事实和流程，探索关联图谱，并为记忆挂载可验证的多模态证据锚点（`document_page`、`image_region`、`audio_video_span`、`artifact_chunk`）。 |
| **Connections Hub** | 通过 OAuth 关联个人账号。授权后，Lumi 可以用个人 SaaS 工具查 Gmail 邮件、建 Google 日历日程、在 GitHub 或 Linear 提工单，也可以给 Notion 页面添一段笔记。 |
| **Outbound MCP Hub** | 在 **Connections → Plugins & MCP** 按类别浏览 MCP 服务，查看传输方式和所需环境变量，再为自己的账号安装。 |
| **自动化与全局主动审批收件箱** | 设置一次性提醒、周期任务和事件聚合触发，在跨会话统一 `/v1/inbox` 收件箱中集中审批带规范 SHA-256 `action_hash` 的后台行动提案，一键转为前台运行。 |
| **语义审批（HITL）** | 在工作台核对工具操作、目标账号标签与结构化草案后再批准、修改或拒绝，也可直接在 Telegram、Slack 或飞书卡片内完成确认。 |
| **Agent Hub** | 点击 **Import SKILL.md**，上传 OpenClaw 或 Claude 技能的 Markdown 文件，或粘贴正文，预览后导入。命令行用法为 `lampd import-skill ./my-skill --out ./skills`。 |
| **Voice & Video Studio** | Gemini Live 通过 WebSocket 接收音频、摄像头画面或共享屏幕帧，实时返回语音。本地语音栈用 Ollama 对话、Whisper 转写、Piper 或 MOSS-TTS 合成语音，通过兼容 OpenAI 的接口连接。[本地语音栈配置](deploy/configs/lamp.voice-local.yaml) |
| **消息渠道** | 通过 Meta Cloud API 接入 WhatsApp，或用带签名的 Webhook 接收入站邮件。Lumi 在原聊天或邮件会话中回复。[渠道配置示例](deploy/configs/lamp.production.example.yaml) |
| **可安装的工作台（PWA）** | 在支持的浏览器中安装 LampOS，即可从独立窗口打开。Service Worker 缓存公开的应用资源，对话和账号请求始终走网络。 |

---

## 启动持久化工作台

**已有数据库？** 先备份，按 [0045 升级指南](docs/UPGRADE_0045.md) 执行迁移。完成 Gateway、Runtime 和 Scheduler 的全量升级后再启用日历准备时间提案和 GitHub Actions 失败提醒。用[订单账本示例](examples/order-ledger/README.md)检查回执丢失后退款、库存和通知是否正确。

装好本机 Docker 和 Compose 2.24+ 后，Windows 用户可双击仓库根目录的 [LampOS.cmd](LampOS.cmd)，其他系统可执行 `pwsh -File ./LampOS.ps1 -Interactive`。默认启动独立的持久化演示。首次登录与本地 Ollama 配置见[个人版指南](docs/PERSONAL.md)。

进入演示工作区后，点击 **Prepare demo**，发送 `/demo launch`，选择 **Team pilot** 并提交。打开画布，编辑并保存第 2 版。模型使用固定脚本，计划、选择、任务与画布保存都走真实接口。其他普通输入会原样回显。

Compose 默认启动三个容器。`postgres` 运行带 pgvector 的 PostgreSQL 17，`lampd` 运行服务端，`web` 提供工作台。API 和网页端口仅在本机回环地址开放。备份时请同时保留数据库卷和应用卷，后者保存身份密钥、媒体、产物和技能。

可选的 `cluster` 配置会启动 Valkey 和 MinIO 并初始化存储桶。要让 `lampd` 使用它们，请配置 `object_storage`，并通过 Compose 覆盖文件传入存储凭据和 `LAMP_VALKEY_URL`。

```bash
git clone https://github.com/lamp-agent/lampos.git
cd lampos
cp .env.example .env
# 在 .env 填写 OPENAI_API_KEY，或设 LAMP_DEMO_MODE=1 使用无密钥、确定性演示回复
docker compose up -d --build --wait
docker compose exec lampd sed -n 's/^LAMP_PERSONAL_BOOTSTRAP_TOKEN=//p' /app/var/identity/.env
```

打开[工作台](http://127.0.0.1:3000)，使用账号 `personal`，在 **Add bootstrap token** 中粘贴上一步生成的私密一次性登录票据。若自行设置了 `LAMP_PERSONAL_BOOTSTRAP_TOKEN`，请用自己设置的值。需要再次登录时，在 `.env` 中设置至少 32 字节的新随机票据，再执行 `docker compose up -d --wait`。升级时请保留应用身份数据卷。

- 使用本地 Ollama 时，关闭演示模式，将 `LAMP_CONFIG_FILE` 设为 `./deploy/configs/lamp.ollama.yaml`，确保容器能访问配置指定的模型。
- 选择其他模型时，可在全新目录中用 Go 1.24+ 执行 `go run ./cmd/lampd init --provider anthropic`，跳过复制 `.env.example` 的步骤。命令会生成相互独立的签名和加密密钥、`.env`、用于持久化的 `lamp.compose.yaml` 和仅使用内存的 `lamp.local.yaml`。在 `.env` 填写对应的 API Key 后启动 Compose，使用文件里的登录票据。另支持 `gemini`、`openai`、`ollama` 和 `loopback`。
- Compose 会在空数据卷中自动按序应用迁移。已有数据库请先备份并应用待执行[迁移](deploy/postgres/migrations/)，扩展窗口升级支持 `N-1 / N` 滚动兼容（`0045–0045`），检查点兼容见[检查点升级指南](docs/RUN_CHECKPOINTS.md)。
- 可选的 `voice`、`tracing`、`search` Profile 仅按需编排对应外围服务，启用时在部署配置中填入服务端点与凭据即可。

### 无 Docker 的本地界面演示

```bash
go run ./cmd/lampd --config deploy/configs/lamp.loopback.yaml --roles=all
# 另开终端，推荐 Node 24
cd web && npm ci && npm run dev
```

该配置仅允许回环访问，输入本地账号即可进入，Agent 历史保留在内存中。需要重启恢复时请用 Compose。

---

## 分布式系统架构

<p align="center">
  <img src="docs/assets/lampos-architecture.svg" alt="LampOS 分布式系统架构图" width="100%" />
</p>

CI 通过 [`internal/archtest`](internal/archtest/architecture_test.go) 强制守护包依赖边界与代码行数内聚度预算（`harness/store/{contracts,admission,memstore,pgstore}`、`harness/{compaction,builtins}` 及 `gateway/{connectors,authn,agenteval,calls,internalrpc}`），完整契约见[架构总览](docs/ARCHITECTURE.md)与[架构决策记录](docs/adr/)。

---

## 执行路径与边界

| 领域 | 当前实现 |
| --- | --- |
| 调度与长程运行 | PostgreSQL 托管租约、检查点与无固定连接占用的 `session_write_fences` 写入栅栏；`AppendRunEvents` 增量合批 + Valkey 水位线扇出提供低延迟流式推送；运行时原生集成回合内工作记忆压缩、确定性 Plan 完成度校验器（`VERIFIED` 门禁）与 `depends_on` 拓扑 Swarm DAG。 |
| 推理与智能路由 | [Anthropic、OpenAI Responses 和 Gemini](providers/CONTINUATIONS.md) 支持工具循环原生状态续接，结合中英双语复杂度感知与健康度遥测自愈路由。 |
| 记忆与多模态证据 | [混合双语检索](harness/memory/README.md) 融合 `pgvector` HNSW、CJK/EN 词元切分、图谱 PPR、可选 Cross-Encoder 重排与多模态证据锚点（`document_page` / `image_region` / `audio_video_span` / `artifact_chunk`）；遗忘操作在同一事务内原子关闭派生与引用。 |
| 外部服务 | [MCP](harness/mcp/README.md) 按权限复用连接。[个人报告](docs/CONNECTOR_EVENTS.md) 支持 GitHub Issues 签名事件和两种固定的 Google 只读快照。后台模型无法自行选择账号或向这些服务执行写操作。 |
| 通话与电脑 | [一对一通话](docs/adr/0005-unified-realtime-voice-video-and-barge-in.md)支持 WebSocket 和 LiveKit，浏览器缺少 VP8 时可采样 JPEG。[云电脑与本地工作区](computer/README.md)需要单独配置。 |
| 自进化 | [离线候选](docs/adr/0019-bounded-rsi-skill-crystallization-and-canary-arena.md)必须通过目标用例和固定评测。创建者可启动配对试验，晋级条件不变。未取得独立执行证据的脚本和浏览器流程不能通过该路径晋级。 |

---

## 实测基准与 `Chaos-AgentBench`

[完整评测报告](docs/BENCHMARKS.md)记录了每一项基准的模型版本、软硬件环境与仓库内一键复现命令。

| 评测维度 | 实测结果 | 测试环境 |
|---|---|---|
| [模型路由评审](docs/ROUTE_REVIEW.zh-CN.md) | 对照任务通过率、每个完成任务的费用和 p95 延迟。示例中总通过次数从 7 增至 8，但有一次原先通过的任务退化，候选被拦下。 | 本地合成报告，不切换线上流量 |
| [长程任务](docs/LONG_HORIZON.md) | 20、50、100 步的任务在中途交接后，脚本读到的指定记录从 0/2 提至 2/2。每次任务只写入一次进度。 | 固定种子，三种提问方式，上下文估算上限 2,048 token |
| [单 Agent 与多 Agent](docs/SWARM_COMPARISON.md) | 两组都完成 36/36 次发货决策。单 Agent 用了 81 个模型步骤，协作组用了 324 个。 | 同一决策脚本、预算和订单记录 |
| **六项可选的真实模型场景** | 检查任务计划、委派、审批、记忆、信息流和会话分支。可用 `go test -run "^TestScenario" ./internal/evalhost` 在本地核对回执。 | [场景说明](docs/BENCHMARKS.md) |
| **真实本地大模型端到端实测（`qwen3.8:27b`）** | **`5 / 5 PASS`** · 热启动 TTFT **`530.5 ms`** · 前缀缓存命中率高达 **`94.7%`** · 真实自主多步工具链调用（`plan_write` → `plan_update`） | 真实 `lampd` + `lampos-sdk` + RTX 4090 Ollama |
| **水平扩展与流式增量合批** | **`64` 并发会话写入**仅用 `6` 连接池（`0` 长连接固定占用）· **`100 -> 5` PG 事务写入（降低 `95%`）** · **`2.73 ms`** Valkey SSE 唤醒 | PostgreSQL 17.12 + Valkey 8.1.3 |
| **混沌与韧性隔离演练（`lamp-eval drill`）** | **`21 / 21 PASS`** · IFC 决策与审计同步 **`3.121 ms`** · 影子流量 `0` 污染 · `DEFCON 2 → 0` 自动降级恢复 | 隔离混沌与韧性演练套件 |
| **pgvector HNSW 向量索引召回** | **`1.917 ms`**（`Index Scan using memories_embedding_hnsw_idx`） | PostgreSQL 17.12 + pgvector 0.8.7（`halfvec(1536)`） |
| **Firecracker MicroVM 过滤出网** | **PASS（`6.99 s`）** 冷启动 + 白名单放行 + 非白名单阻断 | Linux KVM + Firecracker 1.18.0 + Jailer + `vsock` |
| **标准评测基准回归（`make eval-smoke`）** | **100% PASS**（`lamp-personal-bench` 9 赛道 + `GAIA` / `Tau-Bench` / `LongMemEval` / `OSWorld` / `SWE-bench`） | CI 回归门禁套件 |
| **内置五大官方专家基准（`baseline-check`）** | **`23 / 23 PASS`**（深度研究、交叉核验、代码审查、行程规划、数据分析） | 五大官方专家评测集 |

---

## 官方 SDK 与可运行示例

零第三方运行时依赖的官方 SDK（已通过真实 `lampd` SSE 协议实测验证）：
- **TypeScript SDK**：[`sdk/typescript/`](sdk/typescript/)（`@lampos/sdk`）
- **Python SDK**：[`sdk/python/`](sdk/python/)（`lampos-sdk`）
- [发布、评测、业务调用和反馈](examples/business-sdk/creator_loop.py) · [用 SDK 注册 Lumi](examples/lumi/register.py)
- [更多示例](examples/)涵盖流式对话、崩溃接管、专家协作、本地 Edge 编程、消息渠道及自定义插件。

---

## 生产 Kubernetes 部署

网关、运行时和实时通信服务共用 `lampos` 镜像。Helm 分别通过 `--roles gateway`、`--roles harness` 和 `--roles realtime` 启动三个角色。分离部署需要共享的 Valkey 和对象存储。

请先按 [Helm 部署指南](deploy/helm/lampos/README.md) 准备数据库、分角色凭据、TLS、ServiceMonitor CRD 与两份配置文件。推荐使用 GitHub Release 中与镜像配套的 Chart 包，或指定已发布的镜像版本。

集群无法访问 GHCR 时，可将同一版本的[五个 OCI 离线镜像包](deploy/OFFLINE_IMAGES.md)导入内部仓库。先校验文件，再使用 `release.json` 里的多架构镜像摘要固定部署版本。

```bash
helm upgrade --install lampos ./deploy/helm/lampos \
  --namespace lampos --create-namespace \
  -f ./deploy/helm/lampos/values-production.yaml \
  --set-string global.imageTag="${LAMP_IMAGE_TAG:?set a published image version}"
```

更多运维资料请查阅 [生产就绪检查表](docs/PRODUCTION_READINESS_CHECKLIST.md) 与 [故障与降级手册](docs/RUNBOOK_INCIDENT_AND_DEGRADATION.md)。

---

## 开源协议

本项目基于 **[Apache License 2.0](LICENSE)** 开源，欢迎提交 Issue、PR 或 Star 支持！
