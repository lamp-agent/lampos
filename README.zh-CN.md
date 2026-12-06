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

**LampOS** 是一个面向生产环境、支持服务端分布式水平扩展、具备安全沙箱、实时音视频通话与有界自进化能力的企业级 **Personal Agent 操作系统**（Go + Next.js）。

市面上多数开源 Agent 框架仍停留在单机脚本或单进程事件循环阶段。**LampOS** 为每位用户提供持久化、多租户隔离的专属智能体（`Dot`）与专家蜂群（Swarm），底层由 **PostgreSQL 17 持久化租约状态机**、**Firecracker / gVisor 硬件级隔离沙箱**、**LiveKit WebRTC 全双工音视频通话**、**四层双时态知识图谱记忆** 与 **带统计学护栏的 RSI 2.0 自进化引擎** 驱动。

你可以从笔记本上的**单个二进制（`lampd`）** 60 秒起步，无需改写一行 Agent 代码即可无缝拆分为 **7 个无状态 Kubernetes 微服务** 水平扩展至数千租户。

---

## 界面与交互实景展示

前端采用 **Next.js 16 + React 19 + Tailwind CSS v4 + Lucide + Canvas 2D 实时音频频谱可视化** 与本地打包的 **Instrument Serif / Plus Jakarta Sans / JetBrains Mono** 字体栈，支持深浅色主题一键切换与 **`⌘K` 全局命令面板**，覆盖文字聊天、空间语音/视频通话、云电脑与本地 Edge、Agent Hub、Evolution Lab、Mission Control 与评测中心全流程独立页面：

<table>
  <tr>
    <td width="50%"><img src="docs/assets/ui-workbench.png" alt="LampOS Personal Dot 主工作台" /><br/><sub><strong>Personal Dot 主工作台</strong> · 极简编辑风聊天舞台、快捷任务启动卡与 ⌘K 命令面板</sub></td>
    <td width="50%"><img src="docs/assets/ui-voice-studio.png" alt="LampOS 音视频通话工作室" /><br/><sub><strong>Voice &amp; Video 通话工作室</strong> · 专属 LiveKit 全双工语音/视频/屏幕协作入口与免硬件演示预览</sub></td>
  </tr>
  <tr>
    <td width="50%"><img src="docs/assets/ui-voice-call.png" alt="LampOS 空间语音通话" /><br/><sub><strong>全双工空间语音通话</strong> · 60fps 48 频段声波光球、悬浮实时字幕与随时打断（Barge-In）</sub></td>
    <td width="50%"><img src="docs/assets/ui-video-call.png" alt="LampOS 视频通话与屏幕协作" /><br/><sub><strong>视频通话与屏幕 Co-Pilot</strong> · 16:9 实时屏幕/摄像头画布、Dot 画中画声波与毛玻璃控制栏</sub></td>
  </tr>
</table>

---

## 为什么选择 LampOS？

| 核心能力 | **LampOS** | OpenClaw / 本地助手 | LangGraph / CrewAI | Dify / Coze | OpenHands / 电脑操控 |
|---|:---:|:---:|:---:|:---:|:---:|
| **多租户服务端水平扩展** | **原生支持**（PG17 租约 + Valkey 集群 + 7 个 K8s 服务） | 单用户本地守护进程 | 仅编排框架 | 工作流平台 | 单会话容器 |
| **崩溃接管与零拷贝回滚** | **租约 Fencing 接管 + 会话 Fork / CAS 文件 Rewind** | 手动重启 | 仅检查点 | 基础重试 | 容器重启 |
| **硬隔离沙箱 + 过滤出网** | **Firecracker vsock + gVisor + Docker + Edge 本地读写执行** | 直接宿主机 Shell | 自行搭建 | 仅代码节点 | Docker 沙箱 |
| **全双工实时语音 / 视频通话** | **原生 LiveKit WebRTC（Opus+VP8）+ 中英文语义 EOU** | 外部插件 | 无 | 仅单向语音 | 无 |
| **认知级长期记忆** | **四层双时态知识图谱 + 2-Hop PPR + pgvector HNSW** | 本地 Markdown | 向量库 / KV | RAG 知识库 | 短上下文 |
| **有界自进化（RSI 2.0）** | **Seccomp 沙箱技能合成 + 帕累托 Arena + SPRT 灰度回滚** | 无 | 无 | 手动改 Prompt | 无 |
| **零信任安全与企业合规** | **IFC 污点追踪 + DEFCON 降级 + OIDC SSO + GDPR 擦除** | 宿主机信任 | 自行实现 | 仅 RBAC | 容器隔离 |
| **24/7 IM 渠道与开放协议** | **Telegram · Slack · Discord · 飞书 + MCP + A2A** | IM 插件 | 自行对接 | Webhook | GitHub / CLI |

---

## 60 秒极速启动

### 方式一：Docker Compose 一键拉起全栈（推荐）

自动拉起 PostgreSQL 17（`pgvector` + 29 个有序迁移）、Valkey 8、MinIO CAS、`lampd` 与 Next.js 工作台：

```bash
git clone https://github.com/lamp-agent/lampos.git
cd lampos
cp .env.example .env
# 在 .env 中填入你的 OPENAI_API_KEY、ANTHROPIC_API_KEY 或 GEMINI_API_KEY
docker compose up -d
```

打开浏览器访问 **[http://localhost:3000](http://localhost:3000)**，输入 handle `personal` 即可进入工作台。

> **可选扩展 Profile：** 追加 `--profile voice` 启动本地 LiveKit WebRTC SFU，`--profile tracing` 启动 Jaeger OTLP 链路追踪，或使用 `deploy/configs/lamp.ollama.yaml` 零 API Key 接入本地 Ollama GPU 模型。

### 方式二：交互式 CLI 一键初始化（`lampd init`）

一条命令自动生成 Ed25519 JWKS 密钥对、信封加密 KEK、`.env` 与通过校验的 `lamp.local.yaml`：

```bash
go run ./cmd/lampd init --provider anthropic   # 支持: openai | anthropic | gemini | ollama | loopback
go run ./cmd/lampd --config lamp.local.yaml --roles=all
```

### 方式三：零 Key 离线体验工作台（30 秒）

```bash
go run ./cmd/lampd --config deploy/configs/lamp.loopback.yaml --roles=all
# 另开终端（推荐 Node 24+）：
cd web && npm ci && npm run dev
```

---

## 分布式系统架构

<p align="center">
  <img src="docs/assets/lampos-architecture.svg" alt="LampOS 分布式系统架构图" width="100%" />
</p>

所有包层级依赖边界均由 CI 中的 [`internal/archtest`](internal/archtest/architecture_test.go) 强制门禁守护，详见 [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) 与 28 份架构决策记录（[`docs/adr/`](docs/adr/)）。

---

## 六大 SOTA 核心能力

1. **无状态水平扩展与硬隔离沙箱**：专注 PostgreSQL 17 + `pgvector` `halfvec(1536)` HNSW 索引（6,000 向量实测 `1.917 ms`）；MCP / Drill / Edge 节点发现与 Valkey Cluster 全部外置；Firecracker 1.18+ `vsock` + `SO_PEERCRED` 过滤出网与 gVisor `runsc` 实测通过；`lamp-edge` 支持受控 `--allow-write`（变更前影子快照）、`--allow-exec`（无 Shell + argv 摘要签名 + HITL 审批）与 `--allow-preview-ports`。
2. **原生多厂商协议栈与四层双时态认知记忆**：原生支持 Anthropic Messages（4 断点缓存 + 扩展思考）、Google Gemini（对话 + 1536 维嵌入）、OpenAI Responses API 与 Ollama/vLLM/DeepSeek/Qwen，配合智能模型路由器；记忆升级为 **4 KiB 核心记忆块 + 情节记忆 + 程序性技能记忆 + 双时态知识图谱（2-Hop PPR + HNSW RRF 融合 + 睡眠期整合）**。
3. **混合接地电脑操控与全双工 LiveKit WebRTC**：浏览器采用精简 AXTree（`@eN` 引用）+ Set-of-Mark 视觉标注，真实 CDP 穿透 Closed Shadow DOM 与 OOPIF iframe，并打通 X11 / AT-SPI 全桌面 GUI 与 OSWorld 适配；通话原生桥接 LiveKit SFU（Opus 音频 + VP8 视频帧），集成自适应噪声基底多特征 VAD、中英文语义轮次结束（EOU）判断与随时打断。
4. **有界自进化 RSI 2.0**：支持从 `USER_REWIND`、`USER_STEER_CORRECTION` 与 `HITL_ARGS_MODIFIED` 挖掘反事实用例，自动合成经静态 AST Linter + Linux namespace/`libseccomp` 断网验证器检验的可执行 Python 技能；引入 **25% 隐藏 Holdout 防过拟合切分**、四维帕累托前沿与 **Newcombe-Wilson 95% CI + Always-Valid SPRT 鞅统计灰度自动回滚**，叠加在线快循环 Reflexion 纠错。
5. **企业级 IAM、个人 OAuth 凭证库与 24/7 IM 渠道**：内置 OIDC PKCE/JWKS SSO、组织/工作区 RBAC、信封加密的个人 OAuth 凭证库（模型永远看不到原始 Refresh Token），原生支持 **Telegram、Slack、Discord、飞书（Feishu）** 签名 Webhook 接入与可靠 Outbox 回复。
6. **云原生一键交付**：内置多阶段 Dockerfile、生产级 **Helm v3 Chart**（`deploy/helm/lampos/`，含 HPA、PDB、Prometheus ServiceMonitor、Grafana 仪表盘 JSON）以及 OpenTelemetry + Langfuse 全链路追踪瀑布流。

---

## 实测 Benchmarks 与 `Chaos-AgentBench`

完整评测方法、原始数据与复现命令见 **[`docs/BENCHMARKS.md`](docs/BENCHMARKS.md)**：

| 评测维度 | 实测结果 | 测试环境 |
|---|---|---|
| **真实本地大模型端到端实测（`qwen3.8:27b`）** | **`5 / 5 PASS`** · 热启动 TTFT **`530.5 ms`** · 前缀缓存命中率高达 **`94.7%`** · 真实自主多步工具链调用（`plan_write` → `plan_update`） | 真实 `lampd` + `lampos-sdk` + RTX 4090 Ollama |
| **混沌与韧性隔离演练（`lamp-eval drill`）** | **`21 / 21 PASS`** · IFC 决策与审计同步 **`2.265 ms`** · 影子流量 `0` 污染 · `DEFCON 2 → 0` 自动降级恢复 | 确定性本地混沌演练套件 |
| **pgvector HNSW 向量索引召回** | **`1.917 ms`**（`Index Scan using memories_embedding_hnsw_idx`） | PostgreSQL 17.12 + pgvector 0.8.7（`halfvec(1536)`） |
| **Firecracker MicroVM 过滤出网** | **PASS（`6.99 s`）** 冷启动 + 白名单放行 + 非白名单阻断 | Linux KVM + Firecracker 1.18.0 + Jailer + `vsock` |
| **标准评测适配回归（`make eval-smoke`）** | **`100%` 门禁通过**（`lamp-personal-bench` 9 赛道 + `GAIA` / `Tau-Bench` / `LongMemEval` / `OSWorld` / `SWE-bench`） | CI 确定性回归门禁 |
| **内置五大官方专家基准（`baseline-check`）** | **`23 / 23 PASS`**（深度研究、交叉核验、代码审查、行程规划、数据分析） | 冻结语料库 + SHA-256 摘要校验 |

---

## 官方 SDK 与 6 大可运行示例

零第三方运行时依赖的官方 SDK（已通过真实 `lampd` SSE 协议实测验证）：
- **TypeScript SDK**：[`sdk/typescript/`](sdk/typescript/)（`@lampos/sdk`）
- **Python SDK**：[`sdk/python/`](sdk/python/)（`lampos-sdk`）
- **6 个开箱即用示例**：[`examples/`](examples/)（流式对话、崩溃接管续传、多专家蜂群、本地 Edge 编程、Telegram/飞书机器人、自定义扩展插件）

---

## 生产 Kubernetes 部署

```bash
helm upgrade --install lampos ./deploy/helm/lampos \
  --namespace lampos --create-namespace \
  -f ./deploy/helm/lampos/values-production.yaml
```

更多运维资料请查阅 [生产就绪检查表](docs/PRODUCTION_READINESS_CHECKLIST.md) 与 [故障与降级手册](docs/RUNBOOK_INCIDENT_AND_DEGRADATION.md)。

---

## 开源协议

本项目基于 **[Apache License 2.0](LICENSE)** 开源，欢迎提交 Issue、PR 或 Star 支持！
