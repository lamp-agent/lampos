# LampOS 升级复评

> 本文记录 0034 阶段的历史评审。当前平台接入、业务灰度和 Lumi 边界见[平台指南](AGENT_PLATFORM.zh-CN.md)。现有数据库按 [0040 升级手册](UPGRADE_0040.md) 操作。

对照基线为 `3281357dc44a`。本次验收的是采用数据库版本 0034 的工作树。评判标准是用户能否完成任务、工作进程接管后结果是否仍可信、边界能否用测试重复验证。下文把本次实测、实现上限和下一轮目标分开。

**我的判断是工程交付与产品完整度有明显跃升，模型能力的代差仍未被证明。** 最有分量的改进是同一组产品动作可以跨服务、跨重启复验。首次使用能留下真实可编辑的文档，后台报告有固定来源和权限边界，工具循环可以带着厂商签发的状态跨工作进程恢复。要对外宣称 SOTA，仍需公开、同模型同成本的长任务对照实验。

[首次登录](assets/ui-login.png) · [发布计划](assets/ui-workbench.png) · [用户选择](assets/ui-choice.png) · [编辑画布](assets/ui-canvas.png) · [语音](assets/ui-voice-call.png) · [屏幕共享预览](assets/ui-video-call.png)

## 第一次使用有什么变化

基线的输入框邀请用户自由提问，离线模型只会回显，难以看到真实的任务能力。现在[空会话](../web/components/workbench/Thread.tsx)可以直接准备一份发布计划。用户发送 `/demo launch`、选择 **Team pilot**、在画布改稿保存。[演示模型](../providers/loopback_demo.go)只负责按固定步骤提议工具，授权、提问、提交计划、生成文档和版本冲突检查都走真实服务。这样能验证交互与恢复，不能计作模型完成开放任务。

[Three.js 场景](../web/components/lumi/field.ts)用自定义着色器和粒子表现 Lumi，在[通话中](../web/components/call-overlay/CallControls.tsx)响应聆听、思考、说话等状态。进入正文后让出阅读空间。场景离屏或页面隐藏时停绘，支持[暂停、减少动态效果和静态后备](../web/components/lumi/LumiField.tsx)。[浏览器验收](../web/tests/lumi-browser.cjs)覆盖这些可见交互与移动布局。尚无真实低端手机的耗电、GPU 帧耗时和新用户转化率数据。

## 第一轮的核心问题

| 原问题 | 本轮实现与可复验依据 | 仍有边界 |
| --- | --- | --- |
| 持久化启动参数互斥 | [Quickstart](../deploy/configs/lamp.quickstart.yaml) 移除冲突配置。[启动器](../LampOS.ps1) 固定个人实例的回环端口。[完整演练](../deploy/tests/personal_launcher.py) 走一次性登录、计划、选项、画布 v2、重建、停启、换票和原文读回。 | 个人持久化仍需 Docker、PG、Valkey 和 MinIO。首建耗时取决于镜像和编译缓存。没有测出五分钟安装承诺。 |
| 副本共用错误的并发上限 | [领取逻辑](../harness/store/postgres_run_worker.go) 区分本地并发、租户预算和可选全局上限。[直连预算](../pkg/pgpool/locks.go) 约束锁池，池借用超时可释放租约重排。[压测](../gateway/dispatch_scale_test.go) 以 8 个进程内实例、4 租户占满 16 个直连槽，三轮共 288 个委派任务完成。 | 实验为单机 Loopback。未测多节点线性扩展，租户预算主要覆盖委派任务。长会话锁仍占直连。 |
| 删除事实后图召回复活 | [0031](../deploy/postgres/migrations/0031_memory_forget.up.sql) 将遗忘与更正分开。关闭关联边，按用户代际使旧排行、工具回执及 Weaver 计划失效。[回归](../gateway/memory_forget_test.go) 与[保留语义](../harness/memory/README.md)覆盖正常更正和遗忘。 | 单条遗忘保留原始会话、旧会话总结、独立档案、备份。账号级删除走独立流程。 |
| 双 SDK 漂移 | [共享契约](../sdk/contracts.json) 与 [Python、TypeScript 验收入口](../sdk/test_contracts.py) 校验 19 个契约样例，两个客户端各通过 6 项测试，包含真实本地 Gateway。 | 覆盖已实现的客户端接口。仍没有全 API 自动生成与全量兼容证明。 |
| 主动通知误报送达 | [渠道回调](../gateway/channels_http.go) 对不可投递的主动通知返回明确失败，按房间和运行校验。Telegram 本地替身先拒绝再重试。[渠道与事件说明](CONNECTOR_EVENTS.md)列出启用条件。 | 需显式启用，只发固定提醒。渠道接受请求与用户实际阅读是两种状态。 |
| 发布与滚动升级错位 | [交付契约](../deploy/tests/delivery_contracts.py) 与[七服务演练](../deploy/tests/split_delivery.py) 检查镜像、参数、入口、回调和指标。[检查点](../harness/engine/run_checkpoint.go) 允许 v1 可选顶层字段保真传递，对不兼容版本拒绝执行。 | Helm 渲染与真实容器验证均已完成。没有真实集群滚动发布证明。**数据库 0030 升 0034 必须先停写**，见[升级演练与回退约束](UPGRADE_0034.md)。 |

## 第二轮的五个主张

### 1. 工具间连续推理属于 P1

同意重要性。采用[运行私有检查点](../harness/engine/continuation.go)作为加密状态的载体，沿用同一事务、租约和清理时机。公开事件、记忆及 SDK 不需要携带私有块。[适配器](../providers/CONTINUATIONS.md)分别保留 Anthropic 签名块、OpenAI Responses 加密项及 Gemini 原始签名位置。跨供应商、模型、端点、绑定或工具批次变更时只使用公开投影与已确认回执。同一家厂商也不能任意互换。

[跨工作进程接管测试](../harness/engine/continuation_test.go)验证协议恢复。持久部署需要独立的 `LAMP_REASONING_KEYS`，缺少密钥时降级。尚未用真实付费模型证明对任务成功率、延迟或费用的净收益。

### 2. MCP 连接与授权属于 P1，扩大协议范围属于 P2

同意重做生命周期。原先每次开闭的是协议会话，无法单凭该事实推断每次 HTTP 都重新建立 TCP/TLS。现在[注册表](../harness/mcp/registry.go)有并行发现、按所有者隔离的有界复用、失效与代际检查。[OAuth](../gateway/mcp_oauth.go)支持受部署声明约束的 HTTPS 服务、PKCE 和委托账号。用户能在许可范围安装、重连和撤销。

我仍反对把开放式动态注册设为上线门槛。[出站 MCP 客户端](../harness/mcp/README.md)以工具为核心，尚未覆盖完整 Resources、Prompts、Sampling、Elicitation 和任意服务热接入。入站互操作能力另计。

### 3. 主动性需要事件源，后台权限必须先收窄

同意要补真实来源。原有 Scheduler 已有事件缓冲、合并与触发事务，缺口在外部接入及用户反馈。[GitHub](../gateway/connector_github.go)验签后向固定订阅提交最小字段。[定时读取](../gateway/connector_snapshot.go)只接受指定只读 Google 连接的未读计数或主日历未来 24 小时，授权、租约、触发器版本改变会中止。模型不能指定 URL、账号、查询或下一次请求。进程接管时允许重读。

[个人 Pulse](../harness/engine/pulse.go)从空对话窗口开始，标记外部来源，只开放本地静默操作，结果以纯文本进入[本会话收件箱](../web/components/workbench/PulseInbox.tsx)。普通用户回合另行授权。日程标题等获准字段会交给所选模型，切勿将云模型当作本地处理。现有手机版和桌面浏览器都能查看。未交付跨会话全局收件箱、Google 推送订阅自动续期或本地桌面信号采集。

### 4. 通话与记忆应分开验收

- **通话 P1**。[控制、音频与画面队列](../realtime/livekit_inbox.go)分开控制，音频限制到 400 毫秒，视频保留较新的帧，关键控制拥塞仍可终止通话。[Chromium 与真实 SFU](adr/0005-unified-realtime-voice-video-and-barge-in.md)验证 VP8、合成双向音频、重连和 JPEG 后备。未验证 iOS 真机。仍是一对一，缺少原生 H.264 解码和多说话人归属。单参与者限制本身不足以断言所有一对一 SIP 拓扑都不可能。
- **记忆 P1**。[图召回](../harness/memory/graph.go)加入别名和实体向量，[时间解析](../harness/engine/memory_calendar.go)支持中英文相对日期、IANA 时区与首次入队时间锚点，区分事实生效、记录和原话发生时间。真实 PG 接管验证了夏令时日界。旧实体向量逐步补齐。文档和音视频片段的长期证据索引仍需独立设计。

### 5. RSI 应先保证可证伪，再扩大可变范围

同意盲猜上限仍在。[变更器](../evolution/mutator/architect.go)仍以单次模型提案为主。[可编辑尾段](../evolution/mutator/guidance.go)允许替换、压缩或删除最多 4,096 字节的指导，不改原始前缀。[单用户配对试验](adr/0019-bounded-rsi-skill-crystallization-and-canary-arena.md)提供真实两组任务，可设置未决到期回滚。两组共享已授权文件、工具和记忆，不能视为独立总体样本。

[隔离执行](../internal/evolved/transform_linux.go)只为两种固定变换提供独立证据。任意脚本和真实网站仍受晋级限制。未开放自改权限、任意拓扑搜索或基于隐式反馈自动上线。

## 四个架构裁决

1. **PG 管正确性，Valkey 管唤醒。** 修正此前偏重 LISTEN 的建议。[ReadyBus](../scheduler/ready.go)默认双发旧 Pub/Sub 和有界 Streams，消息只含 `ready=1`。租约与漏信号补扫仍归 PG。[BFF](../app/projection_feed.go)按等价权限在单进程共享上游，55 个浏览器含 5 个慢读者复用一条订阅。尚未把 Delta 全部改成跨进程 Streams 分发。这样可以保留各层游标、撤权和断线恢复语义。
2. **个人版保留一套权威持久化实现。** 默认以启动器包装同一套 PG Compose，免密钥的本地演示能真实保存画布。纯内存模式只做快速体验，定时功能标明仅保存配置。暂不引入第三套数据库。
3. **个人授权与后台权限分开。** 个人可以选择服务和只读来源。外部输入只能形成报告或静默。任何外部写动作留给独立、明确授权的前台流程。业务应用保留其独立契约。
4. **可靠性之后投资四项差异化体验。** 按优先级选择可接管的连续推理、能回答“何时发生且为何记得”的记忆、能追溯到源事件的私有报告、可选择并编辑结果的协作工作台。用任务成功率、错误记忆复现率、无效提醒率、首次保存成果耗时衡量进展。

## 路线图与决策边界

| 优先级 | 本轮已做 | 下一道验收 |
| --- | --- | --- |
| P0 | 启动、遗忘、投递、检查点、协议和安装链路 | 用生产规模的授权副本演练停写、迁移、恢复和对账。验收需包含操作耗时、WAL 与可用连接余量。 |
| P1 | 连续推理、委派并发、连接预算、主动报告、MCP 复用、语音降级、时间查询 | 同模型同预算对比长任务成功率、重复副作用与成本。测试 1/2/4/8 个独立 Pod 的吞吐和 P95，覆盖故障接管、慢消费者和热点租户。 |
| P2 | 已打通配对试验、有限变换验证、浏览器入口 | 将跨实例投影、数据库 RLS 角色隔离试点、沙箱冷启动分位数、真实手机弱网、文件证据索引和订阅续期设为专项。 |
| P3 | 保留扩展边界 | 真实数据证明需要后再考虑多参与人会议、电话桥、原生伴侣端和更多策略搜索。 |

**明确暂缓五件事**。独立图数据库、为个人版另写 SQLite 引擎、按团队拆成多仓微服务、自研语音基础模型、让后台模型自由安装工具并自主外发。它们都不能直接修复当前最影响用户信任的链路。

**仍需负责人决策的取舍**

1. 根据首次安装到保存成果的转化率，决定是否承担原生桌面分发和依赖托管成本。
2. 根据多副本压测的数据库负载与尾延迟，决定何时启用跨进程 Delta 扇出。
3. 根据客户对日历字段的处理约束，决定是否提供仅允许本地模型的部署选项。

## 本轮验证记录

- 在 Ubuntu WSL 的独立源码副本运行 `go mod tidy`、`make build-all`、`go build ./...`、`go vet ./...`、`go test -race -count=1 -timeout=25m ./...`。132 个包报告通过。提供 PostgreSQL 17、Valkey 8、MinIO 和隔离 Arena。缺少专用硬件或真实供应商的可选项不算已验收。
- `make golden-paths`、`make evolution-e2e`、`make browser-workflow-e2e`、`make observability-e2e`、`make specialists-e2e`、`make eval-smoke` 通过。40 条原生样例与固定基线未见回退，5 类专家的参考切片通过 23/23。浏览器流程用了独立夹具。部分夹具没有初始化审计，不能据此确认生产审计收件。
- [浏览器脚本](../web/tests)覆盖真实本地 BFF 和模拟上游两类路径。Node 24 生产构建和类型检查通过。用 Chrome 验证移动布局、WebGL 不可用、减少动态效果、计划、画布、语音、记忆、审批、分支、评测等 18 份浏览器脚本。调用使用合成媒体。
- [持续交付检查](../.github/workflows/ci.yml)纳入双 SDK、Web、升级演练、Compose 与 Helm 交付契约。实际执行的是本地命令，未触发远程发布。生产 TLS、NetworkPolicy、真实第三方 OAuth、外部模型质量及跨机容灾仍待实测。
