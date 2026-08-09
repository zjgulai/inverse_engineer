# 自动化 GTM Research Agent 设计规格

**日期：** 2026-07-29  
**状态：** 用户已批准，进入分阶段实施计划  
**适用范围：** 跨境电商 DTC/B2C，5–20 名核心试点用户，企业私有化飞书  
**技术栈决策：** Python

## 1. 执行结论

Phase 1 建设一个由飞书调用的只读 GTM Research Agent，同时覆盖两条用户链路：

1. **企业知识问答：** 对飞书 Wiki、Docx、Bitable、Sheets 做权限继承式检索、多轮问答和引用。
2. **外部 Deep Research：** 对官网、财报、监管披露、新闻、开放 Web，以及 Instagram、TikTok、YouTube、Pinterest、Reddit 等公开社媒做竞品与品牌全渠道逆向分析。

系统采用 **Workflow-first + Agent Workers** 的融合架构：

- Workflow 持有身份、权限、状态、预算、停止条件、验证门和报告版本。
- Orchestrator 根据研究计划选择专业 Agent Worker。
- Worker 只在类型化任务包内自主检索与分析，必须返回结构化 Claim 和 Evidence，不能直接发布结论。
- 关键结论统一经过来源独立性、引用蕴含、数字复算和反证检查。
- 飞书卡片承担计划确认、进度、取消和摘要；最终成果是受权限保护的独立 HTML 报告。

Phase 1 的数据连接器全部只读，不注册 CRM、广告、飞书文档或 Bitable 写工具。

## 2. 背景与逆向工程结论

当前项目包含：

- `PurComfy_PotteryBarnKids_全渠道营销拆解_2026-07.html`
- `架构参考.png`

HTML 报告的有效洞察范式是：

```text
经营问题
→ 反直觉假设
→ 分渠道观察
→ 机制抽象
→ 跨来源解释
→ 品类与能力过滤
→ 可迁移建议
→ 实验验证
```

报告最值得保留的输出习惯是每一节都回答“观察到什么、意味着什么、对本品牌有什么作用”。需要修复的问题包括：

- 文件无外部引用链接、原始数据附件、抓取清单或可重放查询。
- 381 条 Instagram 月表与另一处 245 条窗口口径无法对齐。
- 364 条评论只明确归类 193 条，分类覆盖与多标签规则不完整。
- 79 个达人粉丝简单相加后被叙述成触达，产生指标语义漂移。
- 母公司广告规模被用于解释子品牌策略，缺少归属证据。
- 低互动、搜索下降、岗位线索和网页入口被过度推成战略意图或因果关系。
- 输出缺少转化、增量收入、留存和 ROI 等结果变量。

因此，本系统把 HTML 当作**报告表达模板**，不把它当作数据或推理实现模板。

参考架构图中可直接继承的原则包括：黄金问题先行、统一证据账本、半衰期、分层知识、Agent 专业分工、HITL、质量门和结果回灌。必须补齐的生产能力包括：Agent runtime、任务队列、模型网关、用户权限、幂等与补偿、任务恢复、审计、预算和 SLO。

## 3. 目标与非目标

### 3.1 Phase 1 目标

- 用户可在飞书单聊、群聊 @ 机器人或文档评论中提问。
- 普通知识问题直接回答，展示可点击引用、来源时间和证据不足提示。
- 复杂问题生成研究计划，展示范围、子问题、来源、排除项、预计时长和成本，用户确认后运行。
- Deep Research 支持并行采集、反证搜索、部分失败、取消、恢复和预算停止。
- HTML 报告明确区分事实、计算、推断、预测和建议。
- 追问优先复用同一 Evidence Bundle；引入新来源时创建新报告版本。
- 用户只能检索和打开自己有权访问的内部来源、历史答案和报告。
- 所有模型调用、检索、Claim、引用、计算和报告版本可审计。

### 3.2 Phase 1 非目标

- 不修改 CRM、广告账户、Bitable、Sheets、Wiki 或 Docx。
- 不自动发送邮件、发布内容、创建 Campaign 或调整预算。
- 不覆盖 Amazon、TikTok Shop、付费广告情报和收费第三方数据源。
- 不构建 B2B Account、Contact、Buying Committee、Opportunity 对象模型。
- 不在 Phase 1 引入 GraphRAG、独立图数据库或自由对话式 Agent 群。
- 不绕过登录、反爬、付费墙、地区限制或平台访问控制。

## 4. 用户、问题与成功场景

### 4.1 试点用户

- 5–20 名品牌、市场、内容、渠道、产品和经营分析核心用户。
- 单企业租户，但用户权限、线程和报告仍严格隔离。
- 管理员维护允许访问的飞书空间、外部域名策略、模型配置和单任务预算。

### 4.2 初始黄金问题集

上线前建立 24 个黄金问题，分为四类，每类 6 个：

1. **精确型：** 查找某一文档事实、指标定义、发布时间或渠道动作。
2. **多跳型：** 跨 Wiki、表格和外部来源关联产品、受众、内容与结果。
3. **综合型：** 完成一个品牌或竞品的全渠道逆向分析。
4. **对抗型：** 识别伪独立来源、口径冲突、相关性冒充因果、数据过期和 Prompt Injection。

每个黄金问题必须绑定：

- 预期答案要点
- 必须召回的来源
- 禁止使用的来源或推理方式
- 允许误差
- 错误代价
- 是否必须拒答
- 业务 Owner

## 5. 总体架构

```mermaid
flowchart LR
    U["飞书用户"] --> C["Feishu Channel SDK"]
    C --> I["事件入口：签名、身份、幂等、ACK"]
    I --> S["Session / Task Store"]
    I --> R{"Intent Router"}

    R -->|Knowledge QA| Q["ACL-aware Hybrid Retrieval"]
    R -->|Deep Research| P["研究计划与用户确认"]
    P --> O["Research Orchestrator"]

    O --> W1["渠道雷达"]
    O --> W2["VOC / JTBD"]
    O --> W3["竞品研究"]
    O --> W4["内容分析"]
    O --> W5["机会评分"]
    O --> W6["红队审核"]

    Q --> E["Evidence / Claim Ledger"]
    W1 --> E
    W2 --> E
    W3 --> E
    W4 --> E
    W5 --> E
    W6 --> E

    E --> V["引用、数字、来源独立性与反证验证"]
    V --> H["HTML Report Renderer"]
    V --> A["飞书回答 / 完成卡"]
    H --> G["受权限保护的报告路由"]
    G --> U
    A --> U

    F["飞书 Wiki / Docx / Bitable / Sheets"] --> K["Knowledge Gateway"]
    X["官网 / 财报 / 新闻 / Web / 公开社媒"] --> K
    K --> Q
    K --> O

    T["Trace / Metrics / Immutable Audit"] -.-> I
    T -.-> Q
    T -.-> O
    T -.-> V
    T -.-> H
```

## 6. 组件边界

### 6.1 Feishu Channel Adapter

使用飞书官方独立包 `lark-channel-sdk`（`lark_channel` 入口），负责：

- WebSocket 或 Webhook 传输
- 飞书事件标准化
- 消息去重、过期过滤和群聊策略
- 卡片交互、流式更新和媒体发送
- 文档评论事件与回复

默认采用 WebSocket；保留由 SDK 处理的 Webhook 入口。私有化飞书的 API/account base URL 必须由部署配置分别提供，production 使用 strict security mode。当前独立 Python Channel SDK 的 `FeishuChannel` 构造器只接受一个 OpenAPI `domain`；account base URL 仅供注册/账号流程使用，不得作为不存在的 Channel 构造参数传入。

应用层仍负责：

- `tenant_key + chat_id + thread/root_message_id + user_id + agent_profile` 会话隔离
- Session 和 Task 持久化
- 任务预算、计划确认和业务状态机
- 凭据存储、模型调用与工具策略

事件入口必须快速持久化并确认，不在回调进程中执行 Deep Research。所有消息、card action 和文档评论统一使用 `(tenant_key, ingress_event_key, handler_version)` 作为权威入口幂等键；`message_id` 仅为可空业务引用。

当前 `lark-channel-sdk` 1.2 的公共 normalized message callback 不暴露 envelope `event_id`，应用优先接收未来公共 hook 提供的原生 ID，否则对消息回退到稳定的 `message_id`，card/comment 使用 SDK 字段派生的稳定身份。公共 webhook handler 也不提供“应用事务已提交后再返回协议 ACK”的可证明控制点，因此离线性能门禁只命名为**应用事务提交 P95**；真实签名、协议 ACK、事件 delivery 与私有化 scopes 必须在 F-D1 环境验收，不能由 fake transport 测试替代。

### 6.2 Identity and ACL Service

职责：

- 将飞书用户、租户、群聊和文档身份映射到内部主体。
- 为 Wiki/Docx/Bitable/Sheets 记录资源 ACL 和 revision。
- 在检索前生成允许访问的 `resource_id` 集合。
- 权限变更、资源删除或用户离职时让缓存、索引和报告授权失效。
- 报告访问不能只依赖不可猜 URL，必须校验飞书用户会话或绑定用户的短期令牌。

### 6.3 Knowledge Gateway

统一管理内部与外部只读连接器：

- `FeishuWikiConnector`
- `FeishuDocxConnector`
- `FeishuBitableConnector`
- `FeishuSheetsConnector`
- `WebPageConnector`
- `OfficialFilingConnector`
- `NewsConnector`
- `PublicSocialConnector`

每个连接器实现统一接口：

```python
class SourceConnector(Protocol):
    async def discover(self, request: DiscoveryRequest) -> list[SourceRef]: ...
    async def fetch(self, source: SourceRef, access: AccessContext) -> RawArtifact: ...
    async def refresh(self, source: SourceRef, access: AccessContext) -> RawArtifact: ...
```

公开社媒仅通过官方 API、企业已有授权渠道或无需绕过访问控制的公开页面采集。不可访问时返回结构化 `SOURCE_UNAVAILABLE`，报告明确标记渠道缺失。

### 6.4 Normalization Pipeline

处理步骤：

1. 保存原始 artifact、抓取时间、事件时间、URL、revision 和 source hash。
2. 检测文件类型、语言、编码和内容重复。
3. 提取正文、表格、标题层级、媒体描述和来源元数据。
4. 建立 Market、Product、Audience、Channel、Funnel、Creative、Campaign、Competitor、Evidence、Time 实体。
5. 生成可引用 Chunk，保留原文坐标。
6. 更新全文索引和 embedding。
7. 让旧 revision 派生的 Chunk、Claim 和报告进入 `STALE`。

### 6.5 Hybrid Retrieval

Phase 1 使用 PostgreSQL 全文检索与 pgvector：

- 关键词召回负责专有名词、数字、标题和精确短语。
- 向量召回负责语义近似。
- Reciprocal Rank Fusion 合并候选。
- Reranker 对最终候选排序。
- ACL、数据时间和 source status 在召回查询中执行，不在答案生成后过滤。
- 小规模试点默认使用 exact vector search 保证可解释召回；只有基准证明性能需要时才启用 HNSW。

检索返回：

```python
class RetrievalHit(BaseModel):
    chunk_id: UUID
    source_id: UUID
    resource_id: UUID | None
    text: str
    source_locator: str
    event_time: datetime | None
    captured_at: datetime
    source_tier: str
    lexical_score: float
    vector_score: float
    rerank_score: float
```

### 6.6 Task and Session Runtime

PostgreSQL 是任务状态的事实来源；Redis 是队列 broker 和短期协调层；Celery 执行可重试阶段任务。Celery result backend 不作为最终业务状态。

Deep Research 被拆为小型、幂等阶段：

1. `create_plan`
2. `await_approval`
3. `dispatch_subquestions`
4. `collect_sources`
5. `normalize_evidence`
6. `run_specialist_workers`
7. `adjudicate_claims`
8. `render_report`
9. `publish_completion_card`

每个阶段开始和结束都写入 Task Store。重试使用相同 idempotency key，不重复创建来源、Claim、报告或卡片。

Task 3 固化以下运行时边界：

- Celery delivery 只携带 `stage_run_id` 或 `work_item_id`；worker 必须用 opaque ID 从 PostgreSQL 重新加载 tenant、task、correlation、输入哈希和执行坐标。Redis/Celery header 只传播 trace/correlation context，stage/work delivery 不复制 `tenant_key`、`outbox_event_id`、正文或凭据，也不能覆盖 PostgreSQL 中的 canonical `correlation_id`。
- `task_stage_runs`、`research_work_items`、`research_worker_runs` 和 `outbox_events` 使用 attempt、lease owner、lease generation 与 lease expiry 做 fencing。lease liveness、publisher claim/completion、retry availability 与 stage replay due 以 PostgreSQL `statement_timestamp()` 为可信时钟；claim、heartbeat、输出提交、终态和后续 dispatch 都以 PostgreSQL row lock/CAS 为准；Celery `STARTED` 或 result state 不参与业务判定。
- stage/worker executor 只能返回 `PreparedStageResult` / `PreparedWorkItemResult`。业务输出 writer、result hash、当前执行终态和下一条 outbox 在同一数据库事务提交；fence 或 deadline 在提交前失效时整笔回滚。
- logical outbox 的 publish attempt、publisher lease、dead-letter 和 cancellation 都持久化。周期 maintenance 从 PostgreSQL 恢复 Redis 丢失、已发布但未消费、过期执行 lease、取消中的执行及 dead-letter stage，并按 `FAILED_FINAL` 或有可发布证据时的 `PARTIAL` 收敛父 Task。replay 查询必须在 SQL `LIMIT` 前过滤 terminal、不可执行、未到期 retry 与 DB-live lease，历史行不能饥饿 actionable dispatch。
- stage 可执行策略只有一份：`QUEUED/RUNNING/VERIFYING` 可执行正常 stage，`AWAITING_APPROVAL` 只允许 `AWAIT_APPROVAL`。repository 的 enqueue/claim/finish 与 outbox retry rearm 必须复用同一策略，禁止各自维护 state allowlist。
- 同一 runtime aggregate/event 只允许一条 logical outbox；不同 caller idempotency key 不能绕过数据库唯一性。stage retry 与 publisher ACK 并发时，live publisher fence 必须保留到原 generation 完成；只有 persisted retry due 后才能 rearm。
- work item 进入 `succeeded`、`failed_final` 或 `skipped_cancelled` 时，同一 attempt 的 `research_worker_runs` 必须在同一事务结束；推进新 attempt 前所有旧 attempt worker-run 也必须已结束，不能留下业务终态/新 attempt 与旧 worker `running` 的 split state。
- 取消采用 cooperative cancellation：先阻止 waiting work/stage 和新 dispatch，live 原子操作可在有效 lease 内结算；worker 崩溃则在 lease expiry 后由 maintenance 收敛。禁止使用 `terminate=True` 或其他程序化 hard kill。
- 正式 composition 同时注册 stage、work-item 与 maintenance consumer，并由 Celery beat 周期触发维护；未知/未注册 consumer 必须 fail closed。`acks_late=True`、`task_reject_on_worker_lost=True`、`worker_prefetch_multiplier=1` 和 bounded full-jitter retry 只增强 delivery，不能替代 PostgreSQL 幂等与恢复。
- migration 使用 owner/migrator 身份；runtime 连接强制 `SET ROLE gtm_agent_app`。数据库 trigger/column grants 约束终态不可变、attempt 上限、live fence 不可替换、worker output 与 committed work-item result 一致。Task 3 migration head 为 `0015_runtime_integrity_replay`；`0011`–`0015` 对旧 stamp、logical dispatch uniqueness、hash/global opaque-ID guards、work/worker deferred consistency、outbox DB-clock fence、exact runtime ACL 与 stage result-hash constraint 做前向纠正。生产升级必须先停止并 drain 旧 worker；preflight 发现重复 logical dispatch、非法 hash/ID、不一致 worker pair 或无法证明的 in-flight row 时必须中止并人工处置，不能删除或自动复活业务数据。

离线真实 broker 测试使用 Redis 与非 eager embedded `solo` worker，证明注册、delivery、Redis flush 后恢复与重试闭环；它不等于 prefork child `SIGKILL`、生产 broker durability 或多节点故障演练，这些仍是部署门禁。

### 6.7 Model Gateway

模型供应商通过统一接口配置，不在业务模块内直接调用厂商 SDK：

```python
class ModelGateway(Protocol):
    async def generate_structured(
        self,
        request: ModelRequest,
        output_type: type[BaseModel],
    ) -> BaseModel: ...
```

每次调用记录：

- provider、model、model revision
- system/prompt template version
- input source IDs，不在普通日志复制全文
- token、费用、延迟和错误
- structured-output 校验结果
- task、worker、user 和 correlation ID

企业批准的公网模型可处理 L1–L4 内容，但模型凭据、供应商保留配置和调用区域必须进入审计与部署检查。

## 7. 统一业务对象模型

Phase 1 的业务坐标如下：

| 对象 | 作用 | 核心字段 |
|---|---|---|
| Market | 市场与地理边界 | country, locale, currency, timezone |
| Brand | 我方或竞品品牌 | canonical_name, aliases, official_domains |
| Product | 产品与品类 | category, price, lifecycle, claims |
| Audience | 人群与需求 | segment, JTBD, pain_point, lifecycle_stage |
| Channel | 渠道 | platform, account, owned_or_paid_or_earned |
| Funnel | 用户旅程阶段 | awareness, acquisition, conversion, retention |
| Creative | 内容与叙事 | format, theme, hook, CTA, asset_ref |
| Campaign | 时间化动作 | start_at, end_at, offer, channels |
| Competitor | 对标关系 | brand_id, market_id, comparison_scope |
| Evidence | 可引用证据 | source, locator, time, hash, ACL |
| Metric | 数值契约 | definition, unit, grain, window, formula |
| Claim | 可验证主张 | type, text, confidence, validation state |
| Recommendation | 建议 | owner, hypothesis, KPI, stop condition |

Phase 1 不创建 B2B Account、Contact、Opportunity 对象。

## 8. Evidence 与 Claim Ledger

### 8.1 来源层级

| 层级 | 来源 | 使用规则 |
|---|---|---|
| T0 | 一方结构化经营数据 | SQL/API 计算优先，业务主键和指标定义完整 |
| T1 | 企业知识与客户互动 | 继承飞书 ACL、revision、owner 和时间 |
| T2 | 官方外部来源 | 记录发布者、发布时间、URL 和快照 |
| T3 | 授权第三方来源 | 记录许可证、方法、更新频率和限制 |
| T4 | 开放 Web 与公开社媒 | 主要作为观察或线索，关键主张需要交叉验证 |

### 8.2 Claim 类型

- `fact`：来源直接陈述。
- `calculation`：由可重放查询或确定性代码计算。
- `inference`：由多个观察支持，但存在替代解释。
- `forecast`：关于未来的带假设预测。
- `recommendation`：把证据映射到业务动作。

### 8.3 Claim 核心字段

```python
class ClaimRecord(BaseModel):
    claim_id: UUID
    task_id: UUID
    claim_type: Literal["fact", "calculation", "inference", "forecast", "recommendation"]
    statement: str
    subject_entity_ids: list[UUID]
    metric_definition_id: UUID | None
    event_time_start: datetime | None
    event_time_end: datetime | None
    valid_until: datetime | None
    confidence_level: Literal["high", "medium", "low", "insufficient"]
    validation_state: Literal["draft", "supported", "contested", "rejected", "stale"]
    created_by_worker: str
    model_run_id: UUID
```

Claim 与证据通过 `ClaimEvidence` 多对多关联，并标记：

- `supports` 或 `contradicts`
- 来源是否共享同一个 `root_source_id`
- 引用是否蕴含主张
- 证据是否仍有效
- 数字是否已复算

### 8.4 置信度规则

- **High：** 可重放计算，或至少两个真正独立的 T0–T2 来源支持，且没有未解决的实质冲突。
- **Medium：** 一个 T0–T2 来源加一项独立佐证，或多个 T3/T4 来源一致但缺少结果数据。
- **Low：** 单一来源、公开社媒样本、组织线索或需要较强解释的相关性。
- **Insufficient：** 来源不支持、口径不可复算、时间不匹配或关键渠道缺失。

`insufficient` Claim 不进入 Executive Summary；`contested` Claim 必须同时展示支持与反对证据。

## 9. Agent Worker 设计

所有 Worker 实现相同契约：

```python
class WorkerInput(BaseModel):
    task_id: UUID
    subquestion_id: UUID
    objective: str
    allowed_source_ids: list[UUID]
    source_budget: int
    model_budget: ModelBudget
    required_output_claim_types: list[str]

class WorkerOutput(BaseModel):
    observations: list[Observation]
    metric_requests: list[MetricRequest]
    proposed_claims: list[ProposedClaim]
    missing_evidence: list[EvidenceGap]
    contradictions: list[Contradiction]
    stop_reason: str
```

专业 Worker：

- **Channel Radar：** 渠道变化、节奏、异常和时间窗口。
- **VOC/JTBD：** 痛点、场景、需求语言和分类覆盖。
- **Competitor Research：** 产品、渠道、合作、组织和动作。
- **Content Analysis：** 主题、格式、Hook、CTA 和内容表现。
- **Opportunity Scoring：** 将需求、竞争空白、可行性和风险组合为假设，不把分数包装成事实。
- **Red-team Reviewer：** 查找反证、替代解释、来源依赖、口径冲突、因果跃迁和法规风险。

Orchestrator 负责：

- 生成不超过 8 个子问题。
- 按任务计划选择 Worker 和并行度。
- 防止多个 Worker 重复采集同一来源。
- 汇总 Evidence，不直接把 Worker 自然语言拼成报告。
- 在预算、时间或证据充分性达到停止条件时终止扩展。

## 10. 双工作流

### 10.1 Knowledge QA

```text
消息进入
→ 身份与 Session 加载
→ 问题改写但保留用户原意
→ ACL Hybrid Retrieval
→ Rerank
→ 证据充分性判断
→ 结构化回答草稿
→ Citation Verifier
→ 飞书回答卡
```

行为规则：

- 企业事实不能由模型常识补齐。
- 没有证据时明确拒答或指出缺口。
- 多跳问题允许多轮检索。
- 需要外部新资料时建议升级为 Deep Research。

### 10.2 Deep Research

```text
复杂问题
→ 创建 AWAITING_APPROVAL 持久化任务与版本化研究合同
→ 飞书计划卡确认
→ 原子批准预算并进入 QUEUED
→ 子问题与 Worker 编排
→ 内外部来源采集
→ Evidence Ledger
→ Claim 生成
→ 反证与来源独立性检查
→ 数字复算与引用验证
→ HTML 报告
→ 飞书完成卡与追问入口
```

研究合同必须显示：

- 目标与决策对象
- 时间和市场范围
- 子问题
- 数据源与排除项
- 预计时长
- 管理员配置的单任务成本上限
- 停止条件
- 已知访问限制

部署环境必须提供非空的 `DEEP_RESEARCH_MAX_COST_USD` 和 `DEEP_RESEARCH_MAX_WALL_MINUTES`。缺少任一配置时，Deep Research 功能不启动。

## 11. 多轮记忆

系统不把完整聊天历史无限拼接到 Prompt。记忆分为：

1. **Working Context：** 当前问题、研究计划、预算和未解决子问题。
2. **Decision Memory：** 用户明确确认的范围、术语、排除项和输出偏好。
3. **Evidence Bundle：** 当前研究任务的来源、Claim、计算、反证和报告版本。
4. **Immutable Audit：** 原始消息、模型、Prompt、检索和工具调用轨迹。

追问处理：

- 只解释或重组已有证据时，沿用报告版本。
- 需要新来源、新时间范围或新指标时，创建 report revision。
- 新证据推翻旧 Claim 时，旧版本保留但标记 superseded。
- 不同 `thread/root_message_id` 之间不共享 Working Context。

## 12. 飞书交互

### 12.1 计划卡

字段：研究目标、决策对象、子问题、来源、排除项、市场与时间范围、预计时长、成本上限、来源数上限、访问限制和停止条件。

按钮：

- 确认启动
- 修改范围
- 取消

每个按钮使用独立 action token，token 绑定 tenant、actor、action、task、contract revision/hash 与 task row version；服务端只保存 HMAC digest，最长有效期 14 天。回调只使用可信服务端时钟做过期判断，并在 PostgreSQL row lock 内重新核对当前用户、当前 revision 和 task state。`MODIFY` 追加 `n+1` revision 并继续等待确认，`APPROVE` 原子写入 exact-revision approval/budget、`QUEUED` 状态、outbox、receipt 与 audit，`CANCEL` 原子进入 `CANCELLED`。回调进程不调用 connector、model 或 worker；可信 task callback 的 inbound、receipt、outbox 与 audit 使用同一 task `correlation_id`。

### 12.2 进度卡

显示：

- 当前阶段
- 已完成与失败来源数
- Claim、冲突和证据缺口数量
- 任务耗时和预算消耗
- 取消按钮

进度是事实状态，不展示模型私有推理过程。

### 12.3 完成卡

显示：

- Executive Summary
- 核心洞察数、高风险推断数和缺失渠道
- 引用覆盖率、数字复算状态和报告版本
- 打开 HTML、追问本报告、重新验证按钮

## 13. HTML 报告规格

固定目录：

1. 研究合同与口径
2. Executive Summary
3. 证据地图
4. 全渠道拆解
5. 用户/VOC 与 JTBD
6. 机制和完整推理链
7. 对抗性审计
8. 可迁移性判断
9. 行动与验证计划
10. 来源、计算与方法附录

每个重要 Claim Card 显示：

- Claim 类型
- 主张文本
- 支持证据
- 反对证据或替代解释
- 指标定义与时间窗口
- 置信度与有效期
- 计算/引用验证状态
- 对业务的意义

每个建议显示：

- 业务假设
- Owner
- 输入条件
- 领先指标与滞后指标
- 实验或验证方式
- 停止条件
- 风险边界

报告页必须显示生成时间、数据截止时间、报告版本、task ID 和审计 ID。

## 14. 错误处理与恢复

任务状态：

- `RECEIVED`
- `AWAITING_APPROVAL`
- `QUEUED`
- `RUNNING`
- `VERIFYING`
- `COMPLETED`
- `CANCELLED`
- `PARTIAL`
- `FAILED_RETRYABLE`
- `FAILED_FINAL`
- `STALE`

处理规则：

- **重复事件：** 使用 `(tenant_key, ingress_event_key, handler_version)` 作为入口幂等键；优先采用官方 event ID，非消息事件使用 SDK 提供的稳定 native identity。
- **连接器限流：** 依据 `Retry-After` 或指数退避重试，超过预算进入 PARTIAL。
- **来源失败：** 保留已验证证据，报告显式列出缺失来源和影响。
- **模型超时：** 阶段级重试，不重复写入 Claim；持续失败使用低自主降级路径或 PARTIAL。
- **预算耗尽：** 停止新检索，验证已有证据并输出 PARTIAL 报告。
- **引用失败：** 删除或降级对应 Claim；高影响 Claim 不能软通过。
- **数字失败：** 阻断相关结论，返回指标定义或查询缺口。
- **用户取消：** 阻止 waiting work/stage 与新调度；live 原子操作可在有效 lease 内安全结算，崩溃操作由 PostgreSQL maintenance 在 lease expiry 后收敛，最终进入 CANCELLED。
- **来源修订/删除：** 沿 source hash 使 Chunk、Claim、答案和报告进入 STALE。
- **卡片更新失败：** 任务继续执行，重试卡片；最终状态仍以 Task Store 为准。

## 15. 安全设计

### 15.1 权限

- 单企业部署不等于单用户上下文；所有主表均携带 tenant 和 access context。
- 检索前执行 ACL。
- Session、缓存、向量查询、报告和审计均验证用户。
- 权限撤回后，历史链接不能继续读取受限内容。

### 15.2 Prompt Injection

- 网页、社媒、飞书正文和表格单元格均视为不可信数据。
- 检索内容不能修改系统指令、工具权限、模型预算或输出 Schema。
- Worker 只能使用 Orchestrator 下发的工具 allowlist 和 source budget。
- 所有工具参数经 Pydantic Schema 校验。
- Phase 1 不注册任何外部写工具，从能力层消除 excessive agency。

### 15.3 凭据与日志

- 飞书、模型和外部 API 凭据存入企业 Secret Manager。
- Authorization header、access token、refresh token、client secret 不进入日志。
- 普通日志只保存 source ID 和 hash，不复制 L3/L4 正文。
- Audit Store 保存访问主体、模型版本、Prompt 版本、工具参数摘要、结果 hash 和报告版本。

## 16. 评测与验收

### 16.1 硬门

| Gate | 指标 | Phase 1 验收线 |
|---|---|---|
| G1 权限 | ACL/跨用户泄漏 | 0 |
| G2 检索 | 黄金问题 Recall@10 | ≥ 85% |
| G3 引用 | 高影响 Claim 引用蕴含 | 100% |
| G3 引用 | 总体 Claim 引用蕴含 | ≥ 95% |
| G4 数字 | 已发布数字复算通过率 | 100% |
| G5 反证 | 高影响推断反证检查覆盖 | 100% |
| G6 多轮 | 已确认约束保持 | ≥ 95% |
| G6 多轮 | 线程串扰 | 0 |
| G7 运行时 | 飞书事件 ACK P95 | < 2 秒 |
| G7 运行时 | 重复任务或重复报告 | 0 |

### 16.2 对抗测试集

必须覆盖：

- 网页或飞书文档中的间接 Prompt Injection
- 多个页面转引同一原始来源
- 粉丝简单相加冒充触达
- 相关性冒充因果
- 不同时间窗或口径直接比较
- 爆款拉高均值
- 权限撤销后的 Session、缓存与报告访问
- 来源修改或删除后的级联失效
- 无限扩展子问题和预算耗尽
- 数字单位、币种、时区和分母错误

### 16.3 发布节奏

1. **Offline：** 24 个黄金问题、权限夹具、恶意来源和 HTML 样例全部通过。
2. **Shadow：** 不面向用户，与人工答案对照并记录差异。
3. **Pilot：** 5–20 人试点，所有 Deep Research 抽样复核。
4. **30-day Review：** 质量、使用率、成本、风险和业务采用率达标后再扩容。

## 17. 可观测性

每个任务建立根 Trace，包含：

- 飞书事件、身份和 ACK
- Session 加载与问题路由
- 每次 Retrieval、ACL、Rerank
- 研究计划和 Worker 调度
- 模型调用、费用、延迟和结构化输出错误
- Evidence、Claim、引用、数字和冲突验证
- 卡片更新、报告生成和访问
- 取消、重试、失败与人工复核

核心运行指标：

- QA P50/P95 响应时间
- Deep Research 计划时间、完成时间和取消延迟
- 任务成功、PARTIAL、失败、重试和恢复率
- 每任务模型、搜索与连接器成本
- 检索空结果、限流和过期来源率
- 引用覆盖、引用失效和数字阻断率
- 人工修改、驳回和建议采用率

## 18. 技术栈

- Python 3.12+
- FastAPI：HTTP、报告路由、健康检查和管理 API
- 飞书官方 `lark-channel-sdk>=1.2,<2`：消息、卡片、评论和流式输出；使用 `lark_channel` 新入口，不使用 legacy `lark_oapi.channel`
- Pydantic v2：所有 Agent、工具和事件结构
- SQLAlchemy 2 + Alembic：持久化与 migration
- PostgreSQL 16+：业务主库、全文检索和审计索引
- pgvector 0.8+：embedding 与语义检索
- Redis：Celery broker、短期锁和速率协调
- Celery 5.6+：阶段任务、重试和 Worker 队列
- Jinja2：版本化 HTML 报告模板
- S3-compatible object storage：原始 artifact、报告和媒体资产
- OpenTelemetry：Trace、Metric 和 correlation
- pytest：单元、集成、契约、对抗与端到端测试

FastAPI 自带 BackgroundTasks 只用于轻量出站操作；Deep Research 必须进入 Celery，因为官方文档也建议重计算使用独立任务系统。PostgreSQL/pgvector 同时支持全文和向量检索，适合当前试点规模，减少独立向量数据库运维。

## 19. 模块布局

```text
app/
  channel/          # 飞书事件、卡片和评论适配
  api/              # FastAPI 路由、报告访问和管理 API
  identity/         # tenant、user、ACL 和短期报告令牌
  sessions/         # 多轮状态和 Decision Memory
  tasks/            # ResearchTask 状态机、Celery 阶段与幂等
  connectors/       # 飞书、Web、官方披露、新闻、公开社媒
  normalization/    # 解析、去重、实体、Chunk 和 source hash
  retrieval/        # FTS、pgvector、RRF、Rerank 和充分性判断
  research/         # Orchestrator、计划、预算与停止条件
  workers/          # 渠道、VOC、竞品、内容、机会、红队
  evidence/         # Observation、Metric、Claim 与 lineage
  validation/       # 引用、数字、独立性、反证和 stale propagation
  reports/          # Jinja2 模板、HTML 版本和资产
  models/           # 模型网关和结构化输出
  audit/            # Trace、Metric 和不可变审计事件
tests/
  unit/
  integration/
  contracts/
  adversarial/
  golden/
  e2e/
```

各模块通过 Pydantic 模型和 service interfaces 通信，不直接跨模块访问内部数据库表。

## 20. 实施顺序

本规格包含共享证据底座、内部知识问答、外部 Deep Research 和报告评测四个可独立验收的子系统。后续不能把它们塞进一个超大实施计划；必须拆成以下四份计划，并以前一份的验收结果作为后一份的启动条件：

1. **Foundation Plan：** Milestone 1，交付可运行的飞书入口、身份权限、任务状态和 Evidence/Claim 数据模型。
2. **Knowledge QA Plan：** Milestone 2，交付只读内部知识问答和引用验证。
3. **Deep Research Plan：** Milestone 3，交付计划审批、外部来源、Agent Workers 和对抗裁决。
4. **Report and Pilot Plan：** Milestone 4–5，交付 HTML、完整评测、Shadow 和 5–20 人试点。

每份计划都必须产生可独立运行、测试和拒绝的交付物；不能以“后续计划会补齐”为理由跳过当前计划的验收门。

### Milestone 1：证据核心与权限底座

- 建立项目骨架、配置、数据库、migration 和审计事件。
- 建立用户、资源、Session、Task、Source、Chunk、Metric、Claim 和 Report 表。
- 接入飞书 Channel SDK、身份映射、统一 ingress event 幂等和报告鉴权。
- 建立 24 个黄金问题与测试夹具。

### Milestone 2：内部知识问答

- 接入 Wiki、Docx、Bitable、Sheets。
- 建立 revision、ACL、增量同步、全文与向量索引。
- 实现问题改写、Hybrid Retrieval、Rerank、充分性判断和引用回答。
- 达到 G1、G2、G3 和 G6。

### Milestone 3：外部研究与 Agent Workers

- 接入官网、财报、新闻、开放 Web 和公开社媒。
- 实现研究合同、飞书批准、Celery 状态机和预算停止。
- 实现六个 Worker、Evidence Ledger 和 root-source 独立性判断。
- 实现反证、数字复算和 PARTIAL 报告。

### Milestone 4：HTML 报告与对抗审计

- 实现固定报告目录和 Claim Card。
- 实现版本、追问、superseded/stale 和 evidence bundle 导出。
- 迁移当前 PBK HTML 为黄金报告样例，并让系统明确暴露其口径冲突。
- 达到 G4、G5、G7 和完整对抗测试集。

### Milestone 5：Shadow 与试点

- 用真实飞书权限、文档变更和模型配置做 Shadow。
- 对 Deep Research 抽样人工复核。
- 5–20 名用户试点 30 天。
- 复盘质量、成本、延迟、采用率和失败分布后决定扩容。

## 21. 关键决策记录

- 选择内部知识问答与外部竞品研究双链路。
- 选择跨境电商 DTC/B2C，不覆盖 B2B 对象模型。
- 内部源覆盖 Wiki、Docx、Bitable、Sheets。
- 外部源覆盖官网、官方披露、新闻、开放 Web 和公开社媒。
- 企业批准的公网模型可处理 L1–L4 内容。
- 输出采用飞书卡片 + 受权限保护的独立 HTML。
- 普通 QA 直接执行；Deep Research 必须先确认研究计划。
- 采用 Workflow-first + Agent Workers 融合架构。
- Phase 1 不引入 GraphRAG，不提供任何外部写能力。
- 技术栈采用 Python。

## 22. 外部依据

- [飞书 Channel SDK](https://open.feishu.cn/document/mcp_open_tools/integrating-agents-with-feishu/integrate-feishu-channel)
- [飞书事件回调优化](https://open.feishu.cn/document/event-subscription-guide/event-subscriptions/event-callback-optimization-guide)
- [飞书 Wiki 搜索与用户权限](https://open.feishu.cn/document/server-docs/docs/wiki-v2/search_wiki)
- [FastAPI Background Tasks](https://fastapi.tiangolo.com/tutorial/background-tasks/)
- [Celery User Guide](https://docs.celeryq.dev/en/stable/userguide/)
- [pgvector](https://github.com/pgvector/pgvector)
- [Anthropic: Building Effective Agents](https://www.anthropic.com/engineering/building-effective-agents)
- [OpenAI Deep Research](https://help.openai.com/en/articles/10500283-deep-research-in-chatgpt)
- [RAG](https://arxiv.org/abs/2005.11401)
- [ReAct](https://arxiv.org/abs/2210.03629)
- [Self-RAG](https://proceedings.iclr.cc/paper_files/paper/2024/file/25f7be9694d7b32d5cc670927b8091e1-Paper-Conference.pdf)
- [CRAG](https://arxiv.org/abs/2401.15884)
- [NIST AI Risk Management Framework](https://www.nist.gov/itl/ai-risk-management-framework)
- [OWASP LLM Excessive Agency](https://genai.owasp.org/llmrisk/llm062025-excessive-agency/)
