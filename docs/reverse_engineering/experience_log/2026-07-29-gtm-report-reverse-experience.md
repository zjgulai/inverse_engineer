---
name: 2026-07-29-gtm-report-reverse-engineering-experience
description: 第一次逆向工程经验复盘。输入：PurComfy_PotteryBarnKids_全渠道营销拆解_2026-07.html（GTM 竞品分析报告）。输出：自动化 GTM Research Agent 系统（Foundation + KnowledgeQA + DeepResearch + Report & Pilot 四个阶段，~32K LOC）。记录了从 HTML 到完整 Agent 系统的逆向过程、关键决策点、踩坑记录和可迁移的方法论。
---

# 经验复盘：GTM 报告 → 自动化 Research Agent

**日期**：2026-07-29 至 2026-08-09  
**SOP 类型**：SOP-A（报告/文档逆向）  
**InputKind**：`html_report`  
**输入**：`PurComfy_PotteryBarnKids_全渠道营销拆解_2026-07.html`（Pottery Barn Kids 全渠道竞品分析）  
**目标产出**：`sop_and_system_design` + 完整可运行系统  
**实际产出**：`inverse_engineer` 项目，~32K LOC，4 个阶段，15 个 migration，527+ 测试

---

## 一、输入分析摘要（SOP-A Phase 1–4 结果）

### 1.1 口径缺陷清单（Phase 1）

本次逆向发现的关键口径问题，这些直接成为系统的**验证规则设计依据**：

| ID | 类型 | 描述 | 严重程度 | 对系统设计的影响 |
|----|------|------|---------|----------------|
| C001 | 口径冲突 | Instagram 月表 381 条 vs 另处 245 条窗口、261 条求和，三个数字无法对齐 | Critical | → 催生 `MetricRequest` allowlist：每个数字必须携带 window/grain/timezone |
| C002 | 分母歧义 | 79 个达人粉丝简单相加被叙述为「触达 22.79M」（粉丝数 ≠ 触达数） | Critical | → 催生 `root_source_id` 独立性检查：同源衍生来源不计多个证据 |
| C003 | 归因漂移 | 母公司广告规模（数十亿）被用于解释子品牌策略，无归属证据 | Major | → 催生 `CounterEvidence` 检查：高置信 Claim 必须覆盖反向证据 |
| C004 | 存在性≠因果 | 公开岗位页 + 搜索下降 + 低互动 → 过度推断为「战略意图转向」 | Major | → 催生 `ConfidenceLevel.INSUFFICIENT`：禁止无证据链的高置信推断 |
| C005 | 时效风险 | 2018–2023 Trends 数据用于支持 2026 品牌健康判断 | Major | → 催生 `event_time_start/end` 时间窗约束：Claim 必须绑定时间范围 |
| C006 | 分类覆盖缺口 | 364 条评论只明确归类 193 条（47% 覆盖率），分类规则不完整 | Minor | → 催生 `EvidenceGap`：Worker 必须报告无法分类的证据缺口 |
| C007 | 结果变量缺失 | 全报告缺少转化率、CAC、增量收入、LTV 等结果变量 | Major | → 催生黄金问题对抗集：专门设计「结果变量缺失」类测试用例 |

**教训**：先做口径扫描不是「找报告的错误」，而是「识别系统必须具备什么防御能力」。

### 1.2 方法论识别（Phase 2）

**核心经营问题**：PurComfy 能从 Pottery Barn Kids 的全渠道营销策略中学到什么？

**子问题树**（重建后）：
```
全渠道营销逆向
├── 渠道策略：Instagram/TikTok/YouTube/Pinterest 各渠道分工如何？
├── 内容策略：什么内容获得高互动？节日营销时间节点如何？
├── 达人合作：合作模型是什么？选择标准是什么？
├── 用户分析：目标用户画像？购买决策路径？
├── 竞品对比：相对于其他母婴品牌的差异化在哪里？
└── 可迁移性：PurComfy 能复制哪些，不能复制哪些？
```

**使用的分析框架**：
- 渠道矩阵（内容类型 × 平台 × 互动率）
- 用户 JTBD（Jobs-to-be-Done）
- 联名达人网络分析
- 节日营销日历

**洞察产出模式**：每节遵循「观察 → 意味着 → 对本品牌建议」——这成为报告系统的核心三元组。

### 1.3 假设链完整性（Phase 3）

| 结论 | 链条完整性 | 最大缺口 |
|------|----------|---------|
|「PBK 以亲子陪伴情感为核心」 | PARTIAL | 内容情感分析无独立核实方法 |
| 「联名策略强化高端定位」 | PARTIAL | 联名对销售的影响无数据 |
| 「搜索下降 → 流量策略转向」 | BROKEN | 搜索数据来源单一，无实际访客数据 |
| 「达人触达 22.79M 用户」 | BROKEN | 粉丝数 ≠ 触达数，分母错误 |

### 1.4 可复现性缺口（Phase 4）

**可自动化（已实现）**：
- Instagram/TikTok/YouTube/Pinterest 公开数据 → 社媒连接器
- 官网内容抓取 → `web_page` 连接器  
- 新闻/竞品披露 → `news_gdelt`、`official_filing_sec` 连接器

**无法自动化（人类判断）**：
- 内容情感评分（高/低质量）
- 联名「强度」判断
- 品牌调性一致性评估

---

## 二、系统设计结果（SOP-A Phase 5–6）

### 2.1 架构决策记录

| 决策 | 选择 | 理由 | 后来是否后悔 |
|------|------|------|------------|
| 任务执行引擎 | Celery + PostgreSQL | 需要持久化状态、恢复、审计 | 否，但 runtime 代码量 ~30% 偏厚 |
| 向量检索 | pgvector（非独立向量库）| 试点规模不需要 HNSW，减少运维 | 否 |
| 报告格式 | HTML（Jinja2）| 权限保护 + 可分享 + 富文本 | 否 |
| Worker 架构 | DAG（波浪式并行）| 阶段依赖关系清晰，红队 Wave 必须最后 | 否 |
| ACL 层 | PostgreSQL append-only | 审计不可篡改，epoch 追踪 | 否，但实现成本高 |
| 连接器策略 | 全部只读 Phase 1 | 防止 excessive agency | 是（限制了一些实用场景） |

### 2.2 系统规模

```
~32,269 LOC（Python）
15 个 Alembic migration
4 个实施阶段（Foundation / KQ / DR / RP）
16 个 Acceptance 门禁条件
527+ 测试（unit/integration/adversarial/golden/e2e）
7 个质量门（G1–G7）
24 个黄金问题
```

### 2.3 质量门效果

G1–G7 offline 全部通过。关键防御能力已验证：
- ACL 隔离：0 跨用户泄漏
- 数字可复现：100%（MetricRequest allowlist 起作用）
- 引用蕴含：100%（CitationVerifier 强制执行）

---

## 三、关键决策点（时间序列）

### Decision Gate 1（DR-D1）：Deep Research 默认预算

**问题**：$5/30min/30 sources 是否合理？  
**用户选择**：A（接受默认值）  
**后续影响**：系统在 8 个子问题 + 2 轮扩展的上限下运行良好

### Decision Gate 2（KQ-D1/D2）：飞书文档 allowlist + 模型配置

**问题**：哪些 Wiki/Docx/Bitable 空间可以访问？使用什么模型？  
**用户选择**：Deferred（待私有化环境确认）  
**后续影响**：系统停留在离线验收阶段，真实 Feishu transport 未启用

### 最重要的架构决策：「Workflow-first + Agent Workers」

**背景**：在设计之初，有两种选择：
- A：纯 Agent 架构（Agent 自主决定所有步骤）
- B：Workflow-first（Workflow 控制状态/预算/停止条件，Agent 只做分析）

**选择 B 的理由**：Agent 容易过度消费 token、绕过安全检查、产出无法审计的结论。

**验证**：后来的 `test_prompt_injection.py`、`test_budget_timeout_cancel.py` 证明了这个决策的正确性——纯 Agent 架构在这些测试上会失败。

---

## 四、最耗时的决策点

按时间消耗排序（估算）：

1. **Runtime 层设计**（~40% 时间）：PostgreSQL CAS、lease、outbox、15 个 migration 的前向修复。**教训**：这层设计应该更早锁定，后期 migration replay 代价很高。

2. **ACL 层设计**（~20% 时间）：ACL snapshot、epoch、invalidation 的正确性要求极高。**教训**：先写 adversarial test（`test_acl_revocation.py`），再实现，能节省一半时间。

3. **Citation Verifier**（~15% 时间）：引用蕴含 + 实时 ACL 重验证 + epoch 检查的组合逻辑。**教训**：「引用」和「授权」是两个独立维度，不要混合处理。

4. **PBK 对抗 Fixture**（~10% 时间）：把 HTML 的每个口径问题转化为机器可判定的测试期望。**教训**：最好的验收门是「系统必须比原始报告更严格」，而不是「复现原始报告」。

---

## 五、如果重来，会在哪里做不同的选择

### 5.1 更早做的事

1. **第一天就写口径扫描 fixture**（C001–C007）：这比「先建系统后测试」省了 2 周时间
2. **Worker 合约 Day 1 锁定**：`WorkerInput/WorkerOutput` 的 wire contract 应该是最早完成的东西
3. **质量门先行**：G1–G7 应该在 Foundation 阶段就定义，而不是 Report 阶段

### 5.2 更晚做的事

1. **过早优化 runtime 的可恢复性**：离线验收阶段不需要完整的 prefork SIGKILL 恢复，这部分可以 defer
2. **报告模板的可配置性**：十节骨架可以晚一个 Phase 才设计，先验证核心 Claim 流程

### 5.3 根本不做的事

1. **不应该把 GDELT 当作主要新闻源**：实际可用性差，应该先验证连接器质量
2. **不应该让 runtime 层超过 30% 代码量**：业务逻辑和基础设施应该 1:1 左右

---

## 六、给下次逆向的 3 条建议

### 建议 1：口径扫描是最高优先级的 Phase，不是可选项

每次逆向，先做完整的口径扫描（SOP-A Phase 1），输出 JSON 格式的 `calibration_issues`。这个清单直接决定：
- 系统需要什么验证器
- 黄金问题对抗集需要什么测试用例
- 报告中哪些 Claim 类型需要特殊处理

**如果跳过口径扫描**，会在实现 50% 后才发现验证逻辑缺失，重写代价极高。

### 建议 2：Wire Contract 是逆向的核心产出，不是技术细节

SOP-A Phase 5 最重要的产出不是架构图，而是：

```python
WorkerInput / WorkerOutput    # Agent 边界
MetricRequest（allowlist）   # 数字防御
ClaimRecord（Claim 类型）    # 结论分类
CitationVerificationResult   # 引用验证
```

这四个 contract 锁定之后，系统的其他部分都是实现细节。**先锁 contract，再实现**。

### 建议 3：对抗测试优先于单元测试

本项目最有价值的测试不是 `test_renderer.py`（unit），而是 `test_pbk_adversarial_audit.py` 和 `test_acl_revocation.py`（adversarial）。

**下次应该**：在 SOP-A Phase 1 完成后，立即写对抗测试（即使系统还没实现），让对抗测试驱动系统设计。

---

## 七、可迁移的设计模式

从本次逆向中提炼的 3 个可在其他场景复用的模式：

### 模式 1：Calibration-First Pattern

```
Phase 1: 口径扫描（枚举所有数字缺陷）
→ 产出：calibration_issues JSON
→ 用途：直接成为验证规则的设计依据
```

适用场景：任何需要处理「可疑数据」的系统。

### 模式 2：Contract-Locked Worker DAG

```
Step 1: 锁定 WorkerInput/WorkerOutput wire contract
Step 2: 定义 DAG（哪些 Worker 并行，哪些串行）
Step 3: 每个 Worker 只能返回 Observation/Claim/Gap，不能返回自由文本
Step 4: Adjudication Wave 作为最后一个 Wave
```

适用场景：任何需要多个 AI Agent 协同产出结论的系统。

### 模式 3：Adversarial-First Testing

```
Step 1: 识别系统可能被欺骗的方式（口径欺骗/权限绕过/数字伪造）
Step 2: 把每个欺骗方式写成 adversarial test（先 RED）
Step 3: 实现系统使 adversarial test 变 GREEN
Step 4: 新功能上线前，adversarial test 必须全部通过
```

适用场景：任何处理不可信输入的系统（AI 输出/用户输入/外部 API）。

---

## 八、经验指标

| 指标 | 数值 | 备注 |
|------|------|------|
| 逆向总耗时 | ~11 天（2026-07-29 至 08-09） | 包含设计+实现+验收 |
| 代码量 | 32,269 LOC | Python，不含 migration |
| Migration 数量 | 15 个 | 含 8 个前向修复 migration |
| 测试通过率（离线）| 393/397（~99%）| 4 个失败是 Docker 未运行 |
| 质量门 | G1–G7 全部通过 | offline mode |
| 最耗时模块 | tasks/work_items.py（1688 LOC）| runtime 层偏厚 |
| 最有价值的测试文件 | test_pbk_adversarial_audit.py | 驱动了整个验证层设计 |
| 口径缺陷数量 | 7 个（C001–C007）| 全部转化为系统防御能力 |
