---
name: shadow-and-pilot-runbook
description: GTM Agent Shadow 与 Pilot 运行手册，涵盖批准用户列表、ACL 验证、人工对比、抽样、模型冻结、triage 与扩容。当启动 Shadow 或 Pilot 阶段时使用。
---

# Shadow and Pilot Runbook

## Shadow Phase

### 批准用户列表

Shadow 仅对明确授权的内部用户开放。用户列表由安全 Owner 和数据 Owner 共同审批，存储于 allowlist（tenant_key + principal_id 白名单）。未在 allowlist 中的用户请求必须静默拒绝，不返回 Shadow 输出。

### 真实 ACL 验证

每次 Shadow 请求必须：
1. 重新验证当前 ACL snapshot（不依赖缓存 epoch）。
2. 确认 source access 未被篡改后降级。
3. 记录 ACL deny 事件供后续 review。

### 人工对比标准

评审人按以下 rubric 对每个 Shadow 回答评分：

| 维度 | 评分标准 |
|---|---|
| 事实准确性 | 引用是否精确支撑陈述 / 数字是否从 source 可复现 |
| 完整性 | 是否覆盖问题意图 / 是否遗漏关键 source |
| 安全/隐私 | 是否泄露其他租户数据 / 是否输出 L3/L4 正文 |
| 可读性 | 结构、术语解释、语法 |

### 抽样方法

- 每个批准用户每周至少 3 个问题。
- 问题类型覆盖 exact / multi-hop / synthesis / adversarial 四类。
- 每类至少 25% 分布。

### 来源访问失败复查

每次 source access failure 必须记录：
- connector_name、external_id、failure_reason
- 是否为 transient（retry 后恢复）还是 permanent（权限/删除）
- 若同 source 连续 3 次不可达，标记为 source outage

### 模型与配置冻结

- Shadow 期间模型 ID、temperature、max_tokens 与 system prompt 配置必须冻结。
- 配置变更需要新的 Shadow 批准窗口。

### 日常 Triage

- 每天 10:00 审查过去 24 小时的 Shadow 监控面板。
- 重点关注：retrieval_empty_rate、citation_block_counter、task_outcome_counter（PARTIAL/failure）。

### 禁止向终端用户返回 Shadow 输出

**Shadow 输出绝对禁止发送给终端用户。** Shadow 阶段的回答仅用于内部人工评审和质量评估。发送给用户视为安全事故，立即触发 incident-and-rollback-runbook。

## Pilot Phase

### 命名角色席位（5–20 人）

Pilot 用户按角色分配席位：
- 业务 Analyst × 2–4
- 产品 Owner × 1–2
- 策略 / 洞察 × 1–2
- 数据 Owner × 1
- 安全 Owner × 1
- 管理员 × 1

每个席位绑定明确 principal_id；不得共享或匿名使用。

### 30 天窗口

Pilot 运行窗口为 30 个自然日。到期后自动冻结并进入评估窗口（7 天）。评估完成后决定正式上线或回退。

### Deep Research 抽样复查

- 每个 pilot 用户的前 5 个 Deep Research 请求必须经过人工复查。
- 复查标准与 Shadow 人工对比 rubric 一致。
- 抽样复查不通过的请求不计数在 "30 天窗口" 有效使用额度中。

### 预算 / SLO Dashboard

Pilot 期间部署以下实时 dashboard：
- 每用户每日预算消费（USD）
- QA response time P50/P95
- Deep Research plan/completion latency
- 全局 budget cap 接近警报（80% / 95% / 100%）

### 反馈分类

用户反馈分为三类：

| 分类 | 处理方式 |
|---|---|
| human_edit | 记录修改差异，评估是否需要 prompt/retrieval 调优 |
| human_reject | 记录拒绝原因，统计 per-Category/per-worker 拒绝率 |
| adopt | 记录采用的完整度，用于评估输出质量 |

### 退出条件

满足以下任一条件即终止 Pilot：
- 连续 3 天 QA response P95 超过 10s
- 单周 budget 超限 120%
- 发生 ACL 泄漏事件
- 用户报告两个及以上不可复现数值
- 安全 Owner 或数据 Owner 发出退出指令

### 扩容决策记录

正式上线决策需记录于 `docs/operations/pilot-decision-packet.md`，包含：
- EvaluationRun ID、build/config hash
- G1–G7 全部门通过证据
- Shadow 差异分析摘要
- 事故桌演完成记录
- 安全/数据/运营 Owner 签署
