# 应用层

## 职责

在 canonical contracts 上编排 Knowledge QA、Deep Research、验证、报告与未来 Reverse Engineering 工作流。Application Service 负责状态转换，Adapter 只负责格式和外部边界。

## 当前能力

| 领域 | 主要模块 | 当前状态 |
|---|---|---|
| Knowledge QA | `app/retrieval/*`、`app/normalization/*` | Task 1–8 offline accepted；真实 Feishu/模型/生产质量 deferred |
| Deep Research orchestration | `app/research/*`、`app/tasks/*` | Task 1–3 offline accepted；Task 4–10 draft/not evaluated |
| Worker/Evidence | `app/workers/*`、`app/evidence/*`、`app/validation/*` | M1-A runtime/evidence 已离线验收（exact material、typed output、metrics、counterevidence 与 ledger，0016–0018）；Deployment/Live 未验收 |
| Report/access | `app/reports/*`、`app/security/*` | Report/Pilot 历史 Acceptance disputed；M1-A report correctness 已离线验收（0019），Deployment/Live 未验收 |
| Evaluation | `app/evaluation/*` | 三态 Gate engine 与 PBK typed replay 已有界 `ACCEPTED_OFFLINE`；KQ overall、CI、Deployment、Live/production 未验收 |
| Reverse draft | `app/reverse/*`、`docs/reverse_engineering/*` | baseline-preserved draft；不是 canonical Reverse Core 或已发布 Skill |

## Knowledge QA 链路

- lexical/vector SQL 在各自 `LIMIT 40` 前完成 tenant、ACL、status、revision、model/dimension 过滤。
- 最多三轮只补 missing facets；provider failure 不能静默回退到未批准路径。
- 公开 `QAService.answer()` 强制经过 `CitationVerifier`。
- verifier 前后都创建 current ACL snapshot 并重载 exact material；任一变化 fail closed。
- 卡片只接收 contract-bound verification result。

## Deep Research 链路

- Contract revision、approval、budget 都是 append-only PostgreSQL Evidence。
- Callback 只做授权、状态、receipt、outbox 与 audit 的同事务收敛，不调用 connector/model/worker。
- Runtime repository 与 reconciler 共用唯一 stage executable policy。
- Worker 只通过 opaque ID 重载 exact task/work/material，不从 delivery header 接收正文。
- Metric、Calculation、Gap、Contradiction 和 ClaimEvidence 必须可回放、可校验、tenant-scoped。

## Reverse Core 目标边界

Reverse Core 必须独立于 GTM、Feishu、OpenAI、SQLAlchemy、Celery 和具体 parser；Domain Pack 只通过 Protocol 注册 ontology/rule/evaluator/output profile。目标流程为 As-Is 与 Improved 双轨，不允许 Improved 静默覆盖原对象缺陷。

## 当前主要缺口

- M1-A runtime/evidence、quality gates 与 report correctness 已分别 offline accepted；integrated 全量 Acceptance、Deployment 与 Live 仍开放。
- `DatabaseReportService` 等报告路径仍处于待修边界，历史实现不能作为安全发布证明。
- Reverse Core、Workflow IR、holdout promotion 和 Skill Release 尚未进入其批准里程碑。
- Product Teardown/reverse-skill 的方法只能作为候选 evaluator/治理模式，不能直接写入 runtime。

## 应用层验收原则

- 先失败测试，再最小实现，再按 Task 验证和 review checkpoint。
- 只从 typed observations 现场计算 Gate。
- release-blocking Gate 只有 `PASS`、`FAIL`、`NOT_EVALUATED`；缺环境或零分母不是 PASS。
- Local、Integration、CI、Deployment、Live 分开记录，不相互推断。
