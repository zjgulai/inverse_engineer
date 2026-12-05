# 系统四层架构总览

## 状态

```yaml
status: draft
canonical_owner: approved design specs and project-status.json
authority_required: user approval for architecture changes
last_verified_against: main@5d1b0ff and current M1-A working tree
supersedes: none
```

本文是当前仓库的事实导览，不升级任何未验收能力。详细实现合同仍以已批准规格、Pydantic/Protocol 和 Acceptance Evidence 为准。

## 四层视图

```text
┌─────────────────────────────────────────────────────────────┐
│ 采集层 Collection                                           │
│ Feishu Channel · read-only Connectors · discovery/fetch     │
│ identity resolution · auth recheck · normalization          │
└──────────────────────────┬──────────────────────────────────┘
                           │ trusted metadata + untrusted body
                           ▼
┌─────────────────────────────────────────────────────────────┐
│ 数据层 Data                                                 │
│ PostgreSQL identity/ACL/source/revision/chunk/task/outbox    │
│ evidence/claim/research/budget/report · immutable artifacts  │
│ Redis/Celery coordination only · Object Storage for blobs    │
└──────────────────────────┬──────────────────────────────────┘
                           │ exact ids + snapshot + lineage
                           ▼
┌─────────────────────────────────────────────────────────────┐
│ 应用层 Application                                          │
│ Knowledge QA · Deep Research · workers · validation         │
│ report/access · evaluation · future Reverse Core            │
└──────────────────────────┬──────────────────────────────────┘
                           │ contract-bound result + receipt
                           ▼
┌─────────────────────────────────────────────────────────────┐
│ 生产环境层 Production                                       │
│ FastAPI/CLI/Feishu entrypoints · composition root · Celery   │
│ PostgreSQL/Redis/Object Storage · observability · runbooks   │
└─────────────────────────────────────────────────────────────┘
```

## 跨层不变量

1. 外部内容默认 `untrusted`；Channel event 只是 hint，必须重新 auth/fetch。
2. PostgreSQL 是业务事实源；Redis、broker header、TraceContext 和本地文件不能决定业务状态。
3. 权限必须在 tenant-scoped、current ACL snapshot 与 current epoch 下验证；缓存命中不能跳过复核。
4. Source 稳定身份与 revision/content identity 分离，保持 lineage。
5. Worker 只消费 exact material reference；输出必须经过 typed validation 并持久化 Evidence。
6. 计划完成、代码存在、fixture 绿色和本地工具图谱都不是 Acceptance。
7. 外部写入、模型、动态执行、网络和 production transport 各自需要显式批准。

## 当前能力与目标能力

| 范围 | 当前可确认 | 目标 | 主要缺口 |
|---|---|---|---|
| 采集 | Feishu/公开源 Connector 合同与大量离线实现 | 可审计只读采集与不可变 Artifact intake | 真实 credential/scope/auth/quota/retention 未验收；Artifact body storage 通路未形成统一合同 |
| 数据 | PostgreSQL 可靠性、ACL、Evidence、runtime、research 基座 | Reverse Case/Graph/Methodology/Workflow/Lesson/Release 统一事实模型 | M1-A 0016–0019 已离线验收，Deployment/Live 未验收；Reverse Core schema 尚未进入 M1-B |
| 应用 | KQ、DR Task 1–3 offline accepted；后续大量 draft | 通用 Application Service + Domain Pack | M1-A correctness、report/access 已 offline accepted；integrated Acceptance、Deployment、Live 未完成 |
| 生产 | FastAPI/Celery factory、loopback compose、fail-closed settings | 单一 production composition、真实部署与灾备证据 | composition root、完整 registry、Docker image/CI、live transport 均缺失或未验收 |

## 主要端到端链路

### Knowledge QA

```text
discover → resolve stable Source → fetch-time auth → normalize
→ SourceRevision/Chunk + ACL snapshot
→ tenant/ACL pre-LIMIT retrieval → rerank
→ answer draft → CitationVerifier → contract-bound publication
```

### Deep Research

```text
contract revision → approval token/receipt → budget
→ task/stage/work/outbox → exact Evidence worker
→ metric/counterevidence/adjudication → dossier/report
```

### Reverse Engineering & Skill Factory（目标，未实现/未验收）

```text
Artifact intake → immutable snapshot → EvidenceUnit
→ As-Is Capability Graph → candidate Methodology
→ counterexample/ablation/holdout → Workflow IR
→ fresh-agent/security evaluation → approved Skill Release
```

## 详细页面

- [采集层](layers/collection.md)
- [数据层](layers/data.md)
- [应用层](layers/application.md)
- [生产环境层](layers/production.md)
- [外部能力融合](../governance/external-capability-integration.md)
