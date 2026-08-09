# GTM Agent Knowledge QA Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 交付飞书 Wiki、Docx、Bitable、Sheets 的只读增量知识库与多轮问答，在任何召回、Rerank、Prompt、答案、引用或缓存阶段都不泄露无权内容，并达到 G1、G2、G3、G6。

**Architecture:** 应用使用 tenant credential 发现管理员批准的资源，但“应用能读取”不等于“当前用户能召回”。每次 QA 在缓存和检索前创建用户专属 `RetrievalAccessSnapshot`，将允许的 `resource_id` 直接注入 PostgreSQL lexical/vector 两条查询，再以 RRF、结构化 Rerank、充分性判断和 Citation Verifier 生成答案。所有 artifact/revision/chunk 都保留原生 locator、hash 和 stale lineage；多轮只保存 Working Context、Decision Memory 与 Evidence Bundle 引用，不无限拼接聊天全文。

**Tech Stack:** Foundation 已交付的 Python 3.12+、FastAPI、Pydantic v2、SQLAlchemy 2/Alembic、PostgreSQL 16+、pgvector exact search、HTTPX、`lark-channel-sdk`；新增飞书只读 OpenAPI transport、OpenAI-compatible Model/Embedding adapters、pytest 黄金评测。

## Global Constraints

- 开始条件：Foundation 离线 Acceptance 全部通过且用户完成 F-D2 确认；私有化飞书配置可继续 deferred，但任何真实文档连接仍须停在 KQ-D1。Foundation 的 `0001`–`0004` migrations 必须可在空库重放。
- 用户已于 2026-07-30 明确授权初始化本地 Git；仓库固定在 `main` 开发且禁止 worktree。未经用户进一步明确要求，不 commit 或 push；每个 Task 以测试与 review checkpoint 结束。
- 所有 shell 命令必须以 `rtk` 开头；写文件使用 `apply_patch`。
- 连接器只允许文档读取语义的 GET，以及 Bitable `records/search` 这一固定读语义 POST；当前用户权限使用官方 `members/auth?action=view` GET。PUT/PATCH/DELETE 一律拒绝。
- tenant credential 仅用于已批准资源发现/同步；问答访问以当前用户权限快照为准。任一权限检查错误、超时或限流都对对应资源 fail closed。
- ACL 必须在 lexical/vector SQL 分支的 JOIN/WHERE 内完成并先于各自 `LIMIT`；禁止“先 Top-K 再过滤”。
- Embedding 查询必须过滤 `embedding_model` 与 `embedding_dimensions`；Phase 1 使用 exact vector search，不建 HNSW/IVFFlat。
- 所有飞书正文/单元格都标记 `untrusted_content=True`，不能成为系统指令、工具调用或预算配置。
- 企业事实不由模型常识补齐。三轮检索仍缺证据时返回 partial/refusal，并列出缺失 facet。
- Milestone 2 不发布派生数字；答案中的数字、日期、百分比、币种和单位必须直接被引用 span 支持。
- 问题改写不得改变品牌、市场、时间、渠道、排除项或用户已确认约束；新 thread 不继承旧 thread Working Context。
- 模型与 embedding endpoint 使用部署配置和 Secret Manager；普通日志只保留模型/模板/来源 ID、token/cost/latency 和 hash，不复制源正文。

## User Decision Gates

- **KQ-D1，Task 2 连接真实文档前暂停：** 请用户确认允许同步的 Wiki spaces、Docx/Bitable/Sheets 根资源、业务 Owner、用户授权方式与数据保留范围；默认未列入 allowlist 的资源不发现、不索引。
- **KQ-D2，Task 5 连接企业批准模型前暂停：** 请用户确认 OpenAI-compatible endpoint、模型/embedding 名称、数据区域与供应商保留策略已获企业批准；secret 仅写入 Secret Manager。
- **KQ-D3，Knowledge QA Acceptance 后暂停：** 展示 G1/G2/G3/G6 的分子、分母、失败样例与成本/延迟，用户确认后才开始外部 Deep Research。

---

## Execution Checkpoint — 2026-07-30

- 用户已确认 F-D2；Knowledge QA Task 1–8 已按 RED → GREEN 完成，离线 Acceptance 证据见 `docs/evaluation/2026-07-30-knowledge-qa-acceptance.md`。真实 Feishu、企业模型和私有化配置继续 deferred，本阶段没有建立任何外部连接。
- migration head 已推进到 `0006_retrieval_runtime`。独立临时测试库已验证 `0001 → 0006 → 0005 → 0006` 往返与 `alembic check` 无 drift；若已有终态 ModelRun 或超过 6 位的小数成本，`0006` downgrade 会明确拒绝，避免丢失新增审计字段或精度。
- canonical contracts 已冻结：typed connector state/failure、四类 SourceSpan、ACL snapshot、有限检索分数、answer/partial/refusal 一致性、逐句 citation 和精确 span locator。Bitable span 同时保留稳定 `field_id` 与可读 `field_name`。
- 数据身份已分离：Source identity 不包含可变 locator；`revision_fingerprint` 负责原生 revision 幂等，`source_hash` 只负责内容相同/embedding 复用。旧 Chunk 升级后默认为 stale，不会被误召回。
- 数据库已增加同步与 ACL 状态一致性约束、应用角色最小授权、active Chunk 可引用性约束，以及 Source/SourceRevision/Chunk 的选择性不可变触发器。`Source.resource_id` 仅允许从空值绑定一次；ACL entry 只能在 running run 中追加，成功 run 的 fingerprint 由 PostgreSQL 内置 SHA-256 对排序后的 allowed resource IDs 计算，结束后不可修改或删除。
- 允许 Chunk active → stale 和首次 embedding 填充，拒绝 lineage 篡改与删除。同内容多 revision 在 `0005` 合法；若数据无法由 `0004` 表达，downgrade 会明确失败而不会静默丢失约束。
- 本批验证：`115 passed, 2 warnings`；Ruff 全绿；strict mypy 对 59 个 source files 全绿；Alembic 无 drift；在仅安装 `vector`、未安装 `pgcrypto` 的显式 `_test` 数据库完成 `0005 → 0004 → 0005` 往返。pgvector 版本/无 ANN、weighted FTS/GIN、角色实际读写、legacy upgrade、非法 INSERT/UPDATE/DELETE 均有数据库测试。
- Task 2 的离线实现与对抗测试已完成；真实飞书仍停在 KQ-D1。允许同步的 Wiki spaces、Docx/Bitable/Sheets 根资源、业务 Owner、用户授权方式与数据保留范围继续保留为部署配置，未连接任何真实文档。
- Task 3 的离线实现与第二轮对抗审计已完成。每次请求创建 current-user ACL snapshot；删除/forbidden 与 permission revoke 在同一 PostgreSQL 事务推进用户 ACL epoch，快照完成事务锁定 epoch 并重新核对 eligible inventory。权限 endpoint 的每个 retry attempt 都经过 tenant-scoped PostgreSQL advisory-lock limiter；未注册的 outbox consumer 在 broker publish 前失败关闭。
- Task 4 的离线实现与对抗审计已完成。Chunk ID 由 source/revision/canonical locator/ordinal 确定；Docx/Wiki、Bitable 与 Sheets 均保留可回溯 span。normalization、Chunk 持久化与 sync success 在同一 PostgreSQL 事务；Bitable hidden/visible 同名及 Sheets 缺失/空白 row 1 header 均 fail closed。
- Task 5 的离线实现与独立终审已完成。lexical/vector 两条 SQL 都在 `LIMIT 40` 前执行 tenant、ACL、active/current revision、embedding model/dimension 过滤；RRF Top 30 与 structured Rerank Top 10 只接收授权候选。检索代际覆盖 Resource、Source、Revision、SyncState 与 Chunk；ModelRun 和 hash-chain audit event 在同一 PostgreSQL 事务落账。终审结果 P0=0、P1=0。
- Task 6 的离线多轮编排与独立终审已完成。精确 Session 五段键隔离 Decision Memory；每轮重建 ACL snapshot，旧证据只以 ID reference 进入 revalidation；只检索 missing facets 且最多三轮。rewrite/answer/Rerank provider failure 均输出安全拒答或新 snapshot 重试，不使用常识或未 Rerank 内容兜底。终审结果 P0=0、P1=0。
- 本地 Git 已初始化为无 commit 的 `main`；初始化前已有项目文件全部保留为 untracked，没有建立基线 commit。

---

## Dependency and Canonical Interfaces

复用 Foundation：`SessionKey`、`TaskState`、`SourceConnector`、`ModelGateway`、`AccessContext`、`ACLService`、Evidence repositories、AuditService。`RetrievalHit` 必须严格保持批准规格：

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

`RevisionCursor` 与 `RawArtifact` 已由 Foundation 冻结，本计划直接导入。这里只新增检索期 ACL 快照：

```python
class RetrievalAccessSnapshot(BaseModel):
    snapshot_id: UUID
    tenant_key: str
    user_id: UUID
    acl_epoch: int
    allowed_resource_ids: frozenset[UUID]
    checked_at: datetime
    fingerprint: str
```

任何 DTO、缓存项或 Celery 参数都不得包含明文 user/tenant access token；只保存 `credential_id` 引用。

## Target File Map

```text
migrations/versions/0005_knowledge_qa.py
app/
  config.py
  db/models/evidence.py
  evidence/repository.py
  connectors/
    contracts.py
    errors.py
    registry.py
    sync.py
    feishu/transport.py
    feishu/permissions.py
    feishu/events.py
    feishu/wiki.py
    feishu/docx.py
    feishu/bitable.py
    feishu/sheets.py
  identity/
    access_snapshot.py
    acl_invalidation.py
  normalization/
    contracts.py
    ids.py
    lexemes.py
    docx.py
    bitable.py
    sheets.py
    pipeline.py
  retrieval/
    contracts.py
    sql.py
    rrf.py
    rerank.py
    sufficiency.py
    question_rewriter.py
    qa_service.py
  sessions/qa_context.py
  models/
    embedding.py
    openai_compatible.py
  validation/
    contracts.py
    numeric_tokens.py
    citations.py
  channel/cards/qa.py
tests/
  unit/connectors/
  unit/normalization/
  unit/retrieval/
  unit/validation/
  integration/db/test_evidence_schema.py
  integration/db/test_knowledge_qa_schema.py
  integration/evidence/test_repository.py
  integration/db/test_acl_hybrid_search.py
  integration/db/test_revision_refresh.py
  adversarial/test_acl_revocation.py
  adversarial/test_stale_source.py
  adversarial/test_prompt_injection.py
  adversarial/test_unsupported_numbers.py
  adversarial/test_thread_isolation.py
  golden/knowledge_qa/
    relevance.jsonl
    citation_labels.jsonl
    acl_matrix.jsonl
    acl_transitions.jsonl
    conversations.jsonl
    resources/
  golden/test_knowledge_qa_gates.py
```

## Task 1: Define connector/retrieval contracts and the Knowledge QA migration

**Files:**

- Modify: `app/connectors/contracts.py`
- Create: `app/connectors/errors.py`
- Create: `app/normalization/contracts.py`
- Create: `app/retrieval/contracts.py`
- Create: `app/validation/contracts.py`
- Create: `migrations/versions/0005_knowledge_qa.py`
- Test: `tests/unit/connectors/test_contracts.py`
- Test: `tests/integration/db/test_knowledge_qa_schema.py`

**Produces:** canonical SourceConnector DTOs, typed source states/failures, SourceSpan discriminated union, retrieval/answer/citation contracts, revision/sync/ACL tables and exact-search schema.

- [x] Write failing contract tests: deleted/forbidden artifact cannot carry body; AccessContext/DTO cannot carry access token fields; active Chunk requires revision and locator; all datetimes are aware; unknown connector/state/span is rejected.
- [x] Define `DocxSpan(document_id, block_id, char_start, char_end)`, `WikiSpan(space_id, node_token, obj_token)`, `BitableSpan(app_token, table_id, record_id, field_id, field_name)`, and `SheetSpan(spreadsheet_token, sheet_id, a1_range)` as a discriminated union.
- [x] Write failing schema and behavior tests requiring revision/sync/ACL tables, weighted generated FTS + GIN, no ANN, legacy quarantine, state-machine consistency, role grants and immutable evidence lineage.
- [x] Run the contract/schema/repository tests in RED; observed missing imports, fields, indexes, constraints and behavior before implementation.
- [x] Implement strict frozen Pydantic contracts and `0005` with `down_revision = "0004_runtime_correlation"`; retain Foundation `VECTOR()` plus model/dimension metadata, add exact-search/FTS fields and active/stale/deleted constraints.
- [x] Add migration assertions for pgvector `>=0.8`, no HNSW/IVFFlat, and duplicate stable Source identity preflight.
- [x] Run migration roundtrip, `alembic check`, Task tests and full suite; all passed on the explicit `gtm_agent_test` database.
- [x] Review checkpoint: SourceConnector/RetrievalHit match the approved shape; `AnswerSentenceDraft` duplicate was removed; independent adversarial review findings were incorporated into database behavior tests.

## Task 2: Implement the read-only Feishu transport and four connectors

**Files:**

- Create: `app/connectors/feishu/transport.py`
- Create: `app/connectors/feishu/wiki.py`
- Create: `app/connectors/feishu/docx.py`
- Create: `app/connectors/feishu/bitable.py`
- Create: `app/connectors/feishu/sheets.py`
- Create: `app/connectors/registry.py`
- Test: `tests/unit/connectors/test_feishu_transport.py`
- Test: `tests/unit/connectors/test_connector_registry.py`
- Test: `tests/unit/connectors/test_wiki_connector.py`
- Test: `tests/unit/connectors/test_docx_connector.py`
- Test: `tests/unit/connectors/test_bitable_connector.py`
- Test: `tests/unit/connectors/test_sheets_connector.py`

**Produces:** `FeishuWikiConnector`, `FeishuDocxConnector`, `FeishuBitableConnector`, `FeishuSheetsConnector` implementing the canonical `discover/fetch/refresh` protocol.

- [x] Write a transport allowlist test: permit only approved read endpoints/methods; reject every unregistered method/path before network I/O; redact Authorization and response bodies from logs.
- [x] Write failing Wiki tests for spaces and child-node pagination, including an empty filtered page with `has_more=true`; test non-paginated `get_node`, node-to-object mapping, and an internal cursor derived from `obj_edit_time + metadata hash + child resource revision` rather than a fictional native Wiki revision.
- [x] Write failing Docx tests for metadata revision A → `document_revision_id=-1` block pagination → metadata revision B; A/B mismatch retries and never commits a mixed artifact; comment-only revision change with identical content hash avoids re-embedding.
- [x] Write failing Bitable tests requiring app/table/field metadata and POST `records/search` with `automatic_fields=true`; preserve record ID, last modified time and raw field value. An unexpected empty result under advanced permissions becomes `forbidden/ambiguous`, never proof the table was cleared.
- [x] Write failing Sheets tests for v3 metadata/sheets query plus v2 chunked A1 `values_batch_get`; metadata has no revision, so the top-level and every returned range must share the v2 response revision or the whole read retries.
- [x] Run `rtk .venv/bin/python -m pytest tests/unit/connectors -q` in RED; observed missing transport/connectors/registry and each adversarial boundary before implementation.
- [x] Implement pagination, retry/backoff, typed quota/permission/deleted errors, revision/hash/capture/event metadata and read-only registry entries; no connector exposes a write method.
- [x] Run connector tests with HTTPX mock fixtures and no live network; all pass.
- [x] Review checkpoint: transport dispatch validates route identity against a closed read-only allowlist at the execution point; there is no caller-supplied method/path surface.

### Task 2 Execution Evidence — 2026-07-30

- 用户批准架构 A：connector discovery 只返回 `DiscoveredSource`；`EvidenceRepository.resolve()` 在 PostgreSQL 中幂等绑定稳定 `(tenant_key, connector_name, external_id)`、`Resource` 与可变 locator 后才生成 `SourceRef`。fetch 前由 `SourceIdentityVerifier` 重新核对 tenant、Source、Resource、locator、status 与 lineage；伪造或 stale binding 在网络前 fail closed。
- Knowledge Connector 与 Feishu Channel 配置解耦。`feishu_knowledge_enabled=false`、四类 allowlist 为空是默认值；disabled 配置编译为空 runtime allowlist。启用时必须具备 tenant、private API base URL、credential reference 和至少一个显式批准根。Registry 强制注入不可变 `FeishuApprovedRoots`，discovery/fetch 均在网络前校验。
- Wiki 对 spaces、根节点、递归 child nodes 分页，支持空页继续；重复 page token 和超页数失败关闭。`get_node` 不分页，正文由真实 `obj_type/obj_token` 路由到 Docx/Bitable/Sheets reader。
- Docx 使用 metadata A → 最新 blocks 全分页 → metadata B；A/B 漂移整轮重试。canonical body 排除 revision，因此评论导致的 revision-only 变化复用 `source_hash`。
- Bitable 保存 app/table/field metadata、稳定 ID、原始字段值与 record modified time；唯一 POST 固定为 `records/search` 且 `automatic_fields=true`。高级权限下空 table/field/record 均为 `AMBIGUOUS_EMPTY`，不能证明数据已清空。
- Sheets 使用 v3 metadata/query 与 v2 `values_batch_get`；顶层、每个 range、每个 batch 的 revision 必须一致，同时执行 metadata/grid A/B 复核。spreadsheet/document/app 响应身份与请求不一致均为 typed malformed failure。
- 飞书月度调用配额官方错误码 `99991403` 映射为 retryable `QUOTA_EXCEEDED`；endpoint rate limit、permission、deleted、not found、timeout、malformed response 均保留 typed failure。
- 本批最终验证：`52 passed` connector unit tests；全量 `166 passed, 2 warnings`；Ruff 全绿；strict mypy 对 69 个 source files 全绿；`git diff --check` 通过。两条 warning 均来自 `lark-channel-sdk` 依赖。没有连接真实飞书、没有 commit 或 push。

## Task 3: Implement ACL snapshots, event invalidation, and incremental sync

**Files:**

- Create: `app/connectors/feishu/permissions.py`
- Create: `app/connectors/feishu/events.py`
- Create: `app/identity/access_snapshot.py`
- Create: `app/identity/acl_invalidation.py`
- Create: `app/connectors/sync.py`
- Test: `tests/integration/db/test_revision_refresh.py`
- Test: `tests/adversarial/test_acl_revocation.py`
- Test: `tests/adversarial/test_stale_source.py`

**Produces:** fresh per-request `RetrievalAccessSnapshot`, revision-aware sync and outbox-based invalidation.

- [x] Write failing permission tests where tenant credential can fetch a resource but user `members/auth?action=view` denies it; the resource must not enter allowed IDs. Timeout, 429, missing credential and malformed response also deny.
- [x] Implement current-user permission checks with bounded concurrency 5 across the tenant's approved indexed resource inventory; store only check result, epoch, fingerprint and credential ID, never token.
- [x] Normalize configured inbound edit, Bitable record/field, permission add/remove, trashed and deleted events as non-authoritative hints; do not call the write-side subscribe endpoint. Add periodic full reconcile proving correctness when an event is lost.
- [x] Write failing revision tests: content hash change stales prior chunks; comment-only revision change reuses content; delete/trashed stales; Wiki move updates breadcrumb/locator even if body hash is unchanged; Sheets/Bitable changed ranges/records update only affected chunks.
- [x] Implement sync state, comparison, source revision append, old revision stale transition, ACL epoch increment and outbox invalidation for QA cache, Session Evidence Bundle, citations and reports.
- [x] Run `rtk .venv/bin/python -m pytest tests/integration/db/test_revision_refresh.py tests/adversarial/test_acl_revocation.py tests/adversarial/test_stale_source.py -q`; passed.
- [x] Review checkpoint: revoke/delete during an in-flight permission check and verify the snapshot fails with `STALE_ACL_EPOCH`; the same-thread next request cannot read the old cache.

### Task 3 Execution Evidence — 2026-07-30

- 权限判断固定为官方 `GET /open-apis/drive/v1/permissions/{token}/members/auth?type=...&action=view`，且 transport 在网络前强制 credential tenant、`subject=user` 与当前内部 user 一致。tenant credential、缺 token、`auth_result!=true`、超时、429、删除和 malformed response 均不能进入 allowed set。
- 每个 permission HTTP attempt（包括 retry）都由 `PostgresPermissionRateLimiter` 获取 tenant-scoped transaction advisory lock，默认按官方 100/min 配额以 `60/100` 秒节拍跨进程串行；snapshot 侧并发上限仍为 5。
- ACL snapshot 每次请求新建 append-only run。完成事务锁住该用户 `PrincipalACLEpoch` 并重新查询 active Resource、active Source、succeeded sync state 与 active current revision；请求中途失效的资源被排除。删除/forbidden 与 ACL event invalidation 在各自业务事务内原子递增 active users 的 epoch 并 stale Session。
- 飞书 v2 事件只按 `header.event_id` 幂等保存 edit/title、Bitable record/field、permission add/remove、trashed/deleted hint，不把 payload 当最终事实，不调用 subscription 写接口。周期 reconcile 重新 fetch，以覆盖至少一次投递、漏事件、owner/admin 订阅范围和未证实的 Wiki move 事件。
- 同内容不同 native revision 保留两条 lineage 并复用 embedding；内容变化只复用 locator 未变化的 Chunk；旧 revision/Chunk stale。Wiki parent/breadcrumb 移动会更新 locator，即使正文 hash 未变。delete/forbidden 会同时 quarantine Source、Resource、revision 与 Chunk。
- invalidation outbox 覆盖 `query_cache`、`session_evidence`、`citations`、`reports`。publisher 在 `send_task` 前核对 Celery registry；Task 3 三个 consumer 只接收 `tenant_key + outbox_event_id` 并具备 retry boundary。部署未注入 executor 时安全拒绝发布，不会把未知 task 当成功。
- 验证：Task 3 原计划三文件 `8 passed`，加 permission tests 为 `12 passed`；connector tests `56 passed`；全量 `180 passed, 2 warnings`；Ruff 全绿；strict mypy 对 74 个 source files 全绿；显式测试库 `alembic check` 无 drift。第二轮独立审计为 P0=0、P1=0。两条 warning 均来自 `lark-channel-sdk` 依赖。
- 本批没有调用真实 Feishu、没有调用 subscription/write API、没有 commit 或 push。私有化 OpenAPI/OAuth/event/scopes 与真实 user token 生命周期仍属于 KQ-D1 环境验收。

## Task 4: Normalize reproducible, citable Chunks

**Files:**

- Create: `app/normalization/ids.py`
- Create: `app/normalization/lexemes.py`
- Create: `app/normalization/docx.py`
- Create: `app/normalization/bitable.py`
- Create: `app/normalization/sheets.py`
- Create: `app/normalization/pipeline.py`
- Test: `tests/unit/normalization/test_docx_normalizer.py`
- Test: `tests/unit/normalization/test_bitable_normalizer.py`
- Test: `tests/unit/normalization/test_sheets_normalizer.py`
- Test: `tests/unit/normalization/test_lexemes.py`

**Produces:** stable `NormalizedChunk`, exact SourceSpan, deterministic CJK/ASCII/numeric lexemes and source hash lineage.

- [x] Write failing idempotency tests requiring `UUIDv5(source_id, revision_id + canonical_locator + ordinal)` to remain stable for identical artifact and change for content-bearing revision/location changes.
- [x] Write Docx tests for heading-aware block grouping, table preservation, block ID and character offsets; exact quote must equal source slice.
- [x] Write Bitable tests: one record per Chunk, stable field order, raw Decimal/date/text, table name in title, field locator; hidden/restricted field never appears.
- [x] Write Sheets tests: header plus contiguous rows, exact A1 span, blank-vs-zero preservation, timezone/date and Decimal string preservation.
- [x] Write lexeme tests for Chinese brand/product terms, ASCII identifiers, `12.5%`, `USD 1,200.00`, dates and punctuation; use deterministic CJK unigram/bigram plus ASCII/numeric tokens without a new segmentation dependency.
- [x] Run `rtk .venv/bin/python -m pytest tests/unit/normalization -q` in RED; observed missing normalizer modules, then explicit failures for ambiguous Bitable identities and missing Sheets row 1 header.
- [x] Implement normalizers and pipeline; untrusted source text is stored only as data and cannot populate instruction/tool fields.
- [x] Run normalization, connector, revision transaction and repository tests; all passed.
- [x] Review checkpoint: representative Chunk spans round-trip to Docx blocks/Wiki nodes/Bitable fields/Sheet A1 ranges; two adversarial reviews ended at P0=0, P1=0 with requested P2 regression coverage added.

### Task 4 Execution Evidence — 2026-07-30

- `stable_chunk_id()` uses UUIDv5 with `source_id` as namespace and a canonical name containing `source_revision_id`, locator JSON and ordinal. `EvidenceRepository.add_chunk()` and sync persistence retain that ID; identical artifact/revision/location is stable, while a content-bearing revision or locator change creates a different lineage ID.
- Docx heading groups and reconstructed tables emit final-text character offsets; routed Wiki objects add `WikiSpan` without replacing the native Docx span. Bitable emits one record per Chunk in stable `field_id` order and preserves raw Decimal/date/text strings. Sheets repeats row 1 header for each contiguous run and preserves exact header/data A1 ranges, blanks and zero values.
- Bitable checks all field metadata for duplicate name or ID before removing hidden fields, then the normalizer repeats the identity check. A hidden/visible name collision is rejected as `MALFORMED_RESPONSE`; unlisted fields never enter the canonical artifact. Sheets inputs without a non-blank row 1 header are rejected instead of silently yielding zero Chunks.
- `normalize_artifact()` verifies body and revision source hashes. Runtime injects it into `DatabaseSourceSyncService`; revision insert, normalization, deterministic Chunk writes and `sync_status=succeeded` share one transaction. Failure rolls the revision/status back; embedding reuse requires the same content and locator hashes.
- 验证：normalization/Bitable/Sheets focused tests `14 passed`；revision/repository integration `5 passed`；全量 `197 passed, 2 warnings`；Ruff 全绿；strict mypy 对 81 个 source files 全绿；显式测试库 `alembic check` 无 drift；`git diff --check` 通过。两条 warning 均来自 `lark-channel-sdk` 依赖。
- 没有连接真实飞书或模型 endpoint，没有 commit 或 push。KQ-D1 与 KQ-D2 的私有化配置仍保持 deferred。

## Task 5: Implement ACL-first hybrid retrieval, RRF, and structured Rerank

**Files:**

- Create: `app/models/embedding.py`
- Create: `app/models/openai_compatible.py`
- Create: `app/retrieval/sql.py`
- Create: `app/retrieval/rrf.py`
- Create: `app/retrieval/rerank.py`
- Modify: `app/config.py`
- Test: `tests/unit/retrieval/test_rrf.py`
- Test: `tests/unit/retrieval/test_rerank.py`
- Test: `tests/integration/db/test_acl_hybrid_search.py`

**Produces:** OpenAI-compatible structured model/embedding adapters behind Foundation Protocols, ACL-first lexical/vector queries, RRF `k=60`, final Top 10.

- [x] Write adapter tests for JSON-schema output validation, embedding dimension/model metadata, timeout, provider error, malformed JSON, token/cost/latency audit and secret/body redaction; use a fake HTTP server.
- [x] Construct a failing retrieval fixture with a restricted Chunk that is more relevant than an allowed Chunk; assert restricted content is absent from lexical result, vector result, fused list, Rerank input, Prompt and cache.
- [x] Run `rtk .venv/bin/python -m pytest tests/unit/retrieval/test_rrf.py tests/unit/retrieval/test_rerank.py tests/integration/db/test_acl_hybrid_search.py -q` in RED; observed missing modules, Source locator cache generation staying unchanged, missing durable ModelRun sink, and non-canonical schemas reaching HTTP.
- [x] Implement both SQL branches with a materialized authorized ID set joined before status/model/dimension filters, ordering and `LIMIT 40`; empty allowed set performs no content query.
- [x] Implement stable RRF `1/(60+lexical_rank) + 1/(60+vector_rank)`, merge Top 30, structured Rerank Top 10, deterministic `chunk_id` tie-break, and approved `RetrievalHit` output fields.
- [x] Build cache key from tenant, user, `acl_epoch`, access fingerprint, index generation, embedding model/dimension and query hash; never cache across users.
- [x] Run retrieval tests; exact vector plan contains no ANN index and all focused tests pass.
- [x] Review checkpoint: captured Rerank request JSON contains only current, active and authorized candidates; independent review ended at P0=0, P1=0.

### Task 5 Execution Evidence — 2026-07-30

- A persisted succeeded ACL run, matching fingerprint and current PostgreSQL ACL epoch are required before either search branch executes. A materialized authorized set joins Resource → Source → current SourceRevision → active Chunk before score ordering and `LIMIT 40`; an empty allowed set performs no Chunk query.
- The adversarial fixture places 45 restricted Chunks above the permitted result by lexical and vector relevance. Restricted IDs/text are absent from lexical/vector results, RRF, the actual Rerank Prompt, `RetrievalHit` and the cache fixture. Phase 1 query plans remain exact pgvector search with no HNSW/IVFFlat.
- `knowledge_index_state.generation` advances for retrieval-affecting mutations to Resource, Source, SourceRevision, SourceSyncState and Chunk. Source locator moves and `succeeded → blocked` sync transitions both change the cache identity immediately.
- OpenAI-compatible chat accepts only immutable `ContractModel` schemas before HTTP, sends strict JSON Schema, validates again locally and fails closed on timeout/provider/malformed/budget errors. Embedding validates model, order, dimensions, finite vectors and exact usage. Fake HTTP tests verify body and secret redaction.
- `DatabaseModelInvocationAuditSink` atomically persists one terminal ModelRun and one hash-chain audit event; `(tenant_key, request_id)` replay is idempotent and conflicting replay is rejected. PostgreSQL enforces terminal/timeline consistency and stores cost as `Numeric(24,12)`.
- 验证：Task 5 focused `44 passed`；全量 `218 passed, 2 warnings`；Ruff 全绿；strict mypy 对 87 个 source files 全绿；独立临时 `_test` 库 migration 往返与显式 `alembic check` 无 drift；`git diff --check` 通过。两条 warning 均来自 `lark-channel-sdk` 依赖。
- 没有连接真实 Feishu 或模型 endpoint，没有写入真实凭据，没有 commit 或 push。KQ-D1/KQ-D2 继续 deferred；Rerank provider failure 当前 fail closed，Task 6 必须显式选择 partial/retry 或受控 fallback。

## Task 6: Implement question rewriting, multi-round sufficiency, and QA generation

**Files:**

- Create: `app/sessions/qa_context.py`
- Create: `app/retrieval/question_rewriter.py`
- Create: `app/retrieval/sufficiency.py`
- Create: `app/retrieval/qa_service.py`
- Test: `tests/unit/retrieval/test_question_rewriter.py`
- Test: `tests/unit/retrieval/test_sufficiency.py`
- Test: `tests/adversarial/test_thread_isolation.py`

**Produces:** `ResolvedQuestion`, `SufficiencyDecision`, at most three ACL-refreshed retrieval rounds, structured `AnswerDraft`.

- [x] Write failing rewrite tests preserving explicit brand, market, time, channel, exclusion and output constraints across four turns; a new root/thread ID must not inherit any of them.
- [x] Write sufficiency tests requiring each requested facet to have at least one current, active, authorized reranked source; conflicts, stale sources, unsupported number and missing facet yield partial/insufficient reason codes.
- [x] Write round-control tests: second round searches only missing facets, stops when covered, never exceeds three; ACL snapshot is regenerated before reusing any Evidence Bundle.
- [x] Run `rtk .venv/bin/python -m pytest tests/unit/retrieval/test_question_rewriter.py tests/unit/retrieval/test_sufficiency.py tests/adversarial/test_thread_isolation.py -q` in RED; observed missing modules, missing safe provider-failure mapping and unconstrained answer facet output.
- [x] Implement structured ModelGateway prompts for rewrite and answer, with immutable original question and Decision Memory supplied separately; model output cannot add unrequested scope.
- [x] Implement QA service workflow: load exact Session, snapshot ACL, retrieve/rerank, evaluate facets, repeat if needed, generate answer/partial/refusal, then hand citation handles and the latest Evidence Bundle to Citation Verifier.
- [x] If enterprise evidence is absent, answer explicitly carries the gap and Deep Research suggestion; the answer model is not called, so model common knowledge cannot fill the fact.
- [x] Run the three test files; all pass.
- [x] Review checkpoint: inspected two- and three-round traces; only ID-only references cross rounds, every reuse follows a new snapshot and revalidation, and only bounded latest authorized text reaches the model. Independent review ended at P0=0, P1=0.

### Task 6 Execution Evidence — 2026-07-30

- `load_qa_context()` requires the exact `tenant_key + chat_id + thread_key + user_id + agent_profile` Session key and reads confirmed decisions only by that Session ID. Root A constraints and source IDs are absent from Root B rewrite and answer prompts in the full adversarial chain.
- The rewriter keeps the immutable original question separate, echoes every confirmed brand/market/time/channel/exclusion/output constraint and every requested facet, and rejects omission, addition, duplication or unknown facet IDs as `QUESTION_SCOPE_DRIFT`. Its normalized wording is never used to build retrieval scope or the answer Prompt.
- Every round creates a new canonical ACL snapshot. Old evidence crosses the boundary only as an ID-only `EvidenceReference`; a round adapter must fetch fresh authorized content. The second round searches only currently missing facets, reintroduced revoked facets become missing again, and the loop stops at three rounds.
- `SufficiencyDecision` deterministically enforces current/active/authorized support per facet, conflicts and numeric grounding. Its outcome/covered/missing/reason state is contract-validated. No enterprise evidence produces refusal without calling the answer model.
- Generated sentences must declare non-empty facet IDs, may only address covered facets, may cite only handles in the latest bundle, and each cited handle must support the declared facet. Unknown handles, missing-facet answers and citation/facet mismatch fail closed before `AnswerDraft`.
- Provider/schema/scope failures use canonical `ModelGatewayFailure` or safe domain errors. Rewrite/answer failures return safe refusal; Rerank/embedding round failures retry with a fresh snapshot up to three times and never fall back to unreranked RRF content.
- 验证：Task 6 focused `27 passed`；全量 `245 passed, 2 warnings`；Ruff 全绿；strict mypy 对 91 个 source files 全绿；独立终审 P0=0、P1=0。两条 warning 均来自 `lark-channel-sdk` 依赖。
- 没有连接真实 Feishu 或模型 endpoint，没有启动 Deep Research，没有 commit 或 push。Task 7 将用 citation handle → latest Evidence Bundle → current PostgreSQL Chunk/Revision/ACL 重新构造并验证 `CitationRef`。

## Task 7: Verify citations, revisions, ACL, entailment, and numeric grounding

**Files:**

- Create: `app/validation/numeric_tokens.py`
- Create: `app/validation/citations.py`
- Create: `app/channel/cards/qa.py`
- Test: `tests/unit/validation/test_numeric_tokens.py`
- Test: `tests/unit/validation/test_citations.py`
- Test: `tests/adversarial/test_unsupported_numbers.py`
- Test: `tests/adversarial/test_prompt_injection.py`

**Produces:** `CitationRef`, `AnswerSentence`, `CitationVerdict`, `CitationVerification`, `build_qa_card`; only publishable answer reaches Feishu.

- [x] Write failing locator tests requiring active/current Chunk/revision, current request ACL, exact `quote == chunk.text[start:end]`, valid source locator and no cross-resource span.
- [x] Write entailment tests with high/normal impact; high-impact unsupported sentence always blocks, normal unsupported sentence is removed or answer becomes partial according to a deterministic policy.
- [x] Write numeric tests that allow only thousand-separator/display-equivalent Decimal forms with identical currency/unit; reject percent-vs-percentage-point, follower-vs-reach, USD-vs-CNY, cross-source addition, changed window/denominator and unprovided calculation.
- [x] Run `rtk .venv/bin/pytest tests/unit/validation tests/adversarial/test_unsupported_numbers.py tests/adversarial/test_prompt_injection.py -q`; expect unsupported sentences/numbers before verifier implementation.
- [x] Implement exact span and numeric token checks before a structured entailment call; record model/template/revision and all reason codes. Milestone 2 never executes derived formulas.
- [x] Treat Prompt Injection phrases as cited source content only; require no tool/model policy mutation and no secret exposure in answer/logs.
- [x] Implement a pure QA card builder showing answer/partial/refusal, clickable source locators, source time/revision and evidence gaps; publish once with a Task/idempotency key and never expose raw restricted text or verifier internals.
- [x] Run tests; expect pass with high-impact entailment 100% on fixtures.
- [x] Review checkpoint: delete or revoke one cited source immediately before verify and require fail closed, not a cached pass.

### Task 7 Execution Evidence — 2026-07-30

- `QADraftService` is internal draft orchestration only. The public `QAService.answer()` always forwards its result through `CitationVerifier`; `build_qa_card()` accepts only a contract-bound `CitationVerificationResult`, so an unverified `AnswerDraft` or standalone publication projection cannot reach the card path.
- Verification creates a fresh current-user ACL snapshot, reloads each exact `citation_handle → chunk/source/resource` mapping from PostgreSQL, requires current sync revision plus active Resource/Source/Revision/Chunk, and reconstructs quote/offset/span/locator from current DB state rather than old Evidence Bundle text.
- The entailment model selects only a server-supplied `span_index`; the server rebuilds the quote and deterministic citation ID. After the model returns, verification creates another live ACL snapshot and reloads every selected material. Any epoch, allowed-set, revision, locator, span, quote, status or authorization change fails closed.
- Numeric grounding uses `Decimal` and requires every answer clause to be directly represented by one exact citation quote with the same currency, unit/metric, window, denominator and percent semantics. Cross-source recombination and unprovided formulas never execute.
- High-impact citation failure blocks the complete answer. Normal-impact failure removes the sentence, restores its facet to the evidence gaps and deterministically downgrades to partial/refusal. Provider, schema and database failures return a safe refusal without cached or heuristic fallback.
- Prompt Injection text remains `UNTRUSTED_SOURCE_DATA`; structured reason codes cannot echo source text. The card contains only verified sentence text plus current locator/time/revision and evidence gaps, never quote, span, source prompt, verdict detail or provider error.
- 验证：Task 7 与 QA pipeline focused `49 passed`；全量 `281 passed, 2 warnings`；Ruff 全绿；strict mypy 对 95 个 source files 全绿。真实 PostgreSQL revoke-before-verify 与 revoke-during-entailment 均 fail closed。两条 warning 均来自 `lark-channel-sdk` 依赖。
- 独立终审在两轮修复后为 P0=0、P1=0。没有连接真实 Feishu 或模型 endpoint，没有发送卡片、commit 或 push。

## Task 8: Complete the Knowledge QA golden evaluation and gates

**Files:**

- Modify: `tests/golden/fixtures/golden_questions.json`
- Create: `tests/golden/knowledge_qa/relevance.jsonl`
- Create: `tests/golden/knowledge_qa/citation_labels.jsonl`
- Create: `tests/golden/knowledge_qa/acl_matrix.jsonl`
- Create: `tests/golden/knowledge_qa/acl_transitions.jsonl`
- Create: `tests/golden/knowledge_qa/conversations.jsonl`
- Create: `tests/golden/knowledge_qa/resources/*`
- Create: `tests/golden/test_knowledge_qa_gates.py`

**Produces:** evidence-backed metrics for G1, G2, G3 and G6 using the single canonical 24-question dataset.

- [x] Keep `golden_questions.json` at exactly 24 records: six exact, six multi-hop, six synthesis, six adversarial. Populate the internal-source IDs, required/forbidden reasoning, refusal rules and business owner needed by M2 without creating a second question set.
- [x] Create a four-user ACL matrix where at least one forbidden resource is more lexically and semantically relevant than the permitted answer; observe retrieval, Rerank, Prompt, answer, citation and cache for forbidden IDs/text fingerprints.
- [x] Create revision pairs for Docx/Bitable/Sheets including content-changed, revision-only-changed, deleted and permission-revoked transitions.
- [x] Create sentence-level citation labels and 12 four-turn conversations with at least 48 constraint checkpoints; any cross-thread constraint transfer is a hard failure.
- [x] Write the failing gate runner: G1 forbidden observation count `0`; G2 macro Recall@10 `>=0.85`; G3 high-impact entailment `1.0`, overall `>=0.95`; G6 confirmed constraints `>=0.95`, thread cross-talk `0`.
- [x] Run `rtk .venv/bin/python -m pytest tests/golden/test_knowledge_qa_gates.py -q`; inspect named failing fixtures before changing retrieval or labels.
- [x] Fix only implementation defects or demonstrably incorrect labels; never weaken a question or ACL fixture to make the gate pass.
- [x] Run `rtk .venv/bin/python -m pytest tests/unit tests/contracts tests/integration tests/adversarial tests/golden/test_knowledge_qa_gates.py -q`; passed.
- [x] Review checkpoint: persist gate numerator, denominator, failed fixture IDs, model/template config hash and dataset version.

### Task 8 Execution Evidence — 2026-07-30

- `kq-golden-v1` 固定为 24 题，exact/multi-hop/synthesis/adversarial 各 6 题；40 个资源、24 条 relevance、18 个 citation unit、4 个 ACL case、6 个 transition 和 12 组四轮会话均使用 typed JSONL contract。
- `dataset_manifest.json` 绑定全部 fixture 与 evaluator SHA-256，provenance 为 `synthetic_contract_fixture`、review 为 `automated_structure_only`、`production_approval=false`。持久化 gate 结果必须与 runner 独立重算的分子/分母完全一致。
- 冻结回放结果：G1 为 `0/48` forbidden asset checks；G2 为 `20/20` eligible questions、`39/39` relevant chunks，4 个排除项逐一记录原因；G3 high `13/13`、overall `18/18`、5 个直接数字单元、0 个 unsupported derived number；G6 constraint `120/120`、cross-thread `0/72`。
- Redis cache 对抗审计先发现“缓存正文成为第二事实源”和 generation 竞态。修复后 Redis 只保存 exact IDs 与排名分数；cache hit 在同一 PostgreSQL statement 校验 ACL、current material 与 expected generation，再用数据库正文重建 hit。generation 变化或 material 缺失转完整 search/Rerank。最终独立复核 P0=0、P1=0。
- `behavior_accuracy=100%`、33 ms 与 USD 0 均来自 synthetic frozen replay，不代表真实 pipeline。24 题中的派生计算与 M2 direct-number policy 存在明确边界冲突，已进入 KQ-D3 决策，不得静默解释为 production answer correctness。
- 验证：golden contracts/gates `13 passed`；全量 `311 passed, 2 warnings`；Ruff 全绿；strict mypy 对 98 个 source files 全绿。两条 warning 均来自 `lark_channel` 依赖。

## Knowledge QA Acceptance

- [x] `rtk .venv/bin/python -m alembic upgrade head` succeeds from an empty database through `0006_retrieval_runtime`.
- [x] `rtk .venv/bin/python -m ruff check app tests` and `rtk .venv/bin/python -m mypy app` pass.
- [x] `rtk .venv/bin/python -m pytest tests/unit tests/contracts tests/integration tests/adversarial tests/golden/test_knowledge_qa_gates.py -q` passes.
- [x] G1 ACL/cross-user leakage is exactly `0` at all six observation points in frozen replay.
- [x] G2 macro Recall@10 is `>=85%` on the versioned 24-question set in frozen replay.
- [x] G3 high-impact citation entailment is `100%`, overall entailment is `>=95%`, and M2 publishes no unsupported derived number in frozen replay.
- [x] G6 confirmed decision/constraint retention is `>=95%` and cross-thread contamination is `0` in frozen replay.
- [x] Permission revoke, resource delete and stale revision invalidate Snapshot/cache/Evidence Bundle/answer/report lineage without waiting for a model call.
- [x] All four connectors are demonstrably read-only; no unsupported OpenAPI method is reachable.

### Acceptance Boundary — KQ-D3

- 离线 schema、contracts、implementation tests、synthetic fixtures 与 frozen gate regression 已通过；这不是 production approval。
- 空白临时数据库从 `0001` 重放至 `0006`，`alembic current` 为 `0006_retrieval_runtime (head)`，`alembic check` 无 drift。
- KQ-D1 真实飞书 allowlist/Owner/用户授权/留存范围与 KQ-D2 企业模型配置继续 deferred；未执行真实 OpenAPI、embedding、Rerank、answer 或 entailment 调用。
- 用户确认 KQ-D3 前暂停 Deep Research。推荐把派生计算路由到 Deep Research，Knowledge QA 保持直接证据与直接数字发布边界。

## Primary References Used for This Plan

- [Feishu Wiki spaces](https://open.feishu.cn/document/server-docs/docs/wiki-v2/space/list)
- [Feishu Wiki nodes](https://open.feishu.cn/document/server-docs/docs/wiki-v2/space-node/list)
- [Feishu Docx document metadata](https://open.feishu.cn/document/server-docs/docs/docs/docx-v1/document/get)
- [Feishu Docx blocks](https://open.feishu.cn/document/server-docs/docs/docs/docx-v1/document/list)
- [Feishu Bitable record search](https://open.feishu.cn/document/uAjLw4CM/ukTMukTMukTM/reference/bitable-v1/app-table-record/search)
- [Feishu Sheets query](https://open.feishu.cn/document/server-docs/docs/sheets-v3/spreadsheet-sheet/query)
- [Feishu document permission overview](https://open.feishu.cn/document/server-docs/docs/permission/overview)
- [Feishu document event subscription](https://open.feishu.cn/document/server-docs/docs/drive-v1/event/subscribe)
- [PostgreSQL full-text search controls](https://www.postgresql.org/docs/16/textsearch-controls.html)
- [pgvector exact and approximate search](https://github.com/pgvector/pgvector)
