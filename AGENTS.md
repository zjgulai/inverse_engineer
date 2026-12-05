# Project Agent Guidance

在修改本项目前，先阅读：

- `docs/README.md`，按其中的权威性与阅读路线定位当前文档。
- `docs/governance/document-lifecycle.md`，涉及新增、迁移、归档或删除文档时遵守其生命周期和 Evidence path/hash 规则。
- 涉及跨层架构或外部能力融合时，读取 `docs/architecture/system-overview.md` 与 `docs/governance/external-capability-integration.md`。

1. `docs/superpowers/specs/2026-08-09-reverse-engineering-skill-factory-design.md`
2. 涉及 M0 preflight、RPC 或 process cleanup 时，读取 `docs/superpowers/specs/2026-08-10-project-preflight-rpc-design.md`
3. `docs/superpowers/plans/2026-08-09-reverse-engineering-program-roadmap.md`
4. 当前 M0/M1-A 子阶段对应的 `docs/superpowers/plans/2026-08-09-reverse-engineering-m*.md`
5. `docs/evaluation/project-status.json` 与 `docs/evaluation/status-register.md`
6. `docs/operations/development-verification.md`
7. `docs/superpowers/specs/2026-07-29-automated-gtm-agent-design.md`
8. 当前 GTM 阶段对应的 `docs/superpowers/plans/2026-07-29-gtm-agent-*.md`
9. 已完成阶段对应的 `docs/evaluation/*-acceptance.md`，确认门禁证据与未覆盖范围

实施顺序固定为 Foundation → Knowledge QA → Deep Research → Report and Pilot。后一阶段只有在前一阶段 Acceptance 全部通过并保留验证证据后才能开始。

通用逆向工程与 Skill Factory 演进顺序固定为 M0 → M1-A → M1-B → M2 → M3，具体门禁以 `2026-08-09-reverse-engineering-skill-factory-design.md` 为准。GTM 仍是第一个 Domain Pack，不得用新平台实现绕过现有 GTM 阶段的 deferred 验收边界。

项目级约束：

- 所有 shell 命令以 `rtk` 开头。
- 不使用 worktree；当前审计 baseline 是 `main` 上的 `5d1b0ff chore: establish project baseline`。未经用户进一步明确要求，不 commit 或 push。
- 跨模块接口以设计规格和 Foundation 计划中的 canonical Pydantic/Protocol 为准，不创建重复的近似类型。
- `app/reverse/*`、`docs/reverse_engineering/*` 与 `docs/evaluation/2026-08-09-report-pilot-acceptance.md` 作为首次基线中的未验收草稿保留；在 M1-A/M1-B 按新设计规格重新验证前，不得把它们当作 canonical contract、已发布 Skill 或 Report/Pilot Acceptance。
- PostgreSQL 是 Task、权限、Evidence、Claim、Report 与预算状态的唯一事实来源。
- Phase 1 所有连接器只读，不新增任何外部写工具。
- 每个实施 Task 按计划先写失败测试，再做最小实现，完成后运行该 Task 的验证命令和 review checkpoint。
- 本项目测试统一使用 `rtk .venv/bin/python -m pytest ...`；不要直接调用 `.venv/bin/pytest`，以免 editable package 的解释器路径发生偏差。
- 当前机器的共享 `uv` archive cache 已发现跨包 null-byte/metadata 损坏；本项目安装或重建依赖时使用 `rtk uv sync --locked --python 3.12 --extra dev --no-cache`，除非先独立验证缓存已重建且完整。
- Feishu Channel 默认 disabled；私有化 API/account URL、App 凭据引用、传输方式和 scopes 未齐全时，不得构造或启动真实 transport。`connect()` 会访问外部飞书，只能在 F-D1 配置与连通性门禁中显式执行。
- Foundation 的 1,000 事件离线基准测量的是应用事务提交 P95，不是飞书协议 ACK。真实签名、协议 ACK、事件 delivery 与 scopes 必须在私有化环境单独验收，不能用 fake SDK boundary 的结果代替。
- Task stage、outbox 与 audit 的恢复和追踪以 PostgreSQL lease、幂等键及 `correlation_id` 为准；Redis/Celery header 和 OpenTelemetry TraceContext 只传递上下文，不能成为业务事实源。
- 当前 migration head 是 `0019_m1a_report_integrity`；`0016`–`0019` 的 M1-A schema 已离线验收（见 `docs/evaluation/project-status.json`），Deployment/Live 边界仍以 `docs/operations/development-verification.md` 为准。Knowledge QA 的 schema 边界仍是 `0006_retrieval_runtime`。`Source` 稳定身份只由 `(tenant_key, connector_name, external_id)` 决定，`source_locator` 是可更新位置；禁止把 Wiki/Docx 移动误建成第二个 Source。
- `Source.resource_id` 只允许从空值绑定一次，绑定后不得改绑；否则旧 ACL 快照可能被绕过。`root_source_id` 与稳定身份字段同样不可变。
- `SourceRevision.revision_fingerprint` 表示原生修订身份并负责幂等，`source_hash` 只表示内容相同与 embedding 复用；同内容、不同原生 revision 必须保留两条 lineage。
- 只有具备非空 locator、SourceSpan、正文和 `untrusted_content=true` 的 Chunk 才能是 active；旧 schema 升级的 Chunk 一律先标 stale，未重新 normalization 前不得召回。
- ACL snapshot run/entry 是追加式证据：entry 只能在 running run 中插入，run 只能从 running 一次性结束为 succeeded/failed；成功 fingerprint 使用 PostgreSQL 内置 SHA-256 对排序后的 allowed resource IDs 计算，应用角色不得 UPDATE/DELETE entry 或 DELETE run。
- Knowledge QA Phase 1 只使用 pgvector exact search 和 PostgreSQL weighted FTS/GIN，不建 HNSW/IVFFlat；检索实现后仍须在 lexical/vector SQL 的 LIMIT 前完成 tenant + ACL 过滤。
- Knowledge QA Task 1–8 离线实现与冻结回放 Acceptance 已完成；验收边界记录在 `docs/evaluation/2026-07-30-knowledge-qa-acceptance.md`。用户已在 KQ-D3 确认选择 A，允许在 KQ-D1/KQ-D2 继续 deferred 的边界下进入 Deep Research；真实 Feishu transport、文档同步和模型调用仍未获生产批准。Task 2 采用 `DiscoveredSource → PostgreSQL resolver → SourceRef → fetch-time verifier`，并将四类批准根注入封闭 Registry；未取得 allowlist、Owner、用户授权方式与保留范围确认前不得连接真实文档。
- Current-user permission 固定使用 user credential 调用 `members/auth?action=view`；每个 retry attempt 必须经过 tenant-scoped PostgreSQL limiter。snapshot 完成事务必须锁定 ACL epoch 并重新核对 eligible inventory；delete/forbidden 和 ACL hint 必须在同一业务事务推进 epoch、stale Session 与写 invalidation outbox。
- 飞书文档事件只是不可信 hint，Phase 1 不调用 subscription 写接口；正确性依赖重新 auth/fetch 与周期 reconcile。Task 3 Celery consumer 必须在部署 composition 中注入 executor 并显式注册；未注册时 publisher 必须失败关闭，不能发送未知 task。
- Task 4 的 Chunk ID 使用 source/revision/canonical locator/ordinal 的 UUIDv5；normalization、Chunk 写入与 sync success 必须保持同一 PostgreSQL 事务。Bitable 在过滤 hidden field 前必须对完整 field metadata 做 name/ID 歧义检查；Sheets 缺失或空白 row 1 header 必须 fail closed。
- Task 5 检索必须持有 persisted succeeded ACL snapshot 与 current epoch；lexical/vector 的 ACL、status、current revision、model/dimension 过滤必须先于各自 `LIMIT 40`。检索代际由 Resource、Source、SourceRevision、SourceSyncState 与 Chunk 变更共同推进；ModelRun 与 hash-chain audit event 必须同事务写入，`tenant_key + request_id` 幂等冲突 fail closed。Rerank provider failure 当前不回退，Task 6 只能显式转 partial/retry 或采用另行测试批准的受控 fallback。
- Task 6 只按精确 Session 五段键读取 Decision Memory；旧 Evidence Bundle 正文不得跨轮复用，只能在新 ACL snapshot 下用 ID-only reference 重新验证。每轮只查 missing facets，最多三轮；rewrite/answer provider failure 安全拒答，Rerank/embedding round failure 用新 snapshot 重试且不得回退到未 Rerank 的 RRF。生成句必须声明 covered facet，并由最新 bundle 中支持该 facet 的 citation handle 引用。
- Task 7 的公开 `QAService.answer()` 必须强制经过 `CitationVerifier`；`QADraftService` 结果不得进入卡片或发布。引用在 entailment 前后都必须创建实时 ACL snapshot 并从 PostgreSQL 重载 exact material，期间 epoch、allowed set、revision、locator、span、quote、status 或授权任一变化都 fail closed。卡片只接收 contract-bound `CitationVerificationResult`，不得接收 standalone publication、Evidence Bundle、quote、span 或 verifier 内部错误。
- Redis retrieval cache 只能保存 ID 与排名分数，禁止保存 Evidence 正文、locator 或授权状态。cache hit 必须在同一 PostgreSQL statement 下重验 current snapshot、exact material 与 expected index generation；generation 改变或 material 缺失时执行完整 search/Rerank，Redis 不得成为 Evidence 事实源。
- `kq-golden-v1` 是 `synthetic_contract_fixture`，仅证明离线 contract/gate regression；不得把 100% frozen metrics、33 ms 或 USD 0 表述为真实 Feishu/模型/生产质量。M2 只发布直接数字，派生计算必须在 KQ-D3 明确选择后路由到 Deep Research 或另行批准的 deterministic formula engine。
- Deep Research Task 1–3 离线验收已完成，证据与未覆盖范围记录在 `docs/evaluation/2026-07-30-deep-research-task1-acceptance.md`、`docs/evaluation/2026-07-30-deep-research-task2-acceptance.md` 与 `docs/evaluation/2026-08-03-deep-research-task3-acceptance.md`。用户已在 DR-D1 确认 A：默认 `USD 5.00 / 30 分钟 / 30 个来源`，最多 8 个子问题和 2 轮扩展；真实私有化 Feishu transport 仍未验收，本批次停在 Task 4 之前。
- `ResearchContractRevision` 与 approval 是 PostgreSQL append-only 证据；预算必须绑定 exact approved revision，所有 `NUMERIC(24,12)` cost 在事务前拒绝不可精确表示的输入。work-item dependency INSERT 必须先锁 tenant/task 对应的 `research_tasks` 行，再做 tenant/task-scoped recursive cycle check；应用角色不得 UPDATE dependency edge 绕过 DAG 门禁。
- Research plan action token 绑定 tenant/actor/action/task/contract revision/hash/task row version，服务端只保存 domain-separated HMAC digest，最长 14 天；token/receipt append-only，应用角色只有 SELECT/INSERT。只有 current active actor、current contract revision 和 `AWAITING_APPROVAL` row version 可以批准预算。
- Research card callback 的授权与审计时间只使用 trusted server clock；Feishu `event_at` 不参与 expiry 决策。可信 task callback 必须把 inbound、receipt、outbox、audit 统一到 task `correlation_id`；已识别拒绝同时绑定 task/session，畸形/未知 action 只保存脱敏坐标 hash。Feishu timestamp normalization 必须支持 s/ms/us/ns。
- `APPROVE` 必须在同一事务写 exact approval/budget、`QUEUED`、execution deadline、outbox、receipt 与 audit；`MODIFY` 只能追加 `n+1` revision 并继续 `AWAITING_APPROVAL`；`CANCEL` 不得创建 budget。callback 内禁止 connector、model 或 worker 调用。
- Task 3 的 stage executable policy 只有一份：普通运行态允许正常 stage，`AWAITING_APPROVAL` 只允许 `AWAIT_APPROVAL`；repository 与 outbox reconciler 必须共用它。每个 runtime aggregate/event 只有一条 logical outbox，publisher live fence 不得被 stage retry 抢占；retry 到期后才允许 rearm。
- work item 终态与同 attempt worker-run 终态必须同事务收敛，推进新 attempt 前所有旧 attempt worker-run 都必须已结束。stage/work/outbox 的 lease liveness、publisher claim/completion、retry availability 与 stage replay due 使用 PostgreSQL `statement_timestamp()`；不能用应用 fake future 绕过数据库 fence。离线 embedded `solo` worker 不等于 prefork `SIGKILL`、生产 broker durability 或多节点故障验收。
- runtime Celery kwargs 只携带 `stage_run_id` 或 `work_item_id`，header 只允许 trace/correlation context；禁止在 stage/work delivery header 复制 `tenant_key`、`outbox_event_id` 或正文。reconciler 必须在 SQL `LIMIT` 前过滤 terminal、不可执行和 DB-live lease，避免历史 backlog 饥饿 actionable row。
- `0011`–`0015` 是对旧 stamp 和漂移 schema 的前向安全纠正；`0015` 恢复 work hash/global ID guards、logical dispatch unique index、deferred work/worker pair guard、outbox DB-clock guard 与五张 runtime 表的 exact ACL。duplicate dispatch、非法 hash/ID 或不一致 worker pair 的 preflight 失败时保留原 stamp/业务行供人工处置。生产 migration 必须由独立 non-superuser LOGIN migrator 执行并先 drain worker；本地 owner `SET ROLE gtm_agent_app` 只证明权限 contract，不是生产身份验收。
- `.ua/knowledge-graph.json` 是可再生的本地理解产物，不是 canonical Capability Graph、状态事实源或 Acceptance Evidence；不得用它升级任何 implementation/verification 状态。
- 若代码、架构、测试方式与设计规格或计划不一致，先更新相应长期文档并说明原因，不得静默漂移。
