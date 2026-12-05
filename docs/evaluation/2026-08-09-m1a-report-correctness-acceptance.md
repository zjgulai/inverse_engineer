# M1-A Report 正确性有界离线验收

日期：2026-11-07

状态：`ACCEPTED_OFFLINE`

范围：M1-A Report/Access/Staleness/Cards/Follow-up 子系统，即计划
`docs/superpowers/plans/2026-08-09-reverse-engineering-m1a-report-boundaries.md`
的 R1–R8 交付物：统一 publication policy 与确定性 Renderer、
`0019_m1a_report_integrity` 不可变 lineage/state events migration、
`ReportBundleBuilder` exact-facts 装配、幂等并发安全的 `ReportService.publish`、
真实 lineage 上的 staleness 传播、单一可线性化 `ReportReadService` 授权读取、
版本事实渲染的 Cards 与 signed action、五段键 Follow-up 隔离，以及覆盖上述
全部面的测试 harness。本文件不是完整 M1-A、Pilot、真实报告域名、Feishu auth
bridge、CI、Deployment、Live 或 production Acceptance。

## 结论

Report 子系统在本机离线环境通过验收：R9 验证命令集中 unit 115 项、
PostgreSQL integration 75 项、adversarial/static 23 项全部通过；静态门禁
（ruff 全绿、mypy 检查文件零错误）、migration 门禁（head
`0019_m1a_report_integrity`、`alembic check` 干净）与 `git diff --check`
全部通过。R1–R8 的 tasks-first 证据（RED 首跑失败内容、GREEN 结果、review
checkpoint）已逐条记录在计划文件内，本验收在其上叠加 fresh 全量回归。

本结论不外推：真实 Feishu、真实模型/connector、真实报告域名与 auth bridge
（RP-D1 未批准，`AuthorizedReportLink` 在应用代码中从不构造）、Shadow/Pilot、
CI、Deployment、Live 与 production 均不在本验收范围内（见"明确不覆盖"）。
[`2026-08-09-report-pilot-acceptance.md`](2026-08-09-report-pilot-acceptance.md)
保持 `disputed`；本验收不继承其任何结论，ledger 中该条目不变。

## Repository 与冻结身份

- Repository：`/Users/lute/project/inverse_engineer`。
- Branch：`main`。
- Baseline：`5d1b0ff7c5f20508eabb0ecfe8d4f0d95039cfd0`（chore: establish
  project baseline）；其上为用户授权的批次 commit
  `ae419757572784646535cb1cf408628ba526f3d2`（feat: land M1-A
  runtime/evidence with harness split and T8 acceptance，含 R1/R2 文件）。
- 被测内容 = 上述 base + 当前 dirty working tree（R3–R8 Report 工作未
  commit）；本验收不声称 `git clean`，被测内容由下列 SHA-256 冻结
  （验收执行时点 2026-11-07 的当前内容，含已 commit 与未 commit 文件）。
- 未 stage、commit、push、访问 network、Feishu、model 或 connector；数据库
  仅限本机 Docker PostgreSQL 16（127.0.0.1:55433 共享 `gtm_agent_test` /
  127.0.0.1:55432 dev `gtm_agent`）与测试 harness 创建的一次性数据库。

### 被测工作树 manifest（R1–R8 变更文件，SHA-256）

| 文件 | SHA-256 |
| --- | --- |
| `app/reports/contracts.py` | `cfca19f28133824c7b9fda23be54898daaeeeb0713d93eec0c3f523e8a7308e4` |
| `app/reports/publication.py` | `0b2f55188c280aa274fef5343b329ac8cd0113dfea6f795a0dac92b09d11f942` |
| `app/reports/builder.py` | `c5010e4c5d173dcf7f06f9059046f0b0261991960526e6d176c64f27e84ac4f5` |
| `app/reports/renderer.py` | `992f53b49e0d1aa563df37dfd5574360e6456bba41f89b669f1c26580f42ce8e` |
| `app/reports/service.py` | `6f077a8625648e1dc4a0bcbbf473c647e565d3084bef973f6d31f8b1478b8249` |
| `app/reports/storage.py` | `434175c4a769997a3d0aaa4061cfc2f772772ded412b17e1d35609e0e1602cc3` |
| `app/reports/access.py` | `d69c8694a03107911876bd8876f96cf58f95dfe5cdd2f6ded9b2171d0b922039` |
| `app/api/report_routes.py` | `a9291dcc51881226b7e35d8762c565fceb7e9e34133c81e9960ae56d1c00f182` |
| `app/identity/report_tokens.py` | `220e3a27e5934ba549d05d124ee299ab1befb734d3dabb76cc385a1f2baba097` |
| `app/channel/cards/__init__.py` | `5f25c0b7f4bb789eee9ace289c0dd507f47a872ddb1b9f1c3a6b6dfcc6f97b6f` |
| `app/channel/cards/completion.py` | `f1ee089833f5cbcef852dc9d621a115feb1c89e5f8a17a3584bf4038f83c02c7` |
| `app/channel/cards/progress.py` | `323048144de742302b503d47f9525eb4b005f38cfad4828164c29b0cf077e3e5` |
| `app/channel/cards/qa.py` | `8d729050d5649f09ad32b49a134146d8355eeae772cbf8ac93f71f77a6f6a258` |
| `app/channel/handlers.py` | `930b8c8a0ea7df65e05ffefca9e52fdcffd357962fc1e4a78b5ca0f1f60c660e` |
| `app/sessions/followups.py` | `93768e1f232ae924fc68ce605ee21d26ed9bc3b6d8f7fd477595f2e9e4806254` |
| `app/sessions/service.py` | `07963025789ac888c34f933409fe5b755869ffcacaabb6f90d05bae9af975ce1` |
| `app/validation/staleness.py` | `4a6b59576284350713d77b4e73f9f6bcd0018eb162ba3be76916184f4e065689` |
| `app/tasks/runtime.py` | `2890522405da71f0fac908f7ace8ab79f3bd7fc89e25e6dc98d5dc0b40335b25` |
| `migrations/versions/0019_m1a_report_integrity.py` | `216121eac37639798ec7b7684b8958e7fa22c591697cfbbf9c954f46ab13597e` |
| `app/db/models/reports.py` | `a49c17c6970aa1967077b899ece0d7168ec4d85da637b11031aa968703ba4b79` |
| `app/db/models/__init__.py` | `4112e1960a98915c5dc87eaddfb1129a40652e55d45930374cb60fe38c3992cb` |
| `tests/unit/reports/test_bundle_builder.py` | `07d8ef19b0ae7a4bfaaac14145a5ea1727b388888c7591eaa004b9d335a0c434` |
| `tests/unit/reports/test_claim_card.py` | `94e632542f56bef8d0743b1e97726a2d7ef4562d6734903d21d72c30a605cab1` |
| `tests/unit/reports/test_publication_policy.py` | `258ee94e99ba9a85cf049d42d00a18b0cd1ae068d00a46d16bfe5cfea002f2c9` |
| `tests/unit/reports/test_renderer.py` | `43ed884bdfcf31f489ed879ba972873409ae8573c4841fd9a3d22cb1fc60d9a7` |
| `tests/unit/reports/test_report_service.py` | `d78e30eed72ae6f0d13158e18ab44471e00cd72ced051809ce57d529a991fda8` |
| `tests/unit/identity/test_report_tokens.py` | `454f67cfab8d3e745147f1d2a36ca9b1f3bce1e75cf0d1481c424671be5cb230` |
| `tests/unit/channel/test_progress_card.py` | `6c0daea82df56ee539a9297ae4ec84691adc8f5c1f45c92f34f20e099ea51f7b` |
| `tests/unit/channel/test_completion_card.py` | `989601a0fd4899c3978b7bac925d4ffea72c2591358fcbb8af68c17dd7a7753c` |
| `tests/unit/sessions/test_followups.py` | `7079d4af1e81ac87b782c94d848482fa55edb2e58334787ae0b4d4a06fef5846` |
| `tests/unit/validation/test_staleness.py` | `611d714dd8dd2e9d5b81a5793b2879ded1d27c1d22a5fd2b526d28c857faf293` |
| `tests/integration/db/test_report_integrity_schema.py` | `0b202b9244264ebdd159a2f89084eed21c22f44367dac0a4f29fb504ee1bcfc6` |
| `tests/integration/db/test_report_integrity_migration.py` | `e50787a27b4a9e5cc26f1e66de224eb37b2d77e22bba6a0870b39b88231b6c57` |
| `tests/integration/reports/test_bundle_binding.py` | `4d208e084e8515a06a478425c66664d7b876e8087025538d9ab925b85cd93277` |
| `tests/integration/reports/test_report_versioning.py` | `c9f1e95b936f8dfcf1a2a7a5dcc04e630832952adc734839b9a99f9831c78d1b` |
| `tests/integration/validation/test_report_staleness.py` | `cb02314b6f484beaa05d4e15e08ad7629f7adfbeab6c10620283e0606d7cd47a` |
| `tests/integration/api/test_report_access.py` | `7f9d99d8850abccc22d7385b4a21631f5c79662d8c1277da03e46ba11767e25a` |
| `tests/integration/test_feishu_report_flow.py` | `b27ecae8b3fe6cdfc1463254f1cffe4d0f22a6065270e118e120853b9e81d940` |
| `tests/integration/sessions/test_report_followups.py` | `3d0354b752b9cb882d453a8ceb3ae6fc444eb889dfad92b9f0171cc0b866e77f` |
| `tests/adversarial/test_duplicate_report_publish.py` | `b40e19c60ac1c8ba14b5a1322d3af955398579f74f9612cf902b17210ef73feb` |
| `tests/adversarial/test_report_access_revocation.py` | `801b777e09f0bdd2d10100b4dd38a8c6f03dda2d7f9016dc08ea25c0ca1f8b1c` |
| `tests/adversarial/test_stale_source.py` | `842cf7c5db5f54fa260fde862132424e5d3a473396ac53b58ce5a9d1f462c501` |
| `tests/adversarial/test_thread_isolation.py` | `9ed79d9344884415cf4d6f170a5cac65b03d9522e562355109515c4c7705fedf` |

## 迁移与环境状态

- Migration head：`alembic heads` → `0019_m1a_report_integrity (head)`（dev
  DB 55432，`gtm_agent` 身份）；`alembic current` →
  `0019_m1a_report_integrity (head)`；`alembic check` →
  `No new upgrade operations detected.`。
- 共享 test DB（55433 `gtm_agent_test`）在验收开始时由操作者重建为 empty at
  head：`alembic_version = 0019_m1a_report_integrity`，reports/report_versions/
  manifests/state events/outbox 全为 0 行（验收执行前实测）。R 系列三个
  integration 文件（versioning/staleness/followups）与全部 DB-gated
  unit/adversarial 用例使用 harness 一次性数据库（创建后回放
  0001→`0019_m1a_report_integrity`）；四个文件（report integrity schema、
  report integrity migration、bundle binding、report access）直接读写共享
  test DB。
- 本机 `pg_dump`/`createdb`/`psql` 均不可用；逻辑备份为 asyncpg 生成的清单
  文件（表行数 + 关键坐标，样例 `.audit/dev-pre-0019.sql`）。
- 本地 dirty working tree 的 `git diff --check` 通过。

## 验证命令与结果

执行环境：`M1A_EVIDENCE_TEST_DATABASE_APPROVED=approved` +
`M1A_EVIDENCE_TEST_DATABASE_URL`（55433 `gtm_agent_test`）门控；无
provider/connector/网络/Feishu。所有命令为验收当日 fresh 执行。

| 命令 | 结果 |
| --- | --- |
| Unit suite（计划 R9 原文命令） | `1 failed, 114 passed in 2.41s`：唯一失败 `tests/unit/identity/test_report_tokens.py::test_authorize_in_session_authorizes_inside_caller_transaction`，原因是该用例需要 evidence DB 门禁 env（`RuntimeError: M1A_EVIDENCE_TEST_DATABASE_APPROVED=approved is required`），计划命令未携带 |
| 同上失败用例 + 门禁 env 单跑 | `1 passed in 1.76s`（一次性数据库回放至 head）。unit 合计 115 项全部通过；偏差（计划命令缺 env）如实体检 |
| Integration suite（计划 R9 八文件 + 门禁 env，按列出的顺序） | `75 passed in 93.30s (0:01:33)`，exit 0 |
| Adversarial suite（4 文件 + 门禁 env） | `23 passed in 17.64s`，exit 0 |
| `ruff check`（R9 文件清单） | `All checks passed!` |
| `mypy`（`app/reports app/api/report_routes.py app/identity/report_tokens.py app/channel/cards app/sessions app/validation/staleness.py app/tasks/runtime.py`） | 检查的 21 个文件零错误；被跟随导入的 `app/db/session.py`（5）与 `app/tasks/outbox.py`（2）共 7 个错误，为 R5/R7 已记录的 pre-existing baseline 集（两文件不在 R 目标文件图内，本轮未改动） |
| `alembic heads` / `alembic check` / `alembic current` / `git diff --check` | 见上节 |

R1–R8 各 task 的 RED/GREEN/checkpoint 证据（含 RED 首跑失败内容、并发
racing 探针、receipt-first 幂等探针、 Working Context 泄漏扫描等）逐条记录在
计划文件对应 checkbox 下，本验收不重复其内容，仅以 fresh 全量回归确认其
在冻结 manifest 上仍然成立。

### Report Acceptance Checklist 与证据映射

| Checklist 项 | 证据 |
| --- | --- |
| Publication policy 覆盖全部 section，Recommendation/Evidence 绑定精确 Claim | R1：`tests/unit/reports/test_publication_policy.py` / `test_renderer.py` / `test_claim_card.py`（本轮 unit suite 内通过） |
| ReportVersion lineage 与 StateEvent 不可变、tenant-scoped、migration-tested | R2：`tests/integration/db/test_report_integrity_schema.py` / `test_report_integrity_migration.py`（本轮 integration suite 内通过；42501 UPDATE/DELETE 拒绝与 0018→0019 升级/回放见计划 R2 证据） |
| Bundle 只能从 exact Dossier/Claim/Evidence/Metric facts 装配 | R3：`tests/unit/reports/test_bundle_builder.py` + `tests/integration/reports/test_bundle_binding.py` |
| Publish 重试/race 收敛到单一逻辑 version/artifact/completion intent | R4：`tests/unit/reports/test_report_service.py` + `tests/integration/reports/test_report_versioning.py` + `tests/adversarial/test_duplicate_report_publish.py` |
| 内容 stale 可见；ACL 撤销立即拒绝；历史不改写 | R5：`tests/integration/validation/test_report_staleness.py` + `tests/adversarial/test_stale_source.py`（superseded 仅由后续 validated 发布引起） |
| Token/grant/ACL/lineage/Artifact 读取为单一可线性化用例 | R6：`tests/unit/identity/test_report_tokens.py` + `tests/integration/api/test_report_access.py` + `tests/adversarial/test_report_access_revocation.py`（读/撤销 race 线性化、artifact hash 校验、raw token 不落库） |
| Cards 展示真实 summary/version facts，无裸 URL/假动作/静态指标 | R7：`tests/unit/channel/test_progress_card.py` / `test_completion_card.py` + `tests/integration/test_feishu_report_flow.py`（卡片 JSON 泄漏扫描、receipt-first 一次性外部效果） |
| 跨 thread/user/agent profile 不可复用 Working Context 或 Evidence 正文 | R8：`tests/unit/sessions/test_followups.py` + `tests/integration/sessions/test_report_followups.py` + `tests/adversarial/test_thread_isolation.py` |
| Superseded 只由后续 validated 发布引起 | R5 + R8：integration 场景证明 follow-up 决策不写 state event，superseded 仅出现在 v2 发布与传播之后 |
| CI/deployment/live Feishu/auth bridge/Pilot 保持 NOT_EVALUATED | 本文件"明确不覆盖"；ledger 对应条目未变动 |

## 明确不覆盖

- 真实报告域名、reverse proxy 与 Feishu-to-Web auth bridge：RP-D1 未批准，
  `AuthorizedReportLink` 不构造、内容路由仅在配置 bridge 时挂载；可点击
  报告链接功能整体 NOT_EVALUATED。
- 真实 Feishu transport、真实 OpenAI-compatible model、外部 connector
  （全部 fake 或 absent）。
- Shadow/Pilot（RP-D2/RP-D3 门未动）。
- CI、Deployment、Live 环境与任何真实凭据；生产 migrator identity、
  prefork/multi-node、掉电恢复。
- 历史文档
  [`2026-08-09-report-pilot-acceptance.md`](2026-08-09-report-pilot-acceptance.md)
  保持 `disputed`（frozen/vacuous Gate 与 mock Shadow 证据）；本验收与其
  无继承关系，ledger 中 `report_and_pilot` 条目保持 draft/disputed 不变。
- 本机已知范围外既有失败（不属本子系统，未修复）：followed-import 基线的
  7 个 mypy 错误（见上表）；`tests/integration/channel` 等 pre-R4 时代测试
  对共享 DB 的直写残留（见已知发现）。

## 已知发现

1. **共享 test DB 污染脆弱性**。`tests/integration/channel/
   test_research_approval.py::test_approval_migration_round_trip_matches_metadata`
   做 migration downgrade 往返；当共享 55433 库存有 report 行时，会被 0019
   nonempty-downgrade guard 拒绝（`0019 report lineage facts are nonempty;
   forward fix is required`）。guard 行为符合设计；该测试对共享 DB 的直写
   供给方式是记录在案的 finding，修复不在 R 系列范围内。本轮实测：验收前
   操作者将共享库重建为 empty at head，suite 执行后残留 reports=5、
   report_versions=7、manifests=3、outbox=8 等行；该状态下运行上述往返测试
   会按设计失败。R9 integration 命令集本身不包含该测试。
2. **无推荐事实即不发布推荐（R3 注记）**。M1-A schema 无 recommendation
   事实，`ReportBundleBuilder` 从不构造 `ReportRecommendation`；recommendation
   发布链路（Ledger-bound recommendation Claim）在出现事实源前不可验证。
3. **R7 receipt-first at-most-once 语义**。completion card 的外部发布效果以
   `report.completion_card.published` outbox receipt 行的 insert-or-skip 为
   准，卡片仅在 claim 到 receipt 时发布；重复 intent 收敛到单 receipt 单效果
   （测试 `test_feishu_duplicate_completion_intent_persists_one_receipt_and_one_effect`）。
   receipt-first 意味着 claim 成功但发布进程崩溃时外部效果缺失，由下游
   reconcile 语义兜底，不保证 at-least-once。
4. **dev DB 55432 与 head 漂移历史**。R2 时代 55432 曾从 0018 原位升级至
   0019（备份 `.audit/dev-pre-0019.sql`）；R4/R5 起所有 report integration
   harness 改为一次性数据库回放，避免共享库 stamp/trigger 漂移影响结论。

## 生效条件与后续

- 本验收即时生效于上列 hash 冻结的 working tree；任一 manifest 文件变化需
  重新验证。
- RP-D1（报告域名/auth bridge/token transport/retention）批准前不发布任何
  可点击报告链接；F-D1/KQ-D1/KQ-D2/DR-D2 等 deferred 真实环境门不在本文件
  范围内。
- 未 commit、push 或 deploy。
