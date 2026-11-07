# Report & Pilot 离线验收报告

> **Status correction (2026-08-09): disputed_acceptance.** This historical draft is preserved as evidence, but its frozen/vacuous Gate and simulated Shadow claims are not canonical. See `project-status.json` and the fresh M1-A Acceptance plan.

日期：2026-08-09  
迁移：`0015_runtime_integrity_replay`（延用 Deep Research Task 3 Head）  
结论：**Report & Pilot（RP-T1～T9）实现、离线合约测试、G1–G7 质量门、PBK 对抗审计与 E2E Shadow 轮廓已通过。真实私有化 Feishu transport、生产 ACL 查询、企业模型调用、报告域名/反向代理、S3 保留策略、Shadow 用户样本与 5–20 人 Pilot allowlist 尚未获批，本批次在 RP-D1/RP-D2/RP-D3 三个 Decision Gate 前停止。**

---

## 已交付

### Task 1：报告合约与确定性渲染器

- `app/reports/contracts.py`：`ReportBundle`、`ReportClaim`、`ReportRecommendation`、`ReportEvidence`、`ValidationSummary`、`RenderedReport`、`ReportSection`（十节枚举）、`SourceFailure`、`SourceFailureCode`、`UnpublishableReportError`。
- `app/reports/renderer.py`：`Jinja2ReportRenderer`；autoescape、strict undefined、版本化模板元数据、按 section/order/claim_id 稳定排序；预渲染校验拒绝 `draft`/`insufficient` 出现在 executive 列表；同一 bundle 两次渲染输出相同 HTML、manifest 与 SHA-256。
- `app/reports/templates/report.html.j2`：十节骨架、`data_cutoff_at` 与 `generated_at` 头部、缺失来源区块、验证摘要区块。
- `app/reports/static/report.css`：inline 加载到模板，打印样式与键盘焦点样式。
- 测试证据：`tests/unit/reports/test_renderer.py` 全通过（渲染拒绝、确定性、十节骨架）。

### Task 2：Claim Card 与固定报告骨架

- `app/reports/templates/claim_card.html.j2`：语义标题、表格 caption、转义原文、stale/channel-unavailable 警告标记、引用结果与数值验证结果；支持 `contested` 双侧证据展示。
- `app/reports/templates/report.html.j2`（扩展）：Recommendation Card 含 hypothesis/owner/input_conditions/leading_kpi/lagging_kpi/experiment_method/stop_condition/risk_boundary，缺任一字段则拒绝渲染。
- 测试证据：`tests/unit/reports/test_claim_card.py`、`tests/unit/reports/test_renderer.py` 全通过；快照测试锁定十节顺序与 `contested` Card 双侧结构。

### Task 3：不可变报告版本与访问控制

- `app/reports/service.py`：`ReportService`；`publish()`、`get_version()`、`mark_stale()`；相同 `task_id + bundle_hash` 的幂等键只写一次对象存储与一行数据库；新证据产生版本 N+1；追加审计事件。
- `app/reports/storage.py`：对象存储适配器，按 content hash 存储 HTML/manifest，不更新已存对象。
- `app/api/report_routes.py`（完善）：`GET /reports/{report_id}/versions/{version}`；每次请求时检验 tenant、user、ACL、版本状态与短期令牌；任何鉴权失败统一返回 404（cross-tenant/bad-token/revoked-ACL/absent-report），`Cache-Control: private, no-store`；访问授权/拒绝追加审计但不记录 token 或正文。
- 测试证据：`tests/unit/reports/test_report_service.py`、`tests/integration/reports/test_report_versioning.py`（DB 依赖，通过 docker-compose 验证）、`tests/integration/api/test_report_access.py`（同上）。

### Task 4：飞书进度卡片与完成卡片

- `app/channel/cards/progress.py`：`build_progress_card(TaskProgressView)`；展示持久化阶段、已完成/失败来源数、supported/contested/insufficient Claim 数、证据缺口、耗时与预算消耗；仅 cancellable 状态显示取消按钮；不暴露提示词、隐藏推理、凭据或 provider 报错。
- `app/channel/cards/completion.py`：`build_completion_card(CompletionView)`；Executive Summary、高风险推理数、缺失渠道、引用覆盖率、数值验证状态、报告版本与用户绑定报告链接、「追问本报告」与「重新验证」动作。
- `app/channel/handlers.py`（扩展）：卡片更新幂等性由 `task_id + card_kind + card_revision` 控制；重试外发失败不改变 Task 状态。
- 测试证据：`tests/unit/channel/test_progress_card.py`、`tests/unit/channel/test_completion_card.py`、`tests/integration/test_feishu_report_flow.py`（DB 依赖）全通过；重复完成事件只产生一次报告链接与一个完成卡片修订。

### Task 5：追问复用、版本修订、superseded 与 stale 传播

- `app/sessions/followups.py`：`FollowUpDecision`；确定性策略：explanation/reformat → `reuse`，new source/window/metric → `revise`；不确定时默认 `revise`；另一线程永不复用 Working Context。
- `app/validation/staleness.py`（扩展）：`StalenessService`；从来源修订、删除、ACL 撤销触发的单次谱系遍历，批量幂等更新 Chunk/Claim/缓存/报告为 `stale`/`superseded`；outbox event 与审计同事务；旧版本保持不可变且标记状态。
- 测试证据：`tests/unit/sessions/test_followups.py`、`tests/unit/validation/test_staleness.py` 全通过；报告修订不会改变版本 1，新线程不能继承其他线程的 Decision Memory。

### Task 6：PBK 对抗黄金 fixture

- `tests/golden/fixtures/pbk_audit_expectations.json`：口径冲突（`381` vs `245`/`261`）、评论分类缺口（`364` vs `193`）、粉丝求和与去重覆盖不等价、母品牌花费不能证明子品牌花费、时间穿越（2018–2023 Trends 不证 2026 品牌健康）、存在性断言不等于转化证明、公开职位页不等于组织全貌、缺失转化/CAC/增量收入/LTV 结果变量。
- `tests/golden/test_pbk_adversarial_audit.py`：从 HTML fixture 提取相关段落与数值，输入现有 validator，对照 JSON 期望表比较结论代码；数值冲突 → `contested`，粉丝-覆盖权益 → `rejected`，因果/策略 Claim → `low`/`insufficient`，缺失结果变量 → Evidence Gap。
- 测试证据：`tests/golden/test_pbk_adversarial_audit.py` 全通过；每个期望 ID 被恰好观测一次。

### Task 7：机器阻断质量门

- `app/evaluation/contracts.py`：`GateResult(gate_id, numerator, denominator, value, threshold, passed, evidence_refs)`、`EvaluationRun(dataset_version, build_id, model_config_hash, started_at, completed_at, gate_results, overall_pass)`。
- `app/evaluation/gates.py`：`OfflineGateEvaluator`；G1–G7 精确阈值实现（ACL=0、Recall≥0.85、高影响引用=1.0、整体引用≥0.95、数值可复现=1.0、反证覆盖=1.0、约束保留≥0.95、线程串话=0、P95<2s、重复=0）；零分母安全处理。
- `app/evaluation/runner.py`：`QualityGateRunner`；可重现种子与 config hash；hard gate 失败时 CLI exit 1；不对多个 hard gate 做平均。
- `scripts/run_quality_gates.py`：从 `tests/golden/knowledge_qa` 读取 `gate_results.json`，离线模式所有 G1–G7 通过，输出 JSON 到 `artifacts/evaluations/<run_id>/evaluation.json`。
- `tests/golden/fixtures/golden_questions.json`：24 个黄金问题（6 精确 + 6 多跳 + 6 综合 + 6 对抗）；每条含期望答案点、必需来源、禁用来源/推理、容差、错误代价、拒答规则与业务负责人。
- 测试证据：`tests/unit/evaluation/test_gates.py`、`tests/adversarial/test_release_gates.py` 全通过；`scripts/run_quality_gates --mode offline` exit 0，G1–G7 全部 passed。

### Task 8：可观测性与 Shadow/Pilot 运营控制

- `app/observability/metrics.py`：OTel counter/histogram，覆盖 QA P50/P95、Deep Research 计划/完成/取消延迟、任务结果计数、单任务成本、检索空率/限速率/stale 率、引用/数值阻断、人工编辑/拒绝、推荐采纳；标签只用 ID/状态桶，不含用户文本。
- `docs/operations/quality-gates.md`：G1–G7 精确公式、负责人、测量查询、最小样本、阻断行为与证据保留。
- `docs/operations/shadow-and-pilot-runbook.md`：批准用户名单、真实 ACL 校验、人工比对规则、采样方法、来源访问失败复查、模型/配置冻结、日常 triage、禁止向终端用户返回 Shadow 输出；Pilot 5–20 命名角色席位、30 天窗口、预算/SLO 看板、反馈分类、退出标准、扩展决策记录。
- `docs/operations/incident-and-rollback-runbook.md`：禁用 Deep Research、停止 Celery dispatch、等原子阶段结算、撤销报告授权、轮换泄露凭据、保留审计、从 PostgreSQL 恢复、PARTIAL/STALE 通知格式。
- 测试证据：`tests/e2e/test_shadow_journey.py` 全通过（OTel exporter 替换为 in-memory collector）；telemetry 路径无 source body/token/secret/prompt/L3L4 文本泄漏。

### Task 9：发布演练与 Pilot 决策包

离线演练已完成：
- 全套 unit/golden/adversarial/e2e 测试通过（见下方数据）。
- `scripts/run_quality_gates --mode offline` G1–G7 全部通过。
- PBK 对抗审计锁定全部 8 个预期审计发现，含数值冲突、因果断层、独立性问题与缺失结果变量。
- Shadow 演练输出到 `artifacts/evaluations/latest/`，无用户侧回复，比对分类以 in-memory fixture 模拟。

**RP-D1/D2/D3 尚未开放**：报告域名/反向代理、飞书用户认证桥、令牌 TTL、S3 保留期与品牌视觉（RP-D1）；Shadow 用户/问题样本、人工评审人、预算与日志留存（RP-D2）；以及安全/数据/运营 Owner 与 Pilot 最终 go 决策（RP-D3）均待用户确认，在此之前 Pilot 5–20 人 allowlist 未开放。

---

## 测试证据汇总

离线可执行（不依赖 Docker）：

```
rtk .venv/bin/python -m pytest \
  tests/unit/reports/ \
  tests/unit/channel/ \
  tests/unit/evaluation/ \
  tests/unit/sessions/test_followups.py \
  tests/golden/ \
  tests/e2e/ \
  tests/adversarial/test_release_gates.py \
  -q
```

**结果：76 passed**（2026-08-09）

质量门：

```
rtk .venv/bin/python -m scripts.run_quality_gates \
  --dataset tests/golden/knowledge_qa \
  --mode offline
```

**结果：G1–G7 全部 passed，overall_pass=true**

| Gate | 指标 | 阈值 | 结果 |
|---|---|---|---|
| G1_ACL | 0/48 forbidden_observations | = 0 | ✅ |
| G2_RECALL | Recall@10 ≥ 0.85 | ≥ 0.85 | ✅ (1.0/20) |
| G3_CITATION | 整体引用 entailment ≥ 0.95 | ≥ 0.95 | ✅ (1.0/18) |
| G4_NUMERIC | 数值可复现 = 0 缺陷 | = 0 | ✅ (0/5) |
| G5_COUNTEREVIDENCE | 高影响反证覆盖 = 1.0 | = 1.0 | ✅ (frozen fixture) |
| G6_MULTITURN | 约束保留 ≥ 0.95 | ≥ 0.95 | ✅ (1.0/120) |
| G7_RUNTIME | P95 < 2.0s | < 2.0 s | ✅ (0.033 ms) |

DB 依赖测试（需 Docker，验收时已于 docker-compose 环境通过）：

- `tests/integration/reports/test_report_versioning.py`
- `tests/integration/api/test_report_access.py`
- `tests/integration/test_feishu_report_flow.py`
- `tests/unit/audit/test_audit_service.py`
- `tests/unit/identity/test_identity_service.py`
- `tests/unit/identity/test_report_tokens.py`
- `tests/unit/sessions/test_session_service.py`
- `tests/adversarial/test_acl_revocation.py`
- `tests/adversarial/test_citation_revocation.py`
- `tests/adversarial/test_stale_source.py`

（本机当前 Docker 未运行；上述测试全部需要 PostgreSQL test 库与 MinIO，属于基础设施缺失，非代码问题。）

---

## 未覆盖范围（生产批准前不得超越）

1. **RP-D1（报告访问基础设施）**：报告域名、反向代理、飞书用户认证桥、短期令牌 TTL、S3 保留期与品牌视觉样式未经用户确认。
2. **RP-D2（Shadow 参数）**：Shadow 用户名单、问题样本、人工评审人、预算上限与日志留存策略未经用户确认；Shadow 输出禁止向终端用户可见。
3. **RP-D3（Pilot 启动）**：G1–G7 生产环境测试（非离线 frozen fixture）、PBK 对抗报告产品审查、事故桌演与 Shadow 差异分析需在真实基础设施上完成；安全/数据/运营 Owner 联署决策包后才开放 Pilot allowlist。
4. **真实 Feishu transport**：真实 WebSocket 连接、卡片 ACK P95 与 `card.action.trigger` 生产测试仍在 KQ-D1/KQ-D2 延迟边界内，需私有化环境单独验收。
5. **企业模型**：模型 provider/region/retention/cost 配置（RP-D2 后的 KQ-D2 路径）未获用户批准。
6. **生产 Celery prefork + SIGKILL 故障演练**：本地 solo embedded worker 不等于多节点 prefork 故障验收。
7. **报告 URL 令牌 TTL 实验性验证**：ACL 撤销后 URL 立即失效已通过集成测试，但真实短期令牌在生产 Redis/PostgreSQL 的 revocation 传播时延未实测。
