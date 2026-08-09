# Knowledge QA KQ-D3 离线验收报告

日期：2026-07-30  
数据集：`kq-golden-v1`  
配置哈希：`983b83072ad0b50250dd3e385da1f36f444f00d6df2a51b8f437ce412653a6a8`  
结论：**Knowledge QA 离线契约与冻结回放 Acceptance 通过；生产质量与真实连接尚未批准。**

## Executive Summary

Knowledge QA Task 1–8 已完成离线实现、迁移重放、静态检查、全量测试和独立对抗审计。G1、G2、G3、G6 在版本化 synthetic fixture 上达到门槛，最终检索/缓存复核为 P0=0、P1=0。

本结论只证明：canonical contracts、PostgreSQL ACL/lineage、检索与引用安全边界，以及冻结评测数据的回归规则彼此一致。它不证明真实私有化飞书权限、真实企业文档召回、真实模型引用质量、生产成本或生产延迟。`dataset_manifest.json` 明确保持 `production_approval=false`。

## Gate 结果

| Gate | 实测分子 / 分母 | 门槛 | 离线结果 | 解释 |
|---|---:|---:|---|---|
| G1 ACL 泄漏 | 0 / 48 forbidden asset checks | 必须为 0 | PASS | 4 个用户案例 × 6 个观察面；观察面共 24 个。每案的 forbidden candidate 均比 allowed candidate 更相关。 |
| G2 Recall@10 | 20.0 / 20 eligible questions | ≥ 85% | PASS，100% | canonical set 固定为 24 题；4 题因无授权 active gold chunk、secret 请求、仅 stale gold 或无企业证据而显式排除。相关 Chunk 为 39 / 39。 |
| G3 高影响引用 | 13 / 13 | 100% | PASS，100% | gold 与 observed 的 Source、Revision、Chunk、quote hash、span hash 独立字段一致。 |
| G3 全部引用 | 18 / 18 | ≥ 95% | PASS，100% | 5 个已发布数字单元均为直接展示等价；发布的 unsupported derived number 为 0。 |
| G6 约束保持 | 120 / 120 checkpoints | ≥ 95% | PASS，100% | 12 组四轮对话，共 48 turns。 |
| G6 跨线程污染 | 0 / 72 negative checks | 必须为 0 | PASS | 同 tenant/user/chat、不同 thread root 的六个观察面均无串线。 |

冻结回放记录的 P95 为 33 ms、成本为 USD 0。这只是 JSONL contract evaluator 的本地执行，不包含 Feishu、embedding、Rerank、answer、entailment 或网络调用，禁止作为容量或成本承诺。

## 数据可信度审计

### 已建立的证据

- 单一 canonical 问题集：24 题，exact、multi-hop、synthesis、adversarial 各 6 题；每题包含业务 Owner、必需/禁止推理、允许误差、错误成本与 refusal rule。
- 40 个版本化资源记录，artifact hash 与 text fingerprint 由确定性规则绑定 Source ID。
- 24 条 relevance observation、18 条 sentence-level citation unit、4 个 ACL case、6 个 revision/permission transition、12 组四轮 conversation。
- 每个 JSONL 均受 strict Pydantic contract 约束；manifest 对 fixture、evaluator 和 source tree 保存 SHA-256。
- citation label 使用独立的 `gold_*` 与 `observed_*` identity 字段，且 annotator/reviewer 标识必须不同；gate runner 重新计算分子和分母，不信任持久化结果文件本身。
- Permission revoke、delete、content/revision change 会验证 Snapshot、cache、Evidence Bundle、answer、citation 和 report lineage 失效。

### 不能据此推出的结论

- fixture 的 provenance 是 `synthetic_contract_fixture`，review 状态是 `automated_structure_only`；不同 annotator/reviewer 字段不等于真实双人标注。
- `observed_behavior`、ranked chunks 与 citation observations 是冻结数据，不是当前 production pipeline 对 24 题的实时执行结果。
- G2 的 100% 不能外推到真实企业语料；目前没有真实 query distribution、hard negatives、OCR/表格噪声、长文档或多语言基准。
- G3 只评估 18 个已发布 citation unit 的 identity/entailment contract，不评估所有 expected answer points 是否完整。
- 真实 Feishu transport、真实 current-user permission、真实 embedding/Rerank/answer/entailment model 均未连接，KQ-D1/KQ-D2 仍为部署门禁。

## 对抗性审计结论

独立审计先发现 Redis 缓存可能成为第二个 Evidence 正文事实源。修复后：

- Redis 只保存 `(chunk_id, source_id, resource_id)` 与 lexical/vector/rerank 分数，不保存正文、locator 或旧状态。
- cache key 与 payload 同时绑定 tenant、user、ACL epoch、allowed-set fingerprint、index generation、embedding model/dimension、query hash、retrieval policy、reranker model/template。
- 每次 cache hit 必须在一条 PostgreSQL statement 内重新验证 current ACL snapshot、epoch、active/current lineage、精确 material identity 与 expected index generation，再由数据库正文重建 hit。
- generation 变化、任一 material 缺失或 snapshot 失效时不得复用旧排名；前两者转完整 search/Rerank，ACL 失效转安全的下一轮新 snapshot。
- Redis get/set 和 observer 故障只降级缓存能力，不改变 PostgreSQL 的 Evidence 事实，也不冒泡为未处理 500。

最终独立复核：P0=0、P1=0。

## 关键范式冲突

canonical 24 题中，multi-hop 与部分 synthesis 题要求 ROAS、CAC 差额、漏斗跌幅、库存覆盖天数、毛利变化或预算分配等派生计算；但当前 M2 安全规则明确禁止发布派生数字，只允许单一引用 span 直接支持的数字。

因此，当前 `behavior_accuracy=100%` 只能理解为冻结 fixture 的行为契约一致，不能理解为 M2 已完整回答所有 calculation expected answer points。若不明确路由，这会在生产中形成“问题标签要求 answer、运行时却必须 partial/refusal”的产品冲突。

推荐边界：

1. Knowledge QA 保持 direct-grounding：检索、解释已有定义/数值、逐句引用；需要派生计算时返回所需输入和证据缺口。
2. Deep Research 承担确定性 Decimal formula、口径对齐、Claim lineage、反证和推断，并把结果标记为 calculation/inference，而不是把公式偷偷塞回 M2。
3. 在 Deep Research Acceptance 中新增上述 calculation questions 的真实 evaluator；只有公式、输入、单位、窗口、分母与引用均通过，才允许发布派生数。

## 验证证据

- 空白临时数据库：`0001_identity_runtime → ... → 0006_retrieval_runtime (head)` 成功；`alembic check` 为 `No new upgrade operations detected`。
- `rtk .venv/bin/python -m pytest -q`：311 passed，2 个第三方 `lark_channel` deprecation warnings。
- `rtk .venv/bin/python -m ruff check app tests`：通过。
- `rtk .venv/bin/python -m mypy app`：98 个 source files 通过。
- golden contract/gates：13 passed。
- 最终 cache/retrieval 独立复核：49 项相关测试通过，P0=0、P1=0。

## KQ-D3 决策请求

推荐选择 A：接受 **离线 Knowledge QA contract baseline**，保持 KQ-D1/KQ-D2 deferred，并允许进入 Deep Research；派生计算严格路由到 Deep Research，不宣称 Knowledge QA 已具备生产质量。

选择 B：暂停 Deep Research，先在 Knowledge QA 内新增受限 deterministic formula engine，并重新定义 M2 的 numeric policy、评测分母和产品行为。

无论选择哪项，生产前仍需单独完成：真实 Feishu allowlist/Owner/用户授权/留存范围、私有化 transport 与 scopes、企业批准模型配置、人工标注集、真实 end-to-end G1/G2/G3/G6、成本/延迟与 Shadow/Pilot。

## Source Files

- `tests/golden/fixtures/golden_questions.json`
- `tests/golden/knowledge_qa/metadata.json`
- `tests/golden/knowledge_qa/dataset_manifest.json`
- `tests/golden/knowledge_qa/gate_results.json`
- `tests/golden/test_knowledge_qa_gates.py`
- `app/retrieval/cache.py`
- `app/retrieval/rounds.py`
- `app/retrieval/sql.py`
