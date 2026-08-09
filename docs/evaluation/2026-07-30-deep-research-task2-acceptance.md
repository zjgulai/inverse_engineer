# Deep Research Task 2 离线验收报告

日期：2026-07-30  
迁移：`0008_research_approval_actions`  
结论：**DR-D1 方案 A 已落地，Task 2 离线实现、事务门禁和对抗复核通过；无 P0/P1。真实私有化 Feishu transport 未启用，本批次停在 Task 3 之前。**

## DR-D1 已确认边界

- 默认单任务 cost：`USD 5.00`
- 默认 wall：`30 分钟`
- 默认 source count：`30`
- 单合同最多 8 个子问题、最多 2 轮扩展
- 计划卡采用保守 Pilot 措辞，展示实际合同值；用户值只能收窄管理员 cost/wall 上限
- 管理员 cost/wall 任一缺失时，Deep Research 仍保持 disabled

## 已交付

### 计划卡与回调边界

- `ResearchPlanCard` 展示研究目标、决策对象、市场/时间范围、子问题、包含/排除来源、预计时长、cost/source/wall 上限、访问限制和停止条件。
- `APPROVE`、`MODIFY`、`CANCEL` 的 card action `value` 均为 JSON object；修改使用 Feishu JSON 2.0 `form`、multiline `input` 与 `form_submit`。
- Feishu event normalization 保留 object/list/number form value；时间戳明确支持 seconds、milliseconds、microseconds 和 nanoseconds。
- callback 的授权与审计时间只使用可信 server clock；远端 `event_at` 仅作为入口证据，不参与 token/contract expiry 决策。
- callback 只做身份/合同/状态校验与 PostgreSQL 持久化，不调用 connector、model 或 worker。

### 一次性动作与权限

- approve/modify/cancel 使用各自独立的 256-bit 随机 action token；token 绑定 tenant、actor、action、task、contract ID/revision/hash 与 task row version。
- PostgreSQL 只保存 domain-separated HMAC-SHA-256 digest 和 pepper key ID；raw token 不进入 token/receipt、approval、outbox、audit 或 inbound identity。
- token 默认不晚于合同批准窗口，应用层与数据库同时限制最长 14 天。
- 决策事务按 task → contract head → current actor 锁序执行，并在锁内重新核对 actor active、token expiry、contract expiry、current revision、task state/row version。
- 已识别 task 的 callback 统一使用 task `correlation_id`，贯通 inbound、receipt、outbox 与 audit；可信拒绝同时记录 task/session/correlation。未知或畸形 payload 只记录脱敏坐标 hash。

### 状态与数据库事实

- `APPROVE` 在同一事务写入 exact contract revision approval、exact budget、`QUEUED` 状态、新执行 deadline、dispatch outbox、action receipt 和 hash-chain audit。
- `MODIFY` 只允许白名单字段，重算 canonical contract hash，追加不可变 `n+1` revision，保持 `AWAITING_APPROVAL` 并派发新计划卡 outbox；旧 revision action 立即 stale。
- `CANCEL` 只允许当前 `AWAITING_APPROVAL` task 原子进入 `CANCELLED`，不创建 budget 或 worker dispatch。
- 重复成功 token 从 immutable receipt 返回原结果，不重复 budget、approval 或 outbox；approve/cancel race 只有一个赢家。
- `research_plan_action_tokens` 与 `research_plan_action_receipts` 都是 append-only：trigger 禁止 UPDATE/DELETE，应用角色只有 SELECT/INSERT；receipt 使用复合 FK 绑定完整 token scope。
- denied、expired、stale、conflict、inactive actor、budget policy denial 和 malformed callback 均进入 immutable audit，用户只收到稳定安全文案。

## TDD 与对抗审计

首轮 Task 2 RED 暴露缺少 card/approval service、token persistence 与状态转换。实现后又通过定向 RED 关闭以下问题：

1. 过期 planning deadline 在状态机内部覆盖批准后的 execution deadline，可能产生返回 `APPROVED` 但 task 最终 `FAILED_FINAL` 的 split state；修复为一次事务使用显式 effective deadline。
2. MODIFY 初版只有 contract candidate，缺少可提交的真实 Feishu form；修复为 JSON 2.0 form callback、字段白名单和 hash 重算。
3. denied/expired/stale/conflict 初版只有安全响应，没有 immutable denial audit；补齐脱敏、task-linked audit。
4. callback 初版使用 `max(server_clock, event_at)`，未来事件时间可让有效 token 错误过期；RED 复现后改为 trusted server clock。
5. callback inbound correlation 与 task/outbox/audit correlation 断裂；修复为成功和可信拒绝都回写 canonical task correlation。
6. 官方卡片 callback 的微秒 `create_time` 初版触发 `ValueError: year 57971 is out of range`；加入官方形态 fixture，并支持 s/ms/us/ns。

最终独立对抗复核重点检查 raw token/form 泄漏、越权 actor、锁内 expiry/active 重验、revision/state race、deadline 原子性、correlation 可追踪性和 Feishu timestamp compatibility；结论为 **无 P0、无 P1**。

## Fresh 验证

| 验证 | 结果 |
|---|---|
| `rtk .venv/bin/python -m pytest tests/integration/channel/test_research_approval.py tests/contracts/test_feishu_event_normalization.py -q` | `21 passed, 2 warnings in 1.47s` |
| `rtk .venv/bin/python -m pytest -q` | `355 passed, 2 warnings in 15.80s` |
| `rtk .venv/bin/ruff check .` | `All checks passed!` |
| `rtk .venv/bin/mypy app` | `Success: no issues found in 105 source files` |
| migration round-trip | `0008 → 0007 → 0008` 通过，`alembic check` 无漂移 |
| app-role / DB guards | SELECT/INSERT only、UPDATE/DELETE/TRUNCATE deny、14-day TTL 与 append-only trigger 均通过 |

两个 warning 均来自既有第三方 `lark_channel` deprecation，不是本任务回归。

## 未覆盖与禁止外推

- 未构造或连接真实私有化 Feishu transport；未验证真实签名/加密、协议 ACK、card renderer、form callback envelope、delivery retry、scopes 或私有化 API/account URL。
- 离线 SDK-shaped fixture 证明 normalization 与业务 contract，不等于真实 Feishu E2E。
- 未调用企业模型、外部 connector、Celery worker 或社媒 API；Task 3 recoverable work-item runtime 尚未开始。
- KQ-D1/KQ-D2 和 DR-D2 继续 deferred；真实文档与社媒连接仍需 allowlist、Owner、current-user authorization、凭据和 commercial-use 门禁。
- 本结果只证明 Task 2 的离线计划审批边界，不能表述为生产可用、真实飞书连通或线上质量验收完成。

## 官方依据

- [Feishu Card JSON 2.0 Input / Form](https://open.feishu.cn/document/feishu-cards/card-json-v2-components/interactive-components/input)
- [Feishu card interaction action value](https://open.feishu.cn/document/common-capabilities/message-card/add-card-interaction/interaction-module)
- [Official Feishu Python SDK card.action.trigger sample](https://github.com/larksuite/oapi-sdk-python/blob/v2_main/samples/event/flask_sample.py)
- [PostgreSQL SELECT / FOR UPDATE](https://www.postgresql.org/docs/current/sql-select.html)

