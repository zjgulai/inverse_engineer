---
name: deployment-sop
description: GTM Research Agent 部署配置 SOP。包含所有环境变量清单、运维输入参数说明、部署前置条件、启动命令和上线检查清单。当运维配置生产环境、申请飞书应用权限或配置企业模型时使用。
---

# GTM Research Agent 部署配置 SOP

**版本：** 2026-08-10
**适用环境：** 飞书公有云（open.feishu.cn）+ 云主机 + WebSocket 模式  
**当前证据状态：** CI、Deployment、Live 均为 `NOT_EVALUATED`。本文件是未来部署
模板，不是已部署声明，也不授权启动服务或连接真实 Feishu。KQ-D1/KQ-D2/DR-D2
仍为 deferred；执行顺序与证据语义以
[`development-verification.md`](development-verification.md) 为准。

---

## 一、运维需要提供的输入参数

请运维按下表收集信息，填入 `.env` 文件后交付给开发团队。

### 1.1 飞书应用（🔴 必填，阻断启动）

| 参数名 | 说明 | 获取方式 | 示例 |
|--------|------|----------|------|
| `FEISHU_APP_ID` | 飞书应用 App ID | 飞书开放平台控制台 → 凭证与基础信息 | `cli_a1b2c3d4e5f6` |
| `FEISHU_APP_SECRET` | 飞书应用 App Secret | 同上，点击「重置」获取 | `xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx` |
| `FEISHU_TENANT_KEY` | 企业唯一标识 | 见下方「获取方式」 | `xxxxxxxxxxxxxx` |
| `FEISHU_VERIFICATION_TOKEN` | 事件验证 Token | 飞书开放平台 → 事件订阅 → 事件订阅安全设置 | `xxxxxxxxxxxxxxxx` |

`FEISHU_TENANT_KEY` 必须由获批的企业管理员通过安全渠道交付并绑定明确 tenant
Owner。不得为了发现该值先用占位符启动 WebSocket，也不得在获得独立 Live gate
批准前调用 Feishu API。真实连接只能在独立 Live gate 获批后执行。

> **注意：** `APP_ENV=production` 时系统强制 `FEISHU_SECURITY_MODE=strict`，否则服务拒绝启动。生产部署时不得使用 `audit` 或 `compat`。

---

### 1.2 数据库（🔴 必填）

| 参数名 | 说明 | 格式 | 示例 |
|--------|------|------|------|
| `DATABASE_URL` | 主库连接串 | `postgresql+asyncpg://user:pass@host:port/dbname` | `postgresql+asyncpg://gtm_agent:PASS@127.0.0.1:55432/gtm_agent` |
| `MIGRATION_DATABASE_URL` | 应用配置中的迁移连接引用 | 同上 | 由 Secret Manager 注入，不在输出中展示 |
| `TEST_DATABASE_URL` | 测试库连接串（库名必须以 `_test` 结尾） | 同上 | `...@127.0.0.1:55433/gtm_agent_test` |
| `ALEMBIC_DATABASE_URL` | Alembic 进程实际读取的连接串；必须是独立 non-superuser LOGIN migrator | 同上 | 只在获批迁移进程运行时由 Secret Manager 注入 |

> **迁移凭据边界：** `migrations/env.py` 只读取 `ALEMBIC_DATABASE_URL`。不得把该
> 值写入命令、文档、artifact、日志或 Acceptance；也不得用本地 owner 的
> `SET ROLE` 结果替代 production migrator identity。

**数据库初始化命令（运维执行）：**
```sql
-- 在 PostgreSQL 中创建主库用户和数据库
CREATE USER gtm_agent WITH PASSWORD 'your_secure_password';
CREATE DATABASE gtm_agent OWNER gtm_agent;
-- 启用 pgvector 扩展（需 PostgreSQL 16 + pgvector 0.8+）
\c gtm_agent
CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS pg_trgm;
```

---

### 1.3 Redis（🔴 必填）

| 参数名 | 说明 | 格式 | 示例 |
|--------|------|------|------|
| `REDIS_URL` | Redis 连接串 | `redis://host:port/db` 或 `rediss://`（TLS） | `redis://127.0.0.1:6379/0` |

---

### 1.4 对象存储 / S3（🔴 必填，存放 HTML 报告）

| 参数名 | 说明 | 示例 |
|--------|------|------|
| `OBJECT_STORE_ENDPOINT` | S3 兼容存储地址 | `https://s3.cn-north-1.amazonaws.com.cn` 或 MinIO 地址 |
| `OBJECT_STORE_BUCKET` | Bucket 名称（需提前创建） | `gtm-agent-reports` |
| `OBJECT_STORE_REGION` | 存储区域 | `cn-north-1` |
| `OBJECT_STORE_ACCESS_KEY` | 访问密钥 ID | `AKIAIOSFODNN7EXAMPLE` |
| `OBJECT_STORE_SECRET_KEY` | 访问密钥 Secret | `wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY` |

**Bucket 要求：** 不公开访问，所有对象默认私有；报告通过后端短期签名 URL 访问。

---

### 1.5 报告访问令牌（🔴 必填）

| 参数名 | 说明 | 生成命令 |
|--------|------|----------|
| `REPORT_TOKEN_ACTIVE_KEY_ID` | 当前活跃密钥 ID（自定义字符串） | 自定义，如 `key-2026-08` |
| `REPORT_TOKEN_PEPPERS` | JSON 格式的密钥环（key_id → 32 字节随机值 base64） | 见下方 |

**生成 pepper 值：**
```bash
rtk .venv/bin/python -c "import secrets,base64; print(base64.b64encode(secrets.token_bytes(32)).decode())"
# 输出示例：xK3mP9qR2vZzY8oN1wA5bC7dE6fG0hI4jLtMuNsSvQ=
```

填入 `.env`：
```dotenv
REPORT_TOKEN_ACTIVE_KEY_ID=key-2026-08
REPORT_TOKEN_PEPPERS={"key-2026-08":"xK3mP9qR2vZzY8oN1wA5bC7dE6fG0hI4jLtMuNsSvQ="}
```

> **安全要求：** pepper 值长度不得少于 32 字节；不得硬编码为 `example`、`replace_me` 等占位符；不得提交到 Git。

---

### 1.6 企业模型（🟡 可选，当前 Phase 默认 disabled）

> **当前阶段门禁：** KQ-D2（企业模型审批）未完成，`ENTERPRISE_MODEL_ENABLED=false`。所有模型相关参数暂不填写。待用户确认以下事项后再启用：
> - 批准的模型供应商（provider）
> - 数据处理区域（data_region）
> - 数据保留策略（retention_policy）
> - API Key 存储方式（Secret Manager credential_id）

| 参数名 | 说明 | 示例 |
|--------|------|------|
| `ENTERPRISE_MODEL_ENABLED` | 是否启用，默认 false | `false` |
| `ENTERPRISE_MODEL_PROVIDER` | 供应商名称 | `openai_compatible` |
| `ENTERPRISE_MODEL_API_BASE_URL` | 模型 API 地址 | `https://models.internal.example.com` |
| `ENTERPRISE_MODEL_CREDENTIAL_ID` | Secret Manager 中的凭据 UUID | `00000000-0000-0000-0000-000000000000` |
| `ENTERPRISE_MODEL_NAME` | 对话模型名 | `gpt-4o` |
| `ENTERPRISE_EMBEDDING_MODEL_NAME` | Embedding 模型名 | `text-embedding-3-small` |
| `ENTERPRISE_EMBEDDING_DIMENSIONS` | Embedding 向量维度（正整数） | `1536` |
| `ENTERPRISE_MODEL_DATA_REGION` | 数据处理区域 | `cn-east` |
| `ENTERPRISE_MODEL_RETENTION_POLICY` | 数据保留策略 | `no-training` |
| `ENTERPRISE_MODEL_INPUT_COST_PER_MILLION_USD` | 输入 token 单价（百万）| `0.15` |
| `ENTERPRISE_MODEL_OUTPUT_COST_PER_MILLION_USD` | 输出 token 单价（百万）| `0.60` |
| `ENTERPRISE_EMBEDDING_INPUT_COST_PER_MILLION_USD` | Embedding token 单价（百万）| `0.02` |
| `ENTERPRISE_MODEL_TIMEOUT_SECONDS` | 单次调用超时（秒），必须 < Celery soft limit | `30` |

---

### 1.7 飞书知识库连接器（🟡 可选，当前 Phase disabled）

> **当前阶段门禁：** KQ-D1（allowlist/Owner/用户授权方式确认）未完成，`FEISHU_KNOWLEDGE_ENABLED=false`。

| 参数名 | 说明 | 示例 |
|--------|------|------|
| `FEISHU_KNOWLEDGE_ENABLED` | 是否启用，默认 false | `false` |
| `FEISHU_KNOWLEDGE_CREDENTIAL_ID` | 飞书凭据 UUID（用于以用户身份访问文档）| `00000000-0000-0000-0000-000000000001` |
| `FEISHU_KNOWLEDGE_WIKI_SPACE_IDS` | 允许访问的 Wiki 空间 ID 列表（JSON 数组）| `["xxxxxxxx"]` |
| `FEISHU_KNOWLEDGE_DOCX_IDS` | 允许访问的 Docx ID 列表 | `["xxxxxxxx"]` |
| `FEISHU_KNOWLEDGE_BITABLE_APP_TOKENS` | 允许访问的 Bitable Token 列表 | `["xxxxxxxx"]` |
| `FEISHU_KNOWLEDGE_SPREADSHEET_TOKENS` | 允许访问的 Sheet Token 列表 | `["xxxxxxxx"]` |

> **安全要求：** 上述列表是闭合白名单（allowlist），未列入的资源系统不会访问，即使用户有飞书权限。至少填写一项才能启用。

---

### 1.8 Deep Research 预算（🟡 可选，两项必须同时设置）

| 参数名 | 说明 | 推荐值 |
|--------|------|--------|
| `DEEP_RESEARCH_MAX_COST_USD` | 管理员设定的单任务成本上限（USD）| `10.00` |
| `DEEP_RESEARCH_MAX_WALL_MINUTES` | 管理员设定的单任务时间上限（分钟）| `60` |
| `DEEP_RESEARCH_DEFAULT_COST_USD` | 用户默认成本（≤ MAX）| `5.00` |
| `DEEP_RESEARCH_DEFAULT_WALL_MINUTES` | 用户默认时间（≤ MAX）| `30` |
| `DEEP_RESEARCH_DEFAULT_SOURCE_BUDGET` | 默认最大来源数 | `30` |

> **注意：** 两项都不填 → Deep Research 功能 disabled（fail closed）。只填一项 → 服务拒绝启动。

---

### 1.9 系统运行参数（有合理默认值，通常不需修改）

| 参数名 | 默认值 | 说明 |
|--------|--------|------|
| `CELERY_STAGE_SOFT_TIME_LIMIT_SECONDS` | `270` | Celery 软限制（必须 < 硬限制）|
| `CELERY_STAGE_HARD_TIME_LIMIT_SECONDS` | `300` | Celery 硬限制 |
| `CELERY_STAGE_LEASE_SECONDS` | `360` | 任务 lease 时长（必须 > 硬限制）|
| `CELERY_STAGE_MAX_RETRIES` | `3` | 单阶段最大重试次数 |
| `CELERY_PUBLISH_MAX_RETRIES` | `5` | outbox 发布最大重试次数 |
| `CELERY_RETRY_BASE_SECONDS` | `5` | 重试基础间隔（秒）|
| `CELERY_RETRY_MAX_SECONDS` | `60` | 重试最大间隔（秒）|
| `CELERY_RECOVERY_INTERVAL_SECONDS` | `5` | maintenance 周期（秒）|
| `FEISHU_TRANSPORT` | `websocket` | 事件接收方式：`websocket`（推荐）或 `webhook` |
| `FEISHU_SECURITY_MODE` | `audit`（非生产）/ `strict`（生产必须）| 飞书事件安全模式 |
| `FEISHU_STALE_MESSAGE_WINDOW_SECONDS` | `1800` | 超时消息过滤窗口（秒）|

---

## 二、完整 `.env` 模板

将此模板保存为 `.env`，替换所有 `<填写>` 占位符：

```dotenv
# ── 应用环境 ──────────────────────────────────────────────────────
APP_ENV=production

# ── 数据库 ───────────────────────────────────────────────────────
DATABASE_URL=postgresql+asyncpg://gtm_agent:<填写DB密码>@<填写DB主机>:5432/gtm_agent
MIGRATION_DATABASE_URL=postgresql+asyncpg://gtm_agent_migrator:<填写迁移密码>@<填写DB主机>:5432/gtm_agent
TEST_DATABASE_URL=postgresql+asyncpg://gtm_agent_test:<填写测试密码>@<填写DB主机>:5433/gtm_agent_test
# ALEMBIC_DATABASE_URL 不持久化在本模板；仅由 Secret Manager 注入迁移进程

# ── Redis ─────────────────────────────────────────────────────────
REDIS_URL=redis://<填写Redis主机>:6379/0

# ── 对象存储 ──────────────────────────────────────────────────────
OBJECT_STORE_ENDPOINT=<填写S3端点URL>
OBJECT_STORE_BUCKET=<填写Bucket名称>
OBJECT_STORE_REGION=<填写区域>
OBJECT_STORE_ACCESS_KEY=<填写AccessKey>
OBJECT_STORE_SECRET_KEY=<填写SecretKey>

# ── 飞书 Channel（必填）──────────────────────────────────────────
FEISHU_CHANNEL_ENABLED=true
FEISHU_TENANT_KEY=<填写企业TenantKey>
FEISHU_APP_ID=<填写AppID，格式 cli_xxxxx>
FEISHU_APP_SECRET=<填写AppSecret>
FEISHU_VERIFICATION_TOKEN=<填写VerificationToken>
FEISHU_API_BASE_URL=https://open.feishu.cn
FEISHU_ACCOUNT_BASE_URL=https://open.feishu.cn
FEISHU_TRANSPORT=websocket
FEISHU_SECURITY_MODE=strict
FEISHU_HANDLER_VERSION=foundation-v1
FEISHU_STALE_MESSAGE_WINDOW_SECONDS=1800

# ── 报告访问令牌（必填）─────────────────────────────────────────
REPORT_TOKEN_ACTIVE_KEY_ID=key-2026-08
REPORT_TOKEN_PEPPERS={"key-2026-08":"<填写base64编码的32字节随机值>"}

# ── Deep Research 预算（两项同时填才启用）────────────────────────
DEEP_RESEARCH_MAX_COST_USD=10.00
DEEP_RESEARCH_MAX_WALL_MINUTES=60
DEEP_RESEARCH_DEFAULT_COST_USD=5.00
DEEP_RESEARCH_DEFAULT_WALL_MINUTES=30
DEEP_RESEARCH_DEFAULT_SOURCE_BUDGET=30

# ── 企业模型（KQ-D2 审批后才填）─────────────────────────────────
ENTERPRISE_MODEL_ENABLED=false
# ENTERPRISE_MODEL_PROVIDER=
# ENTERPRISE_MODEL_API_BASE_URL=
# ENTERPRISE_MODEL_CREDENTIAL_ID=
# ENTERPRISE_MODEL_NAME=
# ENTERPRISE_EMBEDDING_MODEL_NAME=
# ENTERPRISE_EMBEDDING_DIMENSIONS=
# ENTERPRISE_MODEL_DATA_REGION=
# ENTERPRISE_MODEL_RETENTION_POLICY=
# ENTERPRISE_MODEL_INPUT_COST_PER_MILLION_USD=
# ENTERPRISE_MODEL_OUTPUT_COST_PER_MILLION_USD=
# ENTERPRISE_EMBEDDING_INPUT_COST_PER_MILLION_USD=
ENTERPRISE_MODEL_TIMEOUT_SECONDS=30

# ── 飞书知识库（KQ-D1 确认后才填）───────────────────────────────
FEISHU_KNOWLEDGE_ENABLED=false
# FEISHU_KNOWLEDGE_CREDENTIAL_ID=
# FEISHU_KNOWLEDGE_WIKI_SPACE_IDS=["space_id_1"]
# FEISHU_KNOWLEDGE_DOCX_IDS=[]
# FEISHU_KNOWLEDGE_BITABLE_APP_TOKENS=[]
# FEISHU_KNOWLEDGE_SPREADSHEET_TOKENS=[]

# ── Celery 运行参数（通常不需修改）───────────────────────────────
CELERY_STAGE_SOFT_TIME_LIMIT_SECONDS=270
CELERY_STAGE_HARD_TIME_LIMIT_SECONDS=300
CELERY_STAGE_LEASE_SECONDS=360
CELERY_STAGE_MAX_RETRIES=3
CELERY_PUBLISH_MAX_RETRIES=5
CELERY_RETRY_BASE_SECONDS=5
CELERY_RETRY_MAX_SECONDS=60
CELERY_RECOVERY_INTERVAL_SECONDS=5
```

---

## 三、飞书开放平台应用配置清单

运维在 [open.feishu.cn/app](https://open.feishu.cn/app) 需完成以下操作：

### 3.1 应用功能

- [ ] 机器人能力 → **待 Live gate 批准后开启并保存平台回执**

### 3.2 权限申请

在「权限管理」→「API 权限」中申请以下权限（申请后需审核）：

| 权限标识 | 说明 | 是否必须 |
|---------|------|---------|
| `im:message` | 获取与发送消息 | 🔴 必须 |
| `im:message.group_at_msg` | 接收群聊 @ 消息 | 🔴 必须 |
| `im:message.p2p_msg` | 接收单聊消息 | 🔴 必须 |
| `im:chat` | 获取群基础信息 | 🔴 必须 |
| `im:resource` | 获取消息中的资源文件 | 🟡 推荐 |
| `docx:document:readonly` | 读取文档（KQ-D1 后启用）| 🟡 待定 |
| `wiki:wiki:readonly` | 读取 Wiki（KQ-D1 后启用）| 🟡 待定 |
| `base:app:readonly` | 读取多维表格（KQ-D1 后启用）| 🟡 待定 |

### 3.3 事件订阅

在「事件订阅」中：
1. 选择**「使用长连接接收事件（WebSocket）」**，**不需要填 URL**
2. 订阅以下事件：

| 事件标识 | 说明 |
|---------|------|
| `im.message.receive_v1` | 接收消息 |
| `im.chat.member.bot.added_v1` | 机器人被添加到群 |
| `card.action.trigger` | 飞书卡片按钮点击（Deep Research 审批用）|

### 3.4 版本发布

权限配置完成后：
1. 「版本管理与发布」→ 创建新版本
2. 提交审核（企业自建应用通常即时生效）
3. 发布上线后，机器人才能在企业内被使用

---

## 四、部署前置条件检查

1. 从仓库根目录执行
   [`development-verification.md`](development-verification.md) 的 Local matrix，
   保存 fresh exit、Git SHA 与必要的 ignored artifact；不得记录固定测试总数。
2. 执行该 matrix 的 `integration.preflight`。只有 fresh JSON 的
   `integration_status=ready` 才能继续 Integration/E2E 与数据库步骤。
   `MISCONFIGURED` 或 `UNAVAILABLE` 是准确的环境结论，不等于实现失败；此时
   Deployment 继续为 `NOT_EVALUATED`。
3. 冻结待部署 build/config identity，取得 CI receipt、部署审批、rollback Owner、
   worker drain 与 production quiescence authority。缺一项即停止。
4. 只有在获批部署窗口内，才可由 Secret Manager 向独立 non-superuser LOGIN
   migrator 注入 `ALEMBIC_DATABASE_URL`，并执行以下现场命令。任何 stdout/stderr
   不得包含连接串或凭据：

```bash
rtk .venv/bin/python -m alembic current
rtk .venv/bin/python -m alembic upgrade head
rtk .venv/bin/python -m alembic check
```

`alembic heads` 的 fresh code head 与目标数据库的 fresh `alembic current` 必须在
部署回执中分别记录；不能硬编码旧 head，也不能用本地 owner 身份冒充生产
migrator。历史 frozen quality JSON 只能作为 synthetic fixture 诊断，不能作为
当前部署绿色证明。所有 quality/preflight 持久输出都只能写到 Git 已忽略的
`artifacts/`。

**0019 回滚边界（迁移前必须向 rollback Owner 确认）：**
`0019_m1a_report_integrity` 的 `downgrade()` 拒绝非 `_test` 结尾的库名，且四张
report lineage 表任一非空时拒绝（`0019 report lineage facts are nonempty;
forward fix is required`）。生产对 0019 的回滚语义是 forward fix（追加纠正
migration），不是 downgrade。迁移现场先做 asyncpg 逻辑清单备份（本机
`pg_dump` 不可用；样例格式见仓库 `.audit/dev-pre-0019.sql`），迁移演练按
[`incident-and-rollback-runbook.md`](incident-and-rollback-runbook.md)
"0019 Report Migration 回滚边界"的一次性 `_test` 库回放配方执行。

---

## 五、启动命令

以下命令仅供未来已批准的 Deployment window 使用。当前禁止执行；只有
CI、Deployment approval、迁移、rollback 与进程监管证据齐全后才能按顺序启动：

```bash
# 进程 1 — FastAPI + Feishu WebSocket（前台或用 systemd/supervisor 管理）
rtk .venv/bin/python -m scripts.serve

# 进程 2 — Celery Worker（处理异步阶段任务）
rtk .venv/bin/python -m celery -A app.tasks.celery_app worker \
  --loglevel=info --concurrency=2 -Q celery

# 进程 3 — Celery Beat（定时触发 lease 恢复、outbox 重播）
rtk .venv/bin/python -m celery -A app.tasks.celery_app beat \
  --loglevel=info
```

**consumer 注册边界：** 部署 composition 必须显式注册全部 runtime consumer
（含 report staleness 的 `gtm.invalidate_knowledge` 与卡片渲染 consumer）。
未注册的 task 名 publisher 会 fail closed 拒绝发送；不得在未注册的情况下
假设 staleness 传播或卡片发布在运行。

**健康检查地址：** `GET http://localhost:8000/health/live`（liveness）与
`GET http://localhost:8000/health/ready`（readiness，探测 postgres/redis；
代码中没有 `/healthz` 路由）。

---

## 六、上线验证清单

下表全部初始为 `NOT_EVALUATED`；只有对应 Owner 保存 fresh、不可变回执后才能
逐项裁决。Deployment 通过也不会自动升级 Live。

| 证据类别 | 检查项 | 成功语义 | 负责人 | 当前状态 |
|--------|---------|---------|--------|--------|
| CI | immutable checkout 上执行批准的 matrix | CI receipt 绑定 SHA、runner image、exact commands、exit 与 artifacts | CI Owner | `NOT_EVALUATED` |
| Deployment | build/config 与 migrator identity、迁移、health、rollback | 部署系统保存不可变回执，且无 Secret 泄漏 | 运维 / DB Owner | `NOT_EVALUATED` |
| Live | Feishu transport/scopes、真实消息、模型/connector（若分别批准） | 只接受明确 tenant、principal、scope、时间窗和人工 Owner 的现场证据 | 安全 / 数据 / 产品 Owner | `NOT_EVALUATED` |

真实 Feishu `connect()`、WebSocket 或 API 调用必须等待独立 Live 批准；不得把日志
字符串、mock、配置存在或 Deployment health 当作 Live 证据。

---

## 七、当前阶段未启用功能（待用户决策）

| 功能 | 门禁 | 需要用户确认的事项 |
|------|------|------------------|
| 飞书知识库同步（Wiki/Docx/Bitable）| KQ-D1 | allowlist 资源列表、文档 Owner、用户授权方式、数据保留范围 |
| 企业模型调用（LLM/Embedding）| KQ-D2 | 批准供应商、数据区域、保留策略、API Key 存储方式 |
| 公开社媒连接器（YouTube/Instagram 等）| DR-D2 | 各平台企业 API 资质与商业使用授权 |
| Shadow / Pilot 试点 | RP-D2 / RP-D3 | 试点用户名单、人工评审人、预算上限 |

以上功能在对应门禁前均为 deferred 或 `NOT_EVALUATED`。启用任何一项都需要新的
配置审查、权限/Owner 批准、验证矩阵证据和部署回执；不得假设只切换 `.env` 就已
安全可用，也不得从代码存在推断生产就绪。

---

## 附：密钥安全要求

1. `.env` 文件**不得提交到 Git**（`.gitignore` 已包含）
2. `App Secret`、`REPORT_TOKEN_PEPPERS` 建议存入企业 Secret Manager（Vault/AWS SSM 等），以环境变量注入
3. 生产环境数据库密码长度不得少于 32 字符，建议使用随机生成
4. 所有 SecretStr 类型的字段均不会出现在日志、错误消息或 API 响应中（由 Pydantic `SecretStr` 保证）
5. `REPORT_TOKEN_PEPPERS` 的 pepper 值至少 32 字节，建议每季度轮换（保留旧 key_id 直到所有旧 token 过期）
