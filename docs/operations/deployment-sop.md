---
name: deployment-sop
description: GTM Research Agent 部署配置 SOP。包含所有环境变量清单、运维输入参数说明、部署前置条件、启动命令和上线检查清单。当运维配置生产环境、申请飞书应用权限或配置企业模型时使用。
---

# GTM Research Agent 部署配置 SOP

**版本：** 2026-08-06  
**适用环境：** 飞书公有云（open.feishu.cn）+ 云主机 + WebSocket 模式  
**当前阶段门禁：** 飞书 Channel 接入（KQ-D1/KQ-D2/DR-D2 仍为 deferred，知识库与模型功能暂不启用）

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

**FEISHU_TENANT_KEY 获取方式（二选一）：**
- 方法 A：先用占位符（如 `placeholder`）启动服务，WebSocket 连上后从日志里找 `tenant_key=` 字段，再更新 `.env` 重启。
- 方法 B：调用 `GET https://open.feishu.cn/open-apis/auth/v3/app_tenant_token` 后查看企业侧 token 响应里的 `tenant_key`。

> **注意：** `APP_ENV=production` 时系统强制 `FEISHU_SECURITY_MODE=strict`，否则服务拒绝启动。生产部署时不得使用 `audit` 或 `compat`。

---

### 1.2 数据库（🔴 必填）

| 参数名 | 说明 | 格式 | 示例 |
|--------|------|------|------|
| `DATABASE_URL` | 主库连接串 | `postgresql+asyncpg://user:pass@host:port/dbname` | `postgresql+asyncpg://gtm_agent:PASS@127.0.0.1:55432/gtm_agent` |
| `MIGRATION_DATABASE_URL` | 迁移用连接串（需有建表权限） | 同上 | 同上或单独 migrator 账号 |
| `TEST_DATABASE_URL` | 测试库连接串（库名必须以 `_test` 结尾） | 同上 | `...@127.0.0.1:55433/gtm_agent_test` |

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
python3 -c "import secrets,base64; print(base64.b64encode(secrets.token_bytes(32)).decode())"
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

- [x] 机器人能力 → **开启**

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

运维移交配置后，开发团队执行以下检查：

```bash
# 1. 验证 .env 配置是否能通过 Settings 校验
rtk .venv/bin/python -c "from app.config import Settings; s = Settings(); print('Settings OK, feishu_enabled:', s.feishu_channel_enabled)"

# 2. 启动基础设施
rtk docker compose up -d
rtk docker compose ps  # 确认 3/3 healthy

# 3. 执行数据库迁移（Migration head: 0015_runtime_integrity_replay）
rtk .venv/bin/python -m alembic upgrade head
rtk .venv/bin/python -m alembic check  # 必须输出 "No new upgrade operations detected"

# 4. 运行全量测试（需 test DB 存在）
rtk .venv/bin/python -m pytest -q
# 期望：694 passed, 0 failed

# 5. 运行质量门
rtk .venv/bin/python -m scripts.run_quality_gates \
  --dataset tests/golden/knowledge_qa --mode offline
# 期望：exit 0，overall_pass: true
```

---

## 五、启动命令

全部检查通过后，按顺序启动：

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

**健康检查地址：** `GET http://localhost:8000/healthz`

---

## 六、上线验证清单

| 检查项 | 预期结果 | 负责人 |
|--------|---------|--------|
| `GET /healthz` 返回 200 | `{"status":"ok"}` | 运维 |
| Feishu WebSocket 连通 | 日志出现 `Connected to Feishu WebSocket` | 开发 |
| 机器人收到单聊消息 | 日志出现 `inbound event kind=message tenant=xxx` | 开发 |
| 日志中不含 AppSecret / Token 明文 | grep 检查无命中 | 开发 |
| Alembic head 与代码一致 | `alembic check` 无漂移 | 运维 |
| MinIO Bucket 存在且私有 | `mc ls local/gtm-agent-reports` | 运维 |

---

## 七、当前阶段未启用功能（待用户决策）

| 功能 | 门禁 | 需要用户确认的事项 |
|------|------|------------------|
| 飞书知识库同步（Wiki/Docx/Bitable）| KQ-D1 | allowlist 资源列表、文档 Owner、用户授权方式、数据保留范围 |
| 企业模型调用（LLM/Embedding）| KQ-D2 | 批准供应商、数据区域、保留策略、API Key 存储方式 |
| 公开社媒连接器（YouTube/Instagram 等）| DR-D2 | 各平台企业 API 资质与商业使用授权 |
| Shadow / Pilot 试点 | RP-D2 / RP-D3 | 试点用户名单、人工评审人、预算上限 |

以上功能在对应门禁通过前，系统代码已准备就绪，只需更新 `.env` 对应开关即可启用，无需重新部署。

---

## 附：密钥安全要求

1. `.env` 文件**不得提交到 Git**（`.gitignore` 已包含）
2. `App Secret`、`REPORT_TOKEN_PEPPERS` 建议存入企业 Secret Manager（Vault/AWS SSM 等），以环境变量注入
3. 生产环境数据库密码长度不得少于 32 字符，建议使用随机生成
4. 所有 SecretStr 类型的字段均不会出现在日志、错误消息或 API 响应中（由 Pydantic `SecretStr` 保证）
5. `REPORT_TOKEN_PEPPERS` 的 pepper 值至少 32 字节，建议每季度轮换（保留旧 key_id 直到所有旧 token 过期）
