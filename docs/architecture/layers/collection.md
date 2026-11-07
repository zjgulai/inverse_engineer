# 采集层

## 职责

把 Feishu 与公开来源转为受控的发现结果和 `RawArtifact`，在进入数据层前完成稳定身份解析、访问复核、内容规范化和不可信内容标记。Phase 1 只读，不新增外部写工具。

## 当前模块

| 能力 | 主要位置 | 当前边界 |
|---|---|---|
| Feishu Channel | `app/channel/feishu.py`、`app/channel/handlers.py` | 事件标准化并以 inbound + outbox 落 PostgreSQL；真实 transport/scopes 未验收 |
| Connector contract | `app/connectors/contracts.py` | `DiscoveredSource → SourceRef → RawArtifact`；外部正文不是业务事实 |
| Feishu 文档连接器 | `app/connectors/feishu_*`、`app/connectors/sync.py` | current-user auth、fetch-time verifier、normalization；真实文档同步仍 deferred |
| 公开来源连接器 | `app/connectors/web.py`、`sec.py`、`gdelt.py`、`social.py` 等 | Deep Research Task 4+ 草稿，不得宣称 live capability |
| Normalization | `app/normalization/*` | 生成 locator、span、正文与 `untrusted_content=true` 的受控 Chunk 输入 |

## 关键合同

- `Source` 身份只由 `(tenant_key, connector_name, external_id)` 决定；locator 可更新。
- `resource_id`、`root_source_id` 与稳定身份字段不能改绑。
- native revision fingerprint 负责 lineage/幂等，content hash 只用于内容相等与复用。
- Feishu event 是不可信 hint；正确性依赖重新 auth/fetch 和周期 reconcile。
- Bitable 必须先检查完整 field metadata 的 name/ID 歧义；Sheets row 1 header 缺失或空白必须 fail closed。
- 未批准 allowlist、Owner、credential、scope、retention 时，不连接真实来源。

## 数据流

```text
external locator/event
→ discovery metadata
→ PostgreSQL stable identity resolver
→ current-user permission check + limiter
→ fetch-time verifier
→ RawArtifact
→ normalization + SourceSpan
→ transactional SourceRevision/Chunk sync
```

## 风险与缺口

- 真实 Feishu、公开 Connector 的 auth、quota、robots、SSRF、license 与 retention 尚无 live Evidence。
- 当前未发现统一的 `RawArtifact body → immutable Object Storage` intake；Object Storage 主要用于报告 artifact。
- Connector 代码存在不能替代 DR Task 4+ Acceptance。
- 外部响应、事件 header、缓存或日志不得成为 Evidence 事实源。

## 进入下一层的门禁

只有具备 tenant、稳定 Source 身份、current permission、revision lineage、canonical locator、SourceSpan、正文和 `untrusted_content=true` 的对象才可成为 active retrieval material。失败、forbidden、delete 和 stale 必须在同一业务事务推进 epoch/invalidation。
