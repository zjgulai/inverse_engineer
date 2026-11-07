# 生产环境层

## 职责

把同一 Application Service 安全装配到 API、CLI、Feishu 与 worker 入口，并提供数据库、broker、Object Storage、观测、部署、故障恢复和回滚证据。

## 当前可见组件

| 组件 | 当前实现 | 事实边界 |
|---|---|---|
| FastAPI | `app/main.py` 提供 factory、health 与可选 Feishu lifecycle/webhook | 不是完整 production composition |
| Celery | `app/tasks/celery_app.py` 提供 factory/注册函数 | 缺部署可直接加载的完整 app/registry 证据 |
| 本地依赖 | `docker-compose.yml` 提供 loopback PostgreSQL/test DB/Redis/MinIO | 本地服务不等于生产拓扑 |
| 配置 | `app/config.py` 有 fail-closed 校验 | secret/credential/scope 仍需环境级批准 |
| 启动脚本 | `scripts/serve.py` | 当前仍存在 logging/stub 边界，不得作为生产 handler |
| 运维文档 | `docs/operations/*` | 部分是未来模板；文档存在不等于部署演练完成 |

## 目标 composition

```text
validated Settings
→ PostgreSQL session/repositories
→ Connector/Model/Object Storage adapters
→ Application services
→ outbox publisher + reconcilers + worker registry
→ FastAPI/CLI/Feishu/Celery entrypoints
→ health/readiness/telemetry/shutdown
```

`app/main.py`、`scripts/serve.py`、Celery worker 与测试必须消费同一个受控 composition root，避免入口各自创建近似依赖图。

## 当前最大断点

- `app/composition.py` 与完整 `app/tasks/consumers.py` 不存在。
- 没有已经验证的 Docker image/CI pipeline/production deployment composition。
- Feishu 默认 disabled；真实 `connect()` 未获批准。
- offline embedded `solo` worker 不能证明 prefork `SIGKILL`、broker durability、多节点 lease/fence 或 DR。
- CI、Deployment、Live 与 production identity 均保持 `NOT_EVALUATED`。

## 生产安全门禁

1. 非 superuser app role 与独立 migrator identity。
2. Worker drain 后执行 migration，并保留回滚/恢复点。
3. 连接器、模型、网络、credential、scope、区域与 retention 分别批准。
4. outbox/lease/fence、duplicate delivery、retry、shutdown 和 crash recovery 有真实环境 Evidence。
5. health 只说明进程；readiness 必须覆盖必要依赖且不制造外部副作用。
6. 日志、trace 与 metrics 不包含 Evidence 正文、secret、PII 或 token。
7. Local、CI、Deployment、Live 逐级独立验收。

## 禁止推断

- `docker-compose up` 成功不代表 production accepted。
- HTTP 200 不代表权限、数据正确性或完整资源闭包。
- fake SDK、synthetic fixture 或单进程测试不代表真实 protocol ACK、scope 或 delivery。
- 文档中的未来 SOP、checkbox 或样例命令不代表已执行。
