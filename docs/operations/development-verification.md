# 开发与发布验证矩阵

本文件是从仓库根目录执行验证的唯一命令目录。它定义“怎样取得证据”，不记录
某次运行已经成功。每次运行都必须绑定当时的 Git SHA、时间、exit code 和原始
输出；不得用历史测试总数、冻结 JSON 或另一个环境的结果替代现场证据。

## 机器可读矩阵

`command` 为 `null` 的行是独立人工/平台门禁，不得用本地命令自动推断。普通
命令只写 stdout/stderr；需要长期保留时，副本只能写到 Git 已忽略的
`artifacts/verification/`。会直接生成 quality 或 preflight 文件的命令，其
`generated_artifact` 是唯一允许的仓库内输出位置。

```json verification-matrix-v1
{
  "schema_version": "development-verification-v1",
  "current_boundaries": {
    "real_feishu_connect": "PROHIBITED",
    "external_network": "PROHIBITED",
    "production_quiescence_recovery": "NOT_EVALUATED",
    "linux_live_abi": "NOT_EVALUATED",
    "power_loss": "NOT_EVALUATED",
    "multi_host_or_concurrent_public_writer": "NOT_EVALUATED"
  },
  "rows": [
    {
      "id": "local.unit-contracts",
      "environment": "Repository root; project Python 3.12 environment; no live service required",
      "evidence_class": "Local",
      "command": "rtk .venv/bin/python -m pytest tests/unit tests/contracts -q",
      "precondition": "Locked development dependencies are present",
      "success_semantics": "Fresh process exit 0 for this exact checkout; retain the exit code and raw output rather than a test total",
      "output_location": "stdout/stderr; retained copy only under artifacts/verification/local/unit-contracts/",
      "owner": "Development owner",
      "non_coverage": "Does not prove integration services, CI, deployment, Live, or production behavior",
      "status": "RUN_REQUIRED",
      "artifact_kind": "none"
    },
    {
      "id": "local.adversarial-golden",
      "environment": "Repository root; deterministic local fixtures only",
      "evidence_class": "Local",
      "command": "rtk .venv/bin/python -m pytest tests/adversarial tests/golden -q",
      "precondition": "Locked development dependencies are present",
      "success_semantics": "Fresh process exit 0 for the named fixtures; synthetic or frozen fixtures retain their documented limitations",
      "output_location": "stdout/stderr; retained copy only under artifacts/verification/local/adversarial-golden/",
      "owner": "Quality and security owners",
      "non_coverage": "Does not establish unseen-sample quality, real connector behavior, CI, deployment, or Live acceptance",
      "status": "RUN_REQUIRED",
      "artifact_kind": "none"
    },
    {
      "id": "local.ruff",
      "environment": "Repository root; locked development dependencies",
      "evidence_class": "Local",
      "command": "rtk .venv/bin/python -m ruff check app tests migrations scripts",
      "precondition": "None beyond the project environment",
      "success_semantics": "Fresh process exit 0 for the exact paths shown",
      "output_location": "stdout/stderr; retained copy only under artifacts/verification/local/ruff/",
      "owner": "Development owner",
      "non_coverage": "Static lint does not prove tests, runtime integration, CI, deployment, or Live behavior",
      "status": "RUN_REQUIRED",
      "artifact_kind": "none"
    },
    {
      "id": "local.mypy",
      "environment": "Repository root; locked development dependencies",
      "evidence_class": "Local",
      "command": "rtk .venv/bin/python -m mypy app scripts",
      "precondition": "None beyond the project environment",
      "success_semantics": "Fresh process exit 0 for the exact modules shown",
      "output_location": "stdout/stderr; retained copy only under artifacts/verification/local/mypy/",
      "owner": "Development owner",
      "non_coverage": "Type analysis does not prove tests, runtime integration, CI, deployment, or Live behavior",
      "status": "RUN_REQUIRED",
      "artifact_kind": "none"
    },
    {
      "id": "local.lock",
      "environment": "Repository root; uv available; no dependency installation",
      "evidence_class": "Local",
      "command": "rtk uv lock --check",
      "precondition": "uv.lock exists",
      "success_semantics": "Fresh process exit 0 means the checked lock resolves without rewriting it",
      "output_location": "stdout/stderr; retained copy only under artifacts/verification/local/uv-lock/",
      "owner": "Dependency owner",
      "non_coverage": "Does not prove installed environments, supply-chain review, CI, deployment, or Live behavior",
      "status": "RUN_REQUIRED",
      "artifact_kind": "none"
    },
    {
      "id": "local.migration-heads",
      "environment": "Repository root; code-only Alembic metadata inspection",
      "evidence_class": "Local",
      "command": "rtk .venv/bin/python -m alembic heads",
      "precondition": "Migration modules import without connecting to a database",
      "success_semantics": "Fresh process exit 0 and captured head list identify code heads only",
      "output_location": "stdout/stderr; retained copy only under artifacts/verification/local/alembic-heads/",
      "owner": "Database migration owner",
      "non_coverage": "Does not prove a database current revision, upgrade safety, migrator identity, deployment, or Live state",
      "status": "RUN_REQUIRED",
      "artifact_kind": "none"
    },
    {
      "id": "local.quality-frozen-diagnostic",
      "environment": "Repository root; frozen knowledge-QA fixture; diagnostic use only",
      "evidence_class": "Local",
      "command": "rtk .venv/bin/python -m scripts.run_quality_gates --dataset tests/golden/knowledge_qa --mode frozen-replay --run-id kq-frozen-diagnostic --build-id $(rtk git rev-parse HEAD) --output artifacts/evaluations/kq-frozen-diagnostic/evaluation.json",
      "precondition": "The frozen fixture is explicitly accepted only as synthetic_contract_fixture evidence",
      "success_semantics": "Fresh exit 2 plus a validated artifact proves only that raw frozen observations were replayed and release remains blocked by NOT_EVALUATED G5/G7; exits 0/1 are unexpected for this fixture and exit 3 is an operational error",
      "output_location": "artifacts/evaluations/kq-frozen-diagnostic/evaluation.json",
      "generated_artifact": "artifacts/evaluations/kq-frozen-diagnostic/evaluation.json",
      "owner": "Quality owner",
      "non_coverage": "Synthetic frozen Evidence does not prove real connector/model behavior, typed counterevidence coverage, live runtime, CI, deployment, Live, or production quality",
      "status": "DIAGNOSTIC_ONLY",
      "artifact_kind": "quality"
    },
    {
      "id": "integration.preflight",
      "environment": "Repository root; read-only configuration and service reachability probes",
      "evidence_class": "Integration",
      "command": "rtk .venv/bin/python -m scripts.project_preflight --scope integration --output artifacts/preflight/integration.json",
      "precondition": "No service is started and no real Feishu, model, connector, or external network call is authorized",
      "success_semantics": "Interpret exit 0 as READY, 1 as MISCONFIGURED, 2 as UNAVAILABLE, and 3 as internal or atomic-publication ambiguity; always inspect the fresh JSON",
      "output_location": "artifacts/preflight/integration.json",
      "generated_artifact": "artifacts/preflight/integration.json",
      "owner": "Integration owner",
      "non_coverage": "MISCONFIGURED or UNAVAILABLE is an environment fact, not proof of failed implementation; no CI, deployment, Live, or production inference",
      "status": "RUN_REQUIRED",
      "artifact_kind": "preflight"
    },
    {
      "id": "integration.tests",
      "environment": "Approved local integration environment and isolated test database",
      "evidence_class": "Integration",
      "command": "rtk .venv/bin/python -m pytest tests/integration -q",
      "precondition": "A fresh integration preflight artifact reports integration READY and the test database is approved",
      "success_semantics": "Fresh process exit 0 for the exact checkout and approved isolated services",
      "output_location": "stdout/stderr; retained copy only under artifacts/verification/integration/tests/",
      "owner": "Integration and database owners",
      "non_coverage": "Does not prove CI, deployment identity, Live external services, production data, or production recovery",
      "status": "BLOCKED_UNTIL_READY",
      "artifact_kind": "none"
    },
    {
      "id": "integration.e2e",
      "environment": "Approved local end-to-end environment with isolated dependencies",
      "evidence_class": "Integration",
      "command": "rtk .venv/bin/python -m pytest tests/e2e -q",
      "precondition": "A fresh integration preflight artifact reports integration READY and all fixtures remain non-production",
      "success_semantics": "Fresh process exit 0 proves only the exercised local E2E composition",
      "output_location": "stdout/stderr; retained copy only under artifacts/verification/integration/e2e/",
      "owner": "Integration owner",
      "non_coverage": "Does not prove CI, deployed infrastructure, real Feishu, Live traffic, or production acceptance",
      "status": "BLOCKED_UNTIL_READY",
      "artifact_kind": "none"
    },
    {
      "id": "ci.independent-gate",
      "environment": "Immutable CI checkout and declared CI runner image",
      "evidence_class": "CI",
      "command": null,
      "precondition": "CI workflow and required checks are separately approved",
      "success_semantics": "Only an immutable CI run receipt bound to checkout SHA, runner image, exact commands, exits, and artifacts can change this gate",
      "output_location": "CI system run URL; exported local copy only under artifacts/verification/ci/",
      "owner": "CI owner",
      "non_coverage": "Local or Integration evidence cannot establish CI execution, and CI cannot establish Deployment or Live state",
      "status": "NOT_EVALUATED",
      "artifact_kind": "none",
      "independent_gate": true
    },
    {
      "id": "deployment.independent-gate",
      "environment": "Approved target environment with immutable build/config identity and separate non-superuser migrator",
      "evidence_class": "Deployment",
      "command": null,
      "precondition": "CI evidence, deployment approval, rollback owner, worker drain, and production quiescence authority are present",
      "success_semantics": "Only deployment-system receipts for artifact identity, migrator identity, migration result, health checks, and rollback readiness can change this gate",
      "output_location": "Deployment system receipt; exported local copy only under artifacts/verification/deployment/",
      "owner": "Release, operations, and database owners",
      "non_coverage": "Local, Integration, or CI evidence cannot establish Deployment execution; deployment alone cannot establish Live acceptance",
      "status": "NOT_EVALUATED",
      "artifact_kind": "none",
      "independent_gate": true
    },
    {
      "id": "live.independent-gate",
      "environment": "Explicitly approved Live tenant, credentials, scopes, owners, budget, and rollback window",
      "evidence_class": "Live",
      "command": null,
      "precondition": "A separate user decision authorizes each real Feishu, model, connector, network, and pilot boundary",
      "success_semantics": "Only scoped Live acceptance receipts and observed Live outcomes can change this gate; no offline or deployment result is inherited",
      "output_location": "Live acceptance record; exported local copy only under artifacts/verification/live/",
      "owner": "Product, security, data, and operations owners",
      "non_coverage": "Current M0 work performs no Live execution and cannot infer Live or production acceptance",
      "status": "NOT_EVALUATED",
      "artifact_kind": "none",
      "independent_gate": true
    }
  ]
}
```

## 执行与记录规则

1. 从仓库根目录执行 matrix 中的 exact command；Python 工具统一经
   `.venv/bin/python -m <module>` 启动，避免移动 checkout 后的 stale shebang。
2. 先运行 Local 行，再运行 `integration.preflight`。只有 fresh JSON 的
   `integration_status` 为 `ready`，且 test database 获批，才能运行数据库相关
   Integration/E2E 测试。`alembic heads` 只是 code-only head 枚举，不证明任何
   数据库已迁移。
3. `ALEMBIC_DATABASE_URL` 只能由获批的 Secret Manager 在迁移进程运行时注入，
   不能打印、写入命令文本、artifact、日志或 Acceptance；生产迁移还要求独立
   non-superuser LOGIN migrator、worker drain、回滚 Owner 和部署窗口。
4. stdout/stderr 若需留存，只保存到 `artifacts/verification/`；quality 与
   preflight 生成文件只保存到矩阵给出的 ignored 路径。记录 SHA-256、Git SHA、
   wall-clock timestamp 和 exit code，但不得把 artifact 加入 Git。
5. Local、Integration、CI、Deployment、Live 分别裁决。未执行的平台门禁保持
   `NOT_EVALUATED`；一个环境的绿色不能升级另一个环境。

## Preflight exit 与原子发布语义

- `0` 表示所选 scope 的 fresh report 为 `READY`。
- `1` 表示 `MISCONFIGURED`；`2` 表示 `UNAVAILABLE`。两者是现场环境事实，
  不等于实现测试失败，也不允许伪装为 READY。
- `3` 表示 supervisor/protocol/serialization 或 artifacts-only 原子发布出现
  fail-closed ambiguity。existing-destination collision 在获批 Option A 下可能已经
  发布新 public JSON 并隔离旧文件，但仍必须返回 `3`；不能因 public 文件存在就
  宣称成功。
- 2026-08-10 的 bounded Acceptance 中，destination absent 的 fresh local 和
  integration snapshot 都返回 `1`，因为现场是 `MISCONFIGURED`；这只是历史坐标，
  后续运行必须以新的 exit、JSON 和 hash 为准。

## 当前禁止与 deferred 边界

本矩阵不授权启动服务、连接真实 Feishu、调用模型/connector、访问外网、执行
生产迁移或做 filesystem recovery。production quiescence/exclusive recovery、
Linux live ABI、power loss、multi-host/multi-process/concurrent public writer、CI、
Deployment 与 Live 都保持 `NOT_EVALUATED`，直到各自 Owner 产生独立证据。

当前 bounded preflight 证据及未覆盖范围见
[`2026-08-10-m0-preflight-rpc-acceptance.md`](../evaluation/2026-08-10-m0-preflight-rpc-acceptance.md)；
部署阶段的条件与 Owner 见 [`deployment-sop.md`](deployment-sop.md)。
