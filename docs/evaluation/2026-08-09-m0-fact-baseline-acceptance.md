# M0 Fact Baseline 离线验收

日期：2026-08-10
状态：`ACCEPTED_OFFLINE`

## 结论

M0 的事实冻结、hash-bound 状态台账、三态 Project Preflight、可重复验证矩阵与
历史错误声明纠正，满足本阶段的 truthfulness gate。该结论只接受本地离线事实
治理能力；它不表示当前环境 `READY`，也不接受 CI、Deployment、Live、生产、
Deep Research Task 4–10、Report/Pilot、Reverse Core 或 M1-A。

现场 Project Preflight 的真实聚合结果是 local `MISCONFIGURED`、integration
`MISCONFIGURED`、live `UNAVAILABLE`。M0 可以在这些环境状态下
`ACCEPTED_OFFLINE`，因为本阶段验收的是“未知、缺失与错误配置被如实表达”，而
不是外部服务可用性。

## Repository 绑定

- Branch：`main`。
- Baseline/HEAD：`5d1b0ff7c5f20508eabb0ecfe8d4f0d95039cfd0`。
- 工作区保留既有 M0/RPC/计划改动，因此不声称 `git clean`。
- Index 为空；未使用 worktree，未 stage、commit 或 push。
- 本轮未启动服务、数据库或容器，未访问 network、Feishu、model 或 connector。

全局 `rtk /usr/bin/git diff --check` 的真实 exit 为 `2`，唯一诊断是本轮开始前
已存在的 Skill Factory specification Markdown hard-break trailing whitespace；本
Task 未修改或清理该行。六个 Task 5 文件分别执行 no-index whitespace check，
均为“存在内容”的常规 exit `1` 且 0 diagnostics；cached diff check exit `0`。

## Fresh 工程证据

下表的 output SHA-256 对冻结证据包中保存的完整 stdout/stderr 字节计算。静态门
完成窗口为 `2026-08-10T18:29:23.681Z` 至 `2026-08-10T18:29:24.836Z`。Exit `0`
只裁决对应命令，不外推到其他环境；pytest 的长期结论不绑定测试总数。

| 命令 | Exit | Output SHA-256 | 本轮可声明事实 |
| --- | ---: | --- | --- |
| `rtk .venv/bin/python -m pytest tests/unit/governance/test_project_status.py tests/unit/operations/test_preflight.py -q` | `0` | `08b39739d9373cdcaccac45c57abcaada811555564036d9fa071c4aa358426dc` | M0 governance/preflight focused regression 在该 checkout 通过 |
| `rtk .venv/bin/python -m ruff check app/governance app/operations scripts/render_project_status.py scripts/project_preflight.py scripts/project_preflight_worker.py tests/unit/governance tests/unit/operations` | `0` | `82b3e6a6c090a57601d22943bd23fca9218d1031dbe5a7b754092f9a156b4f18` | 指定 M0 路径本轮 Ruff 无诊断 |
| `rtk .venv/bin/python -m mypy app/governance app/operations scripts/render_project_status.py scripts/project_preflight.py scripts/project_preflight_worker.py` | `0` | `46984ca20bf69f7b14ec1fd9bd82101d56a4e109e68f016fd2a04f22481b09b3` | 指定 M0 source 本轮 mypy 无诊断 |
| `rtk uv lock --check` | `0` | `b6e90f0242b87a4f7eb5e7e5a8e69281ddb9a335032ff66bda65c6f7f6148b26` | lock check 完成且未重写 lock |
| `rtk .venv/bin/python -m alembic heads` | `0` | `62985bce73a64e09ab5b3bf6958b76ec933a53aba62e3a1c494a767e75c3ab0f` | code-only head 为 `0015_runtime_integrity_replay (head)` |

`alembic heads` 不是数据库连通、当前 revision、迁移执行或 production migrator
identity 证据。

## Fresh Project Preflight 现场快照

Task 5 运行前，`artifacts/preflight/` 恰有 Task 6 留下的两份 mode `0600`
regular JSON；二者 SHA-256 都是
`b2c0597b31d8226582b0cc42da4db7bf88e70ac530015f874b4b01117912595e`，无
symlink 或额外条目。归档目标 initially absent；在确认同一 filesystem 后，整个
目录以一次无覆盖 move 保存到 ignored
`artifacts/task5-preflight-preexisting-20260810/`。原 basename、mode、size 与
hash 均保持不变；没有 delete、unlink、replace 或 overwrite。该动作只是保存
离线证据，不是 production recovery 或 quiescence 证明。

随后两个固定 output 路径均为 absent，按计划运行：

| Scope / 命令 | UTC 时间 | Exit | Output SHA-256 | Artifact SHA-256 | local | integration | live |
| --- | --- | ---: | --- | --- | --- | --- | --- |
| local — `rtk .venv/bin/python -m scripts.project_preflight --scope local --output artifacts/preflight/m0-local.json` | `2026-08-10T18:21:19.435Z` | `1` | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` | `b2c0597b31d8226582b0cc42da4db7bf88e70ac530015f874b4b01117912595e` | `misconfigured` | `misconfigured` | `unavailable` |
| integration — `rtk .venv/bin/python -m scripts.project_preflight --scope integration --output artifacts/preflight/m0-integration.json` | `2026-08-10T18:21:29.231Z` | `1` | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` | `b2c0597b31d8226582b0cc42da4db7bf88e70ac530015f874b4b01117912595e` | `misconfigured` | `misconfigured` | `unavailable` |

两条命令的 stdout/stderr 均为 0 bytes。两份 fresh artifact 均为 mode `0600`
regular JSON，并匹配 `.gitignore:13:artifacts/`。实际 non-ready facts 为：

- `git.clean=misconfigured`：当前 M0/RPC 实施仍在 working tree。
- `config.required_keys=misconfigured`：required configuration 未提供。
- `secret.gitleaks=unavailable`：本机无 `gitleaks` binary。
- `docker.daemon=unavailable`。
- PostgreSQL connectivity/migration、Redis、Object Storage 为 configuration
  invalid，因此是 `misconfigured`，没有被写成可达或 `READY`。
- Feishu、model、connector live scope 未获批准，均为 `unavailable`。

fresh `artifacts/preflight/` 只有上述两份 JSON；无 socket、`.tmp`、`.bak`、
`.recovery` 或 `.quarantine` residue。对 JSON value 的 credential-oriented
regex 检查为 0 match；该结果不替代专用 Secret scanner。

## Tracked material 与 Secret 边界

只读审计窗口为 `2026-08-10T18:22:24.268Z` 至
`2026-08-10T18:22:25.604Z`：

| 检查 | Exit | Output SHA-256 | 结论 |
| --- | ---: | --- | --- |
| `rtk which gitleaks` | `1` | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` | `gitleaks` 明确 `UNAVAILABLE`；没有运行 scanner，不得写 secret scan PASS |
| `rtk git ls-files .env .venv artifacts .omo .superpowers .DS_Store` | `0` | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` | 精确 prohibited runtime/local paths 未被 tracked |
| `rtk git check-ignore .env .venv artifacts .omo .superpowers .DS_Store` | `0` | `23c389810cbe1ea6c9c5d1ca3fe0e5f435151bbb9cb7b718ed8ad19367f42ba7` | 六类路径均由 ignore rule 覆盖 |

扩展 tracked-name 检查只找到有意纳入版本控制的 `.env.example`；其配置为
local-only 或 `replace_*` placeholder，不是本机 `.env`。一组有界的高特异性
regex 只命中 deployment SOP 的公开 AWS 示例值和 E2E 的 fake model key fixture；
未读文件为 0。该 regex 结果仅是 **limited evidence**，不能替代不可用的
`gitleaks`，也不能支持“完整 Secret 扫描已通过”的表述。

## Canonical 项目状态

`project-status.json` 的 hash-bound Evidence 与计划/Acceptance 逐项核对后，M0
冻结如下事实：

| 能力 | Implementation | Verification | 本轮边界 |
| --- | --- | --- | --- |
| Foundation | `implemented` | `accepted_offline` | 真实 Feishu 与 production deferred |
| Knowledge QA | `implemented` | `accepted_offline` | 仅 synthetic contract fixture；不代表真实文档/模型质量 |
| Deep Research Task 1–3 | `implemented` | `accepted_offline` | 分别限于合同/审批/可恢复 runtime 的既有离线 Acceptance |
| Deep Research Task 4–10 | `draft` | `not_evaluated` | 计划 checkbox 未完成；代码存在也不能升级状态 |
| Report/Pilot | `draft` | `disputed` | historical frozen/vacuous Gate 与 mock Shadow claim 仅作被纠正证据 |
| `app/reverse/*` 与 `docs/reverse_engineering/*` | `draft` | `not_evaluated` | baseline-preserved input，不是 canonical Reverse Core 或已发布 Skill |
| Reverse Core | `absent` | `not_evaluated` | 只能在 M1-A Acceptance 之后实施 |
| M0 Fact Baseline | `implemented` | `accepted_offline` | 仅接受本文件明确列出的事实治理与离线证据 |

Report/Pilot 历史正文未删除；顶部 correction banner 把读者导向 canonical
ledger。Project Preflight RPC 的 bounded offline 状态由
`2026-08-10-m0-preflight-rpc-acceptance.md` 独立证明；full M0 不从该 Task 3
Acceptance 自动继承完成状态。

## Acceptance matrix

| Boundary | 状态 | 精确含义 |
| --- | --- | --- |
| Local M0 truthfulness | `ACCEPTED_OFFLINE` | hash-bound ledger、focused tests/static gates、三态 preflight 与文档矩阵在本 checkout 有 fresh evidence；现场 local 仍是 `MISCONFIGURED` |
| Integration environment | observed `MISCONFIGURED`; acceptance `NOT_EVALUATED` | 未启动或连接 PostgreSQL、Redis、Object Storage；Docker `UNAVAILABLE`；不能运行 integration/E2E environment gate |
| CI | `NOT_EVALUATED` | 没有 CI run/check receipt |
| Deployment | `NOT_EVALUATED` | 未部署、未迁移、未验证 production identity/quiescence/recovery |
| Live / production | observed `UNAVAILABLE`; acceptance `NOT_EVALUATED` | 未连接真实 Feishu、model、connector 或 network；没有 Pilot/Shadow/live traffic |

## 未接受范围与下一门禁

- M1-A 的质量 Gate、runtime/evidence、report/access、production composition 与
  integrated Acceptance 尚未实施或验收。
- Deep Research Task 4–10、Report/Pilot、Reverse Core、Skill Factory release 与
  ExpertLesson promotion 均未被本文件接受。
- synchronous spawn syscall absolute bound、parent `SIGKILL`、non-POSIX、Linux
  live ABI、production filesystem power loss、multi-host/multi-process/concurrent
  public writer、production quiescence/exclusive recovery 继续 `NOT_EVALUATED`。
- CI、Deployment、Live 与 production 必须各自产生独立不可变证据，不能继承
  local exit `0`。

Task 5 完成后只允许进入 **M1-A gate 实施**；不得据此声明 M1-A ready、产品可
发布、环境 READY、真实服务已连通或生产已验收。
