# M0 Project Preflight RPC 有界离线验收

日期：2026-08-10

状态：`implemented_offline_accepted`

范围：Reverse Engineering & Skill Factory M0 / Task 3 的 Project
Preflight parent/worker RPC；不是 full M0、CI、deployment、Live 或 production
验收。

## 结论

Project Preflight 的 canonical RPC、parent-owned command/process cleanup、
read-only worker、公开 0/1/2/3 状态映射、cooperative signal boundary 与
artifacts-only atomic/quarantine 状态机，已通过本机有界离线实现验收。
两名不同的 fresh reviewer 均在同一冻结证据包上返回 0 Critical /
0 Important。

本结论不表示当前环境 READY。clean-absent 现场快照的真实结果仍为 local
`MISCONFIGURED`、integration `MISCONFIGURED`、live `UNAVAILABLE`。
full M0 Tasks 4–5 与 final M0 Acceptance 仍未完成。

## Repository 与冻结身份

- Repository：`/Users/lute/project/inverse_engineer`。
- Branch：`main`。
- Baseline/HEAD：
  `5d1b0ff7c5f20508eabb0ecfe8d4f0d95039cfd0`。
- 工作区是既有 dirty working tree；本验收不声称 `git clean`。
- Index 为空；未使用 worktree，未 stage、commit 或 push。
- 未启动服务，未访问 network、database、Feishu、model 或 connector。
- Acceptance 在 Task6-specific Spec 与 Security/Quality 双审通过后才创建。

Task 6 durable base 在写入前精确匹配：

| 文件 | Base SHA-256 |
| --- | --- |
| RPC design | `84e8bb2b04005c41a2ce81a72cb062892e405e5146a4a9821524c23547f93316` |
| M0 fact-baseline plan | `cb365ae1e7d22831bd089909f674985a409f6385e0e93a92dd17c1df35a7c519` |
| RPC implementation plan | `f2e68fe92f2b818f967a277024f9f608b4b95750b93377c5498a54c8dbdb2f05` |
| M0 SDD progress | `7fb70478d13691c145c1373022453060194104d276f159fe270b31eed14ec3cc` |

Docs evidence review 修复后的 durable final identity 为：

| 文件 | Base SHA-256 | Final SHA-256 |
| --- | --- | --- |
| RPC design | `84e8bb2b04005c41a2ce81a72cb062892e405e5146a4a9821524c23547f93316` | `d6839885735697ceb7e5ec1c822d643a1ed5a96db0930144f0894210780cef09` |
| M0 fact-baseline plan | `cb365ae1e7d22831bd089909f674985a409f6385e0e93a92dd17c1df35a7c519` | `c83191e8e1c0c83571f33783b30cc53c89fd58dde9dc844c1016c9d5987abcd5` |
| RPC implementation plan | `f2e68fe92f2b818f967a277024f9f608b4b95750b93377c5498a54c8dbdb2f05` | `e14bdf11bab10f2e86095443d49de66db85e621a5321bf92a43e52c981ec939e` |
| M0 SDD progress | `7fb70478d13691c145c1373022453060194104d276f159fe270b31eed14ec3cc` | `b210a0366b16521a5c18d25f84dd386baaaec5751592cca23a0d35db42c72621` |

M0 plan 的原 bounded-capture failure 原文保留，并以 dated superseding
note 记录后来获批且已完成有界离线验收的 parent/worker RPC；只勾选了
Task 3 的实际完成项，commit、Tasks 4–5 与 final M0 Acceptance 仍未完成。
`docs/evaluation/project-status.json` 保持
`e8f2c789eca0852b5331f429dfaa4f8513fd19c0e0cfb31862e2ba41dc843955`，
`docs/evaluation/status-register.md` 保持
`553e2f6ac8cb5dd2654474e90befb42e526a467ef2d349368d96f8e8d2481423`；
两者均未被本次 bounded RPC Acceptance 更新。

验收实现的冻结工作树身份为：

| 文件 | SHA-256 |
| --- | --- |
| `app/operations/__init__.py` | `f9534eba2d6241e83dc37ba8221dc8b92857a944355b9c5d9ee2cfc7c6165d92` |
| `app/operations/preflight.py` | `c4cdffb3c88a385bb4865956cd4dadc8f8698177ee931f31c119c91b6d0dc9ba` |
| `app/operations/preflight_rpc.py` | `d0e2e9fffb2191799c6788c88bd6121780b57b33de14ad892bb7cf82ae948a21` |
| `app/operations/preflight_supervisor.py` | `b22bbf291691bfe704ee827c6b65a31c8135d1e2ecbc5773f75c1a3e5ce0d7a7` |
| `scripts/project_preflight.py` | `e6cc6118ad0d475986d6dfc4cefb02d1ae75c35766e2049e3674dd2ee5ef6b9a` |
| `scripts/project_preflight_worker.py` | `7f2b05615970603d50b27675255f06d0f1dac87f22413cdc619a5683ec15c588` |
| `tests/unit/operations/test_preflight.py` | `4584b810ecfb56055f9554b67800e3239e01a6fc86d805dce5b4e0af8a725b38` |
| `tests/unit/operations/test_preflight_rpc.py` | `1a2e4148962fa956872f0ab8fe039f9f8de3edbfcd307f83319102c4bcd19403` |

## Fresh field snapshots

### Existing-destination collision

第一次按 brief 的固定 output 路径执行时，两个路径仍保存上一轮 blocked
Task 6 的 JSON。真实结果不能隐藏：

| Scope | Exit | stdout | stderr | 新 public JSON SHA-256 | JSON 内状态 |
| --- | ---: | ---: | --- | --- | --- |
| local | `3` | 0 bytes | `preflight_internal_error\n`，25 bytes | `b2c0597b31d8226582b0cc42da4db7bf88e70ac530015f874b4b01117912595e` | local `misconfigured`；integration `misconfigured`；live `unavailable` |
| integration | `3` | 0 bytes | `preflight_internal_error\n`，25 bytes | `b2c0597b31d8226582b0cc42da4db7bf88e70ac530015f874b4b01117912595e` | local `misconfigured`；integration `misconfigured`；live `unavailable` |

固定 stderr 的 SHA-256 为
`80861359027be60eeacb24a12407550efa57206c1575dc9f71b958e260b22d6f`。
这两次 exit `3` 验证的是 approved Option A existing-destination
fail-closed 行为：新 JSON 已发布，旧 JSON 保留为 bounded quarantine
evidence；它不是 READY，也不是 production recovery 证据。

移动前的 read-only `lstat`/realpath inventory 证明
`artifacts/preflight/` 恰有四个 mode `0600` regular files，无
symlink、socket 或额外项：

| 原 basename | Size | SHA-256 |
| --- | ---: | --- |
| `.3b196513f688b313.9b981652a2b380e4b7fc72fa.quarantine` | 2088 | `0cee32733aa45f175cd27b7efdfa39a91c00860efe0024715ca6ac15296f7adf` |
| `.f50ed606f33e2e38.85897ceebd1fab55f4ab3f06.quarantine` | 2088 | `0cee32733aa45f175cd27b7efdfa39a91c00860efe0024715ca6ac15296f7adf` |
| `m0-integration.json` | 2096 | `b2c0597b31d8226582b0cc42da4db7bf88e70ac530015f874b4b01117912595e` |
| `m0-local.json` | 2096 | `b2c0597b31d8226582b0cc42da4db7bf88e70ac530015f874b4b01117912595e` |

在 target-absent 检查后，controller 授权把整个目录以一次同文件系统
`mv` 可恢复归档到 ignored
`artifacts/task6-preflight-preexisting-20260810/`。四个 hash 保持不变；
没有 delete、unlink、replace 或 overwrite。该操作只是保存本次离线证据，
不得称为 production exclusive recovery 或 production quiescence。

### Clean-absent fresh snapshots

归档后两个固定 output 路径均 absent，再执行 exact commands：

| Command | Exit | stdout/stderr | Artifact SHA-256 | local | integration | live |
| --- | ---: | --- | --- | --- | --- | --- |
| `rtk .venv/bin/python -m scripts.project_preflight --scope local --output artifacts/preflight/m0-local.json` | `1` | 0 / 0 bytes | `b2c0597b31d8226582b0cc42da4db7bf88e70ac530015f874b4b01117912595e` | `misconfigured` | `misconfigured` | `unavailable` |
| `rtk .venv/bin/python -m scripts.project_preflight --scope integration --output artifacts/preflight/m0-integration.json` | `1` | 0 / 0 bytes | `b2c0597b31d8226582b0cc42da4db7bf88e70ac530015f874b4b01117912595e` | `misconfigured` | `misconfigured` | `unavailable` |

实际 non-ready facts 为：dirty working tree 与 required config missing 是
`MISCONFIGURED`；`gitleaks` 与 Docker daemon 是 `UNAVAILABLE`；
PostgreSQL connectivity/migration、Redis、Object Storage 配置是
`MISCONFIGURED`；Feishu、model、connector live scopes 因未获批准而
`UNAVAILABLE`。

两份 clean JSON 与目录均匹配 `.gitignore:13:artifacts/`。value-oriented
credential scan exit `1`、0 matches。live `artifacts/preflight/`
恰含两份 regular JSON，无 socket、`.tmp`、`.bak`、`.recovery` 或
`.quarantine`。supplementary exact-name process scan exit `1`、0
matches；PID/PGID/FD/selector/flock cleanup 由下面的 real-process oracles
证明，不由 name-only scan 推断。

## Fresh engineering gates

| Gate | Exit | Fresh result |
| --- | ---: | --- |
| `rtk .venv/bin/python -m pytest tests/unit/operations/test_preflight.py tests/unit/operations/test_preflight_rpc.py -q` | `0` | `302 passed in 20.16s` |
| `rtk .venv/bin/python -m ruff check app/operations scripts/project_preflight.py scripts/project_preflight_worker.py tests/unit/operations` | `0` | `All checks passed!` |
| `rtk .venv/bin/python -m mypy app/operations scripts/project_preflight.py scripts/project_preflight_worker.py` | `0` | `Success: no issues found in 6 source files` |
| `rtk uv lock --check` | `0` | `Resolved 74 packages in 16ms` |
| Task 2 command runner/cleanup | `0` | `35 passed, 67 deselected` |
| Task 3 RPC probe/worker | `0` | `19 passed, 283 deselected` |
| Task 4 supervisor/public main | `0` | `47 passed, 255 deselected` |
| public CLI/atomic | `0` | `50 passed, 150 deselected` |
| obsolete contained-mode contract | `0` | `5 passed, 297 deselected` |
| retained standalone process-group probe | `0` | `3 passed, 197 deselected` |
| quarantine/open/link/exclusive recovery | `0` | `75 passed, 125 deselected` |

八个 untracked in-scope code/test 文件的
`git diff --no-index --check /dev/null <file>` 均为 conventional exit
`1`、0 diagnostics；tracked/in-scope whitespace check exit `0`。
Task 1–5 patch hashes、base/review chronology、Task 4 atomic/quarantine
manifests 均 fresh 验证通过。forbidden/dead scans 未发现 obsolete contained
mode、unsafe tempfile/Popen、old supervisor、worker process/artifact
ownership、public maintenance call、filesystem RPC endpoint 或未批准的
signal-thread/journal path。

## Frozen package 与独立审查

- Package：
  `.superpowers/sdd/2026-08-10-project-preflight-rpc-implementation/task-6-code-review-v2/`。
- Manifest：49/49 entries `OK`，0 symlink。
- Manifest SHA-256：
  `ece81f7b98a24ce8fc51da30dc2fe7837ae63e8ba5b8fe25739ccc40943b1b28`。
- Package 匹配 `.gitignore:4:.superpowers/`。

| Reviewer | Verdict | Findings | Frozen binding |
| --- | --- | --- | --- |
| `/root/task6_v2_spec_review` | Spec `PASS` | Critical `0` / Important `0` / Minor `0` | v2 manifest hash、49/49、collision/archive、clean snapshots、final hashes、chronology 与 NOT_EVALUATED |
| `/root/task6_v2_security_review` | Code Quality `APPROVED` | Critical `0` / Important `0` / Minor `0` | 同一 v2 manifest hash、49/49、process/FD/signal/atomic/Secret/residue 与 false-green 边界 |

两次都是 fresh、read-only、Task6-specific review，顺序为 Spec 后
Security/Quality。未虚构 review ID 或额外 reviewer artifact hash。

## Acceptance matrix

| Boundary | Result | 精确含义 |
| --- | --- | --- |
| Local Contract | `implemented_offline_accepted` | canonical RPC、local controlled POSIX/Darwin process/signal/filesystem oracles 与 frozen evidence 通过；现场 local/integration 仍为 `MISCONFIGURED`，不是 READY |
| CI | `NOT_EVALUATED` | 未运行或观察任何 CI job/check |
| Deployment | `NOT_EVALUATED` | 未部署，未验证 resident supervisor/cgroup、production identity、migration 或 recovery runbook |
| Live | observed `UNAVAILABLE`; acceptance `NOT_EVALUATED` | live scopes 未获批准；未连接真实 Feishu/model/connector 或真实 service |

## 已验收的有界范围

- deterministic framed RPC、strict registry、single-flight request ordering、
  worker final-frame binding 与固定 public error/status mapping；
- parent-owned command/worker PGID、TERM → KILL → reap、capture limit、
  deadline、FD/selector/flock 与 repeated-interruption cleanup；
- worker read-only/no command spawn/no artifact ownership、socketpair 无
  filesystem endpoint、Secret-safe public output；
- controlled local SIGINT/SIGTERM 与 atomic/quarantine online safety；
- caller-supplied test capability 下的 private exclusive-recovery state
  transitions，仅作为 offline state-machine evidence；
- clean-absent field snapshots 的真实 non-ready 状态、ignored artifact、
  credential 与 live residue evidence。

## NOT_EVALUATED 与禁止外推

- synchronous worker/command spawn syscall 的绝对 wall-clock 可抢占上界；
- parent `SIGKILL`、kernel panic、host crash、resident supervisor/cgroup；
- non-POSIX job-object implementation；
- Linux live ABI execution；
- trusted registry command 主动 `setsid()` 或其他 containment escape；
- real PostgreSQL、migration reachability、Redis、Object Storage；
- real Feishu transport/scopes、model、connector 与 external network；
- production quiescence authority/provider semantics；
- production exclusive recovery、liveness 与 runbook；
- power-loss/crash consistency on a production filesystem；
- multi-host、multi-process 或 concurrent public-writer safety；
- CI、deployment、live service readiness、production operation；
- full M0 Tasks 4–5 与 final full-M0 Acceptance。

因此，本验收只能表述为 **M0 Task 3 Project Preflight RPC bounded offline
acceptance**。不得据此声明 full M0 完成、环境 READY、生产可用、真实服务
连通、CI green、已部署或 Live accepted。
