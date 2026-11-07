# Project Preflight Parent/Worker RPC 设计规格

**日期：** 2026-08-10
**状态：** `implemented_offline_accepted`；仅 M0 Task 3 bounded offline
RPC contract 已验收，full M0、CI、deployment、Live 与 production 未验收
**适用阶段：** Reverse Engineering & Skill Factory M0 / Task 3
**基线：** `main@5d1b0ff7c5f20508eabb0ecfe8d4f0d95039cfd0`

## 1. 执行结论

M0 preflight 使用 parent-owned command RPC 替代 worker 内部的 command subprocess。Parent 通过继承式 `AF_UNIX/SOCK_STREAM socketpair` 与只读 worker 通信，worker 只能请求固定 `command_id`；parent 独立决定精确 argv、spawn budget、execution timeout、capture limit，并在返回响应前回收完整 command process group。

最终 `PreflightReport` 也通过同一 framed RPC 通道返回。Worker stdout/stderr 始终关闭。整轮只有一个权威协议通道、一条 active command 和一个 parent-owned cleanup path。

本规格不扩大 preflight 的业务范围，不连接新的服务，不新增外部写入、dependency、database schema 或 migration。

## 2. 为什么必须更换边界

此前的实现依次证明了四个事实：

1. 同一 event loop 的 cooperative cancellation 不能对同步阻塞或拒绝取消的 service lifecycle 提供 hard deadline。
2. Outer worker process isolation 能在 deadline 后 TERM → KILL → reap 整个 worker group，但 worker 内部另建 session 的 command 会逃逸 outer group。
3. Command 与 descendant 留在 worker group 后，descendant 继承 stdout/stderr PIPE 会让 `communicate()` 等待 EOF，导致本应为 `UNAVAILABLE` 的 command timeout 升级成 whole-run `exit 3`。
4. Worker-owned bounded capture 虽解决 EOF、cap 和 report delivery，但独立 micro-oracle 证明：timeout cleanup 已发送 TERM 后收到 cancellation，未经统一 shield 的 cleanup await 会跳过 KILL/reap并遗留 direct leader。

因此 command spawn、capture、timeout、process-group ownership 和 cleanup 必须统一上移到 parent。Worker 不再创建 command subprocess。

## 3. 目标与非目标

### 3.1 目标

- 保留 `PreflightStatus = READY | UNAVAILABLE | MISCONFIGURED` 与公开 `collect_preflight()` 语义。
- 普通 command 缺失、非零、timeout、spawn 超预算和 output overflow 返回安全 `ProbeResult`，不伪装成 protocol failure。
- Protocol、schema 或 cleanup integrity 失败统一终止整轮并映射 public exit `3`。
- 任意时刻最多一个 active command；parent 在发送 response 前证明 leader 已 reap 且 command group 已消失。
- timeout、SIGINT、SIGTERM、重复中断、partial frame 和 worker failure 都不得遗留 command/worker、FD、reader、lock、raw Secret 或 tempfile。
- 保持 local、integration、live 三个 scope 独立聚合；不得把 unavailable 环境写成 READY。

### 3.2 非目标

- M0 不覆盖同步 `Popen` syscall 本身的可抢占性。
- M0 不覆盖 parent `SIGKILL`、kernel panic 或主机掉电；这些边界属于 deployment supervisor/cgroup。
- M0 不允许 arbitrary argv、executable allowlist、并发 command 或 worker 提供 timeout。
- M0 不使用 filesystem Unix socket、TCP、tempfile spool、background thread、private asyncio transport、compression 或新 dependency。
- 可信固定 command 主动调用 `setsid()` 的行为不在 portable containment 声明内；registry 不包含此类 command。
- 本规格不启动 Docker/PostgreSQL/Redis/Object Storage，也不执行 live Feishu/model/connector 验收。

## 4. 已批准决策

| 决策域 | 已批准决策 |
|---|---|
| Transport | 继承式 `AF_UNIX/SOCK_STREAM socketpair` |
| Framing | 4-byte big-endian length + strict UTF-8 canonical JSON |
| 权限 | Worker 只发送固定 `command_id`；parent registry 生成 argv |
| 调度 | 严格 single-flight，`request_id` 从 1 连续递增 |
| Timeout | Parent registry 全权决定；wire 不携带 timeout |
| Process isolation | 每条 command 独立 POSIX session/process group |
| Final report | 与 command RPC 共用同一 socket；stdout/stderr 为 `DEVNULL` |
| Failure mapping | 环境失败返回 `ProbeResult`；protocol/reap failure 返回 exit `3` |
| Frame limits | request 8 KiB；response/final 256 KiB |
| Command capture | stdout+stderr retained payload 总计 64 KiB |
| Crash boundary | SIGINT/SIGTERM 可恢复；parent SIGKILL deferred |
| Dependencies | 仅 Python 标准库和项目既有 Pydantic contracts |

## 5. 架构与所有权

```text
scripts.project_preflight (Parent CLI)
  ├─ argument validation
  ├─ socketpair + worker spawn
  ├─ RPC frame state machine
  ├─ fixed command registry
  ├─ one active command group
  ├─ worker/command cleanup
  ├─ final report validation
  └─ atomic artifacts-only writer

scripts.project_preflight_worker (Read-only Worker)
  ├─ inherited control socket validation
  ├─ Settings construction
  ├─ RpcCommandProbe
  ├─ production service probes
  ├─ PreflightCollector
  └─ final_report after asyncio.run() shutdown
```

Parent 不构造 Settings 或 service clients。Worker 不创建 command subprocess、不持有 command PID/PGID，也不写 artifact。

Parent 创建 socketpair 后只通过 `pass_fds=(child_fd,)` 把 child endpoint 交给 worker，并以 `close_fds=True`、`start_new_session=True` 创建独立 worker process group；spawn 返回后立即关闭 parent 持有的 child endpoint。Worker command line 只接受：

```text
--project-root <absolute-resolved-root>
--control-fd <inherited-fd-number>
```

Worker 拒绝其他参数；control FD 必须可重建为 `AF_UNIX/SOCK_STREAM` socket。Worker stdout/stderr 都连接到 `DEVNULL`。

## 6. RPC Wire Contract

### 6.1 Frame envelope

每个 frame 是：

```text
uint32_be payload_length
payload_length bytes of strict UTF-8 JSON
```

规则：

- length 不包含 4-byte header。
- `0`、超过当前 frame type 上限、partial header、partial payload、invalid UTF-8、invalid JSON、未知字段或 final 后 trailing data 都是 protocol error。
- Sender 使用 `sort_keys=True`、`separators=(",", ":")` 的 deterministic JSON。
- Receiver 在完整 payload 到达前不解析 JSON；buffer 只分配到已验证的 length。
- `command_request` 最大 `8 * 1024` bytes。
- `command_response` 和 `final_report` 最大 `256 * 1024` bytes。
- 不使用 EOF 表示 frame 完成；EOF 只允许发生在已接受 `final_report` 之后。
- `kind` 位于 JSON payload 内，因此 decoder 先以 `256 * 1024` general cap 约束 header 和 allocation，完整解析后再以 actual kind 复核 `command_request` 的 `8 * 1024` typed cap。
- Parent-side decoder 自己持有 `terminal_seen`；在同一次 `feed()` 中出现 `final_report + 第二个 frame`、`final_report + partial byte`，或后续再收到任何 byte，都立即 protocol error。`finish_eof(require_terminal=True)` 只接受 buffer 为空且 terminal 已见的 clean EOF。

### 6.2 Canonical frame types

```python
class CommandRequest(ContractModel):
    schema_version: Literal["project-preflight-rpc-v1"]
    kind: Literal["command_request"]
    request_id: Annotated[int, Field(ge=1)]
    command_id: CommandId


class CommandResultWire(ContractModel):
    exit_code: int
    stdout: str
    stderr: str
    timed_out: bool


class CommandResponse(ContractModel):
    schema_version: Literal["project-preflight-rpc-v1"]
    kind: Literal["command_response"]
    request_id: Annotated[int, Field(ge=1)]
    command_id: CommandId
    result: CommandResultWire


class FinalReportFrame(ContractModel):
    schema_version: Literal["project-preflight-rpc-v1"]
    kind: Literal["final_report"]
    request_count: Annotated[int, Field(ge=1, le=9)]
    report: PreflightReport
```

Wire models 必须 `extra="forbid"`。Worker request 不得包含 argv、timeout、cwd、environment、output path、scope 或 credentials。

## 7. Fixed Command Registry

Parent registry 是唯一 argv/timeout 权威：

| Ordinal | `command_id` | Exact argv |
|---:|---|---|
| 1 | `git.head` | `git rev-parse HEAD` |
| 2 | `git.branch` | `git branch --show-current` |
| 3 | `git.baseline_ancestor` | `git merge-base --is-ancestor <baseline> HEAD` |
| 4 | `git.status` | `git status --porcelain` |
| 5 | `python.version` | `<sys.executable> --version` |
| 6 | `package.import` | `<sys.executable> -c "import app"` |
| 7 | `gitleaks.version` | `gitleaks version` |
| 8 | `docker.info` | `docker info --format "{{json .ServerVersion}}"` |
| 9 | `alembic.current` | `<sys.executable> -m alembic current` |

每个 `CommandSpec` 固定：

```text
command_id
ordinal
argv
spawn_budget_seconds = 2.0
execution_timeout_seconds = 5.0
terminate_grace_seconds = 0.2
kill_reap_seconds = 0.5
capture_limit_bytes = 65536
```

Worker-side `RpcCommandProbe.run(argv, timeout_seconds)` 只把 exact `(argv, timeout_seconds)` 映射为 registry ID；未知 tuple 或不一致 timeout 本地 fail closed，不发送请求。Parent 收到 ID 后独立从 registry 重新构造 argv。

IDs 只能按 ordinal 严格递增且每个最多一次。前八项是 valid final report 的必需序列；`alembic.current` 仅在 `config.required_keys` 为 READY 时必需，否则不得请求。

## 8. Parent State Machine

```text
SPAWN_WORKER
  → WAIT_FRAME
  → VALIDATE_REQUEST
  → SPAWN_ONE_COMMAND
  → CAPTURE_OR_TIMEOUT
  → SWEEP_COMMAND_GROUP
  → SEND_MATCHING_RESPONSE
  → WAIT_FRAME
  → VALIDATE_FINAL_REPORT
  → REQUIRE_WORKER_EXIT_0
  → REQUIRE_SOCKET_EOF_WITHOUT_TRAILING_DATA
  → SWEEP_WORKER_GROUP
  → COMPLETE
```

Parent 使用 synchronous selector/state machine；不启动 thread 或第二 event loop。Single-flight 是 receiver/execution 语义：第一个 response 完整写出前，parent 不解析或执行第二个 request。Control bytes 在 active command 期间到达会触发 protocol abort；command 已结束到 response write 之间到达的 bytes 只排队，并在 response 完整写出后按连续 ID 规则处理。未新增 ACK，因此不声称能够证明 sender 收到 response 的精确时刻。

Parent 解析并冻结 absolute `project_root`；worker 和所有 registry command 都必须以该 exact root 作为 `cwd`。调用 CLI 时所在 cwd 不得影响 Git HEAD、package import 或 Alembic 结果。

Parent 保存：

- expected next `request_id`；
- 已执行 command IDs；
- 当前 active command handle；
- Git HEAD 的 canonical 40-hex result；
- worker handle、worker execution deadline 和 socket frame buffer。

Command capture selector 同时监控 control socket和 signal wakeup read FD。Command active 时 control socket 出现 EOF 或任何提前数据，parent 立即判 protocol/worker failure，先 sweep command group，再 sweep worker group。Signal wakeup FD 只负责唤醒：drain 后必须查询共享 `interruption_requested()`；只有 SIGINT/SIGTERM private flag 为真才进入 interruption cleanup，其他已有 handler 的 signal 不得被误分类为 public exit `3`。

Final report 只有同时满足以下条件才可接受：

- `request_count` 与 parent 已完成 request 数一致；
- 必需 command 序列完整且未重复；
- report 有 exact canonical check IDs、顺序和 `required_for` scopes；
- report `commit_sha` 与 parent 执行 `git.head` 得到的值一致；
- worker exit code 为 `0`；
- final 后只有 clean EOF，没有第二个 frame 或 trailing byte；
- worker group terminal sweep 成功。

## 9. Worker State Machine

```text
VALIDATE_ARGS_AND_SOCKET
  → LOAD_SETTINGS
  → asyncio.run(PreflightCollector with RpcCommandProbe)
      → SEND_ONE_REQUEST
      → WAIT_MATCHING_RESPONSE
      → RETURN ProbeResult
  → EVENT_LOOP_SHUTDOWN_COMPLETE
  → SYNCHRONOUSLY SEND final_report
  → shutdown(SHUT_WR)
  → CLOSE SOCKET
  → EXIT_0
```

Worker 任一 protocol failure、socket EOF、response ID/command mismatch 或 final send failure都以固定 worker error code非零退出；child exception text 不进入 stdout/stderr 或 parent artifact。

## 10. Command Execution and Capture

Parent 为每条 command 创建独立 POSIX session/process group：

```text
shell=False
cwd=<absolute trusted project_root>
stdin=DEVNULL
stdout=PIPE
stderr=PIPE
close_fds=True
start_new_session=True
```

Parent 不调用 `communicate()`。stdout/stderr read FDs 设置为 nonblocking，并注册到 command selector。Capture 规则：

- stdout+stderr retained bytes 合计不超过 `65536`。
- 每次 read 最多请求 `remaining + 1`，用额外一个 byte 检测 overflow。
- Overflow 后不保留 raw output；立即进入 group cleanup，返回 `ProbeResult(126, "", "", False)`。
- 如果 JSON escaping 使 encoded response 超过 256 KiB，同样转换为 empty-output `ProbeResult(126)`，不得发送 oversized frame。
- timeout 返回 `ProbeResult(124, "", "", True)`。
- `FileNotFoundError` 返回 `127`；其他 spawn/read `OSError` 返回 `126`。
- 普通 non-zero exit 保留 bounded stdout/stderr供 worker做固定规则判断，但 raw text不得进入最终 report。

Bytes 统一用 UTF-8 `errors="replace"` 转为 `ProbeResult`。Leader exit 后 parent 先 nonblocking drain 当前已可读 bytes，再 sweep 整个 command group，最后再做一次 nonblocking drain 后关闭 read FDs；不得等待 descendant EOF。

Effective execution deadline 是 `min(overall_deadline, command_started_at + execution_timeout_seconds)`。Per-command deadline 先到返回 timeout `ProbeResult(124)`；whole-run `overall_deadline` 先到时也必须完成 bounded cleanup，但 supervisor 最终映射 exit `3`。Cleanup grace 不因普通 deadline 到期而被跳过。

Command leader 正常退出不代表 command group 已结束。Parent 在 response 前仍须 sweep process group，以处理继续持有 pipes 或资源的 descendants。

Parent response 和 worker synchronous final send 都使用 nonblocking partial-write loop 与 monotonic deadline；worker async request send 使用有界 `loop.sock_sendall`。Backpressure、partial write 或 send deadline 失败都是 protocol failure，不得无界阻塞或输出 child exception text。

## 11. Cleanup and Signal Semantics

Parent 是 command 与 worker cleanup 的唯一 canonical owner。

### 11.1 Command cleanup

```text
mask SIGINT + SIGTERM
→ SIGTERM command PGID
→ bounded group/leader wait
→ SIGKILL command PGID when still present
→ reap direct leader
→ confirm process group absent
→ final nonblocking drain + UTF-8 decode
→ unregister selector FDs
→ close read/write FDs exactly once
→ clear active handle
→ restore signal mask
```

### 11.2 Whole-run cleanup

Protocol error、worker timeout、SIGINT、SIGTERM 或其他 BaseException 时：

```text
cleanup active command group first
→ cleanup worker group second
→ close both RPC endpoints
→ clear selector registrations and frame buffers
→ re-raise interruption or map to fixed internal error
```

Parent 创建 nonblocking、non-inheritable self-pipe，保存原 wakeup FD，并用 `signal.set_wakeup_fd(write_fd, warn_on_full_buffer=False)` 让 WAIT_FRAME 和 command selector 都能被信号立即唤醒；read FD 每次 readiness 后必须 drain，随后查询共享 interruption flag。临时 SIGINT/SIGTERM handler 只记录该 flag，不在 handler 内抛异常。Cleanup critical region 阻塞两种信号；cleanup 完成后先在 private handler 与 wakeup FD 仍安装时恢复原 signal mask，使 pending signals 被 private handler 消费并写入 self-pipe，再 drain pipe、恢复原 wakeup FD和原 handlers、关闭两端。随后统一抛出 supervisor interruption并映射 exit `3`。Cleanup 必须幂等，并通过 handle identity/closed state避免重复关闭已被 OS 复用的 FD。重复或混合信号不能中断 KILL/reap；其他 signal 可以唤醒 selector，但 flag 为 false 时继续原流程；全部恢复后到达的新信号才重新服从调用者原语义。

无法捕获的 parent `SIGKILL` 不在 M0 guarantee；不得以测试中的 graceful signal 代替该边界。

## 12. Failure Classification

| Failure | Result |
|---|---|
| Command missing | `ProbeResult(127, "", "", False)` |
| Command non-zero | exact bounded exit/stdout/stderr |
| Command spawn/read unavailable | `ProbeResult(126, "", "", False)` |
| Command spawn over budget | cleanup group, then `ProbeResult(126, "", "", False)` |
| Command execution timeout | cleanup group, then `ProbeResult(124, "", "", True)` |
| Command output/frame expansion overflow | cleanup group, then empty `ProbeResult(126)` |
| Unknown/duplicate/out-of-order ID | protocol error, whole-run exit `3` |
| Malformed/oversized/partial/trailing frame | protocol error, whole-run exit `3` |
| Response mismatch or early EOF | worker non-zero; parent whole-run exit `3` |
| Command/worker cannot KILL or reap | whole-run exit `3` |
| Missing mandatory Git HEAD | report cannot be bound; whole-run exit `3` |
| Valid non-ready environment | report status + public exit `1` or `2` |

Exit `3` 不是第四种环境状态，不得替代本可表达的 `UNAVAILABLE`。

## 13. Security and Data Boundaries

- socketpair 无 filesystem path，不产生 socket residue。
- Python socket 默认 non-inheritable；只有 child control FD 通过 `pass_fds` 显式继承。
- Parent command `close_fds=True` 且没有 `pass_fds`，command 不继承 RPC socket。
- Registry 不接收 user input；worker 不能发送 argv、cwd、env、timeout 或 executable。
- Raw command output 只存在于 parent bounded memory、private socket和 worker bounded response object。
- Child stderr、exception text、connection string、Secret、cookie 和 token 不进入 CLI stderr、report、artifact 或 review diff。
- Parent/worker 所有公开错误使用固定安全 code。
- Preflight 保持只读；不启动 service，不写 canonical docs，artifact 仍只能写入 ignored `artifacts/` tree。
- Non-POSIX 在创建 socket/worker/command 前 fail closed，直到有独立批准的等价 job boundary。

## 14. File and Interface Boundaries

```text
app/operations/preflight.py
  public status/check/report contracts
  ProbeResult + CommandProbe protocol
  PreflightCollector
  production service probes
  standalone library command probe

app/operations/preflight_rpc.py
  CommandId + CommandSpec registry
  RPC wire contracts
  frame encoder/decoder
  worker-side RpcCommandProbe

app/operations/preflight_supervisor.py
  ParentCommandRunner
  ProductionPreflightSupervisor
  signal-safe active-handle cleanup
  final report binding

scripts/project_preflight_worker.py
  worker args/control socket validation
  Settings + collector composition
  final_report send after asyncio shutdown

scripts/project_preflight.py
  public CLI parsing
  supervisor composition
  0/1/2/3 mapping
  secure atomic artifacts-only writer

tests/unit/operations/test_preflight.py
  existing contracts/collector/service/standalone/atomic regression

tests/unit/operations/test_preflight_rpc.py
  frame/RPC/registry/command/signal/process-group adversarial tests
```

不创建近似重复的 public `PreflightReport`、`ProbeResult` 或 `CommandProbe`。

## 15. Verification and Acceptance

### 15.1 Contract and codec

- Split header/payload across every byte boundary。
- Reject zero/oversized length、invalid UTF-8/JSON、unknown fields、partial EOF、two final frames和 final trailing byte。
- Reject `final_report + complete frame` 和 `final_report + partial byte` in one `feed()`；只接受 terminal-owned decoder 的 clean EOF。
- Reject argv/timeout/cwd/env fields in request。
- Reject unknown、duplicate、out-of-order IDs and non-consecutive request IDs。
- Prove NUL-heavy 64 KiB output cannot expand into an oversized response frame。

### 15.2 Command runner

- Success、non-zero、missing、spawn failure、slow spawn、timeout、overflow和 read failure。
- 从另一个 repository/cwd 启动 parent 时，所有 command 仍只能读取 exact target `project_root`。
- Leader 正常退出但 descendant 持有 stdout/stderr和 flock；response 前整组消失且锁可重获。
- TERM-ignoring leader/descendant；TERM grace 后必须 KILL/reap。
- 连续 SIGINT/SIGTERM 到达 TERM grace、KILL wait和 FD close各窗口；cleanup不能被跳过。
- 每个失败路径都证明 active handle cleared、FD closed、selector empty、无 process/lock/temp residue。

### 15.3 End-to-end RPC

- Real worker 顺序请求 exact registry IDs并返回 bound final report。
- Worker malformed/oversized/partial request、提前退出、错误 response预期、stuck service、final mismatch和 final trailing frame。
- Active command期间 worker失败，必须先清 command再清 worker。
- Parent interruption期间 worker与command都 ignore TERM，仍须 KILL/reap并返回固定错误。
- Worker 必须是独立 PG leader；spawn exception、spawn over-budget和 child-endpoint close failure 都不得遗留 worker/socket/selector。
- Parent response 与 worker final 的 partial-write/backpressure 必须在 deadline 内成功或固定失败；不得无界等待。
- Worker stdout/stderr和artifact不得出现 injected credential-like strings。

### 15.4 Regression and field evidence

```text
rtk .venv/bin/python -m pytest tests/unit/operations/test_preflight.py tests/unit/operations/test_preflight_rpc.py -q
rtk .venv/bin/python -m ruff check app/operations scripts/project_preflight.py scripts/project_preflight_worker.py tests/unit/operations
rtk .venv/bin/python -m mypy app/operations scripts/project_preflight.py scripts/project_preflight_worker.py
rtk .venv/bin/python -m scripts.project_preflight --scope local --output artifacts/preflight/m0-local.json
rtk .venv/bin/python -m scripts.project_preflight --scope integration --output artifacts/preflight/m0-integration.json
```

Acceptance 还必须记录：

- 两份 artifact SHA-256 与 `git check-ignore`；
- credential-like scan 零匹配；
- 测试记录的 exact worker/command PID、PGID、FD、selector、flock、`.tmp/.bak` 零残留；名称型 `pgrep` 只能作为现场补充，不能代替 exact oracle；
- frozen review diff hash；
- 独立 spec compliance 和安全审查均无 Critical/Important；
- local、CI、deployment、live 分栏，未运行的边界为 `NOT_EVALUATED`。

当前 dirty worktree 与缺失 Settings 会使 local/integration 为 `MISCONFIGURED`；这是正确现场结果，不得改写为 READY。

2026-08-10 的 bounded offline evidence 与双审结论记录在
`docs/evaluation/2026-08-10-m0-preflight-rpc-acceptance.md`。该 Acceptance
只升级本规格的 local offline contract 状态，不升级现场环境、full M0、
CI、deployment、Live 或 production 状态。

## 16. Rollback and Compatibility

- 无 schema、migration、dependency、外部写入或 service state 需要回滚。
- RPC 仅是 internal CLI boundary；公开 `PreflightStatus`、`PreflightCheck`、`PreflightReport`、`collect_preflight()`、CLI flags和 exit mapping保持不变。
- Worker CLI 是 internal interface，允许从仅 `--project-root` 变为必须同时提供 `--control-fd`。
- 若 RPC implementation 未通过 acceptance，保留现有代码与 frozen snapshot供审查，但 Task 3 继续标记 unaccepted；不得发布半实现或恢复已证伪的 bounded-capture PASS 声明。
- 用户未授权 commit、stage 或 push；本规格和后续实现保持 working-tree changes。

## 17. Deferred Boundaries

- Absolute wall-clock bound including synchronous worker/command spawn。
- Parent `SIGKILL`、host failure、cgroup or resident supervisor。
- Non-POSIX job-object implementation。
- Command 主动 `setsid()` 或其他逃逸 trusted registry 的行为。
- Real PostgreSQL/Redis/Object Storage、migration reachability、
  Feishu/model/connector 与 external network。
- Production quiescence authority/provider semantics 与 production
  exclusive recovery/liveness。
- Linux live ABI、production filesystem power-loss consistency、
  multi-host/multi-process/concurrent public-writer safety。
- CI、deployment、real service connectivity、Live 与 production。
- Full M0 Tasks 4–5 与 final full-M0 Acceptance。

这些边界必须在 Acceptance 中显式为 `NOT_EVALUATED` 或 `UNAVAILABLE`，不能由 local POSIX tests代替。

## 18. Official References

- Python `socket.socketpair()`：https://docs.python.org/3/library/socket.html#socket.socketpair
- Python `subprocess.Popen(pass_fds, start_new_session)`：https://docs.python.org/3/library/subprocess.html#popen-constructor
- Python `selectors`：https://docs.python.org/3/library/selectors.html
- Python signal mask：https://docs.python.org/3/library/signal.html#signal.pthread_sigmask
- Python signal wakeup FD：https://docs.python.org/3/library/signal.html#signal.set_wakeup_fd
- POSIX `socketpair()`：https://pubs.opengroup.org/onlinepubs/9799919799/functions/socketpair.html
