# Project Preflight Parent/Worker RPC Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the unaccepted worker-owned command subprocess boundary with a parent-owned, single-flight, framed socketpair RPC that preserves the three-state preflight report and proves bounded cleanup.

**Architecture:** The parent CLI creates an inherited `AF_UNIX/SOCK_STREAM` socketpair, owns a fixed command registry plus every command/worker process group, and accepts the final report over the same framed channel. The worker owns Settings, service probes, and `PreflightCollector`, but its `RpcCommandProbe` can request only fixed command IDs and never spawns a command.

**Tech Stack:** Python 3.12, `socket`, `selectors`, `subprocess`, `signal`, `struct`, asyncio public socket APIs, Pydantic v2 contracts, pytest, Ruff, mypy.

## Global Constraints

- Canonical design: `docs/superpowers/specs/2026-08-10-project-preflight-rpc-design.md`.
- Work only on current `main`; do not create a worktree, stage, commit, or push.
- Prefix every shell command with `rtk`; use `rtk .venv/bin/python -m pytest ...`.
- Do not add dependencies, database schema, migration, service startup, network access, canonical-output bypass, or external writes.
- Keep public `PreflightStatus`, `PreflightCheck`, `PreflightReport`, `ProbeResult`, `CommandProbe`, `collect_preflight()`, public CLI flags, and exit `0/1/2/3` semantics stable.
- Internal worker CLI changes from `--project-root` to exact `--project-root` plus `--control-fd`; it still rejects scope/output and all unknown flags.
- Parent is the only command/worker process owner. Worker command requests contain no argv, timeout, cwd, env, output path, scope, or credentials.
- RPC is POSIX-only in M0. Non-POSIX must fail before socket, worker, or command spawn.
- Worker and command synchronous spawn latency are measured but not preemptible. Parent `SIGKILL` remains `NOT_EVALUATED`.
- Every Task begins with a recognizable RED, ends with fresh focused tests and a review checkpoint, and preserves unrelated dirty work.
- Because commits are forbidden, each Task freezes its exact in-scope files before RED under this plan's ignored `.superpowers/sdd/2026-08-10-project-preflight-rpc-implementation/task-N-base/` directory. Its reviewer receives a SHA-256 manifest plus a full no-index diff from that snapshot to the live files; `HEAD..HEAD` is never used as a false-empty review range.
- If the same failure remains unresolved on its third validation, stop patching and perform the required architecture review.
- Generated snapshots/review packages stay under ignored `artifacts/` or `.superpowers/`; no raw Secret or child exception text may enter them.

---

## File Responsibility Map

| File | Responsibility |
|---|---|
| `app/operations/preflight.py` | Existing public contracts, collector, service probes, standalone command probe |
| `app/operations/preflight_rpc.py` | New command IDs/specs, wire contracts, deterministic frame codec, worker-side RPC client |
| `app/operations/preflight_supervisor.py` | New parent command runner, RPC supervisor, report binding, signal-safe cleanup |
| `scripts/project_preflight_worker.py` | Internal worker args/socket validation, Settings composition, final frame after asyncio shutdown |
| `scripts/project_preflight.py` | Public CLI composition, exit mapping, existing secure atomic writer |
| `tests/unit/operations/test_preflight.py` | Existing collector/service/standalone/atomic regression |
| `tests/unit/operations/test_preflight_rpc.py` | New codec/registry/client/command/supervisor adversarial tests |

---

### Task 1: Freeze the RPC Wire Contracts, Registry, and Incremental Codec

**Files:**

- Create: `app/operations/preflight_rpc.py`
- Create: `tests/unit/operations/test_preflight_rpc.py`
- Read: `app/operations/preflight.py`
- Read: `docs/superpowers/specs/2026-08-10-project-preflight-rpc-design.md`

**Interfaces:**

- Consumes: `PreflightReport`, `ProbeResult`, `CommandProbe`, `BASELINE_COMMIT`, `COMMAND_TIMEOUT_SECONDS` from `app.operations.preflight`.
- Produces: `CommandId`, `CommandSpec`, `COMMAND_SPECS`, `CommandRequest`, `CommandResultWire`, `CommandResponse`, `FinalReportFrame`, `encode_frame()`, `RpcFrameDecoder`, `send_frame_with_deadline()`, `command_id_for_invocation()`.

- [x] **Step 1: Freeze a pre-RPC review snapshot**

Copy the four current Task 3 production/test files into this plan's ignored `.superpowers/sdd/.../task-1-base/` tree and record SHA-256 values. Verify `main`, HEAD `5d1b0ff7c5f20508eabb0ecfe8d4f0d95039cfd0`, and current dirty ownership before any code edit.

```bash
rtk git status --short --branch
rtk git rev-parse HEAD
rtk shasum -a 256 app/operations/preflight.py scripts/project_preflight.py scripts/project_preflight_worker.py tests/unit/operations/test_preflight.py
```

- [x] **Step 2: Write RED contract, registry, and codec tests**

Tests must instantiate the exact wire shapes and fragment encoded frames at every byte boundary:

```python
def test_command_request_rejects_argv_timeout_and_unknown_fields() -> None:
    with pytest.raises(ValidationError):
        CommandRequest.model_validate(
            {
                "schema_version": "project-preflight-rpc-v1",
                "kind": "command_request",
                "request_id": 1,
                "command_id": "git.head",
                "argv": ["git", "rev-parse", "HEAD"],
            }
        )


def test_decoder_roundtrips_one_frame_at_every_split() -> None:
    frame = CommandRequest(
        schema_version="project-preflight-rpc-v1",
        kind="command_request",
        request_id=1,
        command_id=CommandId.GIT_HEAD,
    )
    encoded = encode_frame(frame)
    for split in range(len(encoded) + 1):
        decoder = RpcFrameDecoder(allowed_kinds=frozenset({"command_request"}))
        decoded = decoder.feed(encoded[:split]) + decoder.feed(encoded[split:])
        assert decoded == (frame,)
```

Also cover zero/oversized length, invalid UTF-8/JSON, unknown `kind`, partial EOF, two non-terminal frames, deterministic bytes, strict general/typed limits, registry ordinals, exact argv, exact timeout, and rejection of unknown invocation tuples. Terminal tests must independently cover clean EOF after final, EOF before final, `final + complete frame` in one `feed()`, `final + partial byte` in one `feed()`, and any later byte after final. The synchronous send helper must have Task 1 RED cases for partial writes, temporary `BlockingIOError`, peer backpressure, monotonic deadline expiry, closed peer, no busy-loop, and no selector/FD residue.

- [x] **Step 3: Run RED**

```bash
rtk .venv/bin/python -m pytest tests/unit/operations/test_preflight_rpc.py -q
```

Expected: collection fails because `app.operations.preflight_rpc` does not exist.

- [x] **Step 4: Implement the canonical registry and wire contracts**

Use exact constants and shapes:

```python
RPC_SCHEMA_VERSION = "project-preflight-rpc-v1"
REQUEST_FRAME_MAX_BYTES = 8 * 1024
GENERAL_FRAME_MAX_BYTES = 256 * 1024
COMMAND_CAPTURE_LIMIT_BYTES = 64 * 1024
RPC_SEND_TIMEOUT_SECONDS = 1.0


class CommandId(StrEnum):
    GIT_HEAD = "git.head"
    GIT_BRANCH = "git.branch"
    GIT_BASELINE_ANCESTOR = "git.baseline_ancestor"
    GIT_STATUS = "git.status"
    PYTHON_VERSION = "python.version"
    PACKAGE_IMPORT = "package.import"
    GITLEAKS_VERSION = "gitleaks.version"
    DOCKER_INFO = "docker.info"
    ALEMBIC_CURRENT = "alembic.current"


@dataclass(frozen=True, slots=True)
class CommandSpec:
    command_id: CommandId
    ordinal: int
    argv: tuple[str, ...]
    spawn_budget_seconds: float = 2.0
    execution_timeout_seconds: float = 5.0
    terminate_grace_seconds: float = 0.2
    kill_reap_seconds: float = 0.5
    capture_limit_bytes: int = COMMAND_CAPTURE_LIMIT_BYTES
```

Wire models use `Literal` kind/version, constrained positive request IDs, and `extra="forbid"`. `encode_frame()` uses strict UTF-8 deterministic JSON plus `struct.pack("!I", length)`. `RpcFrameDecoder` accepts explicit `allowed_kinds` and optional `terminal_kind`, owns `terminal_seen`, enforces the 256 KiB general cap before allocation and the 8 KiB `command_request` cap after kind parsing, rejects trailing data in the same or later `feed()`, and exposes `finish_eof(*, require_terminal: bool)`; callers never pass an externally maintained `final_seen`. `send_frame_with_deadline()` performs a nonblocking partial-write loop against a monotonic deadline.

- [x] **Step 5: Run GREEN and focused static checks**

```bash
rtk .venv/bin/python -m pytest tests/unit/operations/test_preflight_rpc.py -q
rtk .venv/bin/python -m ruff check app/operations/preflight_rpc.py tests/unit/operations/test_preflight_rpc.py
rtk .venv/bin/python -m mypy app/operations/preflight_rpc.py
```

- [x] **Step 6: Review checkpoint without commit**

Inspect the no-index diff against `task-1-base`, confirm no worker/command spawn was added in this Task, append RED/GREEN evidence to the ignored Task 3 report, and leave all files unstaged.

---

### Task 2: Build the Parent-Owned Command Runner and Cleanup Boundary

**Files:**

- Create: `app/operations/preflight_supervisor.py`
- Modify: `tests/unit/operations/test_preflight_rpc.py`
- Read: `app/operations/preflight_rpc.py`

**Interfaces:**

- Consumes: `CommandSpec`, `CommandResultWire`, registry constants.
- Produces: `ParentCommandRunner.run(spec, *, project_root, overall_deadline, control_socket=None, signal_wakeup_fd=None, interruption_requested: Callable[[], bool] | None = None) -> ProbeResult`, `ParentCommandRunner.cleanup_active() -> None`, `CommandRunnerError`, and `CommandCleanupError`.

Before RED, freeze Task 2's exact in-scope files as `task-2-base` according to Global Constraints.

- [x] **Step 1: Write RED command-runner tests**

Use real controlled POSIX subprocesses plus small injected spawn/read seams. Include this mandatory descendant case:

```python
def test_runner_sweeps_successful_leader_descendant_before_response(tmp_path: Path) -> None:
    # The leader exits 0 after forking a TERM-ignoring descendant that holds
    # stdout, stderr, and an flock. run() may return only after the descendant
    # is non-running and the lock can be reacquired.
    result = runner.run(
        spec,
        project_root=tmp_path,
        overall_deadline=time.monotonic() + 1.0,
    )
    assert result.exit_code == 0
    assert _all_processes_non_running(process_ids)
    _assert_lock_reacquirable(lock_path)
    runner.cleanup_active()
    runner.cleanup_active()
```

Cover success, non-zero, missing executable, spawn/read `OSError`, spawn over budget, timeout, NUL-heavy output, stdout+stderr shared cap, JSON expansion overflow conversion, UTF-8 replacement, leader-exit tail drain, leader/descendant ignoring TERM, normal leader exit with surviving descendant, FD reuse/double-close defense, and exact group disappearance before return. Launch the test from a different cwd/repository and prove every Git/import/Alembic command still uses the exact absolute target `project_root`.

- [x] **Step 2: Run RED**

```bash
rtk .venv/bin/python -m pytest tests/unit/operations/test_preflight_rpc.py -q -k 'command_runner or command_cleanup'
```

Expected: tests fail because `ParentCommandRunner` and `CommandCleanupError` do not exist.

- [x] **Step 3: Implement one synchronous selector-owned runner**

The runner must:

```text
validate POSIX + no active handle
→ create bounded stdout/stderr pipes
→ resolve exact project_root and Popen(cwd=project_root, shell=False, stdin=DEVNULL, close_fds=True, start_new_session=True)
→ measure spawn latency
→ nonblocking selector capture of both pipes plus optional control socket and signal wakeup FD
→ abort on control EOF/early data while command is active
→ drain signal wakeup FD, then abort only when shared interruption state is true
→ capture until leader exit/timeout/overflow/read failure
→ on leader exit, nonblocking-drain currently available bytes without awaiting EOF
→ mask SIGINT/SIGTERM
→ TERM whole PGID
→ bounded wait
→ KILL whole PGID when present
→ reap direct leader and confirm PGID absent
→ final nonblocking drain and UTF-8 errors="replace" decoding
→ unregister/close every owned FD exactly once
→ clear active handle
→ restore mask
→ return safe ProbeResult
```

Do not call `communicate()`, create a tempfile/thread, or use a private asyncio API. Retain at most 65,536 bytes across both streams; read at most `remaining + 1`. If encoded response would exceed 256 KiB, replace it with empty `ProbeResult(126)`. Effective execution deadline is `min(overall_deadline, command_started + spec.execution_timeout_seconds)`: a command deadline returns `124`, while an earlier whole-run deadline raises a supervisor error only after bounded cleanup completes.

- [x] **Step 4: Add deterministic cleanup-interruption oracles**

Use an injected interruption seam or a controlled subprocess with a test-owned recording handler during TERM grace and KILL wait. Assert cleanup completes before the interruption escapes, direct leader has a return code, descendant is non-running, selector map is empty, all FDs reject `fstat`, and flock is reacquired. Do not claim public SIGINT/SIGTERM behavior here; the production handler and real-signal oracle belong to Task 4.

- [x] **Step 5: Run GREEN and static checks**

```bash
rtk .venv/bin/python -m pytest tests/unit/operations/test_preflight_rpc.py -q -k 'command_runner or command_cleanup'
rtk .venv/bin/python -m ruff check app/operations/preflight_supervisor.py tests/unit/operations/test_preflight_rpc.py
rtk .venv/bin/python -m mypy app/operations/preflight_supervisor.py
```

- [x] **Step 6: Independent review checkpoint without commit**

Freeze a Task 2 no-index diff. A fresh reviewer must inspect PGID ownership, signal-mask restoration, repeated interruption, cap enforcement, FD identity, zombie-tolerant process oracles, and cleanup idempotence. Resolve Critical/Important findings with recognizable RED tests before continuing.

---

### Task 3: Implement the Worker RPC Client and Final-Frame Worker CLI

**Files:**

- Modify: `app/operations/preflight_rpc.py`
- Modify: `scripts/project_preflight_worker.py`
- Modify: `tests/unit/operations/test_preflight_rpc.py`
- Modify: `tests/unit/operations/test_preflight.py`

**Interfaces:**

- Consumes: frame codec, registry, `CommandProbe`, `PreflightCollector`, production service probe.
- Produces: `RpcCommandProbe`, `open_inherited_control_socket(fd)`, `send_final_report(...)`, worker CLI requiring `--project-root` and `--control-fd`.

Before RED, freeze Task 3's exact in-scope files as `task-3-base` according to Global Constraints.

- [x] **Step 1: Write RED socketpair client tests**

Use a real `socket.socketpair()` and a fake parent coroutine/process. Assert exact request bytes and matching response behavior:

```python
async def exercise_rpc_probe() -> ProbeResult:
    probe = RpcCommandProbe(worker_socket)
    result = await probe.run(
        ("git", "branch", "--show-current"),
        timeout_seconds=COMMAND_TIMEOUT_SECONDS,
    )
    return result
```

Cover consecutive IDs, exact command mapping, response ID/command mismatch, early EOF, malformed/oversized response, bounded request-send backpressure, parent silence followed by worker cancellation, socket unusable after protocol error, and rejection of raw argv/timeout fields.

- [x] **Step 2: Write RED worker CLI tests**

Prove the parser requires both exact arguments, rejects output/scope/unknown flags, rejects a regular-file FD, emits no stdout/stderr, sends `final_report` only after an `asyncio.run()` post-shutdown marker, handles partial-write/backpressure against a fixed deadline, calls `shutdown(SHUT_WR)`, and exits non-zero on socket/protocol failure without exception text.

- [x] **Step 3: Run RED**

```bash
rtk .venv/bin/python -m pytest tests/unit/operations/test_preflight_rpc.py tests/unit/operations/test_preflight.py -q -k 'rpc_probe or project_preflight_worker'
```

Expected: tests fail because `RpcCommandProbe` and the new worker control-FD contract are absent.

- [x] **Step 4: Implement the async single-flight client**

`RpcCommandProbe` keeps one nonblocking socket and next request ID. `run()` maps exact invocation to `CommandId`, sends one framed request with bounded `loop.sock_sendall`, incrementally receives exactly one matching response with public `loop.sock_recv`, and returns the canonical `ProbeResult`. It sends no second request while a response is pending. Parent—not the `timeout_seconds` argument—owns command execution timeout; parent silence is terminated by caller cancellation or whole-run supervision. On cancellation/protocol error it closes the socket and becomes permanently unusable.

- [x] **Step 5: Recompose the worker**

Worker flow is exact:

```python
settings = settings_factory()
probe = RpcCommandProbe(control_socket)
report = asyncio.run(
    PreflightCollector(
        command_probe=probe,
        service_probe=_ProductionServiceProbe(),
    ).collect(project_root=project_root, settings=settings)
)
send_final_report(
    control_socket,
    report,
    request_count=probe.request_count,
    deadline=time.monotonic() + RPC_SEND_TIMEOUT_SECONDS,
)
control_socket.shutdown(socket.SHUT_WR)
control_socket.close()
```

The final frame send occurs after `asyncio.run()` returns and uses the shared nonblocking partial-write helper with a monotonic deadline. Worker stdout/stderr remain unused. All public errors are fixed codes returned through process exit only.

- [x] **Step 6: Run GREEN and regression checks**

```bash
rtk .venv/bin/python -m pytest tests/unit/operations/test_preflight_rpc.py tests/unit/operations/test_preflight.py -q -k 'rpc_probe or project_preflight_worker'
rtk .venv/bin/python -m ruff check app/operations/preflight_rpc.py scripts/project_preflight_worker.py tests/unit/operations
rtk .venv/bin/python -m mypy app/operations/preflight_rpc.py scripts/project_preflight_worker.py
```

- [x] **Step 7: Review checkpoint without commit**

Verify the worker code has no `Popen`, `create_subprocess_exec`, command PID/PGID, artifact writer, scope/output argument, raw exception print, or tempfile. Record fresh evidence and leave files unstaged.

---

### Task 4: Compose the Parent RPC Supervisor and Public CLI

**Files:**

- Modify: `app/operations/preflight_supervisor.py`
- Modify: `scripts/project_preflight.py`
- Modify: `tests/unit/operations/test_preflight_rpc.py`
- Modify: `tests/unit/operations/test_preflight.py`

**Interfaces:**

- Consumes: worker module, codec, fixed registry, `ParentCommandRunner`, `PreflightReport`.
- Produces: `ProductionPreflightSupervisor.collect(project_root: Path) -> PreflightReport` and `PreflightSupervisorError`; public CLI retains current flags and exit mapping.

Before RED, freeze Task 4's exact in-scope files as `task-4-base` according to Global Constraints.

- [x] **Step 1: Write RED parent state-machine tests**

Use controlled worker modules over inherited socket FDs. Cover exact happy sequence, duplicate/out-of-order/unknown request, no second-request execution before the first response is completely written, malformed/oversized/partial request, early EOF, worker non-zero, stuck worker, final mismatch, missing mandatory request, extra final/trailing byte, bounded parent response backpressure, and non-POSIX pre-spawn rejection. Also cover worker `Popen` `OSError`, spawn over-budget after a handle exists, child-endpoint close failure, and cleanup of every endpoint/selector in those paths.

```python
def test_supervisor_binds_final_commit_to_parent_git_head(tmp_path: Path) -> None:
    with pytest.raises(PreflightSupervisorError):
        supervisor_for_worker("mismatched_final_report").collect(project_root=tmp_path)
    command_runner.cleanup_active()
    command_runner.cleanup_active()
    assert worker_process.returncode is not None
```

- [x] **Step 2: Add RED active-command whole-run cleanup tests**

The worker requests a long command, then exits or sends a malformed/early second frame while the command group holds an flock and ignores TERM. `ParentCommandRunner` monitors the control socket without consuming the early frame, aborts the active command, and parent cleans command group first, then worker group, then socket/selector state. Run real-signal oracles inside a controlled fixture subprocess—never signal the pytest process—and repeat with mixed SIGINT and SIGTERM delivered during TERM grace, KILL wait, and FD close.

- [x] **Step 3: Run RED**

```bash
rtk .venv/bin/python -m pytest tests/unit/operations/test_preflight_rpc.py tests/unit/operations/test_preflight.py -q -k 'rpc_supervisor or public_main'
```

Expected: tests fail because `ProductionPreflightSupervisor` is absent and public CLI still composes `_ProductionWorkerSupervisor`.

- [x] **Step 4: Implement the parent selector/state machine**

The supervisor must create a non-inheritable socketpair, spawn the worker with `close_fds=True`, only the child FD in `pass_fds`, and `start_new_session=True`, close the parent copy of the child endpoint, and set worker stdin/stdout/stderr to `DEVNULL`. Assert worker `PGID == PID` and descendants stay in that group. It reads one request, validates sequence/limits, calls `ParentCommandRunner.run(..., project_root=trusted_root, control_socket=parent_socket, signal_wakeup_fd=wakeup_read_fd, interruption_requested=signal_state.is_interrupted)`, writes with the bounded partial-send helper, and only after that response is complete parses the next queued frame. Without an ACK, do not claim to distinguish bytes sent immediately before versus after response completion.

On final, validate request count, mandatory command sequence, optional Alembic rule, canonical check IDs/scopes, and `commit_sha` binding. Then require worker exit `0`, clean EOF, no trailing frame, and successful worker-group sweep.

- [x] **Step 5: Install and restore signal handlers**

Create a nonblocking, non-inheritable self-pipe; save the existing wakeup FD and install its write end with `signal.set_wakeup_fd(..., warn_on_full_buffer=False)`. Register the read end in both WAIT_FRAME and active-command selectors, drain it on readiness, and query a shared state set only by temporary SIGINT/SIGTERM handlers. Cleanup blocks both signals, cleans active command then worker, and closes ordinary sockets/selectors. While private handlers and wakeup FD remain installed, restore the prior mask so pending mixed/repeated signals are consumed, then drain the pipe, restore the prior wakeup FD and handlers, and close both self-pipe FDs before raising fixed public exit `3`. Cover prompt wakeup in WAIT_FRAME and active command, a non-target handled signal that wakes but does not terminate preflight, exact restoration, no warning/stderr output, and zero FD residue. Signals arriving after restoration follow the caller's original semantics.

- [x] **Step 6: Replace only CLI composition**

`scripts.project_preflight` retains parser, `_CliRuntime`, serializer, status exit mapping, root/output confinement, and atomic writer. Replace the old worker supervisor construction with `ProductionPreflightSupervisor`; delete the old `_ProductionWorkerSupervisor`, its constants/imports, and migrate its still-valid spawn/deadline/CLI regressions to the new supervisor. Do not change public flags or artifact rules, and do not leave tests green against dead code.

- [x] **Step 7: Run GREEN, full Task 3 regression, and static checks**

```bash
rtk .venv/bin/python -m pytest tests/unit/operations/test_preflight_rpc.py tests/unit/operations/test_preflight.py -q
rtk .venv/bin/python -m ruff check app/operations scripts/project_preflight.py scripts/project_preflight_worker.py tests/unit/operations
rtk .venv/bin/python -m mypy app/operations scripts/project_preflight.py scripts/project_preflight_worker.py
```

- [x] **Step 8: Independent parent/worker security review without commit**

Freeze a no-index diff and dispatch a fresh reviewer. Required review areas: FD inheritance, worker PG creation, target-root cwd binding, frame cap/expansion, partial-write deadlines, request sequencing, active-handle ownership, command-before-worker cleanup, pending/repeated signal restoration, worker/final binding, old-supervisor removal, default CLI/atomic regression, raw Secret boundaries, and false-green process oracles.

---

### Task 5: Remove the Rejected Worker-Owned Contained Command Path

**Files:**

- Modify: `app/operations/preflight.py`
- Modify: `tests/unit/operations/test_preflight.py`
- Modify: `tests/unit/operations/test_preflight_rpc.py`
- Modify: `scripts/project_preflight_worker.py`
- Verify: `scripts/project_preflight.py`

**Interfaces:**

- Consumes: accepted RPC supervisor/client implementation.
- Produces: no worker-owned command subprocess path; standalone default `_SubprocessCommandProbe` remains process-group isolated for direct library use.

Before RED, freeze Task 5's exact in-scope files as `task-5-base` according to Global Constraints.

- [x] **Step 1: Write a RED contained-mode contract test**

Prove the standalone `_SubprocessCommandProbe` rejects construction with `start_new_session=False`, `capture_limit_bytes`, and contained Popen/pipe/read factories; the current constructor accepts them, so this is a recognizable RED for deleting the rejected mode. Worker no-spawn ownership is already exercised by the real socketpair/worker tests from Tasks 3–4 and must stay green. Source-text checks remain a manual dead-code scan, not a pytest assertion.

- [x] **Step 2: Run RED**

```bash
rtk .venv/bin/python -m pytest tests/unit/operations/test_preflight.py tests/unit/operations/test_preflight_rpc.py -q -k 'contained_mode or standalone_subprocess'
```

Expected: the invariant fails because the rejected contained-capture branch still exists.

- [x] **Step 3: Delete only obsolete contained-path code and tests**

Remove `CONTAINED_CAPTURE_LIMIT_BYTES`, contained polling, contained Popen/pipe/read constructor seams, `_run_contained`, contained cleanup helpers, and `RecordingContainedBoundary`. Keep the standalone `start_new_session=True` direct-library probe, its real descendant cleanup tests, `ProbeResult`, collector, and service probe behavior.

- [x] **Step 4: Run complete local engineering gates**

```bash
rtk .venv/bin/python -m pytest tests/unit/operations/test_preflight.py tests/unit/operations/test_preflight_rpc.py -q
rtk .venv/bin/python -m ruff check app/operations scripts/project_preflight.py scripts/project_preflight_worker.py tests/unit/operations
rtk .venv/bin/python -m mypy app/operations scripts/project_preflight.py scripts/project_preflight_worker.py
rtk uv lock --check
rtk git diff --check -- app/operations scripts/project_preflight.py scripts/project_preflight_worker.py tests/unit/operations
rtk git diff --no-index --check /dev/null app/operations/preflight_rpc.py
rtk git diff --no-index --check /dev/null app/operations/preflight_supervisor.py
rtk git diff --no-index --check /dev/null tests/unit/operations/test_preflight_rpc.py
```

The three no-index checks conventionally exit `1` because each file is an addition; acceptance requires empty diagnostic output, not exit `0`. They prevent untracked files from bypassing `git diff --check`.

- [x] **Step 5: Dead-code and forbidden-pattern scan**

```bash
rtk rg -n "start_new_session=False|communicate\(\)|TemporaryFile|SpooledTemporaryFile|preexec_fn|allow-canonical-output" app/operations scripts/project_preflight.py scripts/project_preflight_worker.py
```

Expected: no worker/RPC/obsolete public-supervisor hit. A standalone library `communicate()` hit is allowed only inside the retained direct isolated probe and must remain covered by its process-group cleanup test.

- [x] **Step 6: Review checkpoint without commit**

Confirm every deleted symbol is replaced by an RPC capability and no public contract drift occurred. Update the ignored Task 3 report with exact test totals and static results, leaving files unstaged.

---

### Task 6: Produce Fresh Field Evidence and Acceptance

**Files:**

- Create after clean review: `docs/evaluation/2026-08-10-m0-preflight-rpc-acceptance.md`
- Modify: `docs/superpowers/specs/2026-08-10-project-preflight-rpc-design.md`
- Modify: `docs/superpowers/plans/2026-08-09-reverse-engineering-m0-fact-baseline.md`
- Modify: `.superpowers/sdd/2026-08-09-reverse-engineering-m0-fact-baseline/progress.md`

**Interfaces:**

- Consumes: fresh test/static/review evidence and live local machine facts.
- Produces: bounded Task 3 acceptance only; it does not declare full M0, CI, deployment, service, or live acceptance.

Before any durable status edit, freeze Task 6's exact in-scope files as `task-6-base` according to Global Constraints.

- [x] **Step 1: Run fresh real snapshots without starting services**

```bash
rtk .venv/bin/python -m scripts.project_preflight --scope local --output artifacts/preflight/m0-local.json
rtk .venv/bin/python -m scripts.project_preflight --scope integration --output artifacts/preflight/m0-integration.json
```

Record exact exit codes. On the audited dirty/missing-Settings machine, expected status is local `MISCONFIGURED`, integration `MISCONFIGURED`, live `UNAVAILABLE`; any READY claim requires independent reached evidence.

- [x] **Step 2: Verify immutable evidence boundaries**

```bash
rtk shasum -a 256 artifacts/preflight/m0-local.json artifacts/preflight/m0-integration.json
rtk git check-ignore -v artifacts/preflight/m0-local.json artifacts/preflight/m0-integration.json
rtk rg -n -i "postgres(?:ql)?://|redis://|AKIA[0-9A-Z]{12,}|(secret|token|password|cookie)[^[:alnum:]_]*=" artifacts/preflight/m0-local.json artifacts/preflight/m0-integration.json
rtk pgrep -fl "scripts[.]project_preflight_worker|preflight-rpc-worker|preflight-rpc-command"
```

Credential and supplementary process-name scans must have no matches. Zero-residue evidence is anchored in tests that record and re-check exact worker/command PID, PGID, lock, selector, and FD identities; the name-based `pgrep` alone is never acceptance evidence. Also prove no `.tmp/.bak` or socket path residue.

- [x] **Step 3: Run final fresh gates**

```bash
rtk .venv/bin/python -m pytest tests/unit/operations/test_preflight.py tests/unit/operations/test_preflight_rpc.py -q
rtk .venv/bin/python -m ruff check app/operations scripts/project_preflight.py scripts/project_preflight_worker.py tests/unit/operations
rtk .venv/bin/python -m mypy app/operations scripts/project_preflight.py scripts/project_preflight_worker.py
rtk uv lock --check
```

- [x] **Step 4: Two-stage independent acceptance review**

Dispatch one fresh spec-compliance reviewer and one fresh security/code-quality reviewer against a frozen diff hash. Both must report zero Critical and zero Important. Any new finding returns to a recognizable RED test and its owning Task; do not write Acceptance first.

- [x] **Step 5: Write the bounded Acceptance document**

Record baseline/working-tree hash, commands, exit codes, test totals, Ruff/mypy/lock results, artifact hashes, diff hash, review conclusions, observed statuses, and exact limitations. Separate columns for Local Contract, CI, Deployment, and Live. Mark synchronous spawn syscall, parent SIGKILL, non-POSIX, real PostgreSQL/Redis/Object Storage, Feishu/model/connectors, CI and deployment as `NOT_EVALUATED`.

- [x] **Step 6: Update durable status only after evidence exists**

Mark the RPC design `implemented_offline_accepted`, check only completed Task 3 plan boxes, and append progress with evidence hashes. Do not mark full M0 complete until Tasks 4–5 and final M0 Acceptance also pass.

- [x] **Step 7: Final working-tree handoff without commit**

```bash
rtk git status --short --branch
rtk git diff --stat
rtk git diff --check -- app/operations scripts/project_preflight.py scripts/project_preflight_worker.py tests/unit/operations docs/evaluation/2026-08-10-m0-preflight-rpc-acceptance.md docs/superpowers/specs/2026-08-10-project-preflight-rpc-design.md docs/superpowers/plans/2026-08-09-reverse-engineering-m0-fact-baseline.md
rtk git diff --no-index --check /dev/null docs/evaluation/2026-08-10-m0-preflight-rpc-acceptance.md
```

The final no-index check also conventionally exits `1` for an added file and must emit no whitespace diagnostics.

Report conclusions, actual changes, reasons, fresh validation, deferred boundaries, and commits `none`. Do not stage, commit, push, or begin Task 4 without the next explicit execution decision.
