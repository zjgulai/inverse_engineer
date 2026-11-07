# Reverse Engineering M0 Fact Baseline Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 把当前项目阶段、实现成熟度、验收范围、环境可用性和验证命令固化为可机器校验、可重复生成、不会假绿的 M0 事实基线。

**Architecture:** `docs/evaluation/project-status.json` 是人工审阅的 canonical status ledger；`app/governance/project_status.py` 负责严格验证 Evidence hash 和状态组合，`scripts/render_project_status.py` 生成只读 Markdown 视图。`app/operations/preflight.py` 以无副作用 adapter 收集本地与集成环境事实，并用 `READY / UNAVAILABLE / MISCONFIGURED` 区分可用、缺环境和错误配置。

**Tech Stack:** Python 3.12、Pydantic v2、标准库 `hashlib/json/pathlib/subprocess`、项目 `Settings`、pytest；不新增依赖、不访问真实 Feishu/Model/Connector。

## Global Constraints

- 前置 baseline 必须是 `5d1b0ff chore: establish project baseline`；该 commit 只提供审计起点，不继承其中 draft 文件的完成状态。
- 所有 shell 命令以 `rtk` 开头；写文件使用 `apply_patch`。
- 开始每个 Task 前运行 `rtk git status --short --branch`；只允许本计划已经说明的改动。
- 只在 `main` 开发，不创建 worktree、不 push；计划中的 commit 步骤只有在用户再次明确授权后执行。
- Preflight 不启动 Docker、不连接外网、不加载凭据值、不修改数据库、不写 repo 外部路径。
- CLI/文档只能展示配置 key、状态和脱敏错误类别，绝不展示 token、DSN password、cookie、私钥或完整环境值。
- 缺 Docker/PostgreSQL/Redis/Object Storage/gitleaks 是 `UNAVAILABLE` 或 `NOT_EVALUATED`，不是 PASS，也不等同于代码 FAIL。
- 历史 Acceptance 保留原证据；纠正状态通过顶部 correction banner 和新 status ledger 表达，不删除历史正文。
- 生成的 preflight JSON 只能写入 ignored `artifacts/`；canonical status ledger 与 Markdown view 才进入 Git。

## Target File Map

```text
app/
  governance/
    __init__.py
    project_status.py
  operations/
    __init__.py
    preflight.py
scripts/
  __init__.py
  render_project_status.py
  project_preflight.py
  project_preflight_worker.py
docs/
  evaluation/
    project-status.json
    status-register.md
    2026-08-09-report-pilot-acceptance.md
    2026-08-09-m0-fact-baseline-acceptance.md
  operations/
    development-verification.md
    deployment-sop.md
tests/
  unit/
    governance/test_project_status.py
    operations/test_preflight.py
AGENTS.md
```

## Canonical Interfaces

```python
class ImplementationState(StrEnum):
    ABSENT = "absent"
    DRAFT = "draft"
    IMPLEMENTED = "implemented"

class VerificationState(StrEnum):
    NOT_EVALUATED = "not_evaluated"
    DISPUTED = "disputed"
    ACCEPTED_OFFLINE = "accepted_offline"
    ACCEPTED_LIVE = "accepted_live"
    DEFERRED = "deferred"

class StatusEvidenceRef(ContractModel):
    path: NonEmptyStr
    sha256: SHA256Hex
    assertion: NonEmptyStr

class StatusLimitation(ContractModel):
    code: NonEmptyStr
    detail: NonEmptyStr
    blocks_live_acceptance: bool

class ProjectStatusEntry(ContractModel):
    capability_id: NonEmptyStr
    implementation: ImplementationState
    verification: VerificationState
    scope: NonEmptyStr
    evidence_refs: tuple[StatusEvidenceRef, ...]
    limitations: tuple[StatusLimitation, ...]

class ProjectStatusRegister(ContractModel):
    schema_version: Literal["project-status-v1"]
    baseline_commit: SHA1Hex
    generated_at: AwareUTCDateTime
    entries: tuple[ProjectStatusEntry, ...]

def load_and_verify_status(
    *, project_root: Path, register_path: Path
) -> ProjectStatusRegister: ...
```

Status invariants:

- `ACCEPTED_OFFLINE`/`ACCEPTED_LIVE` 必须至少有一个 hash-bound Evidence ref。
- `DISPUTED` 必须有 limitation，且不能与 `ImplementationState.ABSENT` 组合。
- `ACCEPTED_LIVE` 不允许任何 `blocks_live_acceptance=true` 的 limitation；`detail` 仅做人类说明，不参与自然语言猜测。
- capability ID 唯一；Evidence path 必须是 repo-relative 普通文件，不能逃逸 repo root。
- 文件 hash 不一致立即 fail closed；不按文件名或文档措辞猜测状态。

```python
class PreflightStatus(StrEnum):
    READY = "ready"
    UNAVAILABLE = "unavailable"
    MISCONFIGURED = "misconfigured"

class PreflightCheck(ContractModel):
    check_id: NonEmptyStr
    required_for: tuple[Literal["local", "integration", "live"], ...]
    status: PreflightStatus
    detail: NonEmptyStr

class PreflightReport(ContractModel):
    schema_version: Literal["project-preflight-v1"]
    commit_sha: SHA1Hex
    checks: tuple[PreflightCheck, ...]
    local_status: PreflightStatus
    integration_status: PreflightStatus
    live_status: PreflightStatus

async def collect_preflight(
    *, project_root: Path, settings: Settings | None
) -> PreflightReport: ...
```

Aggregation precedence is `MISCONFIGURED > UNAVAILABLE > READY`. A scope is READY only when every required check for that scope is READY.

---

## Task 1: Add a Hash-Bound Project Status Contract

**Files:**

- Create: `app/governance/__init__.py`
- Create: `app/governance/project_status.py`
- Create: `tests/unit/governance/test_project_status.py`

**Interfaces:** Implement exactly the `ImplementationState`, `VerificationState`, `StatusEvidenceRef`, `StatusLimitation`, `ProjectStatusEntry`, `ProjectStatusRegister`, and `load_and_verify_status()` contracts above. Reuse `ContractModel`, `NonEmptyStr`, `AwareUTCDateTime`, and hash types from `app/core/types.py`; add only a local SHA-1 annotated type if the project does not already provide one.

- [ ] Confirm the baseline and allowed changes:

```bash
rtk git status --short --branch
rtk git rev-parse HEAD
```

Expected: `main`; HEAD is `5d1b0ff...`; only the approved specification/plan documents are modified or untracked.

- [ ] Write failing contract tests for duplicate IDs, missing Evidence on accepted entries, disputed-without-limitation, structured live-blocking/non-blocking limitations, absolute/escaping paths, missing files, and SHA-256 mismatch.

- [ ] Run the focused RED test:

```bash
rtk .venv/bin/python -m pytest tests/unit/governance/test_project_status.py -q
```

Expected: collection fails with `ModuleNotFoundError: No module named 'app.governance'`.

- [ ] Implement the models and a loader that resolves every Evidence path beneath `project_root`, rejects symlinks/path escape, hashes bytes, and returns the validated register only after all refs match.

Core loader shape:

```python
def load_and_verify_status(*, project_root: Path, register_path: Path) -> ProjectStatusRegister:
    register = ProjectStatusRegister.model_validate_json(
        register_path.read_text(encoding="utf-8")
    )
    for entry in register.entries:
        for evidence in entry.evidence_refs:
            candidate = project_root / evidence.path
            if candidate.is_symlink():
                raise ValueError("status evidence cannot be a symlink")
            path = candidate.resolve(strict=True)
            if not path.is_relative_to(project_root.resolve(strict=True)) or not path.is_file():
                raise ValueError("status evidence must be a file inside project root")
            if hashlib.sha256(path.read_bytes()).hexdigest() != evidence.sha256:
                raise ValueError(f"status evidence hash mismatch: {evidence.path}")
    return register
```

- [ ] Run the focused GREEN test:

```bash
rtk .venv/bin/python -m pytest tests/unit/governance/test_project_status.py -q
```

Expected: all project-status contract tests pass.

- [ ] Run static checks only for touched Python:

```bash
rtk .venv/bin/python -m ruff check app/governance tests/unit/governance
rtk .venv/bin/python -m mypy app/governance
```

- [ ] If task-level commits have been explicitly authorized, stage only these files and commit:

```bash
rtk git add app/governance/__init__.py app/governance/project_status.py tests/unit/governance/test_project_status.py
rtk git commit -m "feat: validate project status evidence"
```

## Task 2: Publish the Canonical Status Ledger and Correction View

**Files:**

- Create: `docs/evaluation/project-status.json`
- Create: `scripts/__init__.py`
- Create: `scripts/render_project_status.py`
- Create: `docs/evaluation/status-register.md`
- Modify: `docs/evaluation/2026-08-09-report-pilot-acceptance.md`
- Modify: `AGENTS.md`
- Test: `tests/unit/governance/test_project_status.py`

**Interfaces:** `render_project_status.main(argv: Sequence[str] | None = None) -> int` loads and verifies the canonical JSON and writes deterministic Markdown only to the explicit `--output` path. Rows are sorted by `capability_id`; timestamps and hashes come from JSON, not wall-clock rendering.

Canonical entries must include at least:

| capability_id | implementation | verification | required limitation |
|---|---|---|---|
| `foundation` | implemented | accepted_offline | real Feishu/production deferred |
| `knowledge_qa` | implemented | accepted_offline | synthetic fixture only |
| `deep_research_task_1` | implemented | accepted_offline | live model/transport excluded |
| `deep_research_task_2` | implemented | accepted_offline | live model/transport excluded |
| `deep_research_task_3` | implemented | accepted_offline | multi-node/prefork/DR deferred |
| `deep_research_task_4` … `deep_research_task_10` | draft | not_evaluated | code presence is not Acceptance |
| `report_and_pilot` | draft | disputed | frozen/vacuous Gate and mock Shadow |
| `reverse_draft` | draft | not_evaluated | non-canonical fixed templates/self-reflection |
| `reverse_core` | absent | not_evaluated | starts only after M1-A |

Each table limitation is serialized as a `StatusLimitation` object, never as a bare string. Use these exact `code` values and set `blocks_live_acceptance=true` for every current M0 limitation: `live_feishu_and_production_deferred`, `synthetic_fixture_only`, `live_model_and_transport_excluded`, `multinode_prefork_dr_deferred`, `implementation_not_accepted`, `disputed_frozen_and_mock_evidence`, `noncanonical_fixed_template_draft`, and `blocked_until_m1a`. Preserve the table prose as `detail`; repeated Deep Research entries may reuse the applicable code.

- [ ] Extend the test with a real-register smoke check and deterministic renderer snapshot. Include a mutation test that changes one byte of a copied Evidence file and requires hash verification failure.

- [ ] Run RED before creating the register/renderer:

```bash
rtk .venv/bin/python -m pytest tests/unit/governance/test_project_status.py -q
```

Expected: new register/renderer tests fail because files do not exist.

- [ ] Add a short correction banner at the top of `docs/evaluation/2026-08-09-report-pilot-acceptance.md`:

```markdown
> **Status correction (2026-08-09): disputed_acceptance.** This historical draft is preserved as evidence, but its frozen/vacuous Gate and simulated Shadow claims are not canonical. See `project-status.json` and the fresh M1-A Acceptance plan.
```

- [ ] Create the JSON only after the correction banner is final, with SHA-256 values calculated from the exact current Acceptance/specification files. Do not cite `2026-08-09-report-pilot-acceptance.md` as proof that Report/Pilot passed; cite it only as the disputed claim being corrected.

- [ ] Add both the approved design spec and `docs/evaluation/project-status.json`/`status-register.md` to the mandatory reading list in `AGENTS.md`.

- [ ] Render and prove no drift:

```bash
rtk .venv/bin/python -m scripts.render_project_status --register docs/evaluation/project-status.json --output docs/evaluation/status-register.md
rtk git diff --exit-code -- docs/evaluation/status-register.md
```

Expected: the second render produces no diff.

- [ ] Run GREEN and regression:

```bash
rtk .venv/bin/python -m pytest tests/unit/governance/test_project_status.py -q
rtk .venv/bin/python -m ruff check app/governance scripts/render_project_status.py tests/unit/governance
rtk .venv/bin/python -m mypy app/governance scripts/render_project_status.py
```

- [ ] Review checkpoint: a reader who opens the disputed historical document is immediately routed to the canonical register; no old text is deleted; every accepted status is bound to exact Evidence bytes.

- [ ] If task-level commits have been explicitly authorized, stage only the Task 2 files and commit:

```bash
rtk git add AGENTS.md docs/evaluation/project-status.json docs/evaluation/status-register.md docs/evaluation/2026-08-09-report-pilot-acceptance.md scripts/__init__.py scripts/render_project_status.py tests/unit/governance/test_project_status.py
rtk git commit -m "docs: freeze verified project status"
```

## Task 3: Add a Side-Effect-Free Three-State Preflight

**Files:**

- Create: `app/operations/__init__.py`
- Create: `app/operations/preflight.py`
- Create: `scripts/project_preflight.py`
- Create: `scripts/project_preflight_worker.py`
- Create: `tests/unit/operations/test_preflight.py`

**Interfaces:** Implement the exact `PreflightStatus`, `PreflightCheck`, `PreflightReport`, and `collect_preflight()` contracts above. `scripts.project_preflight.main(argv) -> int` accepts `--scope local|integration|live` and optional `--output`; return codes are `0=READY`, `1=MISCONFIGURED`, `2=UNAVAILABLE`, `3=internal/serialization error`.

Required checks:

- `git.branch`, `git.baseline_ancestor`, `git.clean`
- `python.version` (`>=3.12,<3.14`)
- `uv.lock`
- `package.import`
- `config.required_keys` without values
- `secret.gitleaks` (`UNAVAILABLE` when binary is absent)
- `docker.daemon`
- `postgres.connectivity`, `postgres.migration_head`
- `redis.connectivity`
- `object_storage.connectivity`
- `feishu.live_scope`, `model.live_scope`, `connector.live_scope` always `UNAVAILABLE` until explicit approved configuration exists

- [x] Write RED tests using injected command/config probes. Ordinary contract tests never invoke real subprocesses; the explicitly approved POSIX process-boundary tests may spawn controlled short-lived descendants to prove timeout, process-group cleanup, and resource release. Cover precedence, Docker-down not READY, a malformed DSN as MISCONFIGURED, missing gitleaks as UNAVAILABLE, secret redaction, deterministic JSON, and no external writes.

- [x] Run RED:

```bash
rtk .venv/bin/python -m pytest tests/unit/operations/test_preflight.py -q
```

Expected: collection fails because `app.operations.preflight` does not exist.

- [x] Implement small ports instead of monkeypatching globals:

```python
class CommandProbe(Protocol):
    async def run(self, argv: tuple[str, ...], *, timeout_seconds: float) -> ProbeResult: ...

class ServiceProbe(Protocol):
    async def postgres(self, settings: Settings) -> PreflightCheck: ...
    async def redis(self, settings: Settings) -> PreflightCheck: ...
    async def object_storage(self, settings: Settings) -> PreflightCheck: ...

class PreflightCollector:
    def __init__(
        self, *, command_probe: CommandProbe, service_probe: ServiceProbe
    ) -> None: ...

    async def collect(
        self, *, project_root: Path, settings: Settings | None
    ) -> PreflightReport: ...
```

`collect_preflight()` keeps its canonical public signature and delegates to a production `PreflightCollector`; unit tests instantiate the collector with fakes. Production probes are read-only and timeout-bounded. Normalize exceptions into fixed error codes; never interpolate connection strings.

Scope aggregation is independent: repository/Python/config/gitleaks checks use `required_for=("local",)`; Docker/PostgreSQL/migration/Redis/Object Storage checks use `required_for=("integration",)`; Feishu/model/connector approval checks use `required_for=("live",)`. A non-ready local check must not be relabeled as an integration result, and an unavailable integration environment must not imply anything about live approval.

- [x] Implement CLI atomic output: write a temp file in the destination directory, `fsync`, then `replace`; refuse every destination outside the repository's ignored `artifacts/` tree. Preflight has no canonical-output bypass and never mutates canonical docs; `scripts.render_project_status` remains the only M0 canonical status renderer.

### Human Ruling: Process-Isolated Hard Deadline

After the same cooperative-cancellation defect remained open through a third validation, the user approved replacing the in-process CLI runner with a killable subprocess boundary. `asyncio` timeout remains useful inside the worker, but it is not the authoritative hard deadline.

- The parent `scripts.project_preflight` process owns argument validation, spawn-latency observation, the post-spawn execution deadline, report validation, status mapping, redaction boundary, and atomic artifact output. It never creates Settings or service clients.
- The internal `scripts.project_preflight_worker` process owns Settings construction and the complete read-only `collect_preflight()` lifecycle. It accepts only the project root, never accepts an output path or scope, and emits one bounded JSON report to stdout only after `asyncio.run()` has shut down cleanly.
- Production spawning uses the fully qualified `sys.executable`, `shell=False`, closed inherited file descriptors, and a new POSIX session. Worker-internal command probes remain inside this outer worker process group; they must not create a second session/process group that can escape parent cleanup. On deadline or parent interruption, the supervisor performs bounded process-group `SIGTERM`, then `SIGKILL`, then reap. Cleanup masks repeated interrupt signals until reap completes. Non-POSIX execution fails closed until an equivalent verified job/process-group boundary exists.
- The parent rejects non-zero worker exit, malformed/oversized JSON, schema mismatch, trailing output, partial output, and an unreaped worker as internal error. It never forwards child stderr or exception text.
- Remove the private event-loop shutdown suppression and do not abandon pending Tasks in the parent. A worker with synchronous blocking, swallowed cancellation, stuck service operation, or stuck close must be terminated at the OS process boundary before `main()` returns.
- RED/GREEN evidence must include a real synchronous-blocking worker, cancellation-ignoring service-style work, a `SIGTERM`-ignoring descendant that holds a resource, a contained worker-internal command descendant, repeated parent interruption, malformed/oversized output, and the successful worker/report path. Post-spawn timeout cases must prove bounded wall time plus cleanup budget, no live leader/descendant, and resource reacquisition; PID checks must tolerate the short non-running zombie-to-reaped transition without treating a zombie as live work.

### Human Ruling: Enforceable Spawn Semantics

Python cannot portably preempt the synchronous OS process-creation call. The user approved an honest two-phase contract instead of a resident supervisor daemon:

- `spawn_elapsed` is measured separately. If `Popen` returns after the configured spawn budget, the new worker is immediately terminated/reaped and the CLI fails closed with internal exit `3`; the elapsed system call cannot be retroactively shortened.
- The enforceable worker hard deadline begins only after a process handle is returned. The bounded return budget after spawn is `worker_execution_timeout + TERM_grace + KILL/reap_grace`.
- M0 Acceptance must record that absolute wall-clock enforcement including process creation is unavailable. A future requirement for that guarantee needs an already-running external supervisor/service and is deferred to deployment architecture.

### Human Ruling: Bounded Contained-Command Capture

The contained process-group topology was proven, but a command descendant that inherited `stdout` or `stderr` kept `asyncio.subprocess.Process.communicate()` waiting for pipe EOF after the direct command leader had been reaped. The user approved replacing that worker-internal capture boundary while preserving the outer supervisor:

- Contained commands stay in the worker process group. They use worker-owned explicit POSIX pipes with non-blocking read descriptors and a fixed in-memory byte cap; they do not use `asyncio.subprocess.PIPE`, `communicate()`, a tempfile spool, a background thread, or private asyncio transport APIs.
- The worker waits for and reaps only the direct command leader. On timeout or cancellation it performs bounded direct-leader `SIGTERM` → `SIGKILL` → reap, unregisters every event-loop reader, and closes every parent pipe descriptor without waiting for descendant-held write descriptors to reach EOF.
- A descendant that retains or writes a captured descriptor cannot block the worker report. Closing the worker read descriptors causes later descendant writes to fail with `EPIPE`/`SIGPIPE`; the descendant remains in the outer worker group and the parent performs its existing terminal group sweep before accepting success.
- Output above the fixed cap is discarded after the cap and classified fail closed through a safe `ProbeResult`; raw output, exception text, and captured bytes never enter CLI errors, reports, or artifacts. Normal command timeout still becomes a three-state check result rather than whole-CLI internal exit `3` whenever the report schema can be constructed.
- TDD must prove report delivery before the outer execution deadline, exact worker/command/descendant PGIDs, direct-leader reap, reader/FD cleanup, lock reacquisition, hard output cap, no Secret or tempfile residue, and no pending reader/task. If one RED→implementation→GREEN attempt still depends on EOF, cannot prove the cap, loses the report, or leaks a process/resource, stop this option and request approval for parent/worker command RPC; do not accept outer `exit 3` as the three-state result.

#### Independent-review outcome

The bounded capture implementation proved report delivery, containment, output bounding, and final outer-group cleanup, but independent cancellation injection found an unshielded post-timeout cleanup window: cancellation during the direct `await _cleanup_contained_process()` can skip `SIGKILL` and reap after `SIGTERM` is ignored. The reviewer observed `returncode=None` and a live direct leader, then explicitly cleaned it up. This matches the predeclared stop condition, so the bounded-capture option remains unaccepted and no local shield patch may be applied without a new human ruling. The next recommended architecture is parent/worker command RPC with parent-owned active command handles and cleanup.

> **Superseding status (2026-08-10): `implemented_offline_accepted`.** The
> bounded-capture failure above remains historical evidence. The user later
> approved the parent/worker command RPC design, and RPC Tasks 1–5 plus the
> atomic/quarantine repair were completed and accepted within the bounded
> offline scope recorded in
> `docs/evaluation/2026-08-10-m0-preflight-rpc-acceptance.md`. The frozen Task 6
> v2 package manifest is
> `ece81f7b98a24ce8fc51da30dc2fe7837ae63e8ba5b8fe25739ccc40943b1b28`;
> `/root/task6_v2_spec_review` returned Spec PASS C0/I0/M0 and
> `/root/task6_v2_security_review` returned Code Quality APPROVED C0/I0/M0
> against that package. This supersedes only the M0 Task 3 bounded-offline
> implementation status; full M0 Tasks 4–5, CI, deployment, Live, and
> production acceptance remain unfinished or `NOT_EVALUATED`.

- [x] Run GREEN and focused static checks:

```bash
rtk .venv/bin/python -m pytest tests/unit/operations/test_preflight.py -q
rtk .venv/bin/python -m ruff check app/operations scripts/project_preflight.py scripts/project_preflight_worker.py tests/unit/operations
rtk .venv/bin/python -m mypy app/operations scripts/project_preflight.py scripts/project_preflight_worker.py
```

- [x] Run the real local snapshot:

```bash
rtk .venv/bin/python -m scripts.project_preflight --scope local --output artifacts/preflight/m0-local.json
```

Expected on the audited baseline: local scope is READY only if the current plan changes are committed/clean and config import is valid; otherwise exact non-ready checks are shown without Secret values.

- [x] Run the real integration snapshot:

```bash
rtk .venv/bin/python -m scripts.project_preflight --scope integration --output artifacts/preflight/m0-integration.json
```

Expected on the 2026-08-09 audited machine: exit `1` while required Settings are invalid, with `docker.daemon=UNAVAILABLE` still reported independently. Exit `2` is valid only when no integration check is `MISCONFIGURED` and at least one required integration capability is `UNAVAILABLE`; PostgreSQL/Redis/Object Storage are never represented as PASS unless independently reached.

- [x] Review checkpoint: inspect both JSON artifacts, verify no credential-looking value is present, and record their SHA-256 in M0 Acceptance rather than committing the artifacts.

- [ ] If task-level commits have been explicitly authorized, stage and commit only this Task:

```bash
rtk git add app/operations/__init__.py app/operations/preflight.py scripts/project_preflight.py scripts/project_preflight_worker.py tests/unit/operations/test_preflight.py
rtk git commit -m "feat: add project environment preflight"
```

## Task 4: Document the Reproducible Verification Matrix

**Files:**

- Create: `docs/operations/development-verification.md`
- Modify: `docs/operations/deployment-sop.md`
- Modify: `AGENTS.md`

**Interfaces:** Documentation must define commands, required environment, evidence class, success semantics, output location, owner, and non-coverage. It must never hardcode a total test count or reuse a frozen `overall_pass=true` as current proof.

- [x] Add a documentation test to `tests/unit/operations/test_preflight.py` that loads the command matrix and verifies every shell command begins with `rtk`, direct `.venv/bin/pytest` is absent, quality output points under `artifacts/`, and live claims include a separate gate.

- [x] Run RED before creating the document:

```bash
rtk .venv/bin/python -m pytest tests/unit/operations/test_preflight.py -q
```

- [x] Document these exact command classes:

```bash
rtk .venv/bin/python -m pytest tests/unit tests/contracts -q
rtk .venv/bin/python -m pytest tests/adversarial tests/golden -q
rtk .venv/bin/python -m pytest tests/integration -q
rtk .venv/bin/python -m pytest tests/e2e -q
rtk .venv/bin/python -m ruff check app tests migrations scripts
rtk .venv/bin/python -m mypy app scripts
rtk uv lock --check
rtk .venv/bin/python -m alembic heads
rtk .venv/bin/python -m scripts.project_preflight --scope integration --output artifacts/preflight/integration.json
```

Describe database commands only after preflight reports integration READY. Preserve the project rule for `ALEMBIC_DATABASE_URL` without embedding credentials in the document output.

- [x] Remove from `deployment-sop.md` any claim tied to a fixed collection count, frozen gate JSON, nonexistent flag, or unverified production identity. Replace it with links to fresh Evidence artifacts and explicit `NOT_EVALUATED` slots for CI/deployment/live.

- [x] Add `docs/operations/development-verification.md` to the mandatory reading list in `AGENTS.md`.

- [x] Run GREEN:

```bash
rtk .venv/bin/python -m pytest tests/unit/operations/test_preflight.py -q
rtk .venv/bin/python -m ruff check app/operations scripts/project_preflight.py scripts/project_preflight_worker.py tests/unit/operations
```

- [x] Review checkpoint: every command is runnable from repo root; local, integration, CI, deployment and live are separate rows; no row infers one environment from another.

- [ ] If task-level commits have been explicitly authorized, stage and commit only these docs/tests:

```bash
rtk git add AGENTS.md docs/operations/development-verification.md docs/operations/deployment-sop.md tests/unit/operations/test_preflight.py
rtk git commit -m "docs: define reproducible verification matrix"
```

## Task 5: Record M0 Acceptance Without False Green

**Files:**

- Create: `docs/evaluation/2026-08-09-m0-fact-baseline-acceptance.md`
- Modify after Task 2 creates: `docs/evaluation/project-status.json`
- Regenerate: `docs/evaluation/status-register.md`

**Interfaces:** The Acceptance document contains immutable evidence coordinates: commit SHA, command, wall-clock timestamp, exit code, output SHA-256, status, and limitations. It has independent rows for local, integration, CI, deployment and live.

- [x] Re-run all M0 focused checks from a clean tree or explicitly record `git.clean=MISCONFIGURED` while plan edits remain uncommitted:

```bash
rtk .venv/bin/python -m pytest tests/unit/governance/test_project_status.py tests/unit/operations/test_preflight.py -q
rtk .venv/bin/python -m ruff check app/governance app/operations scripts/render_project_status.py scripts/project_preflight.py scripts/project_preflight_worker.py tests/unit/governance tests/unit/operations
rtk .venv/bin/python -m mypy app/governance app/operations scripts/render_project_status.py scripts/project_preflight.py scripts/project_preflight_worker.py
rtk uv lock --check
rtk .venv/bin/python -m alembic heads
rtk .venv/bin/python -m scripts.project_preflight --scope local --output artifacts/preflight/m0-local.json
rtk .venv/bin/python -m scripts.project_preflight --scope integration --output artifacts/preflight/m0-integration.json
```

Expected static head: `0015_runtime_integrity_replay`. Do not hardcode pytest totals in the Acceptance prose; record the fresh command output and exit status.

- [x] Verify ignored/local material is not tracked:

```bash
rtk git ls-files .env .venv artifacts .omo .superpowers .DS_Store
rtk git check-ignore .env .venv artifacts .omo .superpowers .DS_Store
```

Expected: first command emits nothing; second confirms ignore rules for existing/example paths where applicable.

- [x] If `gitleaks` is unavailable, record `secret.gitleaks=UNAVAILABLE` and retain the earlier bounded regex audit only as limited evidence. Do not write “secret scan passed” for a scanner that did not run.

- [x] Write Acceptance status rules:

  - M0 may be `ACCEPTED_OFFLINE` with integration/live `UNAVAILABLE`, because its goal is correct fact representation rather than production availability.
  - M0 is not accepted if the register hash check fails, tracked sensitive/runtime files exist, or any disputed/draft phase is promoted.
  - M0 Acceptance does not accept Deep 4–10, Report/Pilot, Reverse Core, production transport, CI, deployment or live.

- [x] Update the M0 entry in `project-status.json` with the exact Acceptance hash, regenerate `status-register.md`, and run verification twice to prove deterministic output.

```bash
rtk .venv/bin/python -m scripts.render_project_status --register docs/evaluation/project-status.json --output docs/evaluation/status-register.md
rtk .venv/bin/python -m scripts.render_project_status --register docs/evaluation/project-status.json --output docs/evaluation/status-register.md
rtk git diff --check
```

- [x] Run the final M0 regression:

```bash
rtk .venv/bin/python -m pytest tests/unit/governance/test_project_status.py tests/unit/operations/test_preflight.py -q
```

- [x] Review checkpoint: independently compare every Acceptance claim to its artifact/exit code; ensure Docker unavailable remains visible and is never converted to a green database result.

- [ ] If the user explicitly authorizes the M0 acceptance commit, stage only M0 files and commit:

```bash
rtk git add AGENTS.md app/governance/__init__.py app/governance/project_status.py app/operations/__init__.py app/operations/preflight.py scripts/__init__.py scripts/render_project_status.py scripts/project_preflight.py scripts/project_preflight_worker.py docs/evaluation/project-status.json docs/evaluation/status-register.md docs/evaluation/2026-08-09-report-pilot-acceptance.md docs/evaluation/2026-08-09-m0-fact-baseline-acceptance.md docs/operations/development-verification.md docs/operations/deployment-sop.md tests/unit/governance/test_project_status.py tests/unit/operations/test_preflight.py
rtk git commit -m "chore: establish m0 fact baseline"
```

## M0 Acceptance Checklist

- [x] `project-status.json` validates and all Evidence hashes match.
- [x] Foundation/KQ/DR1–3 are scoped exactly as offline; DR4–10 are draft; Report/Pilot is disputed; Reverse Core is not implemented.
- [x] Historical disputed text is preserved with an explicit correction link.
- [x] Preflight has deterministic READY/UNAVAILABLE/MISCONFIGURED semantics and redacts secrets.
- [x] Integration/live unavailability is visible and does not block the truthfulness goal of M0.
- [x] No ignored runtime/sensitive material is tracked.
- [x] Verification matrix distinguishes local, integration, CI, deployment and live.
- [x] Focused tests, Ruff and mypy for new M0 code pass.
- [x] Acceptance evidence binds exact commit/config/artifact hashes and records nonzero exits.
- [x] Worktree contains no unexplained changes; no commit/push occurred without explicit authorization.
