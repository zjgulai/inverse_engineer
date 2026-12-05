# R10: Full-project audit todolist

Task: find everything broken, inconsistent, inefficient, or no longer needed across the repo; fix what is certain, list the rest for review. No commit/push (AGENTS.md). Worktrees forbidden (AGENTS.md). Discovery is read-only fan-out; a single writer (main thread) applies fixes.

Playbook: figure-it-out (bespoke audit run). poteto-mode Principles section read this session.

## Phase A: Frame
- [x] Read poteto-mode Principles section
- [x] Restate goal + smallest expected change to user
- [x] Ground: head=0019, 1975 tests, canonical rows captured (unit+contracts 10 failed/1273 passed; adversarial+golden 12 failed env-gated; ruff 179; mypy app scripts 36 pre-existing; uv lock OK; alembic head OK)

## Phase B: Design the workflow
- [x] Partition discovery into read-only seams (single-writer rule replaces worktree isolation)
- [x] Capture baseline: full pytest + ruff + mypy on pre-change tree
- [x] Fan out discovery agents (docs/governance, runtime app, db/migrations, tests, hygiene) — all 5 reported
- [x] Consolidate findings; classify SURE-FIX / REVIEW / DEFERRED-INTENTIONAL

## Phase C: Run the loop
- [x] Unit R: ruff/static hygiene — serve.py (4 fixes), experience.py (5), 5 stale noqa → pyproject per-file-ignores (RUF100 mis-diagnosis discovered), stage_runner F841, E501 x7, B009 noqa → direct attr access (ruff 0.16 B009/RUF100 catch-22), dead helpers/constants deleted (3 fns + 12 constants)
- [x] Unit C: Observation fixture source_id/chunk_id — tests/contracts/test_shared_contracts.py
- [x] Unit D: session.py scheme error message + database_guard test per-case fragments. model_run_id nullable SURE-FIX from DB agent was WRONG DIRECTION — reverted after integration replay tests (command.check vs DB where column is nullable) failed 9 cases; empirics overruled the migration-line quote
- [x] Unit H: FeishuIngressHandler._clock_now UTC-offset alignment
- [x] Unit W: doc drift fixes (AGENTS.md 37, data.md, application.md, system-overview.md, deployment-sop.md x2, README.md) — governance 27 passed after edit
- [x] Final: mypy 35 (was 36), ruff 165 (baseline 179), alembic head 0019, git diff --check clean
- [x] Regression caught + fixed: database_guard test asserted "_test" in scheme-mismatch message; parametrized per-case expected fragment; guard file 19 passed
- [x] Canonical unit+contracts row w/ protocol env: 8 failed / 1275 passed (residual = orchestrator x6 stale fixture, preflight_rpc x1 macOS killpg, bind_user x1 base-DB facts)

## Phase D: Audit trail
- [x] Log each applied fix and each listed finding in the final report

  Note (2026-12-05): applied fixes are logged per-unit in Phase C; review and
  deferred findings are logged in "Residual red map" + "Deferred findings";
  the final report was delivered in the R10 session. Plan R2b–R9 commit
  checkboxes were executed on 2026-12-05 after reproducing the R9 gates
  (unit 115 / integration 75 / adversarial 23 / ruff / mypy 7-baseline /
  alembic head 0019 clean / git diff --check clean); checkboxes in the plan
  file stay unchecked by design to preserve the hash-bound acceptance
  content (c01a36fd…).

## Phase E: Verify and hand back
- [x] Final rows: contracts+unit 8 failed/1275 passed w/ protocol env (residual root-caused); adversarial+golden 120/0; integration+e2e 7 failed/564 passed -> solo rerun: 4 failures = same 0019 base-DB guard env cause; celery_recovery passes solo (load flake); 2 stage-machine card tests deterministic Retry (REVIEW, outbox retry branch); ruff 165 (baseline 179); mypy 35 (baseline 36); governance 27 passed; alembic head 0019 single; git diff --check clean
- [x] 0019 base-DB cleanup attempted: DELETE blocked by append-only trigger (by design); left as owner decision, no bypass, no DB drop
- [x] Report delivered: fixed list + review list + Lody unavailability note

## Residual red map under documented full-env protocol
1. Env state (one cause, 5 tests): base DB gtm_agent_test holds 45 append-only-protected 0019 report facts; guard demands owner forward-fix (bind_user, identity round trip, kq preflight, evidence repo, research approval round trip)
2. Stale fixture (6 tests): tests/unit/research/test_orchestrator.py seeds '{}'::jsonb; v2 orchestrator requires real contract
3. Platform (1 test): preflight_rpc killpg EPERM on macOS; green on recorded Linux acceptance
4. In-flight defect candidate (2 tests): test_task3_progress/completion_card raise celery Retry via outbox retry branch in test conditions
5. Load flake (1 test): celery_recovery passes in isolation

## Deferred findings for the report (from agents, verified where noted)
- Orchestrator unit tests x6 RESEARCH_CONTRACT_INVALID: stale '{}'::jsonb fixture vs v2 orchestrator ( REVIEW, harness split needed )
- preflight_rpc killpg EPERM on macOS ( REVIEW, platform-dependent, fails unsandboxed )
- report_tokens 0019 guard: shared DB has 45 leftover report facts from R9 run ( REVIEW, env state; forward fix is by design )
- artifact_store test needs local S3 ( REVIEW, recorded in T8 doc )
- Dead session methods replace_working_context_references/append_decision ( REVIEW: dead in app but their tests are the only coverage of optimistic-conflict/raw-chat-guard; port coverage first )
- _is_research_action action_token fallback misroutes report_card ( REVIEW, R7-accepted behavior )
- mypy 35 remaining pre-existing errors incl. outbox.py:252 unreachable ( REVIEW batch )
- B024 PublicSocialConnector no abstract method ( REVIEW )
- Revision-id vs filename mismatch 0003/0008/0011/0018 ( REVIEW: leave; renaming breaks alembic_version state )
- .audit stale artifacts list, .omo run-continuation, GTM plan unchecked boxes, acceptance-doc R1/R2 overclaim, quality-gates.md/shadow runbook discoverability ( REVIEW batch )
- duplication batches: duration formatting, DB provisioning helpers x4, duplicated scenarios ( REVIEW )
