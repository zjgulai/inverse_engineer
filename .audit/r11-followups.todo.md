# R11: 处理 R10 遗留跟进项（todo）

Goal: clear R10 audit leftovers so the next milestone starts on a green, honest baseline.
Smallest expected change: fix stale fixtures, root-cause the card-test Retry candidates,
handle the macOS preflight test honestly, fix certain mypy errors, delete dead session
methods after porting coverage, small dedups, doc links; document-by-design items stay.

Constraints: rtk-prefixed commands; no worktree; tests via `rtk .venv/bin/python -m pytest`;
evidence DB gate env for DB-gated tests; unit boundaries end in a green check.

## Units

- [x] U0 Reproduce: known-failing set identified; several items already resolved in the committed R10 batch
- [x] U1 Orchestrator skipped tests (3): deleted after verifying integration coverage
      (execution_specs asserts downstream-count==0 gating at L1230/L1804; the unit tests'
      direct-DB terminal writes cannot satisfy the v2 verified-output gate). Shared helper
      `_set_work_item_terminated` kept — it is imported by test_m1a_worker_delivery.py via
      execution_specs (initial deletion missed this; restored from 0c2ecc9).
- [x] U2 Card Retry defect candidates: root cause = test fixtures seeding unreachable states
      (no research_budgets row; no M1-A dossier/manifest lineage) + stale pre-R7 card-shape
      assertion. App fail-closed behavior is correct (budget+QUEUED same-tx invariant,
      approval.py:652). Fix: `_seed_approved_budget` + `_seed_card_dossier_and_manifest`
      seed the sanctioned lineage; assertions updated to the R7 card contract (disabled
      link/actions notes, no bare URL). 2 passed.
- [x] U3 preflight_rpc macOS killpg: already skipped with recorded reason in the R10 batch
      (test_preflight_rpc.py:739); no further change.
- [x] U4 mypy: 35 → 0. Root-cause fixes, not silencers:
      - session.py: `before_cursor_execute` lacked `retval=True`, so executemany/tuple-path
        JSONB serialization was discarded at runtime (SQLAlchemy unpacks the retval pair and
        a None return fails execution — proven by test failure). Registered with
        retval=True, handler now always returns (statement, parameters).
      - outbox.py: deleted dead `isinstance(payload, str)` branch (all writers produce dict
        payloads; json import became unused).
      - sec.py: accession narrowed in discover (skip rows without it); fetch reuses the
        parsed external_id accession.
      - gdelt.py: seendate isinstance narrowing.
      - http_policy.py/web.py: deleted dead parsedate None checks (3.12 raises instead);
        robots host None check deleted (validated absolute-URL call path); resolver/Any typed.
      - registry.py/social/*: list[DiscoveredSource] + router fetch/refresh -> RawArtifact.
      - social/base.py: B024 fixed by dropping decorative ABC (no abstract members existed).
- [x] U5 Dead session methods: ported guard coverage to the living
      `merge_working_context_references_in_session` (optimistic-conflict + raw-chat guard,
      pollution seeded via direct SQL), decisions appended via `append_decision_in_session`;
      deleted `replace_working_context_references` + `append_decision` wrapper. 38 passed.
- [x] U6 Duplication: duration formatting consolidated into app/channel/cards/formatting.py
      (15 card tests pass). DEFERRED: DB provisioning helpers x4 — structural test-fixture
      refactor across 4 large integration files; R10 classified REVIEW, deferred to its own
      batch to keep this one behavior-focused.
- [x] U7 Docs discoverability: added "运行手册" section to docs/README.md linking
      operations/quality-gates.md and operations/shadow-and-pilot-runbook.md.
- [x] U8 Record-only: env-state 5 tests verified green on the rebuilt empty-at-head 55433 DB
      (30 passed across approval/evidence/identity/kq files). GTM plan unchecked boxes stay
      (they gate deferred Live boundaries, not local work). Acceptance-doc R1/R2 overclaim
      finding not actionable: the doc is hash-bound evidence; correcting prose would break
      the recorded hash — recorded here instead. .audit stale artifacts handled by R10 batch
      commit + .audit/*.sql gitignore.
- [x] U9 Final verification: unit+contracts 1280 passed / 1 documented skip (macOS preflight);
      integration+e2e 570 passed / 1 load flake (celery_recovery passes solo, same as R10);
      adversarial+golden 120 passed; mypy app 0 errors (was 35); ruff 164 — all inside
      app/reverse draft files (non-draft residuals 0, was 1 B024); governance 26 passed;
      git diff --check clean.
- [x] U10 Commit (grouped, 7 units) + push + audit trail update
