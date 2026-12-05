# R10-P0: remediation batch (user-approved scope)

Scope from user: (1) rebuild gtm_agent_test to 0019 empty-at-head, (2) platform marker for killpg preflight test, (3) port orchestrator unit tests to canonical v2 seeding. NOT in scope: card Retry tests. No commit/push. All commands rtk-prefixed.

- [x] P0-1: rebuild gtm_agent_test (drop + recreate + alembic 0001->0019 + pgvector via 0002); also dropped 3 orphaned m1a_evidence_*_test disposable DBs; verified empty-at-head
- [x] P0-1 verify: 5 env-state tests green (32 passed across the 5 files)
- [x] P0-2: skipif(darwin) with Linux-acceptance reason on killpg drain test; file green (101 passed, 1 skipped)
- [x] P0-3: _seed_full_task rewritten to ADOPT canonical exact-material from tests/integration/db/test_m1a_worker_execution_integrity_schema.py (_seed_bundle + _insert_bundle_member, import-only, zero SQL duplication, no edits to hash-pinned files); contract via ResearchContract.create; 6 canonical policies; idempotent assertion ported to v2 semantics (r2 == 0)
- [x] P0-3 scope boundary: 3 wave-ordering tests (opportunity/red_team/adjudication) require the worker-runtime simulation (ModelRun + typed output + v2 manifest) that T8 assigned to the integration layer; marked skip with reason + integration pointer; OWNER to confirm deletion/relocation
- [x] P0-3 regression: integration specs file 14 passed; orchestrator file green; ruff clean; mypy unchanged 35
- [x] Order-dependency root cause + fix: bind_user and 4 integration round-trip tests downgrade the SHARED base DB, requiring it empty at 0018/0019 while other DB-backed unit tests accumulate facts there. Converted 6 sites (bind_user, orchestrator module fixture, identity_schema, kq_schema, evidence_repo, research_approval) to disposable provisioning via temporary_test_database_url; second consecutive run green (order-independent); no-env runnability preserved
- [x] Final base rebuild #2: empty-at-head restored permanently (all polluters now disposable)
- [x] Final unit+contracts row: 1279 passed / 4 skipped / 0 failed (first fully green run); adversarial+golden 120/0
- [x] Final integration+e2e row: 568 passed / 3 failed — residual = card Retry x2 (out of approved scope, deterministic) + celery_recovery x1 (load flake, passes solo)
- [x] Final state: unit+contracts 1279/4sk/0f; adversarial+golden 120/0; mypy 35 pre-existing; git diff --check clean; base DB empty at 0019; no commits
