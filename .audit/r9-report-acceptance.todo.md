# R9: Record Report Subsystem Acceptance (todo)

Source of authority: parent brief + plan Task R9
(`docs/superpowers/plans/2026-08-09-reverse-engineering-m1a-report-boundaries.md`).
Constraints: never mark CI/deployment/live executed; no commit/push; doc hashes only after final.

- [x] 1. Unit suite: strict command `1 failed, 114 passed` (DB-gated token test needs env); with approved env `1 passed`; unit total 115
- [x] 2. Integration suite: `75 passed in 93.30s` exit 0; listed order kept (round-trip test actually lives in tests/integration/channel, not in this command set); shared DB empty-at-head before, report rows after (recorded finding)
- [x] 3. Adversarial `23 passed in 17.64s`; ruff clean; mypy 0 errors in 21 checked files (7 pre-existing followed-import baseline errors in app/db/session.py + app/tasks/outbox.py); alembic heads/check/current = 0019_m1a_report_integrity; git diff --check clean
- [x] 4. Acceptance doc written: docs/evaluation/2026-08-09-m1a-report-correctness-acceptance.md (ACCEPTED_OFFLINE, 43-file manifest, checklist mapping, findings)
- [x] 5. Runbooks updated: incident-and-rollback-runbook.md (real levers, 0019 boundary, replay recipe, staleness consumer); deployment-sop.md (/health routes, 0019 boundary, consumer registration)
- [x] 6. Ledger: m1a_report_correctness added; register regenerated; governance test pinned tuples updated; governance 26 passed; load_and_verify_status OK 19
- [x] 7. Plan R9 checkboxes + ten-item Report Acceptance Checklist ticked with notes; all "If authorized, commit" left UNCHECKED
- [x] 8. Final hashes reported to parent
