# R7 card rendering todolist (poteto-agent delegate)

Playbook: Feature (tests-first, single owner; no worktree per project rule).

- [x] Write RED tests: unit progress (signed cancel, no URL, leak scan), unit completion (version facts, signed actions, disabled link state, leak scan, superseded pairing), issuer (binding/expiry/keyring hygiene), integration flow (version-bound facts, no naked URLs, duplicate intent = one receipt + one effect, progress signed cancel).
- [x] Run RED, quote summary. Stage 1: 3 collection ImportErrors (contracts absent). Stage 2 (cards+issuer only): 3 flow tests failing on naked URL / zero receipts / task-wide denominators; 15 unit passing.
- [x] Implement: SignedCardAction/AuthorizedReportLink contracts, PepperedCardActionIssuer in handlers.py, card builders render facts + signed actions + disabled link state, tenant-scoped CardProjectionRepository in runtime.py (one live session), completion receipt via outbox idempotency row, publisher stays on rendered cards.
- [x] Run GREEN + ruff + mypy. GREEN 18 passed; ruff clean (RUF001 module headers for pre-existing Chinese-copy confusables); mypy zero errors in R7 app files (7 baseline follow-import errors remain in session.py/outbox.py).
- [x] Regression: 164 passed (unit/channel, integration flow, unit/reports, integration/reports, integration/validation); out-of-list sanity: ingress handler 2 passed, unit/tasks 18 passed.
- [x] Review checkpoint: card JSON structural scan (no url/prompt/quote/span/provider keys, no rt1./rpa1./sk-/Bearer); replay twice = one card + one receipt (integration test); naked-URL grep over four app files = zero hits; AuthorizedReportLink constructed only in a test.
- [x] Tick R7 plan checkboxes completed; commit box left UNCHECKED.
- [x] Report: RED quote, fact-binding summary, test results, regression, probes, hashes, deviations.
