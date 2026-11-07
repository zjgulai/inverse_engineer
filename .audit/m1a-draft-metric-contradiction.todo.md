# T7 canonical world: draft metric_requests + contradictions through the projector

Plan verbatim (parent brief), with status:

1. PHASE 1 — RED contract/projector tests FIRST (no production edits): per-kind draft carries
   metric/contradiction coordinates; projector output canonically equals expected members;
   fail-closed cases each their own test. Run, show RED output.
2. PHASE 2 — minimal implementation in app/workers/contracts.py (draft fields) +
   app/workers/projector.py (projection + validation). Iterate RED -> GREEN.
3. PHASE 3 — e2e: extend _prepare_ledger_fixture typed draft; smoke test passes; drive whole
   test_research_adjudication.py green except the two legacy tests (must stay passing).
   Known classes: rolls_back_every_insert_group (9+wrong_root), validated_lineage_rows (4),
   invalid_binding[missing_model] (delete typed row instead), metric dispatcher +
   independence/adjudication. test_v2_counterreview flake: rerun 3x, report only.
4. PHASE 4 — regression: tests/contracts/test_worker_evidence_contracts.py, tests/unit/workers,
   tests/integration/workers, test_orchestrator_execution_specs.py, test_dossier_builder.py
   (8 RED-2 params GREEN), adversarial five; mypy strict on touched files; ruff on touched
   files; final contracts run.

Hard constraints: additive only; no weakening; 92 schema+matrix and 7 red-team passes hold;
tests-first evidence in report; no new deps; Decimal exact; fail-closed on untrusted input.

Decisions log:
- Scope derivation (context seed): result_unit=market_currency, result_grain=market_locale,
  result_window=f"{time_start.date()}/{time_end.date()}", timezone=market_timezone. Draft echo
  must match exactly. Mirrors existing claim projection mappings (window/grain/timezone).
- Claim-ID binding: projector replicates ledger claim derivation (m1a-evidence-ledger:claim);
  extracted shared helper module app/evidence/identity.py to avoid drift (ledger imports
  projector, so projector cannot import ledger).
- Draft contradiction sides: ordinal into draft proposed_claims XOR explicit prior/external
  Claim UUID. Explicit IDs pass through; ledger verifies persistence (prior_claim_ids gate
  requires verified upstream commit membership, so seed.claim_id must stay an explicit ID).
- gap_output path keeps metric_requests=()/contradictions=() (legitimately none).

Progress:
- [x] PHASE 1 RED: 13 new tests in tests/contracts/test_worker_evidence_contracts.py; all 13
      failed with extra_forbidden (metric_requests/contradictions) — /tmp/red2.txt.
- [x] PHASE 2: app/evidence/identity.py (extracted canonical derivation, ledger aliases keep
      its private names stable for tests); WorkerDraftMetricOperand/Request/Contradiction +
      WorkerStructuredDraft.metric_requests/contradictions; projector planning + canonical
      construction. contracts file 42 passed; tests/unit/workers 176 passed; mypy strict 4
      files clean; ruff clean.
- [x] PHASE 3 smoke: fixture builds entry output via projector with extended draft; new
      metric_definitions row with context-derived scope; spec requires (calculation, fact);
      zero_denominator and without_contradictions switched to draft_transform so output and
      typed draft mutate together. Smoke test passed.
- [x] PHASE 3 full file: run2 = 71 passed, 1 failed — only test_v2_counterreview flake
      (known; 3x isolated rerun = fail/pass/fail; signature: verified membership
      counterevidence_review_ids mismatch, red-team matrix path, not my code path).
      Fixes along the way: dispatcher definition-drift mutation 'USD'->'EUR' (unit is now
      context-derived USD, so the old no-op update stopped raising); missing_model mutation
      is now "revoke succeeded status under the typed row" (both worker_model_outputs and
      its uses row are append-only, and 0018 blocks committing a succeeded run without a
      typed row — deletion/omission are both illegal states by design).
- [x] tests/integration/workers: 99 passed.
- [x] research suites: orchestrator + dossier 70 passed (all 8 RED-2 params GREEN; dossier
      scenario now reuses the approved budget contract instead of inserting a duplicate).
- [x] adversarial five (budget_timeout_cancel, numeric_traps, release_gates,
      root_source_independence, ledger_atomicity): 47 passed.
- [x] FINAL: contracts 42 passed; unit workers 176 passed; smoke + two legacy tests 3 passed;
      mypy strict 4 files clean; ruff all touched files clean.

Flake record (mission instruction: report, do not chase):
test_v2_counterreview_commit_is_atomic_and_exactly_replayable — 3 isolated reruns =
fail/pass/fail; full-file runs: pass (run 1), fail (run 2). Signature:
verify_worker_output_commit_membership returns a counterevidence_review_id different from
the fixture's derived ID (both uuid5). Red-team matrix path; my new fields are empty on
that path, and the same test passed in full run 1 after my change.

Human decisions needed: see final report (shared metric-identity derivation module;
context-derived unit=market_currency; missing_model simulation semantics; two stale
tests/contracts failures pre-dating the task).
