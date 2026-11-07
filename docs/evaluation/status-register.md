# Canonical Project Status Register

This generated view is read-only. The canonical source is `project-status.json`; Evidence hashes are verified before rendering.

- Schema version: `project-status-v1`
- Baseline commit: `5d1b0ff7c5f20508eabb0ecfe8d4f0d95039cfd0`
- Generated at: `2026-11-06T19:07:50Z`

| Capability | Implementation | Verification | Scope | Limitations |
| --- | --- | --- | --- | --- |
| `deep_research_task_1` | `implemented` | `accepted_offline` | offline research contract, approval, and budget controls | `live_model_and_transport_excluded`: live model/transport excluded (blocks live acceptance: `true`) |
| `deep_research_task_10` | `draft` | `not_evaluated` | unaccepted implementation draft | `implementation_not_accepted`: code presence is not Acceptance (blocks live acceptance: `true`) |
| `deep_research_task_2` | `implemented` | `accepted_offline` | offline research approval callback and audit controls | `live_model_and_transport_excluded`: live model/transport excluded (blocks live acceptance: `true`) |
| `deep_research_task_3` | `implemented` | `accepted_offline` | offline recoverable runtime | `multinode_prefork_dr_deferred`: multi-node/prefork/DR deferred (blocks live acceptance: `true`) |
| `deep_research_task_4` | `draft` | `not_evaluated` | unaccepted implementation draft | `implementation_not_accepted`: code presence is not Acceptance (blocks live acceptance: `true`) |
| `deep_research_task_5` | `draft` | `not_evaluated` | unaccepted implementation draft | `implementation_not_accepted`: code presence is not Acceptance (blocks live acceptance: `true`) |
| `deep_research_task_6` | `draft` | `not_evaluated` | unaccepted implementation draft | `implementation_not_accepted`: code presence is not Acceptance (blocks live acceptance: `true`) |
| `deep_research_task_7` | `draft` | `not_evaluated` | unaccepted implementation draft | `implementation_not_accepted`: code presence is not Acceptance (blocks live acceptance: `true`) |
| `deep_research_task_8` | `draft` | `not_evaluated` | unaccepted implementation draft | `implementation_not_accepted`: code presence is not Acceptance (blocks live acceptance: `true`) |
| `deep_research_task_9` | `draft` | `not_evaluated` | unaccepted implementation draft | `implementation_not_accepted`: code presence is not Acceptance (blocks live acceptance: `true`) |
| `foundation` | `implemented` | `accepted_offline` | offline implementation and gate checkpoint | `live_feishu_and_production_deferred`: real Feishu/production deferred (blocks live acceptance: `true`) |
| `knowledge_qa` | `implemented` | `accepted_offline` | synthetic contract fixture and offline Acceptance | `synthetic_fixture_only`: synthetic fixture only (blocks live acceptance: `true`) |
| `m0_fact_baseline` | `implemented` | `accepted_offline` | local offline fact governance and bounded preflight evidence | `integration_ci_deployment_live_not_accepted`: local and integration environments are not READY; CI, deployment, Live, and production are not evaluated (blocks live acceptance: `true`) |
| `m1a_quality_gates` | `implemented` | `accepted_offline` | local offline three-state quality-gate engine and PBK typed-validator replay | `kq_g5_g7_ci_deployment_live_not_accepted`: G5 and G7 remain not evaluated; CI, deployment, Live, and production are not evaluated (blocks live acceptance: `true`) |
| `m1a_runtime_evidence` | `implemented` | `accepted_offline` | M1-A runtime/evidence subsystem: exact evidence ledger with v2 membership, decimal metric engine, tenant/task adjudication, immutable dossier, six-kind execution specs, and the three-phase test harness | `composition_report_ci_deployment_live_not_accepted`: production composition root, Report 0019, Shadow/Pilot, real model/connector/Feishu, CI, deployment and live environments are not evaluated by this subsystem acceptance (blocks live acceptance: `true`) |
| `report_and_pilot` | `draft` | `disputed` | historical offline Acceptance claim retained as disputed evidence | `disputed_frozen_and_mock_evidence`: frozen/vacuous Gate and mock Shadow (blocks live acceptance: `true`) |
| `reverse_core` | `absent` | `not_evaluated` | future platform core | `blocked_until_m1a`: starts only after M1-A (blocks live acceptance: `true`) |
| `reverse_draft` | `draft` | `not_evaluated` | baseline-preserved reverse-engineering draft input | `noncanonical_fixed_template_draft`: non-canonical fixed templates/self-reflection (blocks live acceptance: `true`) |

## Hash-bound Evidence

- `deep_research_task_1` — `docs/evaluation/2026-07-30-deep-research-task1-acceptance.md` — SHA-256 `31feefc1214572597947a0173d024a63b02e4c93a2e4bbdaa1768aa0ffc43397`: Deep Research Task 1 offline Acceptance excludes live model and transport execution.
- `deep_research_task_2` — `docs/evaluation/2026-07-30-deep-research-task2-acceptance.md` — SHA-256 `e27cdda7ba19913c9b53a5b02c6b035e87ee33e5589b2802a1a9a0c538775bd3`: Deep Research Task 2 offline Acceptance excludes live model and transport execution.
- `deep_research_task_3` — `docs/evaluation/2026-08-03-deep-research-task3-acceptance.md` — SHA-256 `62f24bb39cf0813c75b2e516c297f5f2cf6bc3f6d2e80c3e1c2a18731c351d80`: Deep Research Task 3 offline Acceptance defers multi-node, prefork, and disaster-recovery validation.
- `foundation` — `docs/superpowers/plans/2026-07-29-gtm-agent-foundation.md` — SHA-256 `5e2aeb2b5ad2e9f71e5f04cb37c1f1a30615d2d504c741a91a84789cf9ae7a57`: The Execution Checkpoint records offline implementation and gates, not live or production Acceptance.
- `knowledge_qa` — `docs/evaluation/2026-07-30-knowledge-qa-acceptance.md` — SHA-256 `8b2bb4a97c5fccb557250f8f04a67e56468e954c67b97d87b2919af9308501c3`: Offline Knowledge QA Acceptance is limited to the synthetic contract fixture.
- `m0_fact_baseline` — `docs/evaluation/2026-08-09-m0-fact-baseline-acceptance.md` — SHA-256 `1877f109ad60f87cbd612feff62eff78d017a76b79a4190713d03461cbd6b5cb`: M0 truthfulness is accepted offline while local and integration remain MISCONFIGURED and CI, deployment, Live, and production remain unaccepted.
- `m1a_quality_gates` — `docs/evaluation/2026-08-09-m1a-quality-gates-acceptance.md` — SHA-256 `486ba967ee1fdcb7490040e9a6c634d6cc70f0c17488cb16c0acf2e7387481f1`: Three-state gate evaluation and PBK typed-validator replay are accepted offline; KQ overall, CI, deployment, Live, and production remain unaccepted.
- `m1a_runtime_evidence` — `docs/evaluation/2026-08-09-m1a-runtime-evidence-acceptance.md` — SHA-256 `5031623fac9e6f465f7fd3690f37d7f2ea03018ec1b410eaca63a62674ff9c8b`: Runtime/Evidence subsystem accepted offline: T8 focused suites 248+186+48 passed, extended matrix 388 passed on disposable PostgreSQL, integration preflight READY, alembic head 0018, static gates green, independent review SHIP.
- `m1a_runtime_evidence` — `docs/evaluation/2026-11-07-m1a-harness-three-path-split.md` — SHA-256 `9b5f560883a53d5b400a9a3c10fc2d5418e795a604d4655c76a4d0e6286b0d52`: Harness three-path split evidence: legacy facts seeded only via revision-native raw SQL, same-database upgrades proven, current code runs only at 0018; production amendment (draft metric/contradiction projection, identity extraction, canonical write-result order) recorded with hash-bound manifest.
- `report_and_pilot` — `docs/evaluation/2026-08-09-report-pilot-acceptance.md` — SHA-256 `434c1dec53c0909399844f6a3e1cd60056ef2d03d8a45a3c601f1bb9d0aedf82`: Historical Report/Pilot claim is disputed and preserved only as the claim corrected by this ledger.
