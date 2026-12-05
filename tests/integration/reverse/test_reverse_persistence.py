"""B4 GREEN: persist a full As-Is case bundle into the 0020 lineage."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from alembic import command
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from app.db.session import create_session_factory
from app.reverse_adapters.postgres.repositories import ReverseCaseRepository
from app.reverse_adapters.report.pbk_parser import PBKReportParser
from app.reverse_core.artifact.intake import build_artifact_snapshot
from app.reverse_core.capability.graph import DefectBinding, build_as_is_graph
from app.reverse_core.case.contracts import (
    ReverseEngineeringCase,
    ReverseEngineeringContractRevision,
)
from tests.integration.db.test_m1a_evidence_integrity_schema import _database_at
from tests.integration.db.test_reverse_core_schema import REVERSE_REVISION

ROOT = Path(__file__).parent
PROJECT_ROOT = ROOT.parents[2]
PBK_HTML_PATH = PROJECT_ROOT / "PurComfy_PotteryBarnKids_全渠道营销拆解_2026-07.html"
EXPECTATIONS_PATH = PROJECT_ROOT / "tests/golden/fixtures/pbk_audit_expectations.json"


def _canonical_sha256(payload: dict) -> str:
    return hashlib.sha256(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode(
            "utf-8"
        )
    ).hexdigest()


def _golden_bindings() -> tuple[DefectBinding, ...]:
    from tests.golden.pbk_fixture_adapter import extract_case_spans, load_manifest

    manifest = load_manifest(EXPECTATIONS_PATH)
    html = PBK_HTML_PATH.read_text(encoding="utf-8")
    return tuple(
        DefectBinding(
            defect_id=case.claim.claim_id,
            description=case.epistemic_limitation,
            span_texts=tuple(span.text for span in extract_case_spans(case, html)),
        )
        for case in manifest.cases
    )


def test_persist_full_as_is_bundle() -> None:
    with _database_at(REVERSE_REVISION) as (database_url, _config):
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        try:
            command.upgrade(Config("alembic.ini"), "head")
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous

        async def exercise() -> tuple[int, int, int, str, str]:
            engine = create_async_engine(database_url)
            session_factory = create_session_factory(engine)
            parsed = PBKReportParser().parse(
                PBK_HTML_PATH.read_text(encoding="utf-8"), path=PBK_HTML_PATH.name
            )
            snapshot = build_artifact_snapshot(
                PBK_HTML_PATH.read_bytes(),
                tenant_key="case-tenant",
                case_id=uuid4(),
                source_locator=f"file://{PBK_HTML_PATH.name}",
                native_revision="r1",
                captured_at=datetime(2026, 12, 5, tzinfo=UTC),
                object_storage_key="snapshots/pbk/r1",
                license_classification="private_case",
            )
            result = build_as_is_graph(
                parsed,
                tenant_key="case-tenant",
                case_id=snapshot.case_id,
                artifact_snapshot_id=snapshot.artifact_snapshot_id,
                defect_bindings=_golden_bindings(),
            )
            case = ReverseEngineeringCase(
                tenant_key="case-tenant",
                case_id=snapshot.case_id,
                title="PBK 营销拆解 As-Is 闭环",
                created_at=datetime(2026, 12, 5, tzinfo=UTC),
                current_contract_revision=1,
                contract_revision_ids=(uuid4(),),
            )
            contract = ReverseEngineeringContractRevision(
                tenant_key="case-tenant",
                case_id=snapshot.case_id,
                contract_revision=1,
                artifact_kind="ai_report",
                input_manifest=(),
                expected_output_kinds=("sop_and_system_design",),
                expert_approver_user_id=uuid4(),
                approved_at=datetime(2026, 12, 5, tzinfo=UTC),
            )
            repository = ReverseCaseRepository(session_factory)
            expected_projection_hash = _canonical_sha256(result.graph.model_dump(mode="json"))
            await repository.save_case_bundle(
                case=case,
                contract_revision=contract,
                snapshot=snapshot,
                evidence_units=result.evidence_units,
                graph=result.graph,
                graph_projection_sha256=expected_projection_hash,
            )
            async with engine.connect() as connection:
                cases = int(
                    await connection.scalar(text("SELECT count(*) FROM public.reverse_cases"))
                )
                evidence = int(
                    await connection.scalar(
                        text("SELECT count(*) FROM public.reverse_evidence_units")
                    )
                )
                nodes = int(
                    await connection.scalar(
                        text("SELECT count(*) FROM public.reverse_capability_nodes")
                    )
                )
                stored_projection = str(
                    await connection.scalar(
                        text(
                            "SELECT projection_sha256 "
                            "FROM public.reverse_capability_graph_revisions"
                        )
                    )
                )
            await engine.dispose()
            return cases, evidence, nodes, stored_projection, expected_projection_hash

        cases, evidence, nodes, stored_projection, expected = asyncio.run(exercise())

    assert cases == 1
    assert nodes == 114
    assert evidence == len(PBKReportParser().parse(
        PBK_HTML_PATH.read_text(encoding="utf-8"), path=PBK_HTML_PATH.name
    ).nodes) + sum(len(binding.span_texts) for binding in _golden_bindings())
    assert stored_projection == expected
