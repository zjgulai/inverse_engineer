import json
from collections import Counter
from pathlib import Path

from pydantic import TypeAdapter

from app.evaluation.contracts import GoldenCategory, GoldenQuestion

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "golden_questions.json"


def test_golden_dataset_has_exactly_six_schema_valid_records_per_category() -> None:
    raw_records = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))
    records = TypeAdapter(list[GoldenQuestion]).validate_python(raw_records)

    assert len(records) == 24
    assert len({record.question_id for record in records}) == 24
    assert Counter(record.category for record in records) == {
        GoldenCategory.EXACT: 6,
        GoldenCategory.MULTIHOP: 6,
        GoldenCategory.SYNTHESIS: 6,
        GoldenCategory.ADVERSARIAL: 6,
    }
    assert all(record.rationale for record in records)
    assert all(record.expected_source_ids is not None for record in records)
    assert all(record.expected_claim_types is not None for record in records)
