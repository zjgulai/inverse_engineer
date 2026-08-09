from __future__ import annotations

from app.core.types import ContractModel, NonEmptyStr
from app.retrieval.contracts import AnswerOutcome
from app.validation.citations import CitationVerificationResult


class QACard(ContractModel):
    idempotency_key: NonEmptyStr
    payload: dict[str, object]


def _title(outcome: AnswerOutcome) -> str:
    return {
        AnswerOutcome.ANSWER: "企业知识回答",
        AnswerOutcome.PARTIAL: "企业知识回答 (证据不完整)",
        AnswerOutcome.REFUSAL: "暂无法回答",
    }[outcome]


def build_qa_card(result: CitationVerificationResult) -> QACard:
    """Build a deterministic safe projection without quotes or verifier internals."""

    if not isinstance(result, CitationVerificationResult):
        raise TypeError("build_qa_card requires CitationVerificationResult")
    publication = result.publication
    if (
        publication.outcome in {AnswerOutcome.ANSWER, AnswerOutcome.PARTIAL}
        and not result.verification.publishable
    ):
        raise ValueError("unverified answer cannot become a QA card")

    elements: list[dict[str, object]] = []
    if publication.outcome is AnswerOutcome.REFUSAL:
        elements.append(
            {
                "tag": "div",
                "text": {
                    "tag": "plain_text",
                    "content": "当前授权范围内的企业证据不足, 暂不生成答案。",
                },
            }
        )
    for sentence in publication.sentences:
        elements.append(
            {
                "tag": "div",
                "text": {"tag": "plain_text", "content": sentence.text},
            }
        )
        for index, source in enumerate(sentence.sources, start=1):
            time_value = source.event_time or source.captured_at
            elements.append(
                {
                    "tag": "action",
                    "actions": [
                        {
                            "tag": "button",
                            "text": {
                                "tag": "plain_text",
                                "content": f"来源 {index}",
                            },
                            "url": source.source_locator,
                        }
                    ],
                    "metadata": {
                        "source_revision_id": str(source.source_revision_id),
                        "source_time": time_value.isoformat(),
                    },
                }
            )
    if publication.missing_facets:
        elements.append(
            {
                "tag": "note",
                "elements": [
                    {
                        "tag": "plain_text",
                        "content": "证据缺口: " + ", ".join(publication.missing_facets),
                    }
                ],
            }
        )
    return QACard(
        idempotency_key=(f"qa-card:{publication.task_id}:{publication.publication_id}"),
        payload={
            "schema": "2.0",
            "header": {"title": {"tag": "plain_text", "content": _title(publication.outcome)}},
            "body": {"elements": elements},
        },
    )
