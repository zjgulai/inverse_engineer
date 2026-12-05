from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from urllib.parse import quote_plus

from app.connectors.contracts import (
    ArtifactState,
    ConnectorKind,
    DiscoveredSource,
    DiscoveryRequest,
    RawArtifact,
    RevisionCursor,
    SourceRef,
    SourceTier,
    require_resolved_source,
)
from app.connectors.errors import (
    ConnectorFailureCode,
    connector_failure_error,
    malformed_connector_response,
)
from app.connectors.http_policy import ExternalConnectorHTTPPolicy
from app.identity.contracts import AccessContext

_SEC_BASE_URL = "https://data.sec.gov"
_SEC_SUBMISSIONS_PATH = "/submissions/CIK"


def _normalize_cik(raw: str) -> str | None:
    value = raw.strip().casefold()
    if value.startswith("sec:"):
        value = value[4:]
    if value.startswith("cik:"):
        value = value[4:]
    value = value.replace("-", "")
    if not value.isdigit() or len(value) == 0:
        return None
    return value.zfill(10)[-10:]


def _as_str_list(value: object) -> list[str]:
    if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
        raise malformed_connector_response(ConnectorKind.OFFICIAL_FILING)
    return value


def _to_url(cik: str, accession_no: str, primary_document: str | None) -> str:
    normalized_accession = accession_no.replace("-", "")
    if not primary_document:
        return f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{normalized_accession}/{cik}-index.html"
    return (
        f"https://www.sec.gov/Archives/edgar/data/"
        f"{int(cik)}/{normalized_accession}/{quote_plus(primary_document)}"
    )


def _parse_date(raw: str | None) -> datetime | None:
    if raw is None:
        return None
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed


def _make_revision(*parts: object) -> str:
    payload = json.dumps(
        {"parts": [str(part) for part in parts if part is not None]},
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


class OfficialFilingConnector:
    kind = ConnectorKind.OFFICIAL_FILING

    def __init__(
        self,
        *,
        policy: ExternalConnectorHTTPPolicy,
        max_records: int = 20,
    ) -> None:
        if max_records < 1:
            raise ValueError("max_records must be positive")
        self._policy = policy
        self._max_records = max_records

    async def discover(self, request: DiscoveryRequest) -> list[DiscoveredSource]:
        if self.kind not in request.connector_names or not request.approved_root_external_ids:
            return []
        query = request.query.casefold()
        discovered: list[DiscoveredSource] = []
        for raw_root in request.approved_root_external_ids:
            if len(discovered) >= request.limit:
                break
            cik = _normalize_cik(raw_root)
            if cik is None:
                continue
            submissions = await self._fetch_submissions(cik)
            recent = self._recent_rows(submissions)
            for filing in recent[: self._max_records]:
                if len(discovered) >= request.limit:
                    break
                if not self._matches_query(query, filing):
                    continue
                accession_no = filing.get("accession")
                if not isinstance(accession_no, str) or not accession_no:
                    continue
                discovered.append(
                    DiscoveredSource(
                        tenant_key=request.access.tenant_key,
                        external_id=f"{cik}:{accession_no}",
                        connector_name=self.kind,
                        source_locator=_to_url(
                            cik,
                            accession_no,
                            filing.get("primary_document"),
                        ),
                        source_tier=SourceTier.T2,
                        resource_external_id=f"sec:{cik}:{accession_no}",
                        root_external_id=f"sec:{cik}",
                    )
                )
        return discovered

    async def fetch(self, source: SourceRef, access: AccessContext) -> RawArtifact:
        source = require_resolved_source(source)
        if source.connector_name is not self.kind:
            raise connector_failure_error(
                self.kind,
                ConnectorFailureCode.MALFORMED_RESPONSE,
                source.source_locator,
            )
        if source.tenant_key != access.tenant_key:
            raise connector_failure_error(
                self.kind,
                ConnectorFailureCode.FORBIDDEN,
                source.source_locator,
            )
        cik, accession = self._parse_source_external_id(source.external_id)
        submissions = await self._fetch_submissions(cik)
        filing = self._find_filing(submissions, accession)
        if filing is None:
            raise connector_failure_error(
                self.kind,
                ConnectorFailureCode.NOT_FOUND,
                source.source_locator,
            )

        body_payload = {
            "cik": cik,
            "accession_number": accession,
            "filing": filing,
        }
        body = json.dumps(
            body_payload,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        source_hash = hashlib.sha256(body).hexdigest()
        native_revision = _make_revision(
            accession,
            filing.get("filed_at"),
            filing.get("primary_document"),
        )
        modified_at = _parse_date(filing.get("filed_at"))
        return RawArtifact(
            source=source.model_copy(
                update={
                    "source_locator": _to_url(
                        cik,
                        accession,
                        filing.get("primary_document"),
                    )
                }
            ),
            state=ArtifactState.ACTIVE,
            revision=RevisionCursor(
                native_revision=native_revision,
                modified_at=modified_at,
                content_sha256=source_hash,
            ),
            media_type="application/json",
            body=body,
            captured_at=datetime.now(UTC),
            event_time=_parse_date(filing.get("filed_at")),
            source_hash=source_hash,
        )

    async def refresh(self, source: SourceRef, access: AccessContext) -> RawArtifact:
        return await self.fetch(source, access)

    def _parse_source_external_id(self, external_id: str) -> tuple[str, str]:
        parts = external_id.split(":", maxsplit=1)
        if len(parts) != 2:
            raise connector_failure_error(
                self.kind,
                ConnectorFailureCode.MALFORMED_RESPONSE,
                external_id,
            )
        cik = _normalize_cik(parts[0])
        if cik is None:
            raise connector_failure_error(
                self.kind,
                ConnectorFailureCode.MALFORMED_RESPONSE,
                external_id,
            )
        accession = parts[1].strip()
        if not accession:
            raise connector_failure_error(
                self.kind,
                ConnectorFailureCode.MALFORMED_RESPONSE,
                external_id,
            )
        return cik, accession

    async def _fetch_submissions(self, cik: str) -> dict[str, object]:
        url = f"{_SEC_BASE_URL}{_SEC_SUBMISSIONS_PATH}{cik}.json"
        result = await self._policy.fetch(url, expected_content_types=("application/json",))
        try:
            parsed = json.loads(result.body.decode("utf-8"))
        except json.JSONDecodeError as exc:
            raise malformed_connector_response(self.kind, url) from exc
        if not isinstance(parsed, dict):
            raise malformed_connector_response(self.kind, url)
        return parsed

    def _recent_rows(self, payload: dict[str, object]) -> list[dict[str, str | None]]:
        filings = payload.get("filings")
        if not isinstance(filings, dict):
            raise malformed_connector_response(self.kind, _SEC_BASE_URL)
        recent = filings.get("recent")
        if not isinstance(recent, dict):
            raise malformed_connector_response(self.kind, _SEC_BASE_URL)
        accessions = _as_str_list(recent.get("accessionNumber"))
        forms = _as_str_list(recent.get("form"))
        filing_dates = _as_str_list(recent.get("filingDate"))
        documents = _as_str_list(recent.get("primaryDocument"))
        rows: list[dict[str, str | None]] = []
        max_rows = min(
            len(accessions),
            len(forms),
            len(filing_dates),
            len(documents),
        )
        for index in range(max_rows):
            rows.append(
                {
                    "accession": accessions[index],
                    "form": forms[index],
                    "filed_at": filing_dates[index],
                    "primary_document": documents[index],
                }
            )
        return rows

    def _find_filing(
        self,
        payload: dict[str, object],
        accession: str,
    ) -> dict[str, str | None] | None:
        for filing in self._recent_rows(payload):
            if filing["accession"] == accession:
                return filing
        return None

    def _matches_query(self, query: str, filing: dict[str, str | None]) -> bool:
        if query == "*":
            return True
        haystack = " ".join(
            value.lower() for value in filing.values() if isinstance(value, str)
        )
        return query in haystack
