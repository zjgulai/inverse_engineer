from __future__ import annotations

import asyncio
import socket
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from ipaddress import ip_address
from urllib.parse import urljoin

import httpx

from app.connectors.contracts import ConnectorKind
from app.connectors.errors import ConnectorError, ConnectorFailureCode, connector_failure_error

type HostResolver = Callable[[str], list[tuple]]
type Sleep = Callable[[float], Awaitable[None]]


_REDIRECT_CODES = {301, 302, 303, 307, 308}
_SUPPORTED_SCHEMES = {"http", "https"}
_DEFAULT_ALLOWED_CONTENT_TYPES = ("text/html", "application/xhtml+xml")


@dataclass(frozen=True)
class HttpPolicyResult:
    final_url: str
    status_code: int
    body: bytes
    headers: dict[str, str]
    etag: str | None
    content_type: str
    not_modified: bool = False


def _lower_text(value: str | None) -> str:
    return (value or "").lower()


def _parse_content_type(raw: str | None) -> str:
    return _lower_text(raw).split(";", maxsplit=1)[0].strip()


def _parse_retry_after(raw: str | None, now: datetime) -> float:
    if raw is None:
        return 0.0
    value = raw.strip()
    if not value:
        return 0.0
    try:
        seconds = float(_lower_text(value))
        return max(0.0, seconds)
    except ValueError:
        pass
    try:
        parsed = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return 0.0
    if parsed is None:
        return 0.0
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    delay = (parsed - now).total_seconds()
    return max(0.0, delay)


def _default_resolver(hostname: str) -> list[tuple]:
    return socket.getaddrinfo(hostname, None)


def _is_public_host(addr_text: str) -> bool:
    address = ip_address(addr_text)
    return (
        address.is_global
        and not address.is_private
        and not address.is_loopback
        and not address.is_unspecified
        and not address.is_reserved
        and not address.is_multicast
        and not address.is_link_local
    )


def _resolve_public_hosts(hostname: str, resolver: HostResolver) -> set[str]:
    try:
        infos = resolver(hostname)
    except Exception as exc:
        raise connector_failure_error(
            ConnectorKind.WEB_PAGE,
            ConnectorFailureCode.SOURCE_UNAVAILABLE,
            hostname,
        ) from exc

    addresses: set[str] = set()
    for entry in infos:
        try:
            raw = entry[4][0]
        except Exception:
            continue
        if isinstance(raw, str):
            addresses.add(raw)

    public = {address for address in addresses if _is_public_host(address)}
    if not public:
        raise connector_failure_error(
            ConnectorKind.WEB_PAGE,
            ConnectorFailureCode.FORBIDDEN,
            hostname,
        )
    return public


def _parse_robots_disallow(body: str, user_agent: str) -> tuple[str, ...]:
    parsed_agent = _lower_text(user_agent)
    active_agent = False
    disallow: set[str] = set()

    for raw_line in _lower_text(body).splitlines():
        line = raw_line.split("#", maxsplit=1)[0].strip()
        if not line:
            continue
        field, sep, value = line.partition(":")
        if not sep:
            continue
        field = field.strip()
        value = value.strip()

        if field == "user-agent":
            active_agent = value == "*" or value == parsed_agent
            continue
        if field == "disallow" and active_agent and value.startswith("/"):
            if value == "/":
                disallow.add("/")
            else:
                disallow.add(value.rstrip("/"))

    return tuple(sorted(disallow))


class ExternalConnectorHTTPPolicy:
    """Shared HTTP read policy for all external connectors."""

    def __init__(
        self,
        *,
        client: httpx.AsyncClient,
        connector_name: ConnectorKind,
        approved_hosts: frozenset[str],
        allowed_content_types: tuple[str, ...] = _DEFAULT_ALLOWED_CONTENT_TYPES,
        allowed_schemes: frozenset[str] = frozenset(_SUPPORTED_SCHEMES),
        max_body_bytes: int = 8_000_000,
        max_redirects: int = 8,
        max_attempts: int = 3,
        retry_base_seconds: float = 1.0,
        connect_timeout_seconds: float = 3.0,
        read_timeout_seconds: float = 5.0,
        robots_user_agent: str = "gtm-research-agent",
        rate_limit_rps: float | None = None,
        resolver: HostResolver = _default_resolver,
        sleep: Sleep = asyncio.sleep,
    ) -> None:
        if not approved_hosts:
            raise ValueError("approved_hosts cannot be empty")
        if max_body_bytes <= 0:
            raise ValueError("max_body_bytes must be positive")
        if max_redirects < 0:
            raise ValueError("max_redirects must be non-negative")
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least one")
        if retry_base_seconds <= 0:
            raise ValueError("retry_base_seconds must be positive")
        if connect_timeout_seconds <= 0 or read_timeout_seconds <= 0:
            raise ValueError("timeouts must be positive")
        if not allowed_schemes:
            raise ValueError("allowed_schemes cannot be empty")

        self._client = client
        self._connector_name = connector_name
        self._approved_hosts = frozenset(host.casefold() for host in approved_hosts)
        self._allowed_content_types = allowed_content_types
        self._allowed_schemes = {scheme.casefold() for scheme in allowed_schemes}
        self._max_body_bytes = max_body_bytes
        self._max_redirects = max_redirects
        self._max_attempts = max_attempts
        self._retry_base_seconds = retry_base_seconds
        self._resolver = resolver
        self._sleep = sleep
        self._robots_user_agent = robots_user_agent
        self._rate_limit_rps = rate_limit_rps
        self._next_request_at: datetime | None = None
        self._timeout = httpx.Timeout(
            connect=connect_timeout_seconds,
            read=read_timeout_seconds,
            write=connect_timeout_seconds,
            pool=connect_timeout_seconds,
        )
        self._robot_disallow: dict[str, tuple[str, ...]] = {}

    async def fetch(
        self,
        url: str,
        *,
        if_none_match: str | None = None,
        expected_content_types: tuple[str, ...] | None = None,
    ) -> HttpPolicyResult:
        return await self._fetch_with_retries(
            url=url,
            if_none_match=if_none_match,
            expected_content_types=(
                expected_content_types
                if expected_content_types is not None
                else self._allowed_content_types
            ),
        )

    async def _fetch_with_retries(
        self,
        *,
        url: str,
        if_none_match: str | None,
        expected_content_types: tuple[str, ...],
    ) -> HttpPolicyResult:
        for attempt in range(1, self._max_attempts + 1):
            try:
                return await self._fetch_once(
                    url,
                    if_none_match=if_none_match,
                    expected_content_types=expected_content_types,
                )
            except ConnectorError as exc:
                if (
                    not exc.failure.retryable
                    or attempt >= self._max_attempts
                ):
                    raise
                await self._sleep(self._retry_base_seconds * 2 ** (attempt - 1))

        raise AssertionError("unreachable")

    async def _fetch_once(
        self,
        url: str,
        *,
        if_none_match: str | None,
        expected_content_types: tuple[str, ...],
    ) -> HttpPolicyResult:
        headers = {"User-Agent": self._robots_user_agent}
        if if_none_match is not None:
            headers["If-None-Match"] = if_none_match

        current = url
        seen: set[str] = set()

        for step in range(self._max_redirects + 1):
            await self._wait_for_rate_limit()
            parsed = self._validate_request_url(current)
            if not await self._is_allowed_by_robots(parsed):
                raise connector_failure_error(
                    self._connector_name,
                    ConnectorFailureCode.FORBIDDEN,
                    current,
                )
            response = await self._request_once(current, headers=headers)

            if response.status_code == 304 and if_none_match is not None:
                return HttpPolicyResult(
                    final_url=current,
                    status_code=304,
                    body=b"",
                    headers=dict(response.headers),
                    etag=response.headers.get("etag"),
                    content_type=_parse_content_type(response.headers.get("content-type")),
                    not_modified=True,
                )

            if response.status_code in _REDIRECT_CODES:
                if step >= self._max_redirects:
                    raise connector_failure_error(
                        self._connector_name,
                        ConnectorFailureCode.MALFORMED_RESPONSE,
                        current,
                    )
                location = response.headers.get("location")
                if location is None:
                    raise connector_failure_error(
                        self._connector_name,
                        ConnectorFailureCode.MALFORMED_RESPONSE,
                        current,
                    )
                next_url = str(urljoin(str(parsed), location))
                if next_url in seen:
                    raise connector_failure_error(
                        self._connector_name,
                        ConnectorFailureCode.MALFORMED_RESPONSE,
                        current,
                    )
                seen.add(current)
                current = next_url
                continue

            if response.status_code == 404:
                raise connector_failure_error(
                    self._connector_name,
                    ConnectorFailureCode.NOT_FOUND,
                    current,
                )
            if response.status_code == 429:
                retry_after = response.headers.get("retry-after")
                wait_seconds = _parse_retry_after(retry_after, datetime.now(UTC))
                if wait_seconds > 0:
                    await self._sleep(wait_seconds)
                raise connector_failure_error(
                    self._connector_name,
                    ConnectorFailureCode.RATE_LIMITED,
                    current,
                )
            if response.status_code >= 500 or response.status_code == 403:
                raise connector_failure_error(
                    self._connector_name,
                    (
                        ConnectorFailureCode.SOURCE_UNAVAILABLE
                        if response.status_code != 403
                        else ConnectorFailureCode.FORBIDDEN
                    ),
                    current,
                )
            if response.status_code >= 400:
                raise connector_failure_error(
                    self._connector_name,
                    ConnectorFailureCode.MALFORMED_RESPONSE,
                    current,
                )

            body = response.content
            if len(body) > self._max_body_bytes:
                raise connector_failure_error(
                    self._connector_name,
                    ConnectorFailureCode.SOURCE_UNAVAILABLE,
                    current,
                )

            content_type = _parse_content_type(response.headers.get("content-type"))
            if not any(
                content_type == expected or content_type.startswith(f"{expected}/")
                for expected in expected_content_types
            ):
                raise connector_failure_error(
                    self._connector_name,
                    ConnectorFailureCode.MALFORMED_RESPONSE,
                    current,
                )
            return HttpPolicyResult(
                final_url=str(response.url),
                status_code=response.status_code,
                body=body,
                headers=dict(response.headers),
                etag=response.headers.get("etag"),
                content_type=content_type,
            )

        raise connector_failure_error(
            self._connector_name,
            ConnectorFailureCode.MALFORMED_RESPONSE,
            url,
        )

    async def _request_once(self, url: str, *, headers: dict[str, str]) -> httpx.Response:
        try:
            return await self._client.get(
                url,
                headers=headers,
                follow_redirects=False,
                timeout=self._timeout,
            )
        except httpx.TimeoutException as exc:
            raise connector_failure_error(
                self._connector_name,
                ConnectorFailureCode.TIMEOUT,
                url,
            ) from exc
        except httpx.RequestError as exc:
            raise connector_failure_error(
                self._connector_name,
                ConnectorFailureCode.SOURCE_UNAVAILABLE,
                url,
            ) from exc

    async def _is_allowed_by_robots(self, parsed: httpx.URL) -> bool:
        host = parsed.host
        if host is None:
            return False
        host_key = host.casefold()
        disallowed = self._robot_disallow.get(host_key)
        if disallowed is None:
            robots_host = host
            if parsed.port is not None:
                robots_host = f"{host}:{parsed.port}"
            robots_url = f"{parsed.scheme}://{robots_host}/robots.txt"
            response = await self._request_once(
                robots_url,
                headers={"User-Agent": self._robots_user_agent},
            )
            if response.status_code == 200:
                disallowed = _parse_robots_disallow(
                    response.text,
                    self._robots_user_agent,
                )
            elif response.status_code == 404:
                disallowed = ()
            elif response.status_code in _REDIRECT_CODES:
                location = response.headers.get("location")
                if location is None:
                    raise connector_failure_error(
                        self._connector_name,
                        ConnectorFailureCode.MALFORMED_RESPONSE,
                        str(parsed),
                    )
                robots_url = str(urljoin(robots_url, location))
                return await self._is_allowed_by_robots(httpx.URL(robots_url))
            else:
                raise connector_failure_error(
                    self._connector_name,
                    ConnectorFailureCode.SOURCE_UNAVAILABLE,
                    str(parsed),
                )
            self._robot_disallow[host_key] = disallowed

        path = parsed.path if parsed.path else "/"
        if not path.startswith("/"):
            path = f"/{path}"
        return not any(path.startswith(pattern) for pattern in disallowed)

    async def _wait_for_rate_limit(self) -> None:
        if self._rate_limit_rps is None or self._rate_limit_rps <= 0:
            return
        now = datetime.now(UTC)
        if self._next_request_at is not None and self._next_request_at > now:
            delta = self._next_request_at - now
            await self._sleep(delta.total_seconds())
        interval = 1 / self._rate_limit_rps
        self._next_request_at = datetime.now(UTC) + timedelta(seconds=interval)

    def _validate_request_url(self, raw: str) -> httpx.URL:
        parsed = httpx.URL(raw)
        scheme = parsed.scheme.casefold()
        host = parsed.host
        if not scheme or host is None:
            raise connector_failure_error(
                self._connector_name,
                ConnectorFailureCode.MALFORMED_RESPONSE,
                raw,
            )
        host_key = host.casefold()
        if scheme not in self._allowed_schemes:
            raise connector_failure_error(
                self._connector_name,
                ConnectorFailureCode.FORBIDDEN,
                raw,
            )
        if host_key not in self._approved_hosts:
            raise connector_failure_error(
                self._connector_name,
                ConnectorFailureCode.FORBIDDEN,
                raw,
            )
        _resolve_public_hosts(host, self._resolver)
        return parsed
