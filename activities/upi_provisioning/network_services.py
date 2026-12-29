"""The two APIs of the hub that hold a cluster's network: DNS Record Manager and DHCP Scope Manager.

httpx, a client per call, Bearer token, plain parameters (CLAUDE.md §1). Both answer the
same way, so one `_call` classifies: 401/403 the token (permanent), 400/404/422 the request
(permanent), anything else (5xx, a 409 of a race, a timeout) retried.

  PUT  /api/v1/records/{name}   every record at the name ends up exactly as sent.
  GET  /api/v1/scopes/{network} 404 is an answer: there is none.
  POST, PUT on the same path    create it, replace it.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import httpx

from shared.exceptions import (
    DhcpApiAuthError,
    DhcpApiError,
    DhcpScopeInvalidError,
    DnsApiAuthError,
    DnsApiError,
    DnsRecordRejectedError,
    OrchestratorError,
)

# Both drive a Windows server. The DHCP one chains PowerShell commands of up to 60 s each.
# Under the workflow's timeouts: three DNS calls in 3 min, three DHCP calls in 10.
DNS_TIMEOUT_SECONDS = 45.0
DHCP_TIMEOUT_SECONDS = 150.0
# The internal CA is not in the image: off, as for every internal service here.
_TLS_VERIFY = False
_MAX_DETAIL_CHARS = 500


@dataclass(frozen=True)
class Service:
    """One API and its token; `token_at` says where the token is kept, for the error."""

    url: str
    token: str = field(repr=False)
    token_at: str


@dataclass(frozen=True)
class _Errors:
    auth: type[OrchestratorError]
    rejected: type[OrchestratorError]
    transient: type[OrchestratorError]


_DNS = _Errors(DnsApiAuthError, DnsRecordRejectedError, DnsApiError)
_DHCP = _Errors(DhcpApiAuthError, DhcpScopeInvalidError, DhcpApiError)


async def _call(service: Service, errors: _Errors, timeout: float, method: str, path: str,
                body: dict[str, Any] | None = None) -> httpx.Response:
    what = f"{method} {service.url.rstrip('/')}{path}"
    try:
        async with httpx.AsyncClient(base_url=service.url.rstrip("/"), timeout=timeout, verify=_TLS_VERIFY) as client:
            response = await client.request(method, path, json=body, headers={"Authorization": f"Bearer {service.token}"})
    except httpx.HTTPError as err:
        raise errors.transient(f"{what} failed: {type(err).__name__}: {str(err)[:_MAX_DETAIL_CHARS]}") from err
    status, detail = response.status_code, response.text[:_MAX_DETAIL_CHARS]
    if response.is_success or (method == "GET" and status == 404):
        return response
    if status in (401, 403):
        raise errors.auth(f"{what} refused the token ({status}), {service.token_at}: {detail}")
    if status in (400, 404, 422):
        raise errors.rejected(f"{what} refused the request ({status}): {detail}")
    raise errors.transient(f"{what} answered {status}: {detail}")


async def put_records(dns: Service, name: str, records: list[dict[str, Any]]) -> None:
    await _call(dns, _DNS, DNS_TIMEOUT_SECONDS, "PUT", f"/api/v1/records/{name}", {"records": records})


async def read_scope(dhcp: Service, network: str) -> dict[str, Any] | None:
    response = await _call(dhcp, _DHCP, DHCP_TIMEOUT_SECONDS, "GET", f"/api/v1/scopes/{network}")
    if response.status_code == 404:
        return None
    try:
        scope = response.json()
    except ValueError:
        scope = None
    if not isinstance(scope, dict) or not scope.get("startRange") or not scope.get("endRange"):
        raise DhcpApiError(f"scope {network} is not what the DHCP API documents: {response.text[:_MAX_DETAIL_CHARS]}")
    return scope


async def create_scope(dhcp: Service, network: str, body: dict[str, Any]) -> None:
    await _call(dhcp, _DHCP, DHCP_TIMEOUT_SECONDS, "POST", f"/api/v1/scopes/{network}", body)


async def replace_scope(dhcp: Service, network: str, body: dict[str, Any]) -> None:
    await _call(dhcp, _DHCP, DHCP_TIMEOUT_SECONDS, "PUT", f"/api/v1/scopes/{network}", body)
