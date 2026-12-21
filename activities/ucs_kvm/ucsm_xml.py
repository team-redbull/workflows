"""A domain's UCS Manager over its XML API (`POST https://<ucsm>/nuova`) — async httpx.

What the KVM flow needs from UCS Manager, each call as the ucs-iso-boot tool
made it live (v0.3.0) on a C220 M5: the service profile's pooled out-of-band
address (where the CIMC's KVM listens), the server's serial and power state, KVM compute
tokens (`aaaGetNComputeAuthTokenByDn`, what the UCSM UI mints to launch a KVM)
and a HARD power cycle — never a graceful one: `cycle-immediate` asks the OS
over ACPI and waits forever on a wedged one.

Plain parameters, no settings, no Temporal (CLAUDE.md §1). One AsyncClient per
session (AC001). TLS is not verified: a fabric interconnect serves a
self-signed certificate (the estate's trade, as for the BMCs). NO TOKEN OR
PASSWORD ever enters an error, a log line or a return value but the token
list itself, which only the browser launch URL consumes.
"""

from __future__ import annotations

import asyncio
import time
import urllib.parse
import xml.etree.ElementTree as ET
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

import httpx

from shared.exceptions import UcsAuthError, UcsError, UcsRequestRejectedError

TIMEOUT = httpx.Timeout(30.0, connect=10.0)
VERIFY_TLS = False
# UCS Manager expires a session cookie after its refresh period (600 s by
# default); a longer session (the power cycle's watch) logs in afresh first.
_REFRESH_AFTER = 300.0

POWER_HARD_RESET = "hard-reset-immediate"
POWER_OFF = "admin-down"  # UCS Manager's power-off ("off" is not a value)
POWER_ON = "admin-up"
_RESET_SEEN_WITHIN = 90.0
_OFF_WITHIN = 180.0
_ON_WITHIN = 600.0


def xml_attr(value: str) -> str:
    return value.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace('"', "&quot;")


@dataclass(frozen=True)
class ServerUnit:
    dn: str
    serial: str
    model: str
    oper_power: str
    fsm_descr: str


@dataclass(frozen=True)
class PowerCycle:
    seconds: int
    escalated: bool
    power: str


class UcsmSession:
    """One logged-in UCS Manager session; `async with` logs in and out."""

    def __init__(self, host: str, username: str, password: str,
                 clock: Callable[[], float] = time.monotonic) -> None:
        self.host = host
        self._username = username
        self._password = password
        self._clock = clock
        self._client: httpx.AsyncClient | None = None
        self._cookie = ""
        self._since = 0.0

    async def __aenter__(self) -> UcsmSession:
        self._client = httpx.AsyncClient(base_url=f"https://{self.host}", timeout=TIMEOUT, verify=VERIFY_TLS)
        try:
            await self._login()
        except BaseException:
            await self._client.aclose()
            raise
        return self

    async def __aexit__(self, *exc: object) -> None:
        try:
            await self._logout()
        finally:
            if self._client is not None:
                await self._client.aclose()

    async def _post(self, body: str, what: str) -> ET.Element:
        assert self._client is not None
        try:
            resp = await self._client.post("/nuova", content=body, headers={"Content-Type": "text/xml"})
        except httpx.HTTPError as exc:
            raise UcsError(f"UCS Manager {self.host} unreachable for {what}: {type(exc).__name__}") from None
        if not resp.is_success:
            raise UcsError(f"UCS Manager {self.host} answered {resp.status_code} to {what}")
        try:
            return ET.fromstring(resp.content)
        except ET.ParseError:
            raise UcsError(f"UCS Manager {self.host} answered {what} with something that is not XML") from None

    async def _login(self) -> None:
        answer = await self._post(
            f'<aaaLogin inName="{xml_attr(self._username)}" inPassword="{xml_attr(self._password)}"/>', "the login"
        )
        cookie = answer.get("outCookie") or ""
        if not cookie:
            raise UcsAuthError(
                f"UCS Manager {self.host} refused the login of {self._username!r} "
                f"(errorCode={answer.get('errorCode')}: {str(answer.get('errorDescr'))[:200]})"
            )
        self._cookie = cookie
        self._since = self._clock()

    async def _logout(self) -> None:
        if not self._cookie:
            return
        cookie, self._cookie = self._cookie, ""
        try:
            await self._post(f'<aaaLogout inCookie="{xml_attr(cookie)}"/>', "the logout")
        except (UcsError, UcsAuthError):
            pass  # an unclosed session times out on UCS Manager's side

    async def call(self, method: str, attributes: str = "", inner: str = "") -> ET.Element:
        """One XML API method with the session cookie; its error code raised as UcsRequestRejectedError."""
        if self._clock() - self._since > _REFRESH_AFTER:
            await self._logout()
            await self._login()
        body = (
            f'<{method} cookie="{xml_attr(self._cookie)}" {attributes}>{inner}</{method}>'
            if inner
            else f'<{method} cookie="{xml_attr(self._cookie)}" {attributes}/>'
        )
        answer = await self._post(body, method)
        if answer.get("errorCode"):
            raise UcsRequestRejectedError(
                f"UCS Manager {self.host} refused {method}: errorCode={answer.get('errorCode')} "
                f"{str(answer.get('errorDescr'))[:200]}"
            )
        return answer

    async def resolve_dn(self, dn: str, hierarchical: bool = False) -> ET.Element | None:
        answer = await self.call(
            "configResolveDn", f'dn="{xml_attr(dn)}" inHierarchical="{"true" if hierarchical else "false"}"'
        )
        out = answer.find("outConfig")
        return out[0] if out is not None and len(out) else None


async def pooled_kvm_ip(session: UcsmSession, sp_dn: str) -> str:
    """The service profile's pooled out-of-band address (its KVM IP pool's), or ""."""
    profile = await session.resolve_dn(sp_dn, hierarchical=True)
    if profile is None:
        return ""
    for pooled in profile.iter("vnicIpV4PooledAddr"):
        addr = pooled.get("addr") or ""
        if addr and addr != "0.0.0.0":
            return addr
    return ""


async def server_unit(session: UcsmSession, server_dn: str) -> ServerUnit | None:
    unit = await session.resolve_dn(server_dn)
    if unit is None:
        return None
    return ServerUnit(
        dn=server_dn,
        serial=unit.get("serial") or "",
        model=unit.get("model") or "",
        oper_power=unit.get("operPower") or "",
        fsm_descr=(unit.get("fsmDescr") or "").strip(),
    )


async def kvm_tokens(session: UcsmSession, server_dn: str, count: int = 4) -> tuple[str, list[str]]:
    """(`__computeToken__` user, tokens) for one KVM launch: [0] video, [1] the page's
    XML session, [2] virtual media, [3] SOL — the UCSM UI's own set."""
    answer = await session.call(
        "aaaGetNComputeAuthTokenByDn", f'inDn="{xml_attr(server_dn)}" inNumberOf="{count}"'
    )
    user = answer.get("outUser") or ""
    tokens = [t for t in (answer.get("outTokens") or "").split(",") if t]
    if not user or not tokens:
        raise UcsRequestRejectedError(f"UCS Manager {session.host} minted no KVM token for {server_dn}")
    return user, tokens[:count]


def kvm_page_url(fi_web_host: str, kvm_ip: str, kvm_port: int, user: str, tokens: list[str], server_dn: str) -> str:
    """The HTML5 KVM launch URL the browser opens. IT CARRIES THE TOKENS: never log it.

    `kvmIpAddr`/`kvmPort` point straight at the CIMC's out-of-band KVM service
    (nothing between the browser and the CIMC). The DN is NOT percent-encoded:
    kvm.html splits its query on `=` and never decodes it, so `sys%2Frack-unit-1`
    would reach the FI literally and mint empty tokens.
    """
    query = {
        "kvmIpAddr": kvm_ip,
        "kvmPort": str(kvm_port),
        "centraleUser": user, "centralePassword": tokens[min(1, len(tokens) - 1)],
        "kvmUser": user, "kvmPassword": tokens[0],
        "vmUser": user, "vmPassword": tokens[min(2, len(tokens) - 1)],
        "solUser": user, "solPassword": tokens[min(3, len(tokens) - 1)],
        "kvmPnDn": server_dn, "dn": server_dn, "kvmDn": server_dn,
    }
    return f"https://{fi_web_host}/app/ucsm/kvm.html?{urllib.parse.urlencode(query, safe='/')}"


def server_class(server_dn: str) -> str:
    """The UCS Manager class of a server by its DN: a blade or a rack unit.

    A rack unit is what the tool verified live; a blade takes the same calls on
    `computeBlade` (the same `adminPower` values, the same KVM page), which no
    one has run yet.
    """
    return "computeBlade" if "/blade-" in server_dn else "computeRackUnit"


async def mgmt_kvm_ip(session: UcsmSession, server_dn: str) -> str:
    """The server's own out-of-band address (its CIMC's `mgmt/if-1` extIp), or "".

    Where UCS Manager puts the KVM address when the service profile has none
    pooled: on the physical server, from the domain's ext-mgmt pool.
    """
    interface = await session.resolve_dn(f"{server_dn}/mgmt/if-1")
    addr = (interface.get("extIp") or "") if interface is not None else ""
    return addr if addr and addr != "0.0.0.0" else ""


async def _set_admin_power(session: UcsmSession, server_dn: str, value: str) -> None:
    dn = xml_attr(server_dn)
    cls = server_class(server_dn)
    await session.call(
        "configConfMos",
        'inHierarchical="false"',
        f'<inConfigs><pair key="{dn}"><{cls} adminPower="{value}" dn="{dn}" status="modified"/>'
        "</pair></inConfigs>",
    )


async def hard_power_cycle(
    session: UcsmSession,
    server_dn: str,
    *,
    on_reset_sent: Callable[[], None],
    on_poll: Callable[[str], None],
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> PowerCycle:
    """HARD reset; off then on when the reset is ignored for 90 s; then wait for on and idle.

    `on_reset_sent` runs the moment UCS Manager accepted the reset — the caller
    records that the server is now booting. `on_poll` runs on every poll (the
    caller heartbeats).
    """
    started = clock()

    async def read() -> ServerUnit:
        unit = await server_unit(session, server_dn)
        if unit is None:
            raise UcsRequestRejectedError(f"UCS Manager {session.host} has no {server_dn}")
        on_poll(f"power {unit.oper_power}{f', {unit.fsm_descr}' if unit.fsm_descr else ''}")
        return unit

    await _set_admin_power(session, server_dn, POWER_HARD_RESET)
    on_reset_sent()
    seen = False
    deadline = clock() + _RESET_SEEN_WITHIN
    while clock() < deadline:
        unit = await read()
        if unit.oper_power == "off" or unit.fsm_descr:
            seen = True
            break
        await sleep(5)
    if not seen:
        await _set_admin_power(session, server_dn, POWER_OFF)
        deadline = clock() + _OFF_WITHIN
        while (await read()).oper_power != "off":
            if clock() >= deadline:
                raise UcsRequestRejectedError(
                    f"{server_dn} ignored a hard reset and did not power off within {int(_OFF_WITHIN)} s "
                    "of admin-down: a hardware-level problem, look at the CIMC"
                )
            await sleep(5)
        await _set_admin_power(session, server_dn, POWER_ON)
    deadline = clock() + _ON_WITHIN
    unit = await read()
    while not (unit.oper_power == "on" and not unit.fsm_descr) and clock() < deadline:
        await sleep(10)
        unit = await read()
    return PowerCycle(seconds=int(clock() - started), escalated=not seen, power=unit.oper_power)
