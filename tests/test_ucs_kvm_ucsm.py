"""The UCS path's UCS Manager XML client (upi_server/ucs_kvm/) and its boot watch — respx and plain values.

`FakeUcsm` answers `POST /nuova` by method, from a rack unit whose power
follows what was asked of it, so the hard power cycle's two paths (a reset UCS
Manager carries out; one it ignores, escalated to off and on) run for real on
a hand-moved clock.
"""

from __future__ import annotations

import re
import urllib.parse
from dataclasses import dataclass, field

import httpx
import pytest
import respx

from activities.upi_server.ucs_kvm import ucsm_xml
from activities.upi_server.ucs_kvm.boot_watch import BootWatchRules, ReadTelemetry, boot_state
from shared.exceptions import UcsAuthError, UcsRequestRejectedError

HOST = "ucsm.test"
RACK = "sys/rack-unit-7"
SP_DN = "org-root/ls-ocp-c220-five-07"


@dataclass
class FakeUcsm:
    """UCS Manager as far as the KVM flow asks it."""

    login_ok: bool = True
    ignores_reset: bool = False
    power: str = "on"
    fsm: str = ""
    methods: list[str] = field(default_factory=list)
    power_writes: list[str] = field(default_factory=list)
    logins: int = 0

    def handle(self, request: httpx.Request) -> httpx.Response:
        body = request.content.decode()
        method = re.match(r"<(\w+)", body).group(1)
        self.methods.append(method)
        if method == "aaaLogin":
            self.logins += 1
            if not self.login_ok:
                return self._xml('<aaaLogin response="yes" errorCode="551" errorDescr="Authorization required"/>')
            return self._xml(f'<aaaLogin response="yes" outCookie="cookie-{self.logins}" outRefreshPeriod="600"/>')
        if method == "aaaLogout":
            return self._xml('<aaaLogout response="yes" outStatus="success"/>')
        if method == "configResolveDn":
            dn = re.search(r'dn="([^"]+)"', body).group(1)
            if dn == SP_DN:
                return self._xml(
                    f'<configResolveDn dn="{SP_DN}" response="yes"><outConfig><lsServer dn="{SP_DN}">'
                    '<vnicIpV4PooledAddr addr="0.0.0.0"/><vnicIpV4PooledAddr addr="10.9.0.77"/>'
                    "</lsServer></outConfig></configResolveDn>"
                )
            if dn == RACK:
                return self._xml(
                    f'<configResolveDn dn="{RACK}" response="yes"><outConfig><computeRackUnit dn="{RACK}" '
                    f'serial="WZP2345ABCD" model="UCSC-C220-M5SX" operPower="{self.power}" operState="ok" '
                    f'fsmDescr="{self.fsm}"/></outConfig></configResolveDn>'
                )
            return self._xml(f'<configResolveDn dn="{dn}" response="yes"><outConfig/></configResolveDn>')
        if method == "aaaGetNComputeAuthTokenByDn":
            return self._xml('<aaaGetNComputeAuthTokenByDn response="yes" outUser="__computeToken__" '
                             'outTokens="tok0,tok1,tok2,tok3"/>')
        if method == "configConfMos":
            value = re.search(r'adminPower="([^"]+)"', body).group(1)
            self.power_writes.append(value)
            if value == ucsm_xml.POWER_HARD_RESET and not self.ignores_reset:
                self.power = "off"
            elif value == ucsm_xml.POWER_OFF:
                self.power = "off"
            elif value == ucsm_xml.POWER_ON:
                self.power = "on"
            return self._xml('<configConfMos response="yes"><outConfigs/></configConfMos>')
        raise AssertionError(f"unexpected {method}")

    @staticmethod
    def _xml(text: str) -> httpx.Response:
        return httpx.Response(200, content=text.encode(), headers={"Content-Type": "text/xml"})


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.now += seconds


@pytest.fixture
def ucsm():
    fake = FakeUcsm()
    with respx.mock:
        respx.post(f"https://{HOST}/nuova").mock(side_effect=fake.handle)
        yield fake


async def test_the_kvm_address_the_serial_and_the_tokens(ucsm):
    async with ucsm_xml.UcsmSession(HOST, "user", "pass") as session:
        assert await ucsm_xml.pooled_kvm_ip(session, SP_DN) == "10.9.0.77"  # 0.0.0.0 is no address
        unit = await ucsm_xml.server_unit(session, RACK)
        user, tokens = await ucsm_xml.kvm_tokens(session, RACK)
        assert await ucsm_xml.server_unit(session, "sys/rack-unit-99") is None
    assert unit.serial == "WZP2345ABCD" and unit.model == "UCSC-C220-M5SX"
    assert user == "__computeToken__" and tokens == ["tok0", "tok1", "tok2", "tok3"]
    assert ucsm.methods[0] == "aaaLogin" and ucsm.methods[-1] == "aaaLogout"


async def test_a_refused_login_is_permanent(ucsm):
    ucsm.login_ok = False
    with pytest.raises(UcsAuthError, match="551"):
        async with ucsm_xml.UcsmSession(HOST, "user", "wrong"):
            pass


async def test_a_long_session_logs_in_afresh_before_the_cookie_expires(ucsm):
    clock = Clock()
    async with ucsm_xml.UcsmSession(HOST, "user", "pass", clock=clock) as session:
        await ucsm_xml.server_unit(session, RACK)
        clock.now = 400
        await ucsm_xml.server_unit(session, RACK)
    assert ucsm.logins == 2


async def test_a_reset_carried_out_is_waited_for_until_on_and_idle(ucsm):
    clock = Clock()
    sent: list[bool] = []
    polls: list[str] = []
    async with ucsm_xml.UcsmSession(HOST, "user", "pass", clock=clock) as session:
        original = ucsm.handle

        def comes_back_on(request: httpx.Request) -> httpx.Response:
            # Off once the reset is seen, then on again at the next read.
            if ucsm.power == "off" and polls:
                ucsm.power = "on"
            return original(request)

        respx.post(f"https://{HOST}/nuova").mock(side_effect=comes_back_on)
        cycle = await ucsm_xml.hard_power_cycle(
            session, RACK, on_reset_sent=lambda: sent.append(True), on_poll=polls.append,
            clock=clock, sleep=clock.sleep,
        )
    assert ucsm.power_writes == [ucsm_xml.POWER_HARD_RESET] and sent == [True]
    assert not cycle.escalated and cycle.power == "on"


async def test_an_ignored_reset_is_escalated_to_off_then_on(ucsm):
    ucsm.ignores_reset = True
    clock = Clock()
    async with ucsm_xml.UcsmSession(HOST, "user", "pass", clock=clock) as session:
        cycle = await ucsm_xml.hard_power_cycle(
            session, RACK, on_reset_sent=lambda: None, on_poll=lambda _: None, clock=clock, sleep=clock.sleep,
        )
    assert ucsm.power_writes == [ucsm_xml.POWER_HARD_RESET, ucsm_xml.POWER_OFF, ucsm_xml.POWER_ON]
    assert cycle.escalated and cycle.power == "on" and clock.now >= 90


async def test_an_error_code_is_a_refusal(ucsm):
    async def refuse(request: httpx.Request) -> httpx.Response:
        if b"aaaGetNComputeAuthTokenByDn" in request.content:
            return FakeUcsm._xml('<aaaGetNComputeAuthTokenByDn response="yes" errorCode="103" '
                                 'errorDescr="no such object"/>')
        return ucsm.handle(request)

    respx.post(f"https://{HOST}/nuova").mock(side_effect=refuse)
    async with ucsm_xml.UcsmSession(HOST, "user", "pass") as session:
        with pytest.raises(UcsRequestRejectedError, match="errorCode=103"):
            await ucsm_xml.kvm_tokens(session, RACK)


def test_the_launch_url_keeps_the_dn_unencoded_and_fills_every_slot():
    url = ucsm_xml.kvm_page_url("10.0.0.10", "10.9.0.77", 2068, "__computeToken__", ["t0", "t1", "t2", "t3"], RACK)
    assert url.startswith("https://10.0.0.10/app/ucsm/kvm.html?")
    assert "kvmDn=sys/rack-unit-7" in url and "%2F" not in url
    query = dict(urllib.parse.parse_qsl(url.split("?", 1)[1]))
    assert (query["kvmPassword"], query["centralePassword"], query["vmPassword"], query["solPassword"]) == (
        "t0", "t1", "t2", "t3"
    )
    assert query["kvmIpAddr"] == "10.9.0.77" and query["kvmPort"] == "2068"


# --- the boot watch ---------------------------------------------------------------

RULES = BootWatchRules(post_window_seconds=900, min_bytes=100, idle_seconds=720, fullstream_quiet_seconds=300)


def _read_frame(payload: int) -> bytes:
    return b"AVMP" + b"\x00" * 4 + (0x0300).to_bytes(2, "big") + b"\x00" * 2 + b"\x00" * 8 + b"x" * payload


def test_only_vdisk_read_data_frames_count():
    telemetry = ReadTelemetry()
    telemetry.note_frame(_read_frame(4096), now=10)
    telemetry.note_frame(b"AVMP" + b"\x00" * 4 + (0x0100).to_bytes(2, "big") + b"\x00" * 30, now=11)
    telemetry.note_frame(b"not a frame at all, just text...", now=12)
    assert (telemetry.bytes_read, telemetry.read_frames, telemetry.first_read_at) == (4096, 1, 10)


def test_the_boot_watch_readings():
    quiet = ReadTelemetry()
    assert boot_state(quiet, 1000, started_at=0, now=60, rules=RULES)[0] == "waiting"
    state, why = boot_state(quiet, 1000, started_at=0, now=901, rules=RULES)
    assert state == "no-read" and "boot order" in why

    reading = ReadTelemetry(bytes_read=200, read_frames=4, first_read_at=100, last_read_at=500)
    assert boot_state(reading, 10_000, started_at=0, now=600, rules=RULES)[0] == "streaming"
    assert boot_state(reading, 10_000, started_at=0, now=500 + 720, rules=RULES)[0] == "complete"

    whole = ReadTelemetry(bytes_read=1000, read_frames=9, first_read_at=100, last_read_at=500)
    assert boot_state(whole, 1000, started_at=0, now=500 + 300, rules=RULES)[0] == "complete"
    assert boot_state(whole, 1000, started_at=0, now=500 + 299, rules=RULES)[0] == "streaming"
