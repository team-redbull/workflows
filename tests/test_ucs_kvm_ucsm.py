"""The UCS path's UCS Manager XML client (upi_server/ucs_kvm/) and its boot watch — respx and plain values.

`FakeUcsm` answers `POST /nuova` by method, from a rack unit whose power
follows what was asked of it, so the hard power cycle's paths (a reset UCS
Manager carries out; one it ignores, escalated to off and on; a server that is
off, powered on) and its outages run for real on a hand-moved clock.
"""

from __future__ import annotations

import asyncio
import re
import urllib.parse
from collections.abc import Callable
from dataclasses import dataclass, field

import httpx
import pytest
import respx

from activities.upi_server.ucs_kvm import ucsm_xml
from activities.upi_server.ucs_kvm.boot_watch import PROBE_BYTES, BootWatchRules, ReadTelemetry, boot_state
from shared.exceptions import UcsAuthError, UcsError, UcsRequestRejectedError

HOST = "ucsm.test"
RACK = "sys/rack-unit-7"
SP_DN = "org-root/ls-ocp-c220-five-07"


@dataclass
class FakeUcsm:
    """UCS Manager as far as the KVM flow asks it."""

    login_ok: bool = True
    ignores_reset: bool = False
    ignores_power_on: bool = False
    # An associated server's: its service profile owns the switch, and an on/off
    # written on the rack unit is answered with success and changes nothing.
    admin_power: str = "policy"
    power: str = "on"
    fsm: str = ""
    methods: list[str] = field(default_factory=list)
    power_writes: list[str] = field(default_factory=list)
    power_targets: list[str] = field(default_factory=list)  # the dn each of them was written on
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
                    f'adminPower="{self.admin_power}" assignedToDn="{SP_DN if self.admin_power == "policy" else ""}" '
                    f'fsmDescr="{self.fsm}"/></outConfig></configResolveDn>'
                )
            return self._xml(f'<configResolveDn dn="{dn}" response="yes"><outConfig/></configResolveDn>')
        if method == "aaaGetNComputeAuthTokenByDn":
            return self._xml('<aaaGetNComputeAuthTokenByDn response="yes" outUser="__computeToken__" '
                             'outTokens="tok0,tok1,tok2,tok3"/>')
        if method == "configConfMos":
            wrote, value = re.search(r'<(computeRackUnit adminPower|lsPower state)="([^"]+)"', body).groups()
            self.power_writes.append(value)
            self.power_targets.append(re.search(r' dn="([^"]+)"', body).group(1))
            owned_elsewhere = wrote.startswith("computeRackUnit") and self.admin_power == "policy"
            if value == ucsm_xml.POWER_HARD_RESET:
                self.power = self.power if self.ignores_reset else "off"
            elif owned_elsewhere:
                pass  # success, and nothing happens
            elif value == ucsm_xml.POWER_OFF:
                self.power = "off"
            elif value == ucsm_xml.POWER_ON and not self.ignores_power_on:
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
            if ucsm.power == "off" and polls[-1] == "power off":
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


async def _cycle(clock: Clock, *, polls: list[str] | None = None, sent: list[bool] | None = None,
                 sleep=None) -> ucsm_xml.PowerCycle:
    seen, resets = polls if polls is not None else [], sent if sent is not None else []
    async with ucsm_xml.UcsmSession(HOST, "user", "pass", clock=clock) as session:
        return await ucsm_xml.hard_power_cycle(
            session, RACK, on_reset_sent=lambda: resets.append(True), on_poll=seen.append,
            clock=clock, sleep=sleep or clock.sleep,
        )


def _silent_while(ucsm: FakeUcsm, silent: Callable[[httpx.Request], bool]) -> None:
    """UCS Manager answers nothing to the requests `silent` picks."""

    def handle(request: httpx.Request) -> httpx.Response:
        if silent(request):
            raise httpx.ConnectTimeout("silent")
        return ucsm.handle(request)

    respx.post(f"https://{HOST}/nuova").mock(side_effect=handle)


async def test_a_server_that_is_off_is_powered_on_not_reset(ucsm):
    # As with a chassis reset over IPMI, resetting an off server would leave it off.
    ucsm.power, ucsm.ignores_reset = "off", True
    sent: list[bool] = []
    cycle = await _cycle(Clock(), sent=sent)
    assert ucsm.power_writes == [ucsm_xml.POWER_ON] and sent == [True]
    assert cycle.power == "on" and not cycle.escalated


async def test_an_outage_during_the_cycle_is_waited_out_and_costs_no_deadline(ucsm):
    # 200 s of silence right after the reset: longer than the 90 s the reset has to
    # show, and the first answer after it still finds the server off.
    clock = Clock()
    polls: list[str] = []
    _silent_while(ucsm, lambda _: bool(ucsm.power_writes) and clock.now < 200)
    original = clock.sleep

    async def sleep(seconds: float) -> None:
        await original(seconds)
        if polls[-1] == "power off":
            ucsm.power = "on"

    cycle = await _cycle(clock, polls=polls, sleep=sleep)
    assert ucsm.power_writes == [ucsm_xml.POWER_HARD_RESET]  # not taken for an ignored reset
    assert cycle.power == "on" and not cycle.escalated and clock.now >= 200
    assert sum("asking again" in poll for poll in polls) >= 30  # heartbeated all along
    assert ucsm.logins == 2  # afresh after it: a failed-over fabric interconnect knows no old cookie


async def test_silence_past_the_tolerance_ends_the_cycle(ucsm):
    clock = Clock()
    _silent_while(ucsm, lambda _: bool(ucsm.power_writes))
    with pytest.raises(UcsError, match="unreachable"):
        await _cycle(clock)
    assert 300 <= clock.now <= 330


async def test_on_and_off_go_to_the_service_profile_that_owns_the_switch(ucsm):
    ucsm.power = "off"
    cycle = await _cycle(Clock())
    assert cycle.power == "on" and ucsm.power_writes == [ucsm_xml.POWER_ON]
    assert ucsm.power_targets == [f"{SP_DN}/power"]
    # off then on, when a reset is ignored: both on the profile; the reset itself on the rack unit
    ucsm.ignores_reset = True
    ucsm.power_writes.clear()
    ucsm.power_targets.clear()
    cycle = await _cycle(Clock())
    assert cycle.power == "on" and cycle.escalated
    assert ucsm.power_writes == [ucsm_xml.POWER_HARD_RESET, ucsm_xml.POWER_OFF, ucsm_xml.POWER_ON]
    assert ucsm.power_targets == [RACK, f"{SP_DN}/power", f"{SP_DN}/power"]


async def test_a_rack_unit_no_policy_owns_is_switched_itself(ucsm):
    ucsm.admin_power, ucsm.power = "admin-down", "off"
    cycle = await _cycle(Clock())
    assert cycle.power == "on" and ucsm.power_targets == [RACK]


async def test_a_power_on_that_changes_nothing_fails_as_that_not_as_an_unread_iso(ucsm):
    ucsm.power, ucsm.ignores_power_on = "off", True
    clock = Clock()
    with pytest.raises(UcsRequestRejectedError, match="still powered OFF") as failed:
        await _cycle(clock)
    assert f"{SP_DN}/power" in str(failed.value)  # where to look
    assert 180 <= clock.now <= 200  # not the ten minutes a slow power-on may take


async def test_a_slow_power_on_is_waited_for_while_ucs_manager_works_on_it(ucsm):
    ucsm.power, ucsm.ignores_power_on, ucsm.fsm = "off", True, "Turning on"
    clock = Clock()

    async def sleep(seconds: float) -> None:
        await clock.sleep(seconds)
        if clock.now >= 400:
            ucsm.fsm = ""
        if clock.now >= 450:
            ucsm.power = "on"

    assert (await _cycle(clock, sleep=sleep)).power == "on"


async def test_an_error_after_admin_down_still_powers_the_server_on(ucsm):
    ucsm.ignores_reset = True
    clock = Clock()
    # Reads go unanswered for good once the server was told to go off; writes still land.
    _silent_while(ucsm, lambda request: ucsm.power_writes[-1:] == [ucsm_xml.POWER_OFF]
                  and b"configResolveDn" in request.content)
    with pytest.raises(UcsError):
        await _cycle(clock)
    assert ucsm.power_writes == [ucsm_xml.POWER_HARD_RESET, ucsm_xml.POWER_OFF, ucsm_xml.POWER_ON]
    assert ucsm.power == "on"


async def test_a_server_that_will_not_go_off_is_still_asked_back_on(ucsm):
    ucsm.ignores_reset = True

    def never_off(request: httpx.Request) -> httpx.Response:
        answer = ucsm.handle(request)
        ucsm.power = "on"
        return answer

    respx.post(f"https://{HOST}/nuova").mock(side_effect=never_off)
    with pytest.raises(UcsRequestRejectedError, match="did not power off"):
        await _cycle(Clock())
    assert ucsm.power_writes[-1] == ucsm_xml.POWER_ON


async def test_a_cancel_after_admin_down_still_powers_the_server_on(ucsm):
    ucsm.ignores_reset = True
    clock = Clock()
    waiting = asyncio.Event()

    async def sleep(seconds: float) -> None:
        await clock.sleep(seconds)
        if ucsm.power_writes[-1] == ucsm_xml.POWER_OFF:
            waiting.set()
            await asyncio.Event().wait()  # the wait for `off` the cancel lands in

    def stays_on(request: httpx.Request) -> httpx.Response:
        answer = ucsm.handle(request)
        if ucsm.power_writes[-1:] == [ucsm_xml.POWER_OFF]:
            ucsm.power = "on"  # still going down when it is read
        return answer

    respx.post(f"https://{HOST}/nuova").mock(side_effect=stays_on)
    cycle = asyncio.create_task(_cycle(clock, sleep=sleep))
    await asyncio.wait_for(waiting.wait(), 10)
    cycle.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(cycle, 10)
    assert ucsm.power_writes == [ucsm_xml.POWER_HARD_RESET, ucsm_xml.POWER_OFF, ucsm_xml.POWER_ON]


async def test_a_cancel_while_the_power_on_waits_out_an_outage_still_powers_the_server_on(ucsm):
    ucsm.ignores_reset = True
    clock = Clock()
    outage = True
    waiting, over = asyncio.Event(), asyncio.Event()

    def off_then_silent(request: httpx.Request) -> bool:
        return outage and ucsm.power_writes[-1:] == [ucsm_xml.POWER_OFF] and b"admin-up" in request.content

    _silent_while(ucsm, off_then_silent)

    async def sleep(seconds: float) -> None:
        await clock.sleep(seconds)
        if ucsm.power_writes[-1:] == [ucsm_xml.POWER_OFF] and ucsm.power == "off":
            waiting.set()
            await over.wait()

    cycle = asyncio.create_task(_cycle(clock, sleep=sleep))
    await asyncio.wait_for(waiting.wait(), 10)
    cycle.cancel()  # the run's eject, while admin-up is being asked again
    await asyncio.sleep(0.01)
    outage = False
    over.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(cycle, 10)
    assert ucsm.power_writes[-1] == ucsm_xml.POWER_ON


async def test_an_admin_up_that_fails_says_the_server_may_be_off(ucsm):
    ucsm.ignores_reset = True
    clock = Clock()
    _silent_while(ucsm, lambda _: ucsm.power_writes[-1:] == [ucsm_xml.POWER_OFF])
    with pytest.raises(UcsRequestRejectedError, match="may be left powered OFF"):
        await _cycle(clock)
    assert clock.now <= 90 + 2 * 330  # bounded: the read's outage, then the power-on's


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


def test_a_firmwares_probe_is_not_a_boot():
    rules = BootWatchRules(post_window_seconds=900, min_bytes=100 << 20, idle_seconds=720, fullstream_quiet_seconds=300)
    iso = 1_300_000_000

    def reading(bytes_read: int, last: float, now: float) -> str:
        telemetry = ReadTelemetry(bytes_read=bytes_read, read_frames=1, first_read_at=last, last_read_at=last)
        return boot_state(telemetry, iso, started_at=0, now=now, rules=rules)[0]

    # The descriptors, the catalogue and a refused EFI image (128 KiB on the C220 M5), then the disk.
    assert reading(128 << 10, last=300, now=1021) == "no-read"
    # Not before the POST window is over, nor while the reads are recent: a slow POST that has only
    # just begun to read at its end is a good boot.
    assert reading(128 << 10, last=100, now=890) == "streaming"
    assert reading(128 << 10, last=890, now=901) == "streaming"
    # A loader was read: whatever stopped it (a menu, a prompt), it is not a boot-order skip.
    assert reading(PROBE_BYTES, last=300, now=5000) == "streaming"
