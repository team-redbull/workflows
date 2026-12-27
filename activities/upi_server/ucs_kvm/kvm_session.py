"""One KVM session from map to unmap: the whole of boot-from-iso's UCS boot, in one coroutine.

    tokens -> KVM page -> primary login -> activate virtual media -> map the ISO
    -> HARD power cycle -> hold: heartbeat the bytes read and the boot watch's
    reading -> unmap, close the tab.

THE ISO IS MAPPED EXACTLY AS LONG AS THIS RUNS: the mapping lives in a browser
tab this opened, so it ends when this ends — the run cancelled it (its eject),
`hold_seconds` passed, `auto_eject` saw the server stop reading, or the
worker died (the tab's context is disposed with the connection).

A cancel is how the run ejects, so a cancel is NOT an error here: the session
is torn down and the outcome RETURNED (`ended="ejected"`), which Temporal
records as the activity's result. A cancel because the WORKER is shutting down
(`cancel_is_eject()` False) is re-raised: the session dies with the worker.

A RETRY AFTER THE POWER CYCLE does not map again: the heartbeat details say the
server was reset, so the stream was cut mid-boot (a worker or browser restart)
and no new mapping can resume what the server was doing. That is
KvmSessionLostError, permanent: start the workflow again. A page lost once the
boot watch says `complete` is no failure: the server no longer needs the ISO
(`ended="lost-after-read"`).

Plain parameters, no settings and no Temporal (CLAUDE.md §1): the activity
passes `heartbeat` and the previous attempt's details in.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from activities.upi_server.ucs_kvm import iso_prep, ucs_central, ucsm_xml
from activities.upi_server.ucs_kvm.boot_watch import BootWatchRules, boot_state
from activities.upi_server.ucs_kvm.kvm_browser import KvmBrowser
from shared.exceptions import IsoNotReadError, KvmBrowserError, KvmSessionLostError, UcsServiceProfileError
from shared.models.upi_lifecycle import UcsKvmBootOutcome, UcsKvmTarget

WATCH_INTERVAL = 10.0


@dataclass(frozen=True)
class KvmEndpoints:
    cdp_url: str
    fi_web_host: str
    kvm_port: int
    ucsm_username: str
    ucsm_password: str


def _outcome(ended: str, browser: KvmBrowser, state: str, why: str | None, escalated: bool) -> UcsKvmBootOutcome:
    return UcsKvmBootOutcome(
        ended=ended,
        power_cycle_escalated=escalated,
        bytes_read=browser.telemetry.bytes_read,
        read_frames=browser.telemetry.read_frames,
        boot_state=state,
        boot_detail=why,
    )


async def boot_and_hold(
    *,
    target: UcsKvmTarget,
    iso_path: str,
    iso_size: int,
    hold_seconds: int,
    auto_eject: bool,
    endpoints: KvmEndpoints,
    rules: BootWatchRules,
    heartbeat: Callable[[dict[str, Any]], None],
    previous: dict[str, Any] | None,
    log: Callable[[str], None],
    cancel_is_eject: Callable[[], bool],
    clock: Callable[[], float] = time.monotonic,
) -> UcsKvmBootOutcome:
    if previous and previous.get("power_cycled"):
        raise KvmSessionLostError(
            f"the KVM session that streamed the ISO to {target.service_profile} ended after the power cycle "
            f"(the last heartbeat read {previous.get('bytes_read', 0)} bytes, "
            f"{previous.get('boot_state') or previous.get('power')}): the worker or its browser restarted mid-boot, "
            "or UCS Manager stopped answering during the cycle, and mapping the ISO again cannot resume the boot. "
            "The session is closed; run add-server-to-upi again to boot the server from the start"
        )

    iso_prep.touch(iso_path)  # in use from here: this may be a late retry, long after the ISO was prepared
    async with ucsm_xml.UcsmSession(target.ucsm_host, endpoints.ucsm_username, endpoints.ucsm_password) as ucsm:
        user, tokens = await ucsm_xml.kvm_tokens(ucsm, target.server_dn)
    url = ucsm_xml.kvm_page_url(
        endpoints.fi_web_host or target.ucsm_host, target.kvm_ip, endpoints.kvm_port, user, tokens, target.server_dn
    )

    stage = "opening-kvm"

    def beat() -> None:
        heartbeat({"stage": stage})

    beat()
    # Every wait `beat` serves is before the power cycle: after it a heartbeat says `power_cycled`.
    browser = KvmBrowser(endpoints.cdp_url, secrets=tokens, clock=clock, on_wait=beat)
    escalated = False
    state, why = "waiting", None
    try:
        await browser.open()  # inside: a half-open browser is closed too
        beat()
        await browser.navigate(url)
        await browser.wait_ready()
        await browser.wait_primary_login()
        stage = "activating-virtual-media"
        beat()
        await browser.activate_vmedia()
        await browser.map_cd(iso_path)
        log(f"{target.service_profile}: ISO mapped as the KVM virtual DVD")
        heartbeat({"stage": "mapped"})

        power_cycled = False  # until UCS Manager took the reset, a retry may still map and boot

        def reset_sent() -> None:
            nonlocal power_cycled
            power_cycled = True
            heartbeat({"stage": "power-cycling", "power_cycled": True})

        async with ucsm_xml.UcsmSession(
            target.ucsm_host, endpoints.ucsm_username, endpoints.ucsm_password
        ) as ucsm:
            cycle = await ucsm_xml.hard_power_cycle(
                ucsm, target.server_dn,
                on_reset_sent=reset_sent,
                on_poll=lambda power: heartbeat(
                    {"stage": "power-cycling", "power_cycled": power_cycled, "power": power}
                ),
            )
        escalated = cycle.escalated
        log(f"{target.service_profile}: power cycled in {cycle.seconds} s"
            f"{' (reset ignored: off then on)' if escalated else ''}")

        started = clock()
        while True:
            now = clock()
            state, why = boot_state(browser.telemetry, iso_size, started, now, rules)
            iso_prep.touch(iso_path)
            heartbeat({
                "stage": "holding", "power_cycled": True, "bytes_read": browser.telemetry.bytes_read,
                "of": iso_size, "boot_state": state,
            })
            if state == "no-read":
                raise IsoNotReadError(why or "the server read nothing from the virtual DVD")
            if state == "complete" and auto_eject:
                return _outcome("read", browser, state, why, escalated)
            if now - started >= hold_seconds:
                return _outcome("expired", browser, state, why, escalated)
            if not await browser.page_alive():
                if state == "complete":
                    log(f"{target.service_profile}: the KVM page is gone, after the server finished with the ISO")
                    return _outcome("lost-after-read", browser, state, why, escalated)
                raise KvmSessionLostError(
                    f"the KVM page for {target.service_profile} stopped answering while the server booted from "
                    f"it ({browser.telemetry.bytes_read} bytes read, {state}): the browser closed the tab or "
                    "crashed. Run add-server-to-upi again"
                )
            await asyncio.sleep(WATCH_INTERVAL)
    except asyncio.CancelledError:
        if not cancel_is_eject():
            raise  # the worker is shutting down: the session dies with it
        # The run's eject. Not an error: the session ends and says how far it got.
        return _outcome("ejected", browser, state, why, escalated)
    finally:
        try:
            await asyncio.shield(_teardown(browser))
        except (KvmBrowserError, asyncio.CancelledError):
            pass


async def _teardown(browser: KvmBrowser) -> None:
    try:
        await asyncio.wait_for(browser.unmap_cd(), 20)
    except (KvmBrowserError, TimeoutError):
        pass
    await browser.close()


async def resolve_target(*, ucsc_host: str, ucsc_username: str, ucsc_password: str, ucsm_username: str,
                         ucsm_password: str, service_profile: str) -> UcsKvmTarget:
    """The service profile's server, through Central and then its UCS Manager."""
    profile = await ucs_central.find_service_profile(ucsc_host, ucsc_username, ucsc_password, service_profile)
    async with ucsm_xml.UcsmSession(profile.ucsm_host, ucsm_username, ucsm_password) as ucsm:
        kvm_ip = await ucsm_xml.pooled_kvm_ip(ucsm, profile.sp_dn) or await ucsm_xml.mgmt_kvm_ip(
            ucsm, profile.server_dn
        )
        unit = await ucsm_xml.server_unit(ucsm, profile.server_dn)
    if not kvm_ip:
        raise UcsServiceProfileError(
            f"service profile {service_profile!r} has no out-of-band KVM address: none pooled for the profile "
            f"(vnicIpV4PooledAddr) and none on {profile.server_dn} (mgmt/if-1 extIp). Assign the ext-mgmt IP pool"
        )
    if unit is None:
        raise UcsServiceProfileError(f"UCS Manager {profile.ucsm_host} has no {profile.server_dn}")
    if not unit.serial:
        raise UcsServiceProfileError(
            f"{profile.server_dn} on {profile.ucsm_host} reports no serial, so server-scan cannot say whether "
            "a cluster uses it"
        )
    return UcsKvmTarget(
        service_profile=service_profile,
        sp_dn=profile.sp_dn,
        server_dn=profile.server_dn,
        ucsm_host=profile.ucsm_host,
        kvm_ip=kvm_ip,
        serial=unit.serial,
        model=unit.model or None,
    )
