"""A UCS BLADE through the ucs-kvm limb: its DN, its power object, its KVM address.

server-scan's UCS fleet is mostly blades (`compute/sys-<id>/chassis-<c>/blade-<n>`),
and add-server-to-upi boots them through boot-from-iso. The tool this limb was
ported from ran on a C220 M5 rack unit only; what changes for a blade is
pinned here: the domain DN, `computeBlade` for the power change, and the
blade's own out-of-band address when its service profile pools none.
"""

from __future__ import annotations

import re

import httpx
import respx

from activities.ucs_kvm import kvm_session, ucs_central, ucsm_xml

UCSM = "ucsm.test"
BLADE = "sys/chassis-1/blade-3"
SP_DN = "org-root/ls-ocp-b200-tlv-03"


def _xml(text: str) -> httpx.Response:
    return httpx.Response(200, content=text.encode(), headers={"Content-Type": "text/xml"})


class FakeDomain:
    def __init__(self, pooled: str = "") -> None:
        self.pooled = pooled
        self.power_writes: list[tuple[str, str]] = []
        self.power = "on"

    def handle(self, request: httpx.Request) -> httpx.Response:
        body = request.content.decode()
        method = re.match(r"<(\w+)", body).group(1)
        if method == "aaaLogin":
            return _xml('<aaaLogin response="yes" outCookie="c1"/>')
        if method == "aaaLogout":
            return _xml('<aaaLogout response="yes"/>')
        if method == "configConfMos":
            cls, value = re.search(r'<(compute\w+) adminPower="([^"]+)"', body).groups()
            self.power_writes.append((cls, value))
            self.power = "off" if value == ucsm_xml.POWER_HARD_RESET else self.power
            return _xml('<configConfMos response="yes"/>')
        dn = re.search(r'dn="([^"]+)"', body).group(1)
        if dn == SP_DN:
            pooled = f'<vnicIpV4PooledAddr addr="{self.pooled}"/>' if self.pooled else ""
            return _xml(f'<configResolveDn response="yes"><outConfig><lsServer dn="{SP_DN}">{pooled}'
                        "</lsServer></outConfig></configResolveDn>")
        if dn == f"{BLADE}/mgmt/if-1":
            return _xml('<configResolveDn response="yes"><outConfig><mgmtIf dn="x" extIp="10.9.1.33"/>'
                        "</outConfig></configResolveDn>")
        if dn == BLADE:
            power, self.power = self.power, "on" if self.power == "off" else self.power
            return _xml(f'<configResolveDn response="yes"><outConfig><computeBlade dn="{BLADE}" '
                        f'serial="FCH2233ABCD" model="UCSB-B200-M5" operPower="{power}" fsmDescr=""/>'
                        "</outConfig></configResolveDn>")
        return _xml('<configResolveDn response="yes"><outConfig/></configResolveDn>')


def test_central_dns_of_a_blade_and_a_rack_unit():
    assert ucs_central._domain_dn("compute/sys-1009/chassis-1/blade-3") == "sys/chassis-1/blade-3"
    assert ucs_central._domain_dn("compute/sys-1008/rack-unit-7") == "sys/rack-unit-7"
    assert ucs_central._system_dn("compute/sys-1009/chassis-1/blade-3") == "compute/sys-1009"
    assert ucsm_xml.server_class(BLADE) == "computeBlade"
    assert ucsm_xml.server_class("sys/rack-unit-7") == "computeRackUnit"


@respx.mock
async def test_a_blade_is_power_cycled_as_a_blade():
    domain = FakeDomain()
    respx.post(f"https://{UCSM}/nuova").mock(side_effect=domain.handle)
    async with ucsm_xml.UcsmSession(UCSM, "u", "p") as session:
        cycle = await ucsm_xml.hard_power_cycle(session, BLADE, on_reset_sent=lambda: None, on_poll=lambda _: None)
    assert domain.power_writes == [("computeBlade", ucsm_xml.POWER_HARD_RESET)]
    assert not cycle.escalated and cycle.power == "on"


@respx.mock
async def test_without_a_pooled_address_the_blades_own_is_the_kvm_address(monkeypatch):
    domain = FakeDomain(pooled="")
    respx.post(f"https://{UCSM}/nuova").mock(side_effect=domain.handle)

    async def central(host, username, password, service_profile):
        return ucs_central.CentralProfile(sp_dn=SP_DN, central_server_dn="compute/sys-1009/chassis-1/blade-3",
                                          server_dn=BLADE, ucsm_host=UCSM)

    monkeypatch.setattr(ucs_central, "find_service_profile", central)
    target = await kvm_session.resolve_target(
        ucsc_host="central", ucsc_username="u", ucsc_password="p", ucsm_username="u", ucsm_password="p",
        service_profile="ocp-b200-tlv-03",
    )
    assert (target.server_dn, target.kvm_ip, target.serial, target.model) == (
        BLADE, "10.9.1.33", "FCH2233ABCD", "UCSB-B200-M5"
    )
