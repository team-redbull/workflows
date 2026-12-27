"""Resolving a service profile's server through the upi-server worker (ucs_kvm/): rack units only.

UCS Central finds the profile and its rack unit, the rack unit's UCS Manager
gives the KVM address and the serial. The fleet has no blades (the operator,
2026-12-21): a profile bound to one is refused before anything is asked of a
UCS Manager. Central's SDK is replaced by a fake `ucscsdk.ucschandle`; the UCS
Manager XML API is mocked with respx.
"""

from __future__ import annotations

import re
import sys
import types

import httpx
import pytest
import respx

from activities.upi_server.ucs_kvm import kvm_session, ucs_central, ucsm_xml
from shared.exceptions import UcsServiceProfileError

UCSM = "ucsm.test"
RACK = "sys/rack-unit-7"
SP_DN = "org-root/ls-ocp-c220-tlv-07"


def _xml(text: str) -> httpx.Response:
    return httpx.Response(200, content=text.encode(), headers={"Content-Type": "text/xml"})


def _fake_central(monkeypatch, pn_dn: str) -> None:
    """Central's SDK, holding ONE service profile bound to `pn_dn`, its domain at UCSM."""

    class Handle:
        def __init__(self, host, username, password):
            pass

        def login(self):
            return True

        def logout(self):
            return True

        def query_classid(self, class_id, filter_str):
            assert class_id == "LsServer" and filter_str.startswith("(name, ")
            return [types.SimpleNamespace(dn=SP_DN, type="instance", pn_dn=pn_dn)]

        def query_dn(self, dn):
            return types.SimpleNamespace(address=UCSM) if dn == "compute/sys-1008" else None

    module = types.ModuleType("ucscsdk.ucschandle")
    module.UcscHandle = Handle
    monkeypatch.setitem(sys.modules, "ucscsdk", types.ModuleType("ucscsdk"))
    monkeypatch.setitem(sys.modules, "ucscsdk.ucschandle", module)


def _ucsm(request: httpx.Request) -> httpx.Response:
    """A UCS Manager whose profile pools no KVM address; the rack unit's CIMC has one."""
    body = request.content.decode()
    method = re.match(r"<(\w+)", body).group(1)
    if method == "aaaLogin":
        return _xml('<aaaLogin response="yes" outCookie="c1"/>')
    if method == "aaaLogout":
        return _xml('<aaaLogout response="yes"/>')
    dn = re.search(r'dn="([^"]+)"', body).group(1)
    if dn == SP_DN:
        return _xml(f'<configResolveDn response="yes"><outConfig><lsServer dn="{SP_DN}"/></outConfig></configResolveDn>')
    if dn == f"{RACK}/mgmt/if-1":
        return _xml('<configResolveDn response="yes"><outConfig><mgmtIf dn="x" extIp="10.9.1.33"/>'
                    "</outConfig></configResolveDn>")
    if dn == RACK:
        return _xml(f'<configResolveDn response="yes"><outConfig><computeRackUnit dn="{RACK}" '
                    'serial="WZP2233ABCD" model="UCSC-C220-M5SX" operPower="on" fsmDescr=""/>'
                    "</outConfig></configResolveDn>")
    return _xml('<configResolveDn response="yes"><outConfig/></configResolveDn>')


def test_central_dns_of_a_rack_unit():
    assert ucs_central._domain_dn("compute/sys-1008/rack-unit-7") == RACK
    assert ucs_central._system_dn("compute/sys-1008/rack-unit-7") == "compute/sys-1008"


async def test_a_rack_unit_is_found_with_its_domains_ucs_manager(monkeypatch):
    _fake_central(monkeypatch, "compute/sys-1008/rack-unit-7")
    profile = await ucs_central.find_service_profile("central", "u", "p", "ocp-c220-tlv-07")
    assert (profile.sp_dn, profile.server_dn, profile.ucsm_host) == (SP_DN, RACK, UCSM)


async def test_a_profile_bound_to_a_blade_is_refused(monkeypatch):
    _fake_central(monkeypatch, "compute/sys-1008/chassis-1/blade-3")
    with pytest.raises(UcsServiceProfileError, match="not a rack unit"):
        await ucs_central.find_service_profile("central", "u", "p", "ocp-c220-tlv-07")


@respx.mock
async def test_without_a_pooled_address_the_rack_units_own_is_the_kvm_address(monkeypatch):
    respx.post(f"https://{UCSM}/nuova").mock(side_effect=_ucsm)
    _fake_central(monkeypatch, "compute/sys-1008/rack-unit-7")
    target = await kvm_session.resolve_target(
        ucsc_host="central", ucsc_username="u", ucsc_password="p", ucsm_username="u", ucsm_password="p",
        service_profile="ocp-c220-tlv-07",
    )
    assert (target.server_dn, target.kvm_ip, target.serial, target.model) == (
        RACK, "10.9.1.33", "WZP2233ABCD", "UCSC-C220-M5SX"
    )


@respx.mock
async def test_the_power_change_is_a_rack_units():
    writes: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        body = request.content.decode()
        if body.startswith("<configConfMos"):
            writes.append(re.search(r"<pair [^>]*><(\w+) ", body).group(1))
            return _xml('<configConfMos response="yes"/>')
        return _ucsm(request)

    respx.post(f"https://{UCSM}/nuova").mock(side_effect=handle)
    async with ucsm_xml.UcsmSession(UCSM, "u", "p") as session:
        await ucsm_xml._set_admin_power(session, RACK, ucsm_xml.POWER_HARD_RESET)
    assert writes == ["computeRackUnit"]
