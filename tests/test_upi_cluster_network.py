"""The ingress DNS records and the DHCP scope create-upi-cluster makes: the requests the two APIs
get (respx, a small in-memory DHCP server), from the site profile, the install Secret and the
addresses the prepare Job recorded."""

from __future__ import annotations

import json

import httpx
import pytest
import respx
import yaml
from temporalio.testing import ActivityEnvironment

from activities.upi_provisioning import activities, cluster_network, hub_api, network_services
from shared.exceptions import (
    DhcpApiAuthError,
    DhcpApiError,
    DhcpScopeInvalidError,
    DnsApiAuthError,
    DnsApiError,
    DnsRecordRejectedError,
    InstallerConfigRejectedError,
)
from shared.models.upi_lifecycle import UpiNetworkRequest
from workflow_domains.upi_lifecycle.create_upi_cluster import _PERMANENT_ACTIVITY_ERRORS

CLUSTER = "ocp4-prod-mce-tlv-a"
DOMAIN = f"{CLUSTER}.example.test"
REQUEST = UpiNetworkRequest(cluster=CLUSTER, site="tlv", segment="10.1.5.0/24")
DNS, DHCP = "https://dns.test", "https://dhcp.test"
SCOPE = f"{DHCP}/api/v1/scopes/10.1.5.0"
PROFILE = {"base_domain": "example.test", "dns_api_url": f"{DNS}/", "dns_api_token_env": "DNS_API_TOKEN",
           "dhcp_api_url": DHCP, "dhcp_api_token_env": "DHCP_API_TOKEN"}
NODES = {
    "infra_ips": ["10.1.5.1", "10.1.5.2", "10.1.5.3"], "control_plane_ips": ["10.1.5.4", "10.1.5.5", "10.1.5.6"],
    "bootstrap_ip": "10.1.5.7", "compute_ips": ["10.1.5.20"], "gateway": "10.1.5.254",
    "base_domain": "example.test", "dns_servers": ["10.0.0.10", "10.0.0.11"],
}
NODES_BEFORE = {key: NODES[key] for key in ("infra_ips", "control_plane_ips", "compute_ips")}


@pytest.fixture
def hub(monkeypatch):
    """What the worker reads on the hub; a test changes it."""
    state = {"profile": dict(PROFILE), "nodes": NODES,
             "tokens": {"dns-api-token": "dns-secret\n", "dhcp-api-token": "dhcp-secret"}}

    async def read_config_map_data(namespace, name):
        return {"tlv.yaml": yaml.safe_dump(state["profile"])}

    async def read_secret(namespace, name):
        if name == f"upi-{CLUSTER}-kubeconfig":
            return {"nodes.yaml": yaml.safe_dump(state["nodes"])}
        return {"vsphere-password": "hunter2", **state["tokens"]}

    monkeypatch.setattr(hub_api, "read_config_map_data", read_config_map_data)
    monkeypatch.setattr(hub_api, "read_secret", read_secret)
    return state


async def _dns():
    return await ActivityEnvironment().run(activities.ensure_upi_ingress_dns, REQUEST)


async def _dhcp(request: UpiNetworkRequest = REQUEST):
    return await ActivityEnvironment().run(activities.ensure_upi_dhcp_scope, request)


# --- DNS -----------------------------------------------------------------------------------


@respx.mock
async def test_the_ingress_records_are_put_each_after_its_target(hub):
    put = respx.put(url__startswith=f"{DNS}/api/v1/records/").mock(return_value=httpx.Response(200, json={}))
    result = await _dns()
    sent = [(call.request.url.path.removeprefix("/api/v1/records/"), json.loads(call.request.content)) for call in put.calls]
    assert sent == [
        (f"avi.{DOMAIN}", {"records": [{"type": "a", "address": ip} for ip in NODES["infra_ips"]]}),
        (f"ingress.{DOMAIN}", {"records": [{"type": "cname", "alias": f"avi.{DOMAIN}"}]}),
        (f"*.apps.{DOMAIN}", {"records": [{"type": "cname", "alias": f"ingress.{DOMAIN}"}]}),
    ]
    assert {call.request.headers["Authorization"] for call in put.calls} == {"Bearer dns-secret"}
    assert result.names == [name for name, _ in sent] and result.addresses == NODES["infra_ips"]


@respx.mock
async def test_a_cluster_prepared_before_the_domain_was_recorded_gets_the_site_profiles(hub):
    hub["nodes"] = NODES_BEFORE
    respx.put(url__startswith=f"{DNS}/").mock(return_value=httpx.Response(200))
    assert (await _dns()).names[0] == f"avi.{DOMAIN}"


@respx.mock
@pytest.mark.parametrize(("status", "error"), [
    (401, DnsApiAuthError), (403, DnsApiAuthError), (400, DnsRecordRejectedError), (404, DnsRecordRejectedError),
    (422, DnsRecordRejectedError), (409, DnsApiError), (500, DnsApiError), (503, DnsApiError)])
async def test_a_dns_answer_is_permanent_or_retried(hub, status, error):
    put = respx.put(url__startswith=f"{DNS}/").mock(return_value=httpx.Response(status, text="why"))
    with pytest.raises(error, match="why") as caught:
        await _dns()
    assert (error in _PERMANENT_ACTIVITY_ERRORS) == (error is not DnsApiError)
    assert len(put.calls) == 1 and "dns-secret" not in str(caught.value)


@respx.mock
async def test_an_unreachable_dns_api_is_retried(hub):
    respx.put(url__startswith=f"{DNS}/").mock(side_effect=httpx.ConnectError("refused"))
    with pytest.raises(DnsApiError, match="refused"):
        await _dns()


@pytest.mark.parametrize(("change", "message"), [
    ({"profile": {"base_domain": "example.test"}}, "no dns_api_url"),
    ({"profile": {**PROFILE, "dns_api_url": "dns.test"}}, "no dns_api_url"),
    ({"tokens": {"dhcp-api-token": "x"}}, "has no dns-api-token"),
    ({"tokens": {"dns-api-token": "\n"}}, "has no dns-api-token"),
    ({"nodes": {**NODES, "infra_ips": []}}, "0 infra nodes"),
    ({"nodes": {**NODES, "infra_ips": ["10.9.9.9"]}}, "not in the segment"),
])
async def test_what_the_records_cannot_be_made_from_is_refused_by_name(hub, change, message):
    hub.update(change)
    with pytest.raises(InstallerConfigRejectedError, match=message):
        await _dns()


# --- DHCP ----------------------------------------------------------------------------------


class _Scopes:
    """The DHCP API's one scope: GET answers what POST and PUT stored."""

    def __init__(self, router, scope: dict | None = None) -> None:
        self.scope, self.writes = scope, []
        router.get(SCOPE).mock(side_effect=self._get)
        router.post(SCOPE).mock(side_effect=self._write)
        router.put(SCOPE).mock(side_effect=self._write)

    def _get(self, request):
        return httpx.Response(200, json=self.scope) if self.scope else httpx.Response(404, json={"error": {}})

    def _write(self, request):
        assert request.headers["Authorization"] == "Bearer dhcp-secret"
        self.scope = json.loads(request.content)
        self.writes.append(request.method)
        return httpx.Response(200, json=self.scope)


@respx.mock
async def test_a_new_networks_scope_leaves_the_static_addresses_out(hub):
    scopes = _Scopes(respx)
    result = await _dhcp()
    assert scopes.writes == ["POST"]
    assert scopes.scope == {
        "scopeName": CLUSTER.upper(), "description": f"create-upi-cluster: the nodes of {CLUSTER}",
        "leaseDurationDays": 8, "subnetMask": "255.255.255.0", "startRange": "10.1.5.1", "endRange": "10.1.5.253",
        "gateway": "10.1.5.254", "dnsServers": ["10.0.0.10", "10.0.0.11"], "dnsDomain": DOMAIN,
        "exclusions": [{"startAddress": "10.1.5.1", "endAddress": "10.1.5.7"},
                       {"startAddress": "10.1.5.20", "endAddress": "10.1.5.20"}],
    }
    assert (result.network, result.created, result.excluded, result.note) == ("10.1.5.0", True, [], None)
    assert not (await _dhcp()).created and scopes.writes == ["POST"], "a retry finds it"


@respx.mock
async def test_another_clusters_scope_on_a_shared_segment_only_gains_exclusions(hub):
    """A UPI segment may hold several clusters: replacing the scope would hand out the first one's addresses."""
    there = {"scopeName": "OTHER", "leaseDurationDays": 30, "subnetMask": "255.255.255.0", "startRange": "10.1.5.5",
             "endRange": "10.1.5.250", "gateway": "10.1.5.254", "dnsServers": ["10.0.0.99"], "dnsDomain": "other.test",
             "nextServer": "", "bootFile": "", "description": "by hand", "failover": {"partnerServer": "p"},
             "exclusions": [{"startAddress": "10.1.5.6", "endAddress": "10.1.5.6"},
                            {"startAddress": "10.1.5.100", "endAddress": "10.1.5.110"}]}
    scopes = _Scopes(respx, {**there, "state": "Active"})
    result = await _dhcp()
    assert scopes.writes == ["PUT"]
    # .1-.4 are not in its range, .6 is excluded already.
    added = [{"startAddress": ip, "endAddress": ip} for ip in ("10.1.5.5", "10.1.5.7", "10.1.5.20")]
    assert scopes.scope == {**there, "exclusions": there["exclusions"] + added}
    assert result.created is False and result.excluded == ["10.1.5.5", "10.1.5.7", "10.1.5.20"]
    assert "dnsServers is ['10.0.0.99'], expected ['10.0.0.10', '10.0.0.11']" in result.note


@respx.mock
async def test_a_scope_that_does_not_read_back_is_retried(hub):
    respx.get(SCOPE).mock(return_value=httpx.Response(404))
    respx.post(SCOPE).mock(return_value=httpx.Response(201, json={}))
    with pytest.raises(DhcpApiError, match="did not read back"):
        await _dhcp()


@respx.mock
@pytest.mark.parametrize(("status", "error"), [
    (401, DhcpApiAuthError), (422, DhcpScopeInvalidError), (409, DhcpApiError), (504, DhcpApiError)])
async def test_a_dhcp_answer_is_permanent_or_retried(hub, status, error):
    respx.get(SCOPE).mock(return_value=httpx.Response(404))
    respx.post(SCOPE).mock(return_value=httpx.Response(status, json={"error": {"message": "why"}}))
    with pytest.raises(error, match="why"):
        await _dhcp()
    assert (error in _PERMANENT_ACTIVITY_ERRORS) == (error is not DhcpApiError)


@respx.mock
@pytest.mark.parametrize("answer", [httpx.Response(200, text="<html>"), httpx.Response(200, json={"items": []})])
async def test_a_page_that_is_not_a_scope_is_not_taken_for_one(hub, answer):
    respx.get(SCOPE).mock(return_value=answer)
    with pytest.raises(DhcpApiError, match="not what the DHCP API documents"):
        await _dhcp()


@respx.mock
async def test_a_cluster_prepared_before_the_gateway_was_recorded_keeps_its_hand_made_scope(hub):
    hub["nodes"] = NODES_BEFORE
    result = await _dhcp()
    assert result.network is None and "by hand" in result.note and not respx.calls


def _wanted(segment: str = "10.1.5.0/24", profile: dict | None = None, **nodes) -> dict:
    return cluster_network.scope_request(CLUSTER, DOMAIN, {**NODES, **nodes}, profile or PROFILE, segment=segment)


@pytest.mark.parametrize(("gateway", "bounds", "excluded"), [
    ("10.1.5.1", ("10.1.5.2", "10.1.5.254"), []),
    ("10.1.5.100", ("10.1.5.1", "10.1.5.254"), [{"startAddress": "10.1.5.100", "endAddress": "10.1.5.100"}]),
])
def test_the_gateway_is_never_handed_out(gateway, bounds, excluded):
    scope = _wanted(gateway=gateway, infra_ips=[], control_plane_ips=[], compute_ips=[], bootstrap_ip=None)
    assert (scope["startRange"], scope["endRange"]) == bounds and scope["exclusions"] == excluded


def test_a_network_that_is_not_a_24_gets_its_own_mask_and_range():
    scope = _wanted("10.1.4.0/23", gateway="10.1.4.254")
    assert (scope["subnetMask"], scope["startRange"], scope["endRange"]) == ("255.255.254.0", "10.1.4.1", "10.1.5.254")
    assert scope["exclusions"][0] == {"startAddress": "10.1.4.254", "endAddress": "10.1.4.254"}, "the gateway, inside the range"


def test_the_sites_failover_gets_the_scopes_own_relationship():
    standby = {**PROFILE, "dhcp_lease_duration_days": 15,
               "dhcp_failover": {"partnerServer": "dhcp02", "mode": "HotStandby", "reservePercent": 5}}
    scope = _wanted(profile=standby)
    assert scope["leaseDurationDays"] == 15
    assert scope["failover"] == {"partnerServer": "dhcp02", "mode": "HotStandby", "serverRole": "Active", "reservePercent": 5,
                                 "loadBalancePercent": 0, "relationshipName": f"{CLUSTER.upper()}-failover",
                                 "maxClientLeadTimeMinutes": 60}, "the API answers 422 without a lead time"
    standby["dhcp_failover"]["maxClientLeadTimeMinutes"] = 30
    assert _wanted(profile=standby)["failover"]["maxClientLeadTimeMinutes"] == 30
    with pytest.raises(InstallerConfigRejectedError, match="dhcp_failover"):
        _wanted(profile={**PROFILE, "dhcp_failover": {"mode": "HotStandby"}})


def test_a_token_is_not_in_what_a_service_prints():
    assert "s3cret" not in repr(network_services.Service(DNS, "s3cret", "here"))
