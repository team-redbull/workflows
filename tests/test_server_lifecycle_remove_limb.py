"""remove-server-from-mce's limb activities against a fake cluster API.

What matters is which Agents count as the host's, when an Agent counts as
bound, that the activities that ACT re-check the binding first, and that the
host's delete leaves metal3's finalizer and the BMC Secret to metal3.
"""

from __future__ import annotations

import httpx
import pytest
import respx

from activities.server_lifecycle import activities, cluster_api, server_scan
from activities.server_lifecycle.bmh_resources import AGENT_BMH_LABEL
from shared.exceptions import AgentBoundToClusterError, ServerScanAuthError, ServerScanError
from shared.models.server_lifecycle import (
    AgentDeleteRequest,
    BmcSecretRef,
    BmhRef,
    HostDeleteRequest,
    HostPowerRequest,
)

SERVER = "ocp-cisco-m6-bat-yam-64c-512gb-FCH0001"
BMH = SERVER.lower()
NS = "inventory"
REF = BmhRef(server_name=SERVER, namespace=NS)


def _agent(name: str, *, label: str | None = None, macs=(), bound_to: str | None = None) -> dict:
    agent = {
        "metadata": {"name": name, "labels": {AGENT_BMH_LABEL: label} if label else {}},
        "spec": {"approved": True},
        "status": {"inventory": {"interfaces": [{"macAddress": m} for m in macs]}},
    }
    if bound_to:
        agent["spec"]["clusterDeploymentName"] = {"name": bound_to, "namespace": "clusters"}
    return agent


LEGACY_NMSTATE = f"nmstate-config-{BMH}"


class _FakeCluster:
    def __init__(self, *, bmh=True, nmstate=True, agents=(), nmstate_name=None, bmc_address=None):
        self.objects: dict[tuple[str, str], dict] = {}
        if bmh:
            self.objects[("baremetalhosts", BMH)] = {
                "spec": {"bootMACAddress": "00:25:B5:00:00:01", "online": True,
                         "bmc": {"credentialsName": f"cisco-ucs-{BMH}",
                                 **({"address": bmc_address} if bmc_address else {})}},
                "status": {"poweredOn": True},
            }
        if nmstate:
            # Named after the server; `nmstate-config-<server>` until 2026-11-25.
            self.objects[("nmstateconfigs", nmstate_name or BMH)] = {
                "spec": {"interfaces": [{"name": "nic1", "macAddress": "00:25:b5:00:00:01"},
                                        {"name": "nic2", "macAddress": "00:25:b5:00:00:02"}]}
            }
        for agent in agents:
            self.objects[("agents", agent["metadata"]["name"])] = agent
        self.patches: list = []
        self.deleted: list = []

    async def read_custom_object(self, *, plural, name, **_):
        return self.objects.get((plural, name))

    async def list_custom_objects(self, *, plural, **_):
        return [obj for (p, _n), obj in self.objects.items() if p == plural]

    async def patch_custom_object(self, *, plural, name, body, **_):
        self.patches.append((plural, name, body))
        return (plural, name) in self.objects

    async def delete_custom_object(self, *, plural, name, **_):
        self.deleted.append((plural, name))
        return self.objects.pop((plural, name), None) is not None


@pytest.fixture
def cluster(monkeypatch):
    """Swap the cluster layer; server-scan answers `scan_macs` for the server."""

    def _install(fake: _FakeCluster, scan_macs: list[str] | None = None) -> _FakeCluster:
        for fn in ("read_custom_object", "list_custom_objects", "patch_custom_object",
                   "delete_custom_object"):
            monkeypatch.setattr(cluster_api, fn, getattr(fake, fn))

        async def _macs(_url, _token, server_name):
            assert server_name == SERVER
            return list(scan_macs or [])

        monkeypatch.setattr(server_scan, "server_macs_by_name", _macs)
        return fake

    return _install


class TestInspect:
    async def test_agents_are_matched_by_bmh_label_or_by_mac_and_others_ignored(self, cluster):
        cluster(_FakeCluster(agents=[
            _agent("by-label", label=BMH),
            _agent("by-mac", macs=["00:25:B5:00:00:02"]),       # case differs: still a match
            _agent("someone-else", macs=["aa:aa:aa:aa:aa:aa"]),
        ]))
        state = await activities.inspect_inventory_host(REF)

        assert state.bmh_found and state.nmstate_found and state.powered_on is True
        assert sorted(a.name for a in state.agents) == ["by-label", "by-mac"]
        assert state.bound_agents == []

    async def test_the_bmh_bmc_address_is_reported_for_the_power_on(self, cluster):
        address = "idrac-virtualmedia://10.11.1.229/redfish/v1/Systems/System.Embedded.1"
        cluster(_FakeCluster(bmc_address=address))
        state = await activities.inspect_inventory_host(REF)
        assert state.bmc_address == address

    async def test_no_bmh_or_no_address_reports_none_but_always_emits_the_key(self, cluster):
        # The workflow keys on the key's PRESENCE (CLAUDE.md §5): a null is still sent.
        for fake in (_FakeCluster(bmh=False), _FakeCluster()):
            cluster(fake)
            state = await activities.inspect_inventory_host(REF)
            assert state.bmc_address is None
            assert "bmc_address" in state.model_fields_set

    async def test_a_bound_agent_reports_its_cluster(self, cluster):
        cluster(_FakeCluster(agents=[_agent("a1", label=BMH, bound_to="hc-01")]))
        state = await activities.inspect_inventory_host(REF)
        assert [a.cluster_deployment for a in state.bound_agents] == ["clusters/hc-01"]

    async def test_an_agent_whose_bmh_is_gone_is_found_by_server_scans_macs(self, cluster):
        """No BMH, no NMStateConfig, no BMAC label — only server-scan knows its MACs."""
        cluster(
            _FakeCluster(bmh=False, nmstate=False, agents=[
                _agent("orphan", macs=["00:25:b5:00:00:07"]),
                _agent("someone-else", macs=["aa:aa:aa:aa:aa:aa"]),
            ]),
            scan_macs=["00:25:b5:00:00:07", "00:25:b5:00:00:08"],
        )
        state = await activities.inspect_inventory_host(REF)

        assert not state.bmh_found and not state.nmstate_found
        assert [a.name for a in state.agents] == ["orphan"]
        assert state.server_scan_macs == ["00:25:b5:00:00:07", "00:25:b5:00:00:08"]

    async def test_nothing_there_is_not_an_error(self, cluster):
        cluster(_FakeCluster(bmh=False, nmstate=False))
        state = await activities.inspect_inventory_host(REF)
        assert not (state.bmh_found or state.nmstate_found or state.agents)

    async def test_every_mac_the_host_is_known_by_is_reported_for_the_pxe_cleanup(self, cluster):
        cluster(_FakeCluster(), scan_macs=["00:25:b5:00:00:02", "00:25:b5:00:00:09"])
        state = await activities.inspect_inventory_host(REF)
        # BMH boot MAC (upper case there) + NMStateConfig + server-scan, deduped.
        assert state.macs == ["00:25:b5:00:00:01", "00:25:b5:00:00:02", "00:25:b5:00:00:09"]
        # Emitted explicitly, even when empty — the workflow keys on its presence.
        assert "macs" in state.model_fields_set

    async def test_no_mac_at_all_is_still_emitted(self, cluster):
        cluster(_FakeCluster(bmh=False, nmstate=False))
        state = await activities.inspect_inventory_host(REF)
        assert state.macs == [] and "macs" in state.model_fields_set

    async def test_a_vms_host_says_where_its_vm_lives(self, cluster):
        """add-server-to-mce labels a VM's BareMetalHost; the removal follows them to the VM."""
        fake = _FakeCluster()
        fake.objects[("baremetalhosts", BMH)]["metadata"] = {"labels": {
            "redbull.io/kv-cluster": "ocp4-prod-kv-five-az1-a",
            "redbull.io/created-by": "0196f6a2-1111-7222-8333-444455556666",
        }}
        cluster(fake)
        state = await activities.inspect_inventory_host(REF)
        assert (state.vm_kv_cluster, state.vm_created_by) == (
            "ocp4-prod-kv-five-az1-a", "0196f6a2-1111-7222-8333-444455556666",
        )

    @pytest.mark.parametrize("bmh", [True, False], ids=["bare-metal-host", "no-host"])
    async def test_no_labels_is_none_and_the_keys_are_still_emitted(self, cluster, bmh):
        cluster(_FakeCluster(bmh=bmh))
        state = await activities.inspect_inventory_host(REF)
        assert (state.vm_kv_cluster, state.vm_created_by) == (None, None)
        assert {"vm_kv_cluster", "vm_created_by"} <= state.model_fields_set


SS = "http://server-scan.test/api/v1"


class TestServerScanMacsByName:
    @respx.mock
    async def test_the_exact_name_match_contributes_every_mac(self):
        respx.get(f"{SS}/servers").mock(return_value=httpx.Response(200, json={"items": [
            {"id": "srv_1", "name": SERVER},
            {"id": "srv_2", "name": SERVER + "-OTHER"},      # a prefix hit, not this machine
        ]}))
        respx.get(f"{SS}/servers/srv_1").mock(return_value=httpx.Response(200, json={
            "name": SERVER,
            "identity": {"nic_macs": ["00:25:B5:00:00:01", "00:25:B5:00:00:09"]},
            "network": {"interfaces": [{"name": "eth0", "mac": "00:25:b5:00:00:02"}]},
        }))
        other = respx.get(f"{SS}/servers/srv_2")

        macs = await server_scan.server_macs_by_name(SS, "t", SERVER.lower())

        assert macs == ["00:25:b5:00:00:01", "00:25:b5:00:00:02", "00:25:b5:00:00:09"]
        assert not other.called

    @respx.mock
    async def test_an_unknown_server_is_no_macs_not_an_error(self):
        respx.get(f"{SS}/servers").mock(return_value=httpx.Response(200, json={"items": []}))
        assert await server_scan.server_macs_by_name(SS, "t", SERVER) == []

    @respx.mock
    async def test_a_rejected_token_is_permanent(self):
        respx.get(f"{SS}/servers").mock(return_value=httpx.Response(403))
        with pytest.raises(ServerScanAuthError):
            await server_scan.server_macs_by_name(SS, "bad", SERVER)

    @respx.mock
    async def test_a_huge_error_page_is_cut_before_it_becomes_the_error(self):
        # A proxy's page in front of server-scan: the run sees its start, not
        # megabytes that would fail it as "Failure exceeds size limit.".
        respx.get(f"{SS}/servers").mock(return_value=httpx.Response(502, text="y" * (3 << 20)))
        with pytest.raises(ServerScanError) as excinfo:
            await server_scan.server_macs_by_name(SS, "t", SERVER)
        assert len(str(excinfo.value)) < 1_000
        assert "more characters cut" in str(excinfo.value)


class TestPowerOff:
    async def test_it_patches_online_false_on_the_lowercased_bmh(self, cluster):
        fake = cluster(_FakeCluster(agents=[_agent("a1", label=BMH)]))
        assert await activities.set_host_online(HostPowerRequest(
            server_name=SERVER, namespace=NS, online=False, agents_must_be_unbound=["a1"]
        )) is True
        assert fake.patches == [("baremetalhosts", BMH, {"spec": {"online": False}})]

    async def test_an_agent_bound_since_the_inspection_stops_the_power_off(self, cluster):
        fake = cluster(_FakeCluster(agents=[_agent("a1", label=BMH, bound_to="hc-01")]))
        with pytest.raises(AgentBoundToClusterError, match="hc-01"):
            await activities.set_host_online(HostPowerRequest(
                server_name=SERVER, namespace=NS, online=False, agents_must_be_unbound=["a1"]
            ))
        assert fake.patches == []


class TestTheNmstateconfigNameUsedBefore:
    """A host installed before 2026-11-25 has `nmstate-config-<server>`: found and deleted too."""

    async def test_inspect_finds_it_and_its_macs(self, cluster):
        cluster(_FakeCluster(bmh=False, nmstate_name=LEGACY_NMSTATE,
                             agents=[_agent("by-mac", macs=["00:25:b5:00:00:02"])]))
        state = await activities.inspect_inventory_host(REF)

        assert state.nmstate_found
        assert "00:25:b5:00:00:02" in state.macs
        assert [a.name for a in state.agents] == ["by-mac"]

    async def test_the_delete_removes_it(self, cluster):
        fake = cluster(_FakeCluster(nmstate_name=LEGACY_NMSTATE))
        result = await activities.delete_host_resources(HostDeleteRequest(
            server_name=SERVER, namespace=NS, agents_must_be_unbound=[]
        ))

        assert result.removed == [f"NMStateConfig/{LEGACY_NMSTATE}", f"BareMetalHost/{BMH}"]
        assert not [key for key in fake.objects if key[0] == "nmstateconfigs"]


class TestDeleteHostResources:
    async def test_the_nmstateconfig_and_the_bmh_are_deleted_and_nothing_else_touched(self, cluster):
        fake = cluster(_FakeCluster(agents=[_agent("a1", label=BMH)]))
        result = await activities.delete_host_resources(HostDeleteRequest(
            server_name=SERVER, namespace=NS, agents_must_be_unbound=["a1"]
        ))

        # Both names an NMStateConfig may be under are tried, then the host.
        assert fake.deleted == [
            ("nmstateconfigs", BMH),
            ("nmstateconfigs", LEGACY_NMSTATE),
            ("baremetalhosts", BMH),
        ]
        # No `detached` annotation, no `spec.online`, no finalizer: metal3
        # deprovisions the host — powers it off — before it lets the BMH go.
        assert fake.patches == []
        assert result.removed == [f"NMStateConfig/{BMH}", f"BareMetalHost/{BMH}"]
        # Named for after the host is gone: metal3 needs it for the power-off.
        assert result.bmc_secret == f"cisco-ucs-{BMH}"

    async def test_an_agent_bound_since_the_inspection_stops_the_delete(self, cluster):
        fake = cluster(_FakeCluster(agents=[_agent("a1", label=BMH, bound_to="hc-01")]))
        with pytest.raises(AgentBoundToClusterError, match="hc-01"):
            await activities.delete_host_resources(HostDeleteRequest(
                server_name=SERVER, namespace=NS, agents_must_be_unbound=["a1"]
            ))
        assert fake.deleted == []

    async def test_a_host_already_gone_is_success(self, cluster):
        fake = cluster(_FakeCluster(bmh=False, nmstate=False))
        result = await activities.delete_host_resources(
            HostDeleteRequest(server_name=SERVER, namespace=NS)
        )
        assert result.removed == [] and result.bmc_secret is None
        assert fake.patches == []


@pytest.mark.parametrize("outlived", [True, False])
async def test_the_bmc_secret_is_deleted_by_the_name_the_host_gave(monkeypatch, outlived):
    deleted: list[tuple[str, str]] = []

    async def _delete(namespace: str, name: str) -> bool:
        deleted.append((namespace, name))
        return outlived

    monkeypatch.setattr(cluster_api, "delete_secret_if_present", _delete)
    assert await activities.delete_bmc_secret(BmcSecretRef(namespace=NS, name="cisco-ucs-x")) is outlived
    assert deleted == [(NS, "cisco-ucs-x")]


class TestDeleteAgents:
    async def test_unbound_agents_are_deleted_and_missing_ones_reported_absent(self, cluster):
        fake = cluster(_FakeCluster(agents=[_agent("a1", label=BMH)]))
        result = await activities.delete_agents(AgentDeleteRequest(namespace=NS, names=["a1", "gone"]))
        assert result.deleted == ["a1"] and result.absent == ["gone"]
        assert fake.deleted == [("agents", "a1")]

    async def test_a_bound_agent_is_never_deleted(self, cluster):
        fake = cluster(_FakeCluster(agents=[_agent("a1", label=BMH, bound_to="hc-01")]))
        with pytest.raises(AgentBoundToClusterError):
            await activities.delete_agents(AgentDeleteRequest(namespace=NS, names=["a1"]))
        assert fake.deleted == []
