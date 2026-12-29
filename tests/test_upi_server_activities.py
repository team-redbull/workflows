"""The upi-server worker's REAL activities, server-scan answered by respx and `oc` by a stand-in.

The workflow tests mock every activity, which is how a release that could not
even build its request went unseen (2026-12-27).
"""

from __future__ import annotations

import asyncio
import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import respx
import yaml
from httpx import Response
from kubernetes import client as k8s_client
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

from activities.upi_server import activities, node_api, node_image
from shared.exceptions import ServerNotAvailableError, UpiNodeAccessError, UpiNodeApiError
from shared.models.server_lifecycle import AcquiredServer, BmcEndpoint, BondMember
from shared.models.upi_lifecycle import AllocateUpiServerRequest, NodeIsoRequest, UpiServerLockRequest
from workflow_domains.upi_lifecycle.add_server_to_upi import AddServerToUpiWorkflow

SCAN = "http://server-scan.test/api/v1"
SERVER = AcquiredServer(id="srv_1", name="ocp-r760-tlv-abc", vendor="dell", bmc_vendor="DELL",
                        bmc=BmcEndpoint(host="10.9.9.9"), health_overall="HEALTHY", interfaces=[])
MEMBERS = [BondMember(logical_name="nic1", mac="aa:00:00:00:00:01", port_key="a"),
           BondMember(logical_name="nic2", mac="aa:00:00:00:00:02", port_key="b")]

ALLOCATE = AllocateUpiServerRequest(server_name=SERVER.name, cluster="ocp4-x", workflow_id="run-a", ttl_seconds=600)
OWN_LOCK = {"holder": activities.LOCK_HOLDER, "workflow_id": "run-a", "mce_cluster": "ocp4-x",
            "expires_at": (datetime.now(UTC) + timedelta(hours=3)).isoformat()}


@respx.mock
async def test_the_release_gives_back_only_this_runs_lock():
    route = respx.delete(f"{SCAN}/servers/srv_1/reservation").mock(return_value=Response(200, json={}))

    await ActivityEnvironment().run(activities.release_upi_server, UpiServerLockRequest(
        server=SERVER, cluster="ocp4-x", workflow_id="run-a", ttl_seconds=600))

    assert json.loads(route.calls[0].request.content) == {"holder": activities.LOCK_HOLDER, "workflow_id": "run-a"}


@pytest.mark.parametrize(("asked", "sent"), [
    ({"pattern": "^ocp-c203-mtl-tlv-", "zone": "az1"}, {"pattern": "^ocp-c203-mtl-tlv-", "zone": "az1"}),
    ({"pattern": "^ocp-c203-mtl-tlv-"}, {"pattern": "^ocp-c203-mtl-tlv-"}),   # any zone: the key is not sent
    ({"server_name": "ocp-c203-mtl-tlv-x"}, {"name": "ocp-c203-mtl-tlv-x"}),
])
@respx.mock
async def test_the_allocation_names_a_server_or_a_pool(asked, sent):
    route = respx.post(f"{SCAN}/servers/available").mock(return_value=Response(200, json={"items": [{
        "id": "srv_1", "name": SERVER.name, "vendor": "cisco", "bmc_vendor": "CISCO", "bmc": {"host": "10.9.9.9"},
        "health_overall": "HEALTHY", "interfaces": []}]}))

    await ActivityEnvironment().run(activities.allocate_upi_server, AllocateUpiServerRequest(
        cluster="ocp4-x", workflow_id="run-a", ttl_seconds=600, **asked))

    body = json.loads(route.calls[0].request.content)
    assert {k: body[k] for k in ("name", "pattern", "zone") if k in body} == sent


def _refused_but_on_record(**detail) -> respx.Route:
    """server-scan refuses the allocation; its record of the server is `detail`. The reservation's route."""
    respx.post(f"{SCAN}/servers/available").mock(return_value=Response(503, json={
        "code": "NO_AVAILABLE_SERVER", "detail": "locked"}))
    respx.get(f"{SCAN}/servers").mock(return_value=Response(200, json={
        "items": [{"id": "srv_1", "name": SERVER.name}], "total": 1}))
    respx.get(f"{SCAN}/servers/srv_1").mock(return_value=Response(200, json={
        "id": "srv_1", "name": SERVER.name, "identity": {"vendor": "dell"},
        "network": {"bmc": {"host": "10.9.9.9"}, "interfaces": []}, "health": {"overall": "HEALTHY"}, **detail}))
    return respx.post(f"{SCAN}/servers/srv_1/reservation").mock(return_value=Response(200, json={}))


@respx.mock
async def test_a_rerun_takes_over_its_own_lock():
    reserve = _refused_but_on_record(reservation=OWN_LOCK)

    server = await ActivityEnvironment().run(activities.allocate_upi_server, ALLOCATE)

    assert (server.id, server.bmc.host) == ("srv_1", "10.9.9.9")
    body = json.loads(reserve.calls[0].request.content)
    assert (body["holder"], body["workflow_id"], body["ttl_seconds"]) == (activities.LOCK_HOLDER, "run-a", 600)


@pytest.mark.parametrize("detail", [
    {"reservation": {**OWN_LOCK, "workflow_id": "run-b"}},                      # another run's
    {"reservation": {**OWN_LOCK, "holder": "add-server-to-mce"}},               # another workflow's
    {"reservation": {**OWN_LOCK, "expires_at": "2020-01-01T00:00:00+00:00"}},   # lapsed: not what refused it
    {"reservation": OWN_LOCK, "openshift": {"lifecycle_state": "INSTALLED"}},   # a cluster holds it
    {"reservation": OWN_LOCK, "maintenance": {"enabled": True}},
])
@respx.mock
async def test_any_other_refusal_stays_a_refusal(detail):
    reserve = _refused_but_on_record(**detail)

    with pytest.raises(ServerNotAvailableError):
        await ActivityEnvironment().run(activities.allocate_upi_server, ALLOCATE)
    assert not reserve.called


async def test_builds_over_the_cap_wait_their_turn(tmp_path: Path, monkeypatch):
    monkeypatch.setattr(activities._settings, "iso_dir", str(tmp_path))
    monkeypatch.setattr(activities._settings, "iso_base_url", "http://isos")
    monkeypatch.setattr(activities._settings, "node_image_max_parallel_builds", 2)
    monkeypatch.setattr(activities, "_BUILD_SLOTS", None)
    running = most = 0

    async def build(*, store: Path, hostname: str, **_kwargs) -> Path:
        nonlocal running, most
        running += 1
        most = max(most, running)
        await asyncio.sleep(0.02)
        running -= 1
        if hostname == "w0":
            raise RuntimeError("a failed build gives its slot back too")
        iso = store / f"{hostname}.iso"
        iso.write_bytes(b"iso")
        return iso

    monkeypatch.setattr(node_image, "build", build)
    results = await asyncio.wait_for(asyncio.gather(*(
        ActivityEnvironment().run(activities.build_node_iso, NodeIsoRequest(
            hostname=f"w{i}", root_device="/dev/nvme0n1", members=MEMBERS, bond_mode="802.3ad", vlan_id=105))
        for i in range(6)), return_exceptions=True), timeout=10)

    assert most == 2
    assert isinstance(results[0], RuntimeError) and [r.url for r in results[1:]] == [
        f"http://isos/w{i}.iso" for i in range(1, 6)]


@pytest.fixture
def built_iso(tmp_path: Path, monkeypatch) -> Path:
    """w1's ISO, built by an `oc` whose "ISO" is the nodes-config.yaml it was given (`node-image create --dir=<dir>`)."""
    oc = tmp_path / "oc"
    oc.write_text('#!/bin/sh\ndir="${4#--dir=}"\ncp "$dir/nodes-config.yaml" "$dir/node.iso"\n')
    oc.chmod(0o755)
    monkeypatch.setattr(activities, "OC_BIN", str(oc))
    monkeypatch.setattr(activities, "_BUILD_SLOTS", None)
    monkeypatch.setattr(activities._settings, "iso_dir", str(tmp_path / "isos"))
    return tmp_path / "isos" / "w1.iso"


async def test_an_iso_is_reused_only_for_the_same_install_disk(built_iso: Path, caplog):
    """Else a retry that adds `root_device`, or drops it, would boot the ISO of the other choice."""
    caplog.set_level("INFO")

    async def build(root_device: str | None) -> tuple[bool, bool]:
        iso = await ActivityEnvironment().run(activities.build_node_iso, NodeIsoRequest(
            hostname="w1", root_device=root_device, members=MEMBERS, bond_mode="802.3ad", vlan_id=105))
        return iso.built, "rootDeviceHints" in built_iso.read_text()

    assert [await build(disk) for disk in (None, None, "/dev/sda", "/dev/sda", None)] == [
        (True, False), (False, False), (True, True), (False, True), (True, False)]
    logged = [m.split("install disk: ")[1].split(")")[0] for m in caplog.messages if "install disk: " in m]
    assert logged == ["the installer's choice", "/dev/sda", "the installer's choice"]


async def test_the_node_installs_with_the_workers_mtu(built_iso: Path, monkeypatch):
    """9000 unless the chart says otherwise; an ISO of another MTU is built again."""
    async def build() -> tuple[bool, set[int]]:
        iso = await ActivityEnvironment().run(activities.build_node_iso, NodeIsoRequest(
            hostname="w1", members=MEMBERS, bond_mode="802.3ad", vlan_id=105))
        host = yaml.safe_load(built_iso.read_text())["hosts"][0]
        return iso.built, {i["mtu"] for i in host["networkConfig"]["interfaces"]}

    assert await build() == (True, {9000})
    monkeypatch.setattr(activities._settings, "node_image_mtu", 1500)
    assert await build() == (True, {1500})


@pytest.mark.parametrize("package", [
    "rsync",  # without it oc falls back to tar, which never finds the ISO (the Dockerfile says why)
    "chromium",  # the chart's browser sidecar is this image: it runs Cisco's KVM page
])
def test_the_image_holds_the_programs_the_boot_needs(package):
    dockerfile = Path(node_image.__file__).with_name("Dockerfile").read_text(encoding="utf-8")
    runtime = dockerfile[dockerfile.rindex("\nFROM "):]
    installs = [line for line in runtime.replace("\\\n", " ").splitlines() if "apt-get install" in line]
    assert any(package in line.split() for line in installs)


async def test_a_cancelled_build_kills_oc(tmp_path: Path):
    pid_file = tmp_path / "pid"
    oc = tmp_path / "oc"
    oc.write_text(f"#!/bin/sh\necho $$ > {pid_file}\nexec sleep 60\n")
    oc.chmod(0o755)
    build = asyncio.create_task(node_image.build(
        oc_bin=str(oc), store=tmp_path / "isos", hostname="w1", config_text="hosts: []", config_sha256="x",
        registry_config="", insecure=False, heartbeat=lambda: None))
    while not (pid_file.exists() and pid_file.read_text().strip()):
        await asyncio.sleep(0.01)

    build.cancel()
    with pytest.raises(asyncio.CancelledError):
        await build

    with pytest.raises(ProcessLookupError):
        os.kill(int(pid_file.read_text()), 0)
    assert list((tmp_path / "isos").iterdir()) == []


@pytest.mark.parametrize(("status", "error"), [
    (400, UpiNodeAccessError), (403, UpiNodeAccessError), (422, UpiNodeAccessError),   # never accepted: permanent
    (401, UpiNodeApiError), (409, UpiNodeApiError), (500, UpiNodeApiError),
])
async def test_a_request_the_cluster_will_never_take_is_not_retried(status, error):
    def refuse():
        raise k8s_client.ApiException(status=status, reason="no")

    with pytest.raises(error):
        await node_api._call("a test", refuse)


async def test_a_boot_that_closed_just_before_its_release_does_not_fail_a_joined_run():
    class Closed:
        """A child that ended between the parent's look and its signal."""

        def done(self) -> bool:
            return False

        async def signal(self, *_args) -> None:
            raise ApplicationError("Unable to signal external workflow because it was not found")

        def __await__(self):
            async def result():
                return "how it ended"
            return result().__await__()

    assert await AddServerToUpiWorkflow()._release_iso(Closed(), "w1", "ocp4-x") == ("how it ended", None)
