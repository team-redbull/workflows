"""provision-dell-server END TO END: the real workflow, the REAL activities and their
real httpx calls, against tests/dell_simulator.py served over HTTPS.

Nothing between the workflow and the wire is mocked: the activities read their
settings, open their own clients, speak Redfish to an "iDRAC" on 127.0.0.2:443
and REST to an "OME", a naming service and server-scan. The simulator is built
from Dell's own client code (see its docstring), so what this proves is that
the limb and the workflow agree with each other AND with the shapes and rules
Dell's code relies on. What it cannot prove is the one thing only real hardware
can: that an actual OME and iDRAC behave as Dell's code expects.

Needs two things a laptop or CI runner usually has: permission to bind 443 on
127.0.0.2 (the limb addresses an iDRAC by bare IP, so port 443 is not
negotiable) and an `openssl` binary for the throwaway certificate. Without
either, the module is skipped rather than failed.
"""

from __future__ import annotations

import asyncio
import os
import shutil
import socket
import subprocess
import threading
import time
import uuid
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass

import pytest
import uvicorn
from temporalio.client import Client, WorkflowFailureError
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.exceptions import ActivityError, ApplicationError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

import activities.server_provisioning.activities as limb
from shared.consts import (
    PROVISION_DELL_SERVER_WORKFLOW_QUEUE,
    SERVER_PROVISIONING_ACTIVITY_QUEUE,
)
from shared.models.server_provisioning import (
    ProvisionDellServerInput,
    ProvisionDellServerResult,
    ProvisionDellServerRunArgs,
)
from tests import dell_simulator as sim
from workflow_domains.server_provisioning.provision_dell_server import (
    ProvisionDellServerWorkflow,
)

IDRAC_IP = "127.0.0.2"
SITE = "israel"
TARGET = "Target-Pw1"
FACTORY = ["calvin", "Factory-Pw2"]

LIMB_ACTIVITIES = [
    limb.probe_idrac_credentials,
    limb.check_idrac_login,
    limb.read_idrac_identity,
    limb.clear_idrac_os_hostname,
    limb.set_idrac_root_password,
    limb.verify_bios_configuration,
    limb.stage_bios_attributes,
    limb.read_storage_layout,
    limb.stage_storage_config,
    limb.apply_staged_idrac_jobs,
    limb.get_idrac_jobs,
    limb.find_ome_device,
    limb.start_ome_discovery,
    limb.get_ome_job,
    limb.deploy_ome_template,
    limb.read_ome_template,
    limb.get_ome_profile,
    limb.request_server_name,
    limb.find_in_server_scan,
]


def _can_bind(host: str, port: int) -> bool:
    with socket.socket() as s:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            s.bind((host, port))
        except OSError:
            return False
    return True


pytestmark = pytest.mark.skipif(
    shutil.which("openssl") is None or not _can_bind(IDRAC_IP, 443),
    reason="needs openssl and permission to bind 127.0.0.2:443",
)


@pytest.fixture(scope="module")
def certificate(tmp_path_factory) -> tuple[str, str]:
    directory = tmp_path_factory.mktemp("tls")
    key, cert = directory / "key.pem", directory / "cert.pem"
    subprocess.run(
        ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
         "-subj", "/CN=dell-simulator", "-keyout", str(key), "-out", str(cert)],
        check=True,
        capture_output=True,
    )
    return str(key), str(cert)


class _Served:
    """One uvicorn server on its own thread, stopped on exit."""

    def __init__(self, app, host: str, port: int, certificate: tuple[str, str]) -> None:
        key, cert = certificate
        config = uvicorn.Config(app, host=host, port=port, ssl_keyfile=key, ssl_certfile=cert, log_level="warning")
        self.server = uvicorn.Server(config)
        self.thread = threading.Thread(target=self.server.run, daemon=True)

    def __enter__(self) -> _Served:
        self.thread.start()
        deadline = time.monotonic() + 10
        while not self.server.started:
            if time.monotonic() > deadline:
                raise RuntimeError("simulator did not start")
            time.sleep(0.02)
        return self

    def __exit__(self, *exc_info) -> None:
        self.server.should_exit = True
        self.thread.join(timeout=10)


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@dataclass
class World:
    idrac: sim.IdracSim
    ome: sim.OmeSim
    scan: sim.ScanSim


@pytest.fixture
def world(request, certificate, monkeypatch) -> Iterator[World]:
    generation = getattr(request, "param", 9)
    idrac = sim.IdracSim.for_generation(generation, root_password="calvin")
    ome = sim.OmeSim(idrac=idrac, idrac_ip=IDRAC_IP, template_root_password=TARGET)
    scan = sim.ScanSim(ome=ome)
    port = _free_port()
    base = f"https://127.0.0.1:{port}"

    # httpx honours HTTPS_PROXY but not CIDR entries in NO_PROXY, so on a host
    # with a proxy configured the simulator must be named explicitly.
    for variable in ("NO_PROXY", "no_proxy"):
        existing = [v for v in (os.environ.get(variable) or "").split(",") if v]
        monkeypatch.setenv(variable, ",".join([*existing, "127.0.0.1", IDRAC_IP]))

    settings = limb._settings
    monkeypatch.setattr(settings, "ome_url", base)
    monkeypatch.setattr(settings, "ome_username", ome.username)
    monkeypatch.setattr(settings, "ome_password", ome.password)
    monkeypatch.setattr(settings, "idrac_username", "root")
    monkeypatch.setattr(settings, "idrac_root_password", TARGET)
    monkeypatch.setattr(settings, "idrac_factory_passwords", FACTORY)
    monkeypatch.setattr(settings, "dell_templates", {idrac.model: {idrac.firmware: ome.template_name}})
    monkeypatch.setattr(settings, "server_namer_url", f"{base}/namer/rename")
    monkeypatch.setattr(settings, "server_scan_url", f"{base}/scan/api/v1")

    with _Served(sim.idrac_app(idrac), IDRAC_IP, 443, certificate), _Served(
        sim.services_app(ome, scan), "127.0.0.1", port, certificate
    ):
        yield World(idrac, ome, scan)


Runner = Callable[[], Awaitable[ProvisionDellServerResult]]


async def _temporal_run() -> ProvisionDellServerResult:
    env = await WorkflowEnvironment.start_time_skipping()
    try:
        config = env.client.config()
        config["data_converter"] = pydantic_data_converter
        client = Client(**config)
        async with Worker(
            client, task_queue=PROVISION_DELL_SERVER_WORKFLOW_QUEUE, workflows=[ProvisionDellServerWorkflow]
        ), Worker(client, task_queue=SERVER_PROVISIONING_ACTIVITY_QUEUE, activities=LIMB_ACTIVITIES):
            return await asyncio.wait_for(
                client.execute_workflow(
                    ProvisionDellServerWorkflow.run,
                    ProvisionDellServerRunArgs(input=ProvisionDellServerInput(idrac_ip=IDRAC_IP, site=SITE)),
                    id=f"e2e-{uuid.uuid4()}",
                    task_queue=PROVISION_DELL_SERVER_WORKFLOW_QUEUE,
                ),
                timeout=120,
            )
    finally:
        await env.shutdown()


# Swappable so the same scenarios can be driven by another runner.
run_workflow: Runner = _temporal_run


async def _run() -> ProvisionDellServerResult:
    return await run_workflow()


async def _failure() -> ApplicationError:
    with pytest.raises((WorkflowFailureError, ApplicationError)) as info:
        await _run()
    error = info.value
    while isinstance(error, (WorkflowFailureError, ActivityError)):
        error = error.cause
    assert isinstance(error, ApplicationError)
    return error


async def test_a_factory_fresh_server_is_provisioned_end_to_end(world: World):
    result = await _run()

    assert result.service_tag == world.idrac.service_tag
    assert result.initial_credential == "factory-1"  # arrived on calvin
    # The factory OS hostname is gone, so OME shows the machine's address next
    # to its profile. Cleared before OME ever discovered it.
    assert world.idrac.os_hostname == "" and result.os_hostname_cleared
    token = world.idrac.model.split()[-1].lower()
    assert result.profile_name == f"ocp-{token}-mtl-{SITE}-{world.idrac.service_tag.lower()}"
    # The run finished on its own configuration work. server-scan has not
    # collected the machine yet (its simulator needs 3 reads), and that is
    # deliberately not something the run waits for.
    assert world.scan.current() is None

    # Root was moved onto the target password over Redfish, BEFORE OME saw the
    # machine — so OME was discovered ONCE, with the password root keeps, and
    # its credential can never go stale. This is what replaced the rediscovery.
    assert world.idrac.root_password == TARGET
    assert world.idrac.password_writes == [TARGET]
    assert world.ome.device_credential == TARGET
    assert len(world.ome.discovery_posts) == 1
    assert world.ome.deploy_calls == 1

    # Storage: one reboot; RAID 1 over the BOSS pair; every PERC drive Non-RAID,
    # the NVMe one (DellPCIeSSD) included; the CPU-attached NVMe untouched.
    assert len(world.idrac.resets) == 1
    [volume] = world.idrac.volumes[sim.BOSS]
    assert volume["RAIDType"] == "RAID1" and len(volume["Links"]["Drives"]) == 2
    perc = [d for d in world.idrac.drives if d.controller == sim.PERC]
    assert [d.status for d in perc] == ["NonRAID"] * 4
    assert result.boss_raid1_created and result.non_raid_drives_converted == 4

    # The template deployment really did apply its BIOS attributes, so the
    # verification finds nothing to fix and nothing is staged over Redfish.
    assert world.idrac.bios["SysProfile"] == "PerfOptimized"
    assert "System Profile" in world.ome.template_applied
    assert result.bios_attributes_checked == 2
    assert result.bios_attributes_remediated == 0
    assert result.bios_attributes_unverified == 0
    assert world.ome.deploy_calls == 1

    # No OME session left open behind the run.
    assert world.ome.open_sessions == set()


async def test_a_second_run_changes_nothing(world: World):
    await _run()
    resets, deploys, posts = len(world.idrac.resets), world.ome.deploy_calls, len(world.ome.discovery_posts)
    jobs = set(world.idrac.jobs)

    result = await _run()

    assert result.initial_credential == "target"
    assert not result.boss_raid1_created and result.non_raid_drives_converted == 0
    assert (len(world.idrac.resets), world.ome.deploy_calls, len(world.ome.discovery_posts)) == (
        resets,
        deploys,
        posts,
    )
    assert set(world.idrac.jobs) == jobs


async def test_an_unknown_root_password_never_trips_more_than_one_block_per_round(world: World):
    world.idrac.root_password = "nobody-knows"
    error = await _failure()
    assert error.type == "IdracCredentialsRejectedError"
    # Three rounds of at most three candidates — nothing retried behind the probe.
    assert len(world.idrac.login_attempts) <= 9
    assert world.ome.discovery_posts == []


async def test_a_server_in_use_is_never_touched(world: World):
    world.scan.claimed_by = ("INSTALLED", "ocp4-prod")
    error = await _failure()
    assert error.type == "ServerAlreadyInstalledError"
    assert world.ome.discovery_posts == [] and world.idrac.resets == []


async def test_a_boss_without_raid1_fails_before_anything_is_staged(world: World):
    world.idrac.boss_raid_types = ["RAID0"]
    error = await _failure()
    assert error.type == "IdracRequestRejectedError"
    assert world.idrac.jobs == {} and world.idrac.resets == []


async def test_a_template_carrying_the_idracs_own_address_is_refused(world: World):
    """The audit against a real OME AttributeDetails payload.

    A template captured from a reference server carries THAT server's iDRAC
    address. Deploying it would move this machine's address or reset it to
    DHCP, and no remote call could bring it back — so the run refuses before it
    writes anything at all.
    """
    world.ome.template_attribute_groups.append(
        {
            "DisplayName": "iDRAC",
            "SubAttributeGroups": [
                {
                    "DisplayName": "IPv4 Information",
                    "SubAttributeGroups": [],
                    "Attributes": [
                        {"AttributeId": 70, "DisplayName": "Address",
                         "Value": "10.9.9.9", "IsIgnored": False},
                    ],
                }
            ],
        }
    )
    error = await _failure()
    assert error.type == "TemplateUnsafeError"
    # Nothing was written: the machine is still on its factory password, still
    # carries its factory hostname, and OME never saw it.
    assert world.idrac.root_password == "calvin"
    assert world.idrac.password_writes == []
    assert world.idrac.os_hostname == "Miniwinpc"
    assert world.ome.discovery_posts == [] and world.ome.deploy_calls == 0


@pytest.mark.parametrize("world", [9, 10], indirect=True)
async def test_both_supported_idrac_generations_are_provisioned(world: World):
    """iDRAC9 and iDRAC10 put the root account in different places — 9 under the
    Manager, 10 under AccountService — and the limb has to find it without being
    told which machine it is talking to."""
    result = await _run()

    assert result.model == world.idrac.model
    assert world.idrac.root_password == TARGET
    assert world.idrac.password_writes == [TARGET]
    # Whichever collection this generation serves, exactly one was written.
    assert len(world.ome.discovery_posts) == 1
    token = world.idrac.model.split()[-1].lower()
    assert result.profile_name.startswith(f"ocp-{token}-mtl-")


async def test_a_setting_the_deployment_silently_skipped_is_fixed(world: World):
    """The case the whole verification exists for.

    SCP import is a "continue on error" operation: the job reports Completed
    while one attribute never applied. Nothing in OME says so — only reading the
    value back does.
    """
    world.ome.template_apply_failures = {"System Profile"}
    result = await _run()

    # The deployment claimed success and did apply the rest.
    assert world.ome.deploy_calls == 1
    assert world.ome.template_applied == ["Boot Mode"]
    # The run caught it, staged it over Redfish, and the storage reboot applied it.
    assert result.bios_attributes_remediated == 1
    assert world.idrac.bios["SysProfile"] == "PerfOptimized"
    assert world.idrac.bios_pending == {}
    # Fixed by modifying the setting, NOT by redeploying the profile.
    assert world.ome.deploy_calls == 1


async def test_device_repeated_names_and_passwords_are_never_compared_or_patched(world: World):
    """What a real R660 template carries (seen 2026-12-26): "Interface" once per
    PXE device, "System Password" shared with the hidden OldSysPassword, and
    write-only passwords that read back as null. None names one readable value,
    so none is compared — and none is ever PATCHed. Before this, the first
    registry entry won: the source machine of a template showed drift on
    another device's setting, and the remediation would have written it."""
    world.idrac.bios_registry += [
        {"AttributeName": "PxeDev1Interface", "DisplayName": "Interface", "ReadOnly": False,
         "Type": "Enumeration", "Value": []},
        {"AttributeName": "PxeDev2Interface", "DisplayName": "Interface", "ReadOnly": False,
         "Type": "Enumeration", "Value": []},
        {"AttributeName": "SysPassword", "DisplayName": "System Password", "ReadOnly": False,
         "WriteOnly": True, "Type": "Password", "Value": []},
        {"AttributeName": "OldSysPassword", "DisplayName": "System Password", "ReadOnly": False,
         "WriteOnly": True, "Hidden": True, "Type": "Password", "Value": []},
        {"AttributeName": "SetupPassword", "DisplayName": "Setup Password", "ReadOnly": False,
         "WriteOnly": True, "Type": "Password", "Value": []},
    ]
    world.idrac.bios.update({"PxeDev1Interface": "NIC.Embedded.1-1-1", "PxeDev2Interface": "NIC.Embedded.1-1-1"})
    world.ome.template_attribute_groups.append(
        {
            "DisplayName": "BIOS",
            "SubAttributeGroups": [
                {"DisplayName": "Connection 1 Settings", "SubAttributeGroups": [], "Attributes": [
                    {"AttributeId": 373, "DisplayName": "Interface", "Value": "NIC.Integrated.1-1-1",
                     "IsIgnored": False}]},
                {"DisplayName": "Connection 2 Settings", "SubAttributeGroups": [], "Attributes": [
                    {"AttributeId": 380, "DisplayName": "Interface", "Value": "NIC.Integrated.1-2-1",
                     "IsIgnored": False}]},
                {"DisplayName": "System Security", "SubAttributeGroups": [], "Attributes": [
                    {"AttributeId": 950, "DisplayName": "System Password", "Value": "******",
                     "IsIgnored": False},
                    {"AttributeId": 951, "DisplayName": "Setup Password", "Value": "******",
                     "IsIgnored": False}]},
            ],
        }
    )
    result = await _run()

    # Interface: repeated in the template. System Password: shared in the
    # registry. Setup Password: write-only. All three reported, none compared.
    assert result.bios_attributes_unverified == 3
    assert result.bios_attributes_remediated == 0
    patched = {name for body in world.idrac.bios_patches for name in body}
    assert not patched & {"PxeDev1Interface", "PxeDev2Interface", "SysPassword", "OldSysPassword", "SetupPassword"}
    assert world.idrac.bios["PxeDev1Interface"] == "NIC.Embedded.1-1-1"

async def test_an_attribute_this_firmware_lacks_is_reported_not_failed(world: World):
    """A template built for another firmware level names attributes the target
    does not have. Dell's documented consequence, and a coverage gap to report
    rather than a machine to fail."""
    world.ome.template_attribute_groups.append(
        {
            "DisplayName": "BIOS",
            "SubAttributeGroups": [
                {
                    "DisplayName": "Newer Firmware Only",
                    "SubAttributeGroups": [],
                    "Attributes": [
                        {"AttributeId": 99, "DisplayName": "Some New Knob",
                         "Value": "Enabled", "IsIgnored": False},
                    ],
                }
            ],
        }
    )
    result = await _run()

    assert result.bios_attributes_unverified == 1
    assert result.bios_attributes_remediated == 0
    assert "Some New Knob" not in world.ome.template_applied


@pytest.mark.parametrize("world", [8], indirect=True)
async def test_an_idrac8_machine_fails_loudly_rather_than_misconfiguring(world: World):
    """The honest boundary of this workflow.

    iDRAC8 takes `VolumeType: Mirrored` where iDRAC9 takes `RAIDType: RAID1`
    (Dell's redfish_storage_volume switches on firmware > 3.0), and the limb only
    speaks the modern form. That is fine — the fleet is R660s — but it has to
    fail by NAME rather than leave a half-configured machine, and it must fail
    before the reboot rather than after it.

    Everything up to storage works on an iDRAC8, which is what makes this worth
    pinning: the root account, the hostname and the template all behave.
    """
    error = await _failure()

    assert error.type == "IdracRequestRejectedError"
    assert "RAIDType" in error.message
    # It got far enough to prove the rest of the generation handling works...
    assert world.idrac.password_writes == [TARGET]
    assert world.idrac.os_hostname == ""
    assert world.ome.deploy_calls == 1
    # ...and stopped before touching the machine's storage or rebooting it.
    assert world.idrac.volumes[sim.BOSS] == [] and world.idrac.resets == []


async def test_a_server_ordered_with_force_change_of_password_stops_at_the_probe(world: World):
    """The refusal that looks exactly like a wrong password, and is not.

    Force Change of Password is a factory order option: the right password
    authenticates, and then the iDRAC refuses every interface but IPMI until it
    is changed. Its 401 is distinguishable from a wrong password ONLY by the
    Redfish MessageId.

    Read as a rejection it costs more than a failed run. The probe would spend
    the remaining candidates on a machine that is already answering, trip the
    iDRAC's own three-strike block with the last of them, and then report that
    no configured password worked — about the one that did. So the test pins
    the credential arithmetic, not just the error: ONE login attempt, and no
    block.
    """
    world.idrac.force_password_change = True

    error = await _failure()

    assert error.type == "IdracForcePasswordChangeError"
    assert "Force Change of Password" in error.message
    # Candidates are the enforced password first, then the factory ones. The
    # probe stops at the one the machine answers to: the third is never tried,
    # which is the whole point — three wrong logins is what trips the block.
    assert world.idrac.login_attempts == [TARGET, "calvin"]
    assert "Factory-Pw2" not in world.idrac.login_attempts
    assert world.idrac.blocked_for == 0
    # Nothing was written, anywhere: this fails before the first mutation.
    assert world.idrac.password_writes == []
    assert world.idrac.os_hostname == "Miniwinpc"
    assert world.ome.discovery_posts == []


async def test_an_idrac_that_restarts_after_the_template_is_waited_out(world: World):
    """Applying a template rewrites the iDRAC's own settings, and it restarts.
    Every call in that window fails; the run has to wait rather than give up,
    which is what verifying-root-password's 20-minute poll is for."""
    world.idrac.restart_after_template = 4
    result = await _run()

    assert result.service_tag == world.idrac.service_tag
    assert world.idrac.unavailable_for == 0
    assert world.ome.deploy_calls == 1


async def test_a_drive_with_a_foreign_config_is_never_wiped(world: World):
    """The domain's hardest rule: the run never destroys data.

    A drive carrying a foreign RAID configuration is a machine that was in use
    somewhere else. Clearing it is a person's decision, so the run stops before
    staging anything and says what it found.
    """
    perc = next(d for d in world.idrac.drives if d.controller == sim.PERC)
    perc.status = "Foreign"

    error = await _failure()

    assert error.type == "StorageLayoutUnsupportedError"
    assert "Foreign" in error.message
    # Nothing staged, nothing rebooted, no volume created — and, refused at
    # checking-storage, no template deployed and no OME device made either.
    assert world.idrac.jobs == {} and world.idrac.resets == []
    assert world.idrac.volumes[sim.BOSS] == []
    assert world.ome.deploy_calls == 0 and world.ome.discovery_posts == []
    # The drive is exactly as it was found.
    assert perc.status == "Foreign"
