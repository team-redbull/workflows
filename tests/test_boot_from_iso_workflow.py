"""boot-from-iso: the REAL workflow on both of its paths, mock activities, no automatic time skipping.

The server's BMC picks the path, both on the cluster's upi-server queue:
Redfish (insert + one-time boot, hold, eject) or the UCS KVM (resolve, prepare
and one session activity, hold, the release cancels the session). The session fake behaves as the real one about cancellation: it
heartbeats while it holds, and on the release (a cancel) it tears down and
RETURNS its outcome. The heartbeat throttle is shrunk so a cancel reaches it
at once. The parent is played by the test: it starts the run and signals
`release`.
"""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass, field
from datetime import timedelta

import pytest
from temporalio import activity
from temporalio.client import Client, WorkflowFailureError, WorkflowHandle
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.exceptions import ActivityError, ApplicationError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from shared.consts import BOOT_FROM_ISO_WORKFLOW_QUEUE, upi_server_activity_queue
from shared.exceptions import KvmSessionLostError, RedfishAuthError, UcsServiceProfileError
from shared.models.server_lifecycle import AcquiredServer, BmcEndpoint
from shared.models.upi_lifecycle import (
    BootFromIsoInput,
    BootFromIsoProgress,
    BootFromIsoResult,
    BootFromIsoRunArgs,
    IsoPrepRequest,
    PreparedIso,
    UcsKvmBootOutcome,
    UcsKvmBootRequest,
    UcsKvmTarget,
    UcsServiceProfileRef,
    VirtualMediaBoot,
    VirtualMediaBootRequest,
    VirtualMediaEjectRequest,
)
from workflow_domains.upi_lifecycle.boot_from_iso import BootFromIsoWorkflow, media_for

CLUSTER = "ocp4-prod-mce-tlv-a"
ISO = "http://isos.ocp4-prod-mce-tlv-a/ocp-x.iso"
TARGET = UcsKvmTarget(
    service_profile="ocp-c220-tlv-07", sp_dn="org-root/ls-ocp-c220-tlv-07", server_dn="sys/rack-unit-7",
    ucsm_host="10.0.0.10", kvm_ip="10.9.0.77", serial="FCH2345ABCD", model="UCSC-C220-M5SX",
)
PREPARED = PreparedIso(path="/data/iso/k1.uefi.iso", size=1_300_000_000, sha256="ab" * 32,
                       volume_id="rhcos-422", efi_fat="FAT12", remastered=True)


def _server(vendor: str, name: str = "ocp-c220-tlv-07") -> AcquiredServer:
    return AcquiredServer(id="srv_1", name=name, vendor=vendor.lower(), bmc_vendor=vendor,
                          bmc=BmcEndpoint(host="10.9.9.9"), health_overall="HEALTHY")


@dataclass
class Fake:
    boot_error: Exception | None = None
    resolve_error: Exception | None = None
    session_error: Exception | None = None
    session_ends: UcsKvmBootOutcome | None = None
    hold_prepare: asyncio.Event | None = None
    calls: list[str] = field(default_factory=list)
    boot_requests: list[UcsKvmBootRequest] = field(default_factory=list)

    def redfish(self) -> list:
        fake = self

        @activity.defn(name="boot_from_virtual_media")
        async def boot(request: VirtualMediaBootRequest) -> VirtualMediaBoot:
            fake.calls.append(f"redfish-boot:{request.iso_url}")
            if fake.boot_error is not None:
                raise fake.boot_error
            return VirtualMediaBoot(system_path="/redfish/v1/Systems/1", media_path="/m/CD", reset_type="On")

        @activity.defn(name="eject_virtual_media")
        async def eject(request: VirtualMediaEjectRequest) -> bool:
            fake.calls.append("redfish-eject")
            return True

        return [boot, eject]

    def ucs(self) -> list:
        fake = self

        @activity.defn(name="resolve_ucs_kvm_target")
        async def resolve(ref: UcsServiceProfileRef) -> UcsKvmTarget:
            fake.calls.append(f"resolve:{ref.service_profile}")
            if fake.resolve_error is not None:
                raise fake.resolve_error
            return TARGET

        @activity.defn(name="prepare_ucs_iso")
        async def prepare(request: IsoPrepRequest) -> PreparedIso:
            fake.calls.append(f"prepare:{request.iso_url}")
            if fake.hold_prepare is not None:
                await fake.hold_prepare.wait()
            return PREPARED

        @activity.defn(name="boot_ucs_iso_over_kvm")
        async def session(request: UcsKvmBootRequest) -> UcsKvmBootOutcome:
            fake.calls.append("session")
            fake.boot_requests.append(request)
            if fake.session_error is not None:
                raise fake.session_error
            if fake.session_ends is not None:
                return fake.session_ends
            try:
                while True:
                    activity.heartbeat({"stage": "holding", "bytes_read": 4096})
                    await asyncio.sleep(0.02)
            except asyncio.CancelledError:
                fake.calls.append("session-unmapped")
                return UcsKvmBootOutcome(ended="ejected", bytes_read=4096, read_frames=2, boot_state="streaming")

        return [resolve, prepare, session]


class _Harness:
    def __init__(self, fake: Fake) -> None:
        self._fake = fake

    async def __aenter__(self) -> Client:
        self._env = await WorkflowEnvironment.start_time_skipping()
        # The run idles while it holds the ISO: no clock jumps by themselves.
        self._no_auto_skip = self._env.auto_time_skipping_disabled()
        self._no_auto_skip.__enter__()
        config = self._env.client.config()
        config["data_converter"] = pydantic_data_converter
        client = Client(**config)
        fast = {"max_heartbeat_throttle_interval": timedelta(milliseconds=50),
                "default_heartbeat_throttle_interval": timedelta(milliseconds=50)}
        self._workers = [
            Worker(client, task_queue=BOOT_FROM_ISO_WORKFLOW_QUEUE, workflows=[BootFromIsoWorkflow]),
            # ONE worker, as in production: the cluster's upi-server worker serves both paths.
            Worker(client, task_queue=upi_server_activity_queue(CLUSTER),
                   activities=[*self._fake.redfish(), *self._fake.ucs()], **fast),
        ]
        for worker in self._workers:
            await worker.__aenter__()
        return client

    async def __aexit__(self, *exc_info) -> None:
        for worker in reversed(self._workers):
            await worker.__aexit__(*exc_info)
        self._no_auto_skip.__exit__(*exc_info)
        await self._env.__aexit__(*exc_info)


async def _start(client: Client, vendor: str, **fields) -> WorkflowHandle:
    return await client.start_workflow(
        BootFromIsoWorkflow.run,
        BootFromIsoRunArgs(input=BootFromIsoInput(cluster=CLUSTER, server=_server(vendor), iso_url=ISO,
                                                  started_by="add-server-to-upi-test", **fields)),
        id=f"boot-from-iso-test-{uuid.uuid4()}",
        task_queue=BOOT_FROM_ISO_WORKFLOW_QUEUE,
    )


async def _until_phase(handle: WorkflowHandle, phase: str) -> BootFromIsoProgress:
    for _ in range(200):
        progress = await handle.query(BootFromIsoWorkflow.progress)
        if progress.phase == phase:
            return progress
        await asyncio.sleep(0.05)
    raise AssertionError(f"the run never reached {phase}: {progress}")


async def _failure(handle: WorkflowHandle) -> ApplicationError:
    with pytest.raises(WorkflowFailureError) as info:
        await asyncio.wait_for(handle.result(), timeout=60)
    cause = info.value.cause
    if isinstance(cause, ActivityError):
        cause = cause.cause
    assert isinstance(cause, ApplicationError)
    return cause


@pytest.mark.parametrize(("vendor", "media"), [("DELL", "redfish"), ("HP", "redfish"), ("INTERSIGHT", "redfish"),
                                               ("CISCO", "ucs-kvm"), ("cisco", "ucs-kvm")])
def test_the_bmc_vendor_picks_the_path(vendor, media):
    assert media_for(vendor) == media


async def test_redfish_inserts_boots_once_holds_and_ejects_on_release():
    fake = Fake()
    async with _Harness(fake) as client:
        handle = await _start(client, "DELL")
        progress = await _until_phase(handle, "holding")
        assert progress.media == "redfish" and progress.media_path == "/m/CD" and progress.reset_type == "On"
        await asyncio.sleep(0.2)
        assert "redfish-eject" not in fake.calls  # held until released
        await handle.signal(BootFromIsoWorkflow.release, "Node ocp-x is Ready")
        result: BootFromIsoResult = await asyncio.wait_for(handle.result(), timeout=60)
    assert fake.calls == [f"redfish-boot:{ISO}", "redfish-eject"]
    assert result.media == "redfish" and result.ended == "released" and result.ejected
    assert result.release_reason == "Node ocp-x is Ready"


async def test_a_redfish_bmc_that_refuses_the_credentials_fails_once():
    fake = Fake(boot_error=RedfishAuthError("401"))
    async with _Harness(fake) as client:
        error = await _failure(await _start(client, "DELL"))
    assert error.type == RedfishAuthError.__name__ and fake.calls == [f"redfish-boot:{ISO}"]


async def test_ucs_maps_over_the_kvm_holds_and_unmaps_on_release():
    fake = Fake()
    async with _Harness(fake) as client:
        handle = await _start(client, "CISCO", hold_hours=6)
        progress = await _until_phase(handle, "holding")
        assert progress.media == "ucs-kvm" and progress.kvm_ip == TARGET.kvm_ip and progress.remastered
        await asyncio.sleep(0.2)
        assert "session-unmapped" not in fake.calls
        await handle.signal(BootFromIsoWorkflow.release, "Node ocp-c220-tlv-07 is Ready")
        result: BootFromIsoResult = await asyncio.wait_for(handle.result(), timeout=60)
    # The service profile is the server's name (server-scan's name for a UCS
    # server); the ISO is the cluster's URL; no Redfish call at all.
    assert fake.calls == ["resolve:ocp-c220-tlv-07", f"prepare:{ISO}", "session", "session-unmapped"]
    # The release is a cancel the run WAITS for; the session's own report is
    # what the result carries.
    assert result.media == "ucs-kvm" and result.ended == "released" and result.bytes_read == 4096
    assert result.server_dn == TARGET.server_dn and result.iso_sha256 == PREPARED.sha256
    assert fake.boot_requests[0].hold_seconds == 6 * 3600


async def test_a_release_before_the_power_cycle_boots_nothing():
    fake = Fake(hold_prepare=asyncio.Event())
    async with _Harness(fake) as client:
        handle = await _start(client, "CISCO")
        await _until_phase(handle, "preparing-iso")
        await handle.signal(BootFromIsoWorkflow.release, "the parent no longer needs it")
        fake.hold_prepare.set()
        result: BootFromIsoResult = await asyncio.wait_for(handle.result(), timeout=60)
    assert result.ended == "released-before-boot" and "session" not in fake.calls


async def test_a_ucs_session_that_ends_by_itself_completes_the_run():
    fake = Fake(session_ends=UcsKvmBootOutcome(ended="expired", bytes_read=9_000, boot_state="complete"))
    async with _Harness(fake) as client:
        result = await asyncio.wait_for((await _start(client, "CISCO")).result(), timeout=60)
    assert result.ended == "expired" and result.release_reason is None


@pytest.mark.parametrize("error", [UcsServiceProfileError("no KVM address"), KvmSessionLostError("cut mid-boot")])
async def test_a_permanent_ucs_error_fails_the_run_once(error):
    fake = Fake(resolve_error=error if isinstance(error, UcsServiceProfileError) else None,
                session_error=error if isinstance(error, KvmSessionLostError) else None)
    async with _Harness(fake) as client:
        failure = await _failure(await _start(client, "CISCO"))
    assert failure.type == type(error).__name__
    assert fake.calls.count("session") <= 1 and fake.calls.count("resolve:ocp-c220-tlv-07") == 1


async def test_cancelling_the_run_ends_a_ucs_session_too():
    fake = Fake()
    async with _Harness(fake) as client:
        handle = await _start(client, "CISCO")
        await _until_phase(handle, "holding")
        await handle.cancel()
        with pytest.raises(WorkflowFailureError):
            await asyncio.wait_for(handle.result(), timeout=60)
        for _ in range(100):
            if "session-unmapped" in fake.calls:
                break
            await asyncio.sleep(0.05)
    assert "session-unmapped" in fake.calls
