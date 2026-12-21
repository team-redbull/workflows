"""Workflow tests: real BootIsoUcsWorkflow, mock activities, the test server with no automatic skipping.

The session fake behaves as the real one does about cancellation: it
heartbeats while it holds, and on the run's eject (a cancel) it tears down and
RETURNS its outcome — what lets the run report how far the boot read. The
heartbeat throttle is shrunk so a cancel reaches it at once.
"""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass, field
from datetime import timedelta

import pytest
from temporalio import activity
from temporalio.client import Client, WorkflowFailureError, WorkflowHandle, WorkflowUpdateFailedError
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.exceptions import ActivityError, ApplicationError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from shared.consts import BOOT_ISO_UCS_WORKFLOW_QUEUE, SERVER_PROVISIONING_ACTIVITY_QUEUE, UCS_KVM_ACTIVITY_QUEUE
from shared.exceptions import (
    BootIsoUpdateRefusedError,
    KvmSessionLostError,
    ServerAlreadyInstalledError,
    UcsServiceProfileError,
)
from shared.models.server_provisioning import (
    BootIsoUcsInput,
    BootIsoUcsProgress,
    BootIsoUcsResult,
    BootIsoUcsRunArgs,
    EjectIsoDecision,
    IsoPrepRequest,
    PreparedIso,
    ServerScanLookup,
    ServerScanState,
    UcsKvmBootOutcome,
    UcsKvmBootRequest,
    UcsKvmTarget,
    UcsServiceProfileRef,
)
from workflow_domains.server_provisioning.boot_iso_ucs import BootIsoUcsWorkflow

SP = "ocp-c220-five-07"
SERIAL = "WZP2345ABCD"
ISO = "https://assisted-image.test/images/abc?type=full-iso"
TARGET = UcsKvmTarget(
    service_profile=SP, sp_dn=f"org-root/ls-{SP}", server_dn="sys/rack-unit-7", ucsm_host="10.0.0.10",
    kvm_ip="10.9.0.77", serial=SERIAL, model="UCSC-C220-M5SX",
)
PREPARED = PreparedIso(path="/data/iso/k1.uefi.iso", size=1_300_000_000, sha256="ab" * 32,
                       volume_id="rhcos-422", efi_fat="FAT12", remastered=True)


@dataclass
class Fake:
    claimed_by: str | None = None
    resolve_error: Exception | None = None
    # What the session does by itself: None = holds until cancelled.
    session_ends: UcsKvmBootOutcome | None = None
    session_error: Exception | None = None
    hold_prepare: asyncio.Event | None = None
    calls: list[str] = field(default_factory=list)
    boot_requests: list[UcsKvmBootRequest] = field(default_factory=list)
    prep_requests: list[IsoPrepRequest] = field(default_factory=list)

    def ucs_activities(self) -> list:
        fake = self

        @activity.defn(name="resolve_ucs_kvm_target")
        async def resolve(ref: UcsServiceProfileRef) -> UcsKvmTarget:
            fake.calls.append(f"resolve:{ref.service_profile}")
            if fake.resolve_error is not None:
                raise fake.resolve_error
            return TARGET

        @activity.defn(name="prepare_ucs_iso")
        async def prepare(request: IsoPrepRequest) -> PreparedIso:
            fake.calls.append("prepare")
            fake.prep_requests.append(request)
            if fake.hold_prepare is not None:
                await fake.hold_prepare.wait()
            return PREPARED

        @activity.defn(name="boot_ucs_iso_over_kvm")
        async def boot(request: UcsKvmBootRequest) -> UcsKvmBootOutcome:
            fake.calls.append("session")
            fake.boot_requests.append(request)
            if fake.session_error is not None:
                raise fake.session_error
            if fake.session_ends is not None:
                return fake.session_ends
            try:
                while True:
                    activity.heartbeat({"stage": "holding", "bytes_read": 4096})
                    await asyncio.sleep(0.05)
            except asyncio.CancelledError:
                fake.calls.append("session-unmapped")
                return UcsKvmBootOutcome(ended="ejected", bytes_read=4096, read_frames=2, boot_state="streaming")

        return [resolve, prepare, boot]

    def provisioning_activities(self) -> list:
        fake = self

        @activity.defn(name="find_in_server_scan")
        async def scan(lookup: ServerScanLookup) -> ServerScanState:
            fake.calls.append(f"guard:{lookup.service_tag}")
            return ServerScanState(claimed_by=fake.claimed_by, name="ocp-cisco-x")

        return [scan]


class _Harness:
    def __init__(self, fake: Fake) -> None:
        self._fake = fake

    async def __aenter__(self) -> Client:
        self._env = await WorkflowEnvironment.start_time_skipping()
        self._no_auto_skip = self._env.auto_time_skipping_disabled()
        self._no_auto_skip.__enter__()
        config = self._env.client.config()
        config["data_converter"] = pydantic_data_converter
        client = Client(**config)
        fast = {"max_heartbeat_throttle_interval": timedelta(milliseconds=50),
                "default_heartbeat_throttle_interval": timedelta(milliseconds=50)}
        self._workers = [
            Worker(client, task_queue=BOOT_ISO_UCS_WORKFLOW_QUEUE, workflows=[BootIsoUcsWorkflow]),
            Worker(client, task_queue=UCS_KVM_ACTIVITY_QUEUE, activities=self._fake.ucs_activities(), **fast),
            Worker(client, task_queue=SERVER_PROVISIONING_ACTIVITY_QUEUE,
                   activities=self._fake.provisioning_activities()),
        ]
        for worker in self._workers:
            await worker.__aenter__()
        return client

    async def __aexit__(self, *exc_info) -> None:
        for worker in reversed(self._workers):
            await worker.__aexit__(*exc_info)
        self._no_auto_skip.__exit__(*exc_info)
        await self._env.__aexit__(*exc_info)


async def _start(client: Client, **fields) -> WorkflowHandle:
    return await client.start_workflow(
        BootIsoUcsWorkflow.run,
        BootIsoUcsRunArgs(input=BootIsoUcsInput(service_profile=SP, iso_url=ISO, **fields)),
        id=f"boot-iso-ucs-test-{uuid.uuid4()}",
        task_queue=BOOT_ISO_UCS_WORKFLOW_QUEUE,
    )


async def _until_phase(handle: WorkflowHandle, phase: str) -> BootIsoUcsProgress:
    for _ in range(200):
        progress = await handle.query(BootIsoUcsWorkflow.progress)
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


async def test_the_eject_ends_the_session_and_the_session_reports_its_reads():
    fake = Fake()
    async with _Harness(fake) as client:
        handle = await _start(client, hold_hours=6)
        progress = await _until_phase(handle, "booting")
        assert progress.kvm_ip == TARGET.kvm_ip and progress.serial == SERIAL and progress.remastered
        await asyncio.sleep(0.3)
        assert "session-unmapped" not in fake.calls  # held until the person ejects
        await handle.execute_update(BootIsoUcsWorkflow.eject, EjectIsoDecision(by="roi", reason="booted"))
        result: BootIsoUcsResult = await asyncio.wait_for(handle.result(), timeout=60)

    assert fake.calls == [f"resolve:{SP}", f"guard:{SERIAL}", "prepare", "session", "session-unmapped"]
    # The eject is a cancel the run WAITS for, and the session's own report
    # (returned on the cancel) is what the result carries.
    assert result.ended == "ejected" and result.bytes_read == 4096 and result.boot_state == "streaming"
    assert result.ejected_by == "roi" and result.eject_reason == "booted"
    assert result.iso_sha256 == PREPARED.sha256 and result.remastered
    request = fake.boot_requests[0]
    assert request.hold_seconds == 6 * 3600 and request.iso == PREPARED and request.target == TARGET
    # The cache of a validator-less ISO is scoped to this run.
    assert fake.prep_requests[0].cache_scope


async def test_a_session_that_ends_by_itself_completes_the_run_without_an_eject():
    fake = Fake(session_ends=UcsKvmBootOutcome(ended="read", bytes_read=9_000_000, boot_state="complete"))
    async with _Harness(fake) as client:
        handle = await _start(client, auto_eject=True)
        result: BootIsoUcsResult = await asyncio.wait_for(handle.result(), timeout=60)
    assert result.ended == "read" and result.ejected_by is None
    assert fake.boot_requests[0].auto_eject is True


async def test_a_server_in_use_is_refused_before_the_iso_is_fetched():
    fake = Fake(claimed_by="INSTALLED_TO_INVENTORY ocp4-prod-mce-five-a")
    async with _Harness(fake) as client:
        error = await _failure(await _start(client))
    assert error.type == ServerAlreadyInstalledError.__name__
    assert "prepare" not in fake.calls and "session" not in fake.calls


async def test_a_blade_or_an_unbound_profile_fails_once():
    fake = Fake(resolve_error=UcsServiceProfileError("runs on compute/sys-1/chassis-1/blade-2, not a rack unit"))
    async with _Harness(fake) as client:
        error = await _failure(await _start(client))
    assert error.type == UcsServiceProfileError.__name__
    assert fake.calls == [f"resolve:{SP}"]


async def test_a_session_lost_after_the_power_cycle_fails_the_run_unretried():
    fake = Fake(session_error=KvmSessionLostError("cut mid-boot"))
    async with _Harness(fake) as client:
        error = await _failure(await _start(client))
    assert error.type == KvmSessionLostError.__name__
    assert fake.calls.count("session") == 1


async def test_eject_is_refused_before_the_session_starts():
    fake = Fake(hold_prepare=asyncio.Event())
    async with _Harness(fake) as client:
        handle = await _start(client)
        await _until_phase(handle, "preparing-iso")
        with pytest.raises(WorkflowUpdateFailedError) as info:
            await handle.execute_update(BootIsoUcsWorkflow.eject, EjectIsoDecision(by="roi"))
        assert info.value.cause.type == BootIsoUpdateRefusedError.__name__
        fake.hold_prepare.set()
        await _until_phase(handle, "booting")
        await handle.execute_update(BootIsoUcsWorkflow.eject, EjectIsoDecision(by="roi"))
        result = await asyncio.wait_for(handle.result(), timeout=60)
    assert result.ended == "ejected"


async def test_cancelling_the_run_ends_the_session_too():
    fake = Fake()
    async with _Harness(fake) as client:
        handle = await _start(client)
        await _until_phase(handle, "booting")
        await handle.cancel()
        with pytest.raises(WorkflowFailureError):
            await asyncio.wait_for(handle.result(), timeout=60)
        for _ in range(100):
            if "session-unmapped" in fake.calls:
                break
            await asyncio.sleep(0.05)
    assert "session-unmapped" in fake.calls
