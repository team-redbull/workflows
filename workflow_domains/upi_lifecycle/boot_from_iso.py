"""boot-from-iso — boot ONE server from an ISO, whatever its BMC, and hold the ISO until released.

add-server-to-upi's boot step, as a child workflow (no route): the parent built
the node-image ISO, starts this, approves the host's CSRs meanwhile, and sends
`release` once the Node is Ready. The server's BMC decides the path — one step
of the install, two machines behind it (the operator, 2026-12-21: "if Redfish do
x, if UCS do y"):

  BOTH PATHS RUN ON THE CLUSTER'S OWN upi-server WORKER, which holds every BMC
  credential and the ISO it built.

  REDFISH (DELL, HP, INTERSIGHT) — the per-vendor BMC credentials, the ISO served
  by the worker's nginx:
    1. booting      — the ISO on the BMC's CD/DVD virtual media, read back, a
                      ONE-TIME boot override to it, On or ForceRestart.
    2. holding      — until released. The override is spent by that boot, so
                      the installer's own reboot goes to disk.
    3. ejecting     — the slot ejected.

  UCS KVM (a UCS-managed CISCO server: IPMI, no Redfish) — the worker's UCS Central
  / UCS Manager accounts and its headless Chromium sidecar (the chart's `ucs.enabled`):
    1. resolving-server — UCS Central: the service profile named like the server
                      (server-scan names a UCS server after its profile), its
                      rack unit, its UCS Manager; the KVM address and
                      the serial from that UCS Manager.
    2. preparing-iso — the ISO linked from the worker's own volume into the
                      KVM's folder, a FAT12 El Torito EFI image rebuilt as
                      FAT16 in place (the C220 M5's UEFI refuses FAT12).
    3. booting/holding — ONE activity is the KVM session: Cisco's own kvm.html
                      maps the ISO as the virtual DVD, a HARD power cycle (a
                      power-on when the server is off), then the session held,
                      heartbeating the ISO bytes read. A KVM page lost after
                      the server finished with the ISO ends the run as
                      `lost-after-read`, not as a failure.
    4. ejecting     — the release cancels the session, which unmaps, closes its
                      tab and reports how far the boot read.
  Nothing in UCS changes: no policy, no service profile, no boot order — so the
  profile's boot order must already put the KVM vDVD before the disk.

A release before a UCS power cycle boots nothing (`released-before-boot`). The
parent's failure or cancel cancels this run (REQUEST_CANCEL): a UCS session then
unmaps; a Redfish ISO stays in, harmless behind a spent one-time override.
"""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, CancelledError
from temporalio.workflow import ActivityCancellationType

with workflow.unsafe.imports_passed_through():
    from shared.bmc_address import boots_from_network
    from shared.consts import upi_server_activity_queue
    from shared.exceptions import (
        BmcCredentialsMissingError,
        IsoNotReadError,
        IsoRejectedError,
        KvmSessionLostError,
        RedfishAuthError,
        UcsAuthError,
        UcsRequestRejectedError,
        UcsServiceProfileError,
        VirtualMediaUnavailableError,
    )
    from shared.interfaces.upi_server import (
        boot_from_virtual_media,
        boot_ucs_iso_over_kvm,
        eject_virtual_media,
        prepare_ucs_iso,
        resolve_ucs_kvm_target,
    )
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

REDFISH = "redfish"
UCS_KVM = "ucs-kvm"

# A call to a BMC, Central or a UCS Manager: their HTTP calls are 30-60 s.
_SHORT_TIMEOUT = timedelta(minutes=5)
# A 1.5 GB download on a slow path, plus the FAT16 rebuild; heartbeating.
_PREPARE_TIMEOUT = timedelta(hours=2)
_HEARTBEAT = timedelta(minutes=2)
# A KVM session: the page and the mapping (minutes), the power cycle (at most
# ~15 min with its off/on escalation, plus the UCS Manager outages it waits out,
# 5 min each), then the hold itself.
_SESSION_SETUP = timedelta(minutes=45)
_PERMANENT_ACTIVITY_ERRORS: tuple[type[Exception], ...] = (
    BmcCredentialsMissingError,
    RedfishAuthError,
    VirtualMediaUnavailableError,
    UcsAuthError,
    UcsServiceProfileError,
    UcsRequestRejectedError,
    IsoRejectedError,
    KvmSessionLostError,
    IsoNotReadError,
)
_RETRY_POLICY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(minutes=1),
    non_retryable_error_types=[error.__name__ for error in _PERMANENT_ACTIVITY_ERRORS],
)


def media_for(bmc_vendor: str | None) -> str:
    """The path a server boots by: its KVM when its BMC has no Redfish (IPMI), else Redfish."""
    return UCS_KVM if boots_from_network((bmc_vendor or "").upper()) else REDFISH


@workflow.defn
class BootFromIsoWorkflow:
    def __init__(self) -> None:
        self._progress = BootFromIsoProgress(phase="pending")
        # The parent's release (code to code: a signal, CLAUDE.md §5), checked
        # before every act that powers or holds the server.
        self._released: str | None = None

    @workflow.query
    def progress(self) -> BootFromIsoProgress:
        """Where the run is; `waiting_on` says what a long phase waits for."""
        return self._progress

    def _phase(self, phase: str, waiting_on: str | None = None) -> None:
        self._progress.phase = phase
        self._progress.waiting_on = waiting_on

    @workflow.signal
    def release(self, reason: str) -> None:
        """The parent no longer needs the ISO (its Node is Ready): eject it."""
        if self._released is None:
            self._released = reason or "released by the parent"

    @workflow.run
    async def run(self, run_args: BootFromIsoRunArgs) -> BootFromIsoResult:
        run_input = run_args.input
        media = media_for(run_input.server.bmc_vendor)
        self._progress.media = media
        self._progress.server_name = run_input.server.name
        self._progress.iso_url = run_input.iso_url
        if media == UCS_KVM:
            return await self._ucs_kvm(run_input)
        return await self._redfish(run_input)

    # --- Redfish (DELL, HP, INTERSIGHT) ------------------------------------

    async def _redfish(self, run_input: BootFromIsoInput) -> BootFromIsoResult:
        queue = upi_server_activity_queue(run_input.cluster)
        self._phase("booting")
        boot: VirtualMediaBoot = await workflow.execute_activity(
            boot_from_virtual_media, VirtualMediaBootRequest(server=run_input.server, iso_url=run_input.iso_url),
            task_queue=queue, start_to_close_timeout=_SHORT_TIMEOUT, retry_policy=_RETRY_POLICY,
        )
        self._progress.media_path = boot.media_path
        self._progress.reset_type = boot.reset_type

        self._phase("holding", waiting_on=f"{run_input.started_by or 'the parent'} to release the ISO")
        await workflow.wait_condition(lambda: self._released is not None)

        self._phase("ejecting")
        ejected: bool = await workflow.execute_activity(
            eject_virtual_media, VirtualMediaEjectRequest(server=run_input.server),
            task_queue=queue, start_to_close_timeout=_SHORT_TIMEOUT, retry_policy=_RETRY_POLICY,
        )
        self._phase("completed")
        return BootFromIsoResult(
            server_name=run_input.server.name, media=REDFISH, iso_url=run_input.iso_url, ended="released",
            release_reason=self._released, media_path=boot.media_path, reset_type=boot.reset_type, ejected=ejected,
        )

    # --- UCS KVM (a UCS-managed CISCO server) --------------------------------

    async def _ucs_kvm(self, run_input: BootFromIsoInput) -> BootFromIsoResult:
        queue = upi_server_activity_queue(run_input.cluster)
        self._phase("resolving-server")
        target: UcsKvmTarget = await workflow.execute_activity(
            resolve_ucs_kvm_target,
            UcsServiceProfileRef(service_profile=run_input.server.name),
            task_queue=queue,
            start_to_close_timeout=_SHORT_TIMEOUT,
            retry_policy=_RETRY_POLICY,
        )
        self._progress.server_dn = target.server_dn
        self._progress.ucsm_host = target.ucsm_host
        self._progress.kvm_ip = target.kvm_ip
        self._progress.serial = target.serial

        self._phase("preparing-iso", waiting_on=f"the cluster's worker to prepare {run_input.iso_url} for the KVM")
        iso: PreparedIso = await workflow.execute_activity(
            prepare_ucs_iso,
            IsoPrepRequest(iso_url=run_input.iso_url, cache_scope=workflow.info().run_id),
            task_queue=queue,
            start_to_close_timeout=_PREPARE_TIMEOUT,
            heartbeat_timeout=_HEARTBEAT,
            retry_policy=_RETRY_POLICY,
        )
        self._progress.iso_size = iso.size
        self._progress.remastered = iso.remastered
        if self._released is not None:
            # Released before anything was powered: nothing to boot, nothing to undo.
            self._phase("completed")
            return self._ucs_result(run_input, target, iso, None, "released-before-boot")

        hold = timedelta(hours=run_input.hold_hours)
        session = workflow.start_activity(
            boot_ucs_iso_over_kvm,
            UcsKvmBootRequest(target=target, iso=iso, hold_seconds=int(hold.total_seconds())),
            task_queue=queue,
            start_to_close_timeout=hold + _SESSION_SETUP,
            heartbeat_timeout=_HEARTBEAT,
            retry_policy=_RETRY_POLICY,
            # The release is a cancel the session must FINISH: the run waits for
            # the unmap, and the session reports how far the boot read.
            cancellation_type=ActivityCancellationType.WAIT_CANCELLATION_COMPLETED,
        )
        self._phase(
            "holding",
            waiting_on=f"{run_input.server.name} to boot from the ISO over its KVM; "
            f"{run_input.started_by or 'the parent'} releases it (at most {run_input.hold_hours} h)",
        )
        await workflow.wait_condition(lambda: self._released is not None or session.done())

        if not session.done():
            self._phase("ejecting", waiting_on="the KVM session to unmap the ISO and close")
            session.cancel()
        outcome: UcsKvmBootOutcome | None
        try:
            outcome = await session
        except ActivityError as err:
            if self._released is None or not isinstance(err.cause, CancelledError):
                raise
            outcome = None  # cancelled before it could report: the tab is closed all the same
        self._phase("completed")
        return self._ucs_result(run_input, target, iso, outcome, "released")

    def _ucs_result(self, run_input: BootFromIsoInput, target: UcsKvmTarget, iso: PreparedIso,
                    outcome: UcsKvmBootOutcome | None, ended: str) -> BootFromIsoResult:
        # The session reports `ejected` when the release cancelled it; the
        # run's word for that is `released`.
        session_end = outcome.ended if outcome else ended
        return BootFromIsoResult(
            server_name=run_input.server.name,
            media=UCS_KVM,
            iso_url=run_input.iso_url,
            ended="released" if session_end == "ejected" else session_end,
            release_reason=self._released,
            server_dn=target.server_dn,
            serial=target.serial,
            iso_size=iso.size,
            iso_sha256=iso.sha256,
            remastered=iso.remastered,
            bytes_read=outcome.bytes_read if outcome else None,
            boot_state=outcome.boot_state if outcome else None,
            boot_detail=outcome.boot_detail if outcome else None,
            power_cycle_escalated=outcome.power_cycle_escalated if outcome else None,
        )
