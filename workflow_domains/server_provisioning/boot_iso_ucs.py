"""boot-iso-ucs — boot a UCS-managed Cisco rack server from an ISO over its KVM, hold it until ejected.

A UCS-managed server has no Redfish (server-scan's CISCO vendor; add-server-to-mce
drives it over IPMI and PXE), so its virtual media is the KVM's: the ISO is
mapped as the CIMC's KVM virtual DVD by Cisco's own HTML5 KVM page, running in
a headless Chromium on the ucs-kvm worker, and streamed by that page over the
KVM's websocket. NOTHING IN UCS CHANGES — no vMedia or boot policy, no service
profile unbound from its template; the worst a failed run leaves is a server
that rebooted. Ported with the operator 2026-12-21 from the ucs-iso-boot tool
(its "approach 2", tested on CentOS 7 and on the operator's servers); its
"approach 1" — temporary UCS Central policies on an unbound service profile —
was deliberately NOT ported: it changes production profiles and needs its
restore state to survive anything.

Shape of the run:

  1. resolving-server     — UCS Central: the service profile's rack unit and its
                            domain's UCS Manager; that UCS Manager: the profile's
                            pooled out-of-band address (the KVM's) and the
                            server's serial. A blade is refused (not yet).
  2. checking-server-scan — the serial in server-scan (on the server-provisioning
                            limb): a server a cluster uses is refused before
                            anything reboots it.
  3. preparing-iso        — the ISO downloaded onto the worker's volume (cached
                            by URL and validators), its FAT12 EFI image rebuilt
                            as FAT16 in place (the C220 M5's UEFI refuses FAT12).
  4. booting              — ONE activity is the whole KVM session: the page, the
                            ISO mapped, a HARD power cycle, then the session HELD
                            — heartbeating the ISO bytes the server read and the
                            boot watch's reading — until the run ejects it. A
                            person ejects (POST /workflows/server-provisioning/
                            boot-iso-ucs/{workflow_id}/eject); the session also
                            ends after `hold_hours`, and with `auto_eject` once
                            the server stopped reading the ISO.
  5. ejecting             — the run cancels the session's activity, which
                            unmaps, closes its tab and reports how far the boot
                            read.
  6. completed.

THE ISO IS MAPPED EXACTLY AS LONG AS THE BOOT ACTIVITY RUNS. A worker restart
mid-boot cuts the stream; the retry does not map again (KvmSessionLostError,
start the run again). A cancelled RUN cancels the activity too, so it unmaps.
"""

from __future__ import annotations

from datetime import timedelta
from typing import NoReturn

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError, CancelledError
from temporalio.workflow import ActivityCancellationType

with workflow.unsafe.imports_passed_through():
    from shared.consts import SERVER_PROVISIONING_ACTIVITY_QUEUE, UCS_KVM_ACTIVITY_QUEUE
    from shared.exceptions import (
        BootIsoUpdateRefusedError,
        IsoNotReadError,
        IsoRejectedError,
        KvmSessionLostError,
        ServerAlreadyInstalledError,
        ServerScanAuthError,
        UcsAuthError,
        UcsRequestRejectedError,
        UcsServiceProfileError,
    )
    from shared.interfaces.server_provisioning import find_in_server_scan
    from shared.interfaces.ucs_kvm import boot_ucs_iso_over_kvm, prepare_ucs_iso, resolve_ucs_kvm_target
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

# A call to Central, a UCS Manager or server-scan: their HTTP calls are 30-60 s.
_SHORT_TIMEOUT = timedelta(minutes=5)
# A 1.5 GB download on a slow path, plus the FAT16 rebuild; heartbeating.
_PREPARE_TIMEOUT = timedelta(hours=2)
_HEARTBEAT = timedelta(minutes=2)
# The session: the page and the mapping (minutes), the power cycle (at most
# ~15 min with its off/on escalation), then the hold itself.
_SESSION_SETUP = timedelta(minutes=45)
_PERMANENT_ACTIVITY_ERRORS: tuple[type[Exception], ...] = (
    UcsAuthError,
    UcsServiceProfileError,
    UcsRequestRejectedError,
    IsoRejectedError,
    KvmSessionLostError,
    IsoNotReadError,
    ServerScanAuthError,
)
_RETRY_POLICY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(minutes=1),
    non_retryable_error_types=[error.__name__ for error in _PERMANENT_ACTIVITY_ERRORS],
)

_BOOTING = "booting"


def _fail(message: str, error: type[Exception]) -> ApplicationError:
    """A workflow-raised failure, typed by class name (CLAUDE.md §5)."""
    return ApplicationError(message, type=error.__name__)


@workflow.defn
class BootIsoUcsWorkflow:
    def __init__(self) -> None:
        self._progress = BootIsoUcsProgress(phase="pending")
        self._eject: EjectIsoDecision | None = None
        # The parent's release (code to code: a signal, CLAUDE.md §5), checked
        # before the power cycle and while the session holds.
        self._released: str | None = None

    @workflow.query
    def progress(self) -> BootIsoUcsProgress:
        """Where the run is; `waiting_on` says what a long phase waits for."""
        return self._progress

    def _phase(self, phase: str, waiting_on: str | None = None) -> None:
        self._progress.phase = phase
        self._progress.waiting_on = waiting_on

    # --- what a person decides --------------------------------------------

    @workflow.update
    def eject(self, decision: EjectIsoDecision) -> None:
        self._eject = decision

    @eject.validator
    def _validate_eject(self, decision: EjectIsoDecision) -> None:
        if self._progress.phase != _BOOTING:
            self._refuse(f"eject is not waited for: the run is {self._progress.phase}")
        if self._eject is not None:
            self._refuse(f"already ejecting, asked by {self._eject.by}")
        if not decision.by.strip():
            self._refuse("eject needs `by`: who ends the KVM session")

    def _refuse(self, message: str) -> NoReturn:
        raise ApplicationError(message, type=BootIsoUpdateRefusedError.__name__)

    # --- what the parent decides (add-server-to-upi) -----------------------

    @workflow.signal
    def release(self, reason: str) -> None:
        """The parent no longer needs the ISO (its Node is Ready): end the session."""
        if self._released is None:
            self._released = reason or "released by the parent"

    def _stopping(self) -> bool:
        return self._eject is not None or self._released is not None

    # --- the run -----------------------------------------------------------

    @workflow.run
    async def run(self, run_args: BootIsoUcsRunArgs) -> BootIsoUcsResult:
        run_input = run_args.input
        self._progress.service_profile = run_input.service_profile
        self._progress.iso_url = run_input.iso_url

        # Step 1 — which server, behind which UCS Manager, with which KVM address.
        self._phase("resolving-server")
        target: UcsKvmTarget = await workflow.execute_activity(
            resolve_ucs_kvm_target,
            UcsServiceProfileRef(service_profile=run_input.service_profile),
            task_queue=UCS_KVM_ACTIVITY_QUEUE,
            start_to_close_timeout=_SHORT_TIMEOUT,
            retry_policy=_RETRY_POLICY,
        )
        self._progress.server_dn = target.server_dn
        self._progress.ucsm_host = target.ucsm_host
        self._progress.kvm_ip = target.kvm_ip
        self._progress.serial = target.serial

        # Step 2 — never a server a cluster uses. A parent that started this run
        # (add-server-to-upi) holds the server's server-scan lock: its
        # allocation was that check.
        if run_input.started_by is None:
            await self._check_server_scan(run_input.service_profile, target)

        # Step 3 — the ISO on the worker's volume, UEFI-bootable.
        self._phase("preparing-iso", waiting_on=f"the ucs-kvm worker to download {run_input.iso_url}")
        iso: PreparedIso = await workflow.execute_activity(
            prepare_ucs_iso,
            IsoPrepRequest(iso_url=run_input.iso_url, cache_scope=workflow.info().run_id),
            task_queue=UCS_KVM_ACTIVITY_QUEUE,
            start_to_close_timeout=_PREPARE_TIMEOUT,
            heartbeat_timeout=_HEARTBEAT,
            retry_policy=_RETRY_POLICY,
        )
        self._progress.iso_size = iso.size
        self._progress.remastered = iso.remastered
        if self._released is not None:
            # Released before anything was powered: nothing to boot, nothing to undo.
            self._phase("completed")
            return self._result(run_input, target, iso, None, "released-before-boot")

        # Step 4 — the KVM session: map, power cycle, hold.
        hold = timedelta(hours=run_input.hold_hours)
        session = workflow.start_activity(
            boot_ucs_iso_over_kvm,
            UcsKvmBootRequest(
                target=target, iso=iso, hold_seconds=int(hold.total_seconds()), auto_eject=run_input.auto_eject
            ),
            task_queue=UCS_KVM_ACTIVITY_QUEUE,
            start_to_close_timeout=hold + _SESSION_SETUP,
            heartbeat_timeout=_HEARTBEAT,
            retry_policy=_RETRY_POLICY,
            # The eject is a cancel the session must FINISH: the run waits for
            # the unmap, and the session reports how far the boot read.
            cancellation_type=ActivityCancellationType.WAIT_CANCELLATION_COMPLETED,
        )
        who = f"its parent {run_input.started_by} releases it" if run_input.started_by else "a person ejects it"
        self._phase(
            _BOOTING,
            waiting_on=f"{run_input.service_profile} to boot from the ISO; {who} "
            f"(the session ends by itself after {run_input.hold_hours} h"
            f"{', or once the server stops reading it' if run_input.auto_eject else ''})",
        )
        await workflow.wait_condition(lambda: self._stopping() or session.done())

        # Step 5 — the session ends.
        if not session.done():
            self._phase("ejecting", waiting_on="the KVM session to unmap the ISO and close")
            self._progress.ejected_by = self._eject.by if self._eject else run_input.started_by
            session.cancel()
        outcome: UcsKvmBootOutcome | None
        try:
            outcome = await session
        except ActivityError as err:
            if not self._stopping() or not isinstance(err.cause, CancelledError):
                raise
            outcome = None  # cancelled before it could report: the tab is closed all the same

        self._phase("completed")
        return self._result(run_input, target, iso, outcome, "ejected")

    async def _check_server_scan(self, service_profile: str, target: UcsKvmTarget) -> None:
        self._phase("checking-server-scan")
        known: ServerScanState = await workflow.execute_activity(
            find_in_server_scan,
            ServerScanLookup(service_tag=target.serial),
            task_queue=SERVER_PROVISIONING_ACTIVITY_QUEUE,
            start_to_close_timeout=_SHORT_TIMEOUT,
            retry_policy=_RETRY_POLICY,
        )
        if known.claimed_by:
            raise _fail(
                f"{target.serial} ({service_profile}, {target.server_dn}) is {known.claimed_by} "
                f"according to server-scan (as {known.name!r}) — refusing to reboot a server in use into an "
                "ISO. Nothing was changed",
                ServerAlreadyInstalledError,
            )

    def _result(self, run_input: BootIsoUcsInput, target: UcsKvmTarget, iso: PreparedIso,
                outcome: UcsKvmBootOutcome | None, ended: str) -> BootIsoUcsResult:
        decision = self._eject
        return BootIsoUcsResult(
            service_profile=run_input.service_profile,
            server_dn=target.server_dn,
            serial=target.serial,
            iso_url=run_input.iso_url,
            iso_size=iso.size,
            iso_sha256=iso.sha256,
            remastered=iso.remastered,
            ended=outcome.ended if outcome else ended,
            bytes_read=outcome.bytes_read if outcome else None,
            boot_state=outcome.boot_state if outcome else None,
            boot_detail=outcome.boot_detail if outcome else None,
            power_cycle_escalated=outcome.power_cycle_escalated if outcome else None,
            ejected_by=decision.by if decision else (run_input.started_by if self._released else None),
            eject_reason=decision.reason if decision else self._released,
        )
