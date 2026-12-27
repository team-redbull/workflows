"""delete-vm — delete ONE VM by name from its KV cluster, and end only when nothing of it is left.

A VM that add-server-to-mce had create-vm make stays on its KV cluster after
its host leaves the MCE: Halted, counted against that cluster's capacity for
ever, its disks in the storage array. This workflow removes it, and COMPLETES
ONLY WHEN NOTHING OF IT IS LEFT IN KUBERNETES, ITS PERSISTENTVOLUMES INCLUDED
— "the PersistentVolume object is gone" is how it knows the volume left the
array, with no call to any storage system (CLAUDE.md §3, §4).

It has NO ROUTE (the operator, 2026-11-26): it holds no MCE credential, so it
cannot check that the VM's BareMetalHost is gone, and metal3 needs the VM's
Redfish to release a host. remove-server-from-mce is the one public way to
remove a VM: it starts this as its child right after metal3 let the VM's host
go (2026-11-30). Every call goes to the KV cluster's OWN worker, on
`vm_lifecycle_activity_queue(kv_cluster)`.

IT NEVER GIVES UP ON THE CLUSTER (the operator, 2026-11-30: "wait forever").
Its caller has deleted the VM's BareMetalHost, the only record on the MCE of
where the VM lives, so a failed run could not be re-run from there: a worker
that is away is waited for (no schedule-to-start limit anywhere), a 403 — the
chart's ClusterRole predating a verb — is retried until the chart is synced,
and an object that does not go is waited on round after round.

  inspecting        inspect_vm_for_deletion. The VirtualMachine must be one
                    create-vm made for the caller's MCE (its labels; the run id
                    and the MAC too when the caller names them), or the run
                    fails VmIdentityConflictError with nothing touched. Records
                    the VM, its DataVolumes, its claims, the PersistentVolumes
                    behind them (reclaim policy, CSI driver, volume handle),
                    VolumeSnapshots of them and the pods mounting them. Nothing
                    of the VM anywhere: COMPLETED, `found` false. A run
                    recorded before 2026-11-30 had a 5-minute schedule-to-start
                    limit here (KvClusterWorkerAbsentError, naming the queue).
  deleting          delete_vm_and_volumes. Reads and checks everything again,
                    then deletes the VirtualMachine (by UID), its DataVolumes,
                    a boot ISO's VolumeImportSource and every claim of the VM.
                    A RUNNING VM is deleted too, and the result says so. NEVER
                    a PersistentVolume, a VolumeSnapshot or a pod.
  awaiting-release  await_vm_gone, ONE heartbeating activity, 8 s polls, 15 min
                    on its own clock: the VirtualMachine, the DataVolumes, the
                    claims and the PersistentVolumes this run recorded. `done`,
                    `left` (only `Retain` volumes remain) or `deadline`. While
                    the VirtualMachine, a DataVolume or a claim is still there,
                    ANOTHER ROUND, 60 min each, for as long as it takes
                    (`delete-vm-waits-forever`); `progress.remaining` names what
                    holds them (finalizers, the pods mounting a claim). Six
                    events an hour: a year of waiting before history's limit.
  completed         nothing is left and no snapshot stands.

DELETE, THEN FAIL (the operator, 2026-11-26). When the array cannot be proven
clean the run still deletes everything it may and then FAILS, never a success
with a note:
  VmVolumesLeftInStorageError  a PersistentVolume is still there (`Retain`
                    keeps it by design; another did not go within the deadline),
                    a VolumeSnapshot of one of the VM's disks stands (the
                    backend keeps the volume under it), or a claim only LOOKS
                    like the VM's boot ISO (a cut name) and was left alone.
  VmDeletionTimeoutError  only a run recorded before `delete-vm-waits-forever`:
                    the VirtualMachine, a DataVolume or a claim still there at
                    the deadline. Since then the run waits on.
Both name every object and what a person does. A PersistentVolume of another
policy than `Retain` that is still there once its claim went is NOT waited on
past the first round: that is the CSI driver's to finish, and a snapshot may
keep it for ever on some drivers — so it is reported, never waited on.

Nothing is undone and nothing runs on an exit path: a delete has no rollback.
A re-run of the same id RESUMES — the inspection finds whatever is left, by
the same rule — and after a "delete, then fail" it fails the same way until a
person has removed the snapshot or the Released volume, then completes
`found` false. No zone lock: freeing room only makes a create-vm run's
figures err on the full side.
"""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError, TimeoutError as TemporalTimeoutError, TimeoutType

with workflow.unsafe.imports_passed_through():
    from shared.consts import vm_lifecycle_activity_queue
    from shared.exceptions import (
        KvClusterMismatchError,
        KvClusterWorkerAbsentError,
        VmDeletionTimeoutError,
        VmIdentityConflictError,
        VmRequestRejectedError,
        VmVolumesLeftInStorageError,
    )
    from shared.interfaces.vm_lifecycle import await_vm_gone, delete_vm_and_volumes, inspect_vm_for_deletion
    from shared.models.vm_lifecycle import (
        DeleteVmInput,
        DeleteVmProgress,
        DeleteVmResult,
        DeleteVmRunArgs,
        VmClaim,
        VmDeletionState,
        VmGoneOutcome,
        VmRemovalRequest,
        VmSnapshot,
        VmVolume,
        VmVolumesDeleted,
    )

# One call to the cluster's API is at most 25 s (kubevirt_api.REQUEST_TIMEOUT); the
# inspection makes a handful at once, the delete a handful in a row.
_INSPECT_TIMEOUT = timedelta(minutes=3)
# A run recorded before 2026-11-30 had this schedule-to-start limit on the inspection;
# kept for the message such a run's replay raises. No call carries one now.
_INSPECT_SCHEDULE_TO_START_TIMEOUT = timedelta(minutes=5)
_DELETE_TIMEOUT = timedelta(minutes=3)
# The wait's own clock, and Temporal's margin past it: the first round, then each
# later one while the VM, a DataVolume or a claim is still there. Changing either is a
# non-deterministic change for in-flight runs.
_GONE_DEADLINE_MINUTES = 15
_LATER_ROUND_MINUTES = 60
_ROUND_MARGIN = timedelta(minutes=2)
_GONE_HEARTBEAT_TIMEOUT = timedelta(minutes=2)
# Lazily asked, once a round ends with the VM, a DataVolume or a claim still there: a
# run recorded before it failed VmDeletionTimeoutError there.
_WAIT_FOREVER_PATCH = "delete-vm-waits-forever"
# What no retry fixes, as CLASSES (CLAUDE.md §5). Everything else is the cluster's
# outage, out-waited — a 403 included (KvClusterAccessError, the chart's ClusterRole
# predating a verb): the caller deleted the host, so this run must not end before the
# chart is synced (the operator, 2026-11-30).
_PERMANENT_ACTIVITY_ERRORS: tuple[type[Exception], ...] = (
    KvClusterMismatchError,
    VmIdentityConflictError,
    VmRequestRejectedError,
)
_RETRY_POLICY = RetryPolicy(
    initial_interval=timedelta(seconds=2),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(minutes=1),
    non_retryable_error_types=[error.__name__ for error in _PERMANENT_ACTIVITY_ERRORS],
)
# A failure message lists objects; it stays a message.
_MAX_MESSAGE_CHARS = 3000


def _merged(*groups: list) -> list:
    """Rows of several reads as one list, by name, the LATER read's row winning."""
    rows: dict[str, object] = {}
    for group in groups:
        for row in group:
            rows[row.name] = row
    return [rows[name] for name in sorted(rows)]


def _volume_line(volume: VmVolume) -> str:
    return (
        f"{volume.name} (claim {volume.claim}, {volume.phase}, reclaim policy {volume.reclaim_policy}, storage class "
        f"{volume.storage_class}, CSI driver {volume.driver}, volume handle {volume.volume_handle})"
    )


def _claim_line(claim: VmClaim) -> str:
    held = f", mounted by pod(s) {', '.join(claim.used_by)}" if claim.used_by else ""
    return f"{claim.name} ({'Terminating' if claim.deleting else claim.phase}, finalizers {claim.finalizers}{held})"


def _left(vm_name: str, gone: VmGoneOutcome) -> list[str]:
    """What a round found still there, each with what holds it."""
    return [
        *([f"VirtualMachine {vm_name}"] if gone.vm else []),
        *(f"DataVolume {name}" for name in gone.datavolumes),
        *(f"claim {_claim_line(claim)}" for claim in gone.claims),
        *(f"PersistentVolume {_volume_line(volume)}" for volume in gone.volumes),
    ]


def _cut(message: str) -> str:
    if len(message) <= _MAX_MESSAGE_CHARS:
        return message
    return f"{message[:_MAX_MESSAGE_CHARS]}… ({len(message) - _MAX_MESSAGE_CHARS} more characters)"


@workflow.defn
class DeleteVmWorkflow:
    @workflow.init
    def __init__(self, run_args: DeleteVmRunArgs) -> None:
        request = run_args.input
        self._phase = "pending"
        self._progress = DeleteVmProgress(
            phase=self._phase, kv_cluster=request.kv_cluster, namespace=request.namespace, vm_name=request.vm_name
        )

    @workflow.query
    def progress(self) -> DeleteVmProgress:
        return self._progress.model_copy(update={"phase": self._phase})

    def _saw(self, state: VmDeletionState) -> None:
        progress = self._progress
        progress.found = state.found
        progress.was_running = progress.was_running or state.was_running
        progress.datavolumes = sorted({*progress.datavolumes, *state.datavolumes})
        progress.claims = sorted({*progress.claims, *(claim.name for claim in state.claims)})
        progress.volumes = sorted({*progress.volumes, *(volume.name for volume in state.volumes)})
        progress.snapshots = sorted({*progress.snapshots, *(snapshot.name for snapshot in state.snapshots)})

    @workflow.run
    async def run(self, run_args: DeleteVmRunArgs) -> DeleteVmResult:
        wf_input: DeleteVmInput = run_args.input
        queue = vm_lifecycle_activity_queue(wf_input.kv_cluster)
        where = f"{wf_input.namespace}/{wf_input.vm_name} on KV cluster {wf_input.kv_cluster}"
        request = VmRemovalRequest(
            kv_cluster=wf_input.kv_cluster, namespace=wf_input.namespace, name=wf_input.vm_name,
            mce=wf_input.mce_cluster, created_by=wf_input.created_by, mac=wf_input.mac,
        )
        workflow.logger.info("deleting VM %s (MCE %s): %s", where, wf_input.mce_cluster, wf_input.why)

        # 1 — what is there, and is it the VM asked for. Nothing is written. No
        # schedule-to-start limit: a worker that is away is waited for.
        self._phase = "inspecting"
        try:
            inspected: VmDeletionState = await workflow.execute_activity(
                inspect_vm_for_deletion,
                request,
                task_queue=queue,
                start_to_close_timeout=_INSPECT_TIMEOUT,
                retry_policy=_RETRY_POLICY,
                cancellation_type=workflow.ActivityCancellationType.ABANDON,
            )
        except ActivityError as err:
            # Only a run recorded with the old limit meets this timeout: given its name.
            # Not an exit path that acts.
            if not (isinstance(err.cause, TemporalTimeoutError) and err.cause.type == TimeoutType.SCHEDULE_TO_START):
                raise
            self._phase = "failed"
            raise ApplicationError(
                f"no vm-lifecycle worker polled {queue} within "
                f"{int(_INSPECT_SCHEDULE_TO_START_TIMEOUT.total_seconds() // 60)} min: the worker inside KV cluster "
                f"{wf_input.kv_cluster} is not running, cannot reach Temporal, or is deployed under another "
                f"`kvCluster` than this day1 file name. VM {where} was not read and nothing was deleted. Run again "
                "once the worker polls",
                type=KvClusterWorkerAbsentError.__name__,
            ) from None
        self._saw(inspected)
        if not inspected.found:
            self._phase = "completed"
            workflow.logger.info("nothing of VM %s is there: already deleted", where)
            return DeleteVmResult(
                kv_cluster=wf_input.kv_cluster, namespace=wf_input.namespace, vm_name=wf_input.vm_name, found=False
            )

        # 2 — delete what a worker may: the VM, its DataVolumes, its claims. Re-read, re-checked.
        self._phase = "deleting"
        deleted: VmVolumesDeleted = await workflow.execute_activity(
            delete_vm_and_volumes,
            request,
            task_queue=queue,
            start_to_close_timeout=_DELETE_TIMEOUT,
            retry_policy=_RETRY_POLICY,
            cancellation_type=workflow.ActivityCancellationType.ABANDON,
        )
        self._saw(deleted.seen)
        self._progress.deleted = [
            *([f"VirtualMachine {wf_input.vm_name}"] if deleted.vm_deleted else []),
            *(f"DataVolume {name}" for name in deleted.datavolumes_deleted),
            *(f"claim {name}" for name in deleted.claims_deleted),
            *(f"VolumeImportSource {name}" for name in deleted.import_sources_deleted),
        ]
        # The union of both reads, kept in THIS run's history: a volume is found through
        # its claim, so the wait is told what to watch and never has to find it again.
        claims: list[VmClaim] = _merged(inspected.claims, deleted.seen.claims)
        volumes: list[VmVolume] = _merged(inspected.volumes, deleted.seen.volumes)
        snapshots: list[VmSnapshot] = _merged(inspected.snapshots, deleted.seen.snapshots)
        look_alikes: list[VmClaim] = _merged(inspected.look_alikes, deleted.seen.look_alikes)
        datavolumes = sorted({*inspected.datavolumes, *deleted.seen.datavolumes})
        was_running = inspected.was_running or deleted.seen.was_running
        if was_running:
            workflow.logger.warning("VM %s was RUNNING when it was deleted: its guest is shut down by the delete", where)

        # 3 — until nothing is left, PersistentVolumes included. One heartbeating activity
        # per round; another round for as long as the VM, a DataVolume or a claim stays.
        self._phase = "awaiting-release"
        watch = request.model_copy(update={
            "vm_uid": deleted.seen.vm_uid or inspected.vm_uid,
            "datavolumes": datavolumes,
            "claims": [claim.name for claim in claims],
            "volumes": [volume.name for volume in volumes],
        })
        gone = await self._watch(watch, queue, _GONE_DEADLINE_MINUTES)
        while (gone.vm or gone.datavolumes or gone.claims) and workflow.patched(_WAIT_FOREVER_PATCH):
            workflow.logger.warning(
                "VM %s is not gone after %d round(s), waiting on: %s", where, self._progress.rounds,
                "; ".join(_left(wf_input.vm_name, gone)),
            )
            gone = await self._watch(watch, queue, _LATER_ROUND_MINUTES)

        # 4 — the verdict. Every delete was sent; what is left decides.
        if gone.vm or gone.datavolumes or gone.claims:
            # A run recorded before `delete-vm-waits-forever` only.
            self._phase = "failed"
            left = _left(wf_input.vm_name, gone)
            raise ApplicationError(
                _cut(
                    f"VM {where} was deleted but is not gone after {_GONE_DEADLINE_MINUTES} min: {'; '.join(left)}. "
                    "Every delete was sent, so something holds these: a guest that does not shut down, a pod still "
                    "mounting a claim, a finalizer nobody removes. Fix that on the KV cluster and run again: the "
                    "run resumes and waits for the same objects"
                ),
                type=VmDeletionTimeoutError.__name__,
            )
        if gone.volumes or snapshots or look_alikes:
            self._phase = "failed"
            problems: list[str] = []
            if gone.volumes:
                kept = [volume for volume in gone.volumes if volume.reclaim_policy == "Retain"]
                late = [volume for volume in gone.volumes if volume.reclaim_policy != "Retain"]
                if kept:
                    problems.append(
                        "PersistentVolume(s) with reclaim policy Retain, which Kubernetes never removes — delete each "
                        "volume in the storage array by its volume handle, then its PersistentVolume: "
                        + "; ".join(_volume_line(volume) for volume in kept)
                    )
                if late:
                    problems.append(
                        f"PersistentVolume(s) still there {_GONE_DEADLINE_MINUTES} min after their claims went — the "
                        "CSI driver has not deleted the volume; see its provisioner's log: "
                        + "; ".join(_volume_line(volume) for volume in late)
                    )
            if snapshots:
                problems.append(
                    "VolumeSnapshot(s) of the VM's disks, under which the storage keeps the volume even after its "
                    "PersistentVolume is gone — delete them if nobody needs them: "
                    + "; ".join(f"{snapshot.name} (of claim {snapshot.claim}, content {snapshot.content})" for snapshot in snapshots)
                )
            if look_alikes:
                problems.append(
                    "claim(s) that look like this VM's boot ISO by a name kubevirt-redfish cut short, which no longer "
                    "says whose they are — left alone; delete each by hand if it is this VM's: "
                    + "; ".join(_claim_line(claim) for claim in look_alikes)
                )
            raise ApplicationError(
                _cut(
                    f"VM {where} is deleted — the VirtualMachine, its DataVolumes and its claims are gone — but its "
                    f"storage is not provably clean: {' | '.join(problems)}. This run deletes no PersistentVolume and "
                    "no snapshot. Run again afterwards: it completes once nothing is left"
                ),
                type=VmVolumesLeftInStorageError.__name__,
            )

        self._phase = "completed"
        workflow.logger.info(
            "VM %s is gone: %d DataVolume(s), %d claim(s), %d PersistentVolume(s) with it, %d polls",
            where, len(datavolumes), len(claims), len(volumes), gone.polls,
        )
        return DeleteVmResult(
            kv_cluster=wf_input.kv_cluster,
            namespace=wf_input.namespace,
            vm_name=wf_input.vm_name,
            found=True,
            # What was there and is verified gone — not one attempt's own count, which a
            # retry after a lost answer would report short.
            vm_deleted=inspected.vm_found or deleted.seen.vm_found,
            was_running=was_running,
            datavolumes_deleted=datavolumes,
            claims_deleted=[claim.name for claim in claims],
            import_sources_deleted=sorted({claim.import_source for claim in claims if claim.import_source}),
            volumes_released=volumes,
            polls=gone.polls,
        )

    async def _watch(self, watch: VmRemovalRequest, queue: str, minutes: int) -> VmGoneOutcome:
        """One round of the wait, `minutes` of the cluster SEEN; its outcome is in the progress."""
        gone: VmGoneOutcome = await workflow.execute_activity(
            await_vm_gone,
            watch.model_copy(update={"deadline_minutes": minutes}),
            task_queue=queue,
            start_to_close_timeout=timedelta(minutes=minutes) + _ROUND_MARGIN,
            heartbeat_timeout=_GONE_HEARTBEAT_TIMEOUT,
            retry_policy=_RETRY_POLICY,
            cancellation_type=workflow.ActivityCancellationType.TRY_CANCEL,
        )
        self._progress.rounds += 1
        self._progress.remaining = (
            "; ".join(_left(watch.name, gone)) if (gone.vm or gone.datavolumes or gone.claims) else gone.detail
        )
        return gone
