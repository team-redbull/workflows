"""remove-server-from-mce — takes one server out of an MCE's inventory.

The reverse of add-server-to-mce's end state: the BareMetalHost `<server>`, its
NMStateConfig (`<server>`; `nmstate-config-<server>` for a host installed before
2026-11-25) and the server's Agent are deleted, so
the machine no longer sits in that MCE's InfraEnv. ONLY for a server that is
just inventory: if its Agent is bound to a cluster, the run fails having
changed nothing.

Shape of the run:

  1. inspecting       — read the BMH, the NMStateConfig and the Agents matched
                        to the host: BMAC's bmh label, or ANY MAC of the machine
                        — from either resource and every one server-scan holds
                        for the name, which is what still finds an Agent whose
                        BMH is already gone. Any of the three may be missing;
                        nothing found at all is a successful no-op.
  2. (refuse)         — an Agent bound to a cluster (`spec.clusterDeploymentName`)
                        fails the run with AgentBoundToClusterError. Nothing has
                        been touched yet.
  3. removing-host    — the NMStateConfig and the BMH deleted, the activity
                        re-checking right before that no Agent is bound. NO
                        power-off step, NO `detached` annotation, NO finalizer
                        touched: metal3 deprovisions a deleted host — powers it
                        off through its BMC, deletes its ironic node — and only
                        then releases its `baremetalhost.metal3.io` finalizer.
  4. awaiting-bmh-deletion — the BMH read every 15 s until metal3 has let it
                        go, then its BMC Secret deleted if it outlived the host
                        (metal3 needed it for the power-off). Bounded: still
                        there after 15 min fails the run with
                        BmhDeletionTimeoutError, the Agent untouched — usually a
                        BMC that does not answer. metal3 finishes once it does,
                        and a re-run waits for the same delete. A VM's host is
                        NEVER given up on (below).
  4b. deleting-vm     — a VM's host only: delete-vm, started the moment metal3
                        let the host go (below).
  5. removing-agent   — the Agent(s), each re-checked as unbound right before
                        its delete.
     removing-pxe-boot — every MAC the host is known by is cleared from the
                        PXE VM of the MCE's OWN site (its inventory segment's,
                        the same VM add-server-to-mce mapped it on), so the machine
                        can no longer network-boot this MCE's discovery image
                        and re-register. CONDITIONAL on the PXE VM: a MAC
                        chaining to ANOTHER MCE's boot entry is kept (reported
                        in `pxe_kept`). BEST EFFORT: no segment, a rejected
                        token or request, or a VM unreachable for 10 min is
                        reported in `pxe_failed` and logged — the removal still
                        completes. Skipped when no MAC is known for the host:
                        there is nothing to clear.
  6. verifying        — inspect again until no Agent, BMH or NMStateConfig is
                        left (an Agent's finalizer takes seconds). Anything
                        still there after a bounded wait fails the run with
                        ServerStillPresentError naming it — typically an Agent
                        re-registered by a host that had no BMH to power it
                        off through.
  7. powering-on      — a DELL bare-metal host is powered ON through its iDRAC
                        (the operator, 2026-12-27; gated `remove-server-powers-on`).
                        metal3 left it off, and an iDRAC whose host stays off
                        does not learn its NICs and ports: server-scan reads it
                        incomplete and the switch port shows down. The host boots
                        its disk — the InfraEnv's ignition override wipes every
                        disk before an install, so nothing old is there — and
                        the iDRAC collects its inventory (CSIOR) during POST.
                        Returns once the iDRAC reports On. BEST EFFORT, like the
                        PXE cleanup: any other vendor, a VM's host, a server
                        server-scan does not know, or an iDRAC unreachable for
                        10 min is reported in `power_on_detail` /
                        `power_on_failed` — the removal still completes.

Runs recorded before `remove-server-delete-without-power-off` (2026-11-24)
replay their own steps 3-4 instead: `powering-off` — `spec.online: false`,
then `status.poweredOn` read every 15 s for up to 10 min, else
HostPowerOffTimeoutError with nothing deleted — and `removing-host` through
add-server-to-mce's rollback teardown (detach, delete, the finalizer dropped
after 30 s).

NO LOCK IS RELEASED HERE (the operator, 2026-11-17). The run ends at the
check: server-scan's install lock is its holder's to give back. Each caller
that holds one releases its own after this run — uninstall-server-from-hc
once its child completed, a cancelled add-server-to-mce in its rollback — and
add-server-to-mce's day-long hold after an install already ends as soon as
server-scan sees the machine (5-15 min). A removal started on its own leaves
any lock to its TTL. Runs recorded before `remove-server-no-lock-release`
still end with step 7:

  7. releasing-server — server-scan's install lock, once nothing is left and
                        the PXE cleanup had no failure: read from server-scan
                        and released (with the holder and workflow id read, so
                        server-scan compares and deletes exactly that lock)
                        ONLY when it is live, add-server-to-mce's, and for THIS
                        MCE. Left alone: another MCE's, uninstall-server-from-hc's
                        (its run releases its own once this one, its child,
                        completes), any other holder's. Never fails the run —
                        the removal is done; `lock_released` / `lock_detail`
                        say what was found.

A VM'S HOST TAKES ITS VM WITH IT (the operator, 2026-11-26 … 2026-11-30;
gated `remove-server-deletes-vm`, asked only for a host that carries the labels,
so a bare-metal host and every run recorded before replay unchanged). Its
BareMetalHost is labelled by add-server-to-mce with `redbull.io/kv-cluster` and
`redbull.io/created-by` — the ONLY record on the MCE of which KV cluster holds
the VM and which VM there. So:

  checking-vm  — BEFORE anything is written, delete-vm's own read-only
                 inspection on the KV cluster's worker: the VM must be the one
                 create-vm made for this MCE, with that run id, or the run
                 fails (VmIdentityConflictError, KvClusterMismatchError) with
                 nothing changed and a re-run works. A worker that is away is
                 waited for. A host with ONE of the two labels is refused
                 (VmHostLabelsIncompleteError), nothing changed.
  deleting-vm  — delete-vm as an AWAITED child, ABANDON, started the moment
                 metal3 let the host go: metal3 releases a host in about 40 s
                 while its VM (its BMC, through kubevirt-redfish) still
                 answers, and in about 13 min, through error states, once the
                 VM is gone (measured 2026-11-30) — so host first, VM second,
                 then the Agent, the PXE map and the check.

From the check on, NOTHING MAY FAIL IN A WAY THAT NEEDS THE LABELS AGAIN: a
re-run after the BareMetalHost is gone could not know a VM exists. So every MCE
call of such a run carries no schedule-to-start limit, metal3 is waited on for
as long as it takes (every 5 min past the usual 15), delete-vm never gives up
on its cluster, and this run's CANCEL is kept off the child (it is awaited
through `workflow.wait`, as add-server-to-mce awaits create-vm: a cancelled
removal leaves delete-vm running). What delete-vm cannot finish is reported,
never retried here: storage left in the array (a Retain volume, a snapshot)
is listed in `vm_storage_left` and the removal COMPLETES; any other failure of
the child lets the MCE half finish and then fails the run
(DeleteVmFailedError, DeleteVmAlreadyRunningError) naming the KV cluster,
the VM and its label. `vm_removed` says whether the VM is gone — always set,
which is how add-server-to-mce's cancel rollback knows not to delete it twice.

WHY THE AGENT GOES LAST, AND WHY METAL3 POWERS THE HOST OFF. The host is still
running the discovery image, and its agent re-registers with assisted-service
when its Agent disappears — a fresh Agent would be back within a minute. So the
host must be off before the Agent is deleted. metal3's own delete does that:
it deprovisions the host on its way out (`deprovisioning`, `powering off
before delete`, `deleting`) and releases its finalizer only then, so a BMH
really gone means a host powered off and an ironic node deleted.

WHY NOT POWER IT OFF FIRST, AND NEVER DROP THE FINALIZER (the operator,
2026-11-24, after 2026-11-23). The power-off step could never pass for a host
mid-deploy (`provisioning` / `wait call-back`): metal3 ignores `spec.online`
until a deploy ends, so such a host failed HostPowerOffTimeoutError every time
with nothing deleted. And the shared teardown dropped the finalizer after a
fixed 30 s, while a deprovision through a BMC that answers takes 30-45 s: it
cut metal3 off mid-way and orphaned the ironic node, whose power sync then
forced the machine to a stale power state every minute — twelve servers no one
could power on. A BMH that stays deleting is visible and finishes on its own;
an orphaned ironic node is neither.

WHY STEP 7 EXISTED (the operator's decision, 2026-10-31, reversed 2026-11-17).
add-server-to-mce then held its lock a full day after a success, so a machine
removed within that day stayed undrawable for the rest of it. Since 2026-11-09
that hold ends once server-scan sees the install, which left step 7 mostly
reading a lock that was already gone or was its parent's. Runs recorded before
`remove-server-release-own-mce-lock` never had it.

The BMC Secret goes with the BMH (ownerReference, or explicitly). Not touched:
the InfraEnv's boot entry on the PXE VM (`<mce>/<infraenv>.ipxe`), which every
other host of the InfraEnv chains through. A server found NOWHERE on the MCE
is a no-op that touches neither the PXE map nor the lock: nothing then ties
its MACs to this MCE, and the lock may be an install that has not written yet.

Named remove-server until 2026-11-01 — route, id, queue and type. A run
started before the rename is a `RemoveServerWorkflow` (the subclass at the
bottom of this file) and replays on its old queue; so does the child an
uninstall started before the rename starts. The holders it gives way to or
releases are recognised under both spellings, old and new.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError, ChildWorkflowError, WorkflowAlreadyStartedError
from temporalio.workflow import ParentClosePolicy

with workflow.unsafe.imports_passed_through():
    from shared.bmc_address import k8s_resource_name
    from shared.cluster_names import canonical_mce_cluster
    from shared.consts import (
        DELETE_VM_WORKFLOW_QUEUE,
        SEGMENT_LIFECYCLE_ACTIVITY_QUEUE,
        server_lifecycle_activity_queue,
        vm_lifecycle_activity_queue,
    )
    from shared.exceptions import (
        AgentBoundToClusterError,
        DeleteVmAlreadyRunningError,
        DeleteVmFailedError,
        KvClusterMismatchError,
        VmHostLabelsIncompleteError,
        VmIdentityConflictError,
        VmRequestRejectedError,
        VmVolumesLeftInStorageError,
        AmbiguousInventorySegmentError,
        AmbiguousServerNameError,
        BmhDeletionTimeoutError,
        BmhPrerequisiteMissingError,
        BmhRequestInvalidError,
        BmcCredentialsMissingError,
        HostPowerOffTimeoutError,
        InvalidServerNameError,
        InventorySegmentNotFoundError,
        PxeMapAuthError,
        PxeMapRequestRejectedError,
        RedfishAuthError,
        SegmentsManagerAuthError,
        ServerScanAuthError,
        ServerScanRequestInvalidError,
        ServerStillPresentError,
    )
    from shared.infraenv_names import CREATED_BY_LABEL, KV_CLUSTER_LABEL
    from shared.interfaces.segment_lifecycle import get_inventory_segment
    from shared.interfaces.vm_lifecycle import inspect_vm_for_deletion
    from shared.interfaces.server_lifecycle import (
        delete_agents,
        delete_bmc_secret,
        delete_host_resources,
        get_baremetal_host,
        inspect_inventory_host,
        lookup_server_membership,
        power_on_server,
        release_server,
        remove_host_pxe_entries,
        set_host_online,
        teardown_bmh_resources,
    )
    from shared.models.server_lifecycle import (
        AgentDeleteRequest,
        BmcSecretRef,
        BmhRef,
        BmhState,
        HostDeleteRequest,
        HostDeletion,
        HostPowerRequest,
        InventoryHostState,
        PowerOnRequest,
        PxeHostEntriesRef,
        ReleaseServerRequest,
        RemoveServerFromMceInput,
        RemoveServerFromMceProgress,
        RemoveServerFromMceResult,
        RemoveServerFromMceRunArgs,
        ServerMembership,
        ServerMembershipRequest,
        ServerReservation,
    )
    from shared.models.vm_lifecycle import (
        DeleteVmInput,
        DeleteVmResult,
        DeleteVmRunArgs,
        VmDeletionState,
        VmRemovalRequest,
    )
    from shared.workflow_ids import delete_vm_workflow_id
    from workflow_domains.server_lifecycle.bmh_deletion import (
        BMH_DELETION_DEADLINE,
        BMH_DELETION_POLL_INTERVAL,
        BMH_DELETION_STUCK_POLL_INTERVAL,
        describe_metal3,
    )
    from workflow_domains.vm_lifecycle.delete_vm import DeleteVmWorkflow

_ACTIVITY_TIMEOUT = timedelta(seconds=90)
# How long a cluster call may wait for the MCE's worker to pick it up before
# Temporal reports it — the same signal add-server-to-mce uses for "no worker
# polls this MCE's queue".
_SCHEDULE_TO_START_TIMEOUT = timedelta(minutes=5)

# Activity-raised failures no retry can fix, as CLASSES (a wrong name is an
# ImportError at worker start, not a silent "retry forever").
_PERMANENT_ACTIVITY_ERRORS: tuple[type[Exception], ...] = (
    AgentBoundToClusterError,
    BmhPrerequisiteMissingError,
    BmhRequestInvalidError,
    InvalidServerNameError,
    ServerScanAuthError,
    ServerScanRequestInvalidError,
    AmbiguousServerNameError,
    PxeMapAuthError,
    PxeMapRequestRejectedError,
    InventorySegmentNotFoundError,
    AmbiguousInventorySegmentError,
    SegmentsManagerAuthError,
)
_RETRY_POLICY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(minutes=1),
    non_retryable_error_types=[error.__name__ for error in _PERMANENT_ACTIVITY_ERRORS],
)

# Machine convergence, so a real deadline (CLAUDE.md §5). A BMC normally
# answers a power-off in seconds; ten minutes covers a slow one without
# leaving a run waiting on a BMC that is gone. Changing either constant is a
# non-deterministic change for in-flight runs. (Runs recorded before
# `remove-server-delete-without-power-off` only.)
_POWER_OFF_DEADLINE = timedelta(minutes=10)
_POWER_POLL_INTERVAL = timedelta(seconds=15)
# The wait for metal3 to let a deleted BMH go — 15 s polls, 15 min — is
# bmh_deletion.py's, shared with add-server-to-mce's rollbacks.
# The final check: an Agent's finalizer holds it for seconds after the delete.
# Five minutes, polled every 10s, is ample for that and short enough that a
# host re-registering its Agent fails the run rather than hiding.
_GONE_DEADLINE = timedelta(minutes=5)
_GONE_POLL_INTERVAL = timedelta(seconds=10)

# Gates the PXE map cleanup: a run recorded before it would otherwise meet a
# new activity between its Agent delete and its final check.
_PXE_CLEANUP_PATCH = "remove-server-pxe-cleanup"
# Gates cleaning ONLY the MCE's own site (an inventory-segment read first) and
# making the cleanup best effort. Runs recorded before it swept every VM in
# PXE_MAP_URLS and failed the removal on the first one that refused.
_PXE_OWN_SITE_PATCH = "remove-server-pxe-own-site"

# The cleanup is BEST EFFORT — the host is already off the MCE when it runs —
# so unlike every other call here it is not retried without bound: a PXE VM
# unreachable for this long is reported in `pxe_failed` and the run moves on
# to its final check. (CLAUDE.md §5's unbounded retries out-wait outages the
# RUN depends on; nothing about this removal depends on the PXE VM.)
_PXE_CLEANUP_DEADLINE = timedelta(minutes=10)

# Gates the last step: a DELL host powered ON through its iDRAC (the operator,
# 2026-12-27). A run recorded before it ends at the final check.
_POWERS_ON_PATCH = "remove-server-powers-on"
# BEST EFFORT, like the PXE cleanup: the host is already off the MCE, so an
# iDRAC unreachable this long is reported in `power_on_failed` and the run
# completes. Permanent, as CLASSES: the iDRAC refused the login (iDRAC9 locks an
# address out after repeated failures), this worker holds no DELL pair, or
# server-scan refused us / holds two machines of the name.
_PERMANENT_POWER_ON_ERRORS: tuple[type[Exception], ...] = (
    RedfishAuthError,
    BmcCredentialsMissingError,
    ServerScanAuthError,
    AmbiguousServerNameError,
)
_POWER_ON_DEADLINE = timedelta(minutes=10)
_POWER_ON_RETRY_POLICY = RetryPolicy(
    initial_interval=timedelta(seconds=2),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(minutes=1),
    non_retryable_error_types=[error.__name__ for error in _PERMANENT_POWER_ON_ERRORS],
)

# Retires the power-off step and add-server-to-mce's rollback teardown here (the
# operator, 2026-11-24): the NMStateConfig and the BMH are deleted with no
# `spec.online`, no detach and no finalizer touched, and the run waits for
# metal3 to let the BMH go. Runs recorded before it power off, then tear down.
_DELETE_WITHOUT_POWER_OFF_PATCH = "remove-server-delete-without-power-off"

# Gates releasing add-server-to-mce's lock for this MCE once the host is gone.
# Runs recorded before it end at the final check and leave the lock to its TTL.
_RELEASE_LOCK_PATCH = "remove-server-release-own-mce-lock"
# Retires that release (the operator, 2026-11-17): every run started since ends
# at the final check and reads no lock. A run recorded with the patch above and
# without this one still releases.
_NO_LOCK_RELEASE_PATCH = "remove-server-no-lock-release"
# Gates deleting a VM host's VM (delete-vm as a child) and everything around it.
# Asked only when the inspection reports one of the VM labels, so a bare-metal
# host — and every run recorded before it — records no marker.
_DELETES_VM_PATCH = "remove-server-deletes-vm"
# The VM's identity check on its KV cluster's worker: one read, then four at
# once (delete-vm's own inspection), and NO schedule-to-start limit.
_VM_CHECK_TIMEOUT = timedelta(minutes=3)
# What no retry fixes on the KV cluster, as CLASSES: the VM is not the one the
# host's labels name, the worker is another cluster's, the request is refused.
# A 403 is waited out (delete-vm's rule, 2026-11-30).
_PERMANENT_VM_ERRORS: tuple[type[Exception], ...] = (
    KvClusterMismatchError,
    VmIdentityConflictError,
    VmRequestRejectedError,
)
_VM_RETRY_POLICY = RetryPolicy(
    initial_interval=timedelta(seconds=2),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(minutes=1),
    non_retryable_error_types=[error.__name__ for error in _PERMANENT_VM_ERRORS],
)
# A failure message from the child stays a message.
_CHILD_MESSAGE_CHARS = 1500

# The holders server-scan's lock may name: add_server_to_mce's and
# uninstall_server_from_hc's _RESERVATION_HOLDER, plus the _LEGACY_ one each
# kept for runs started before the renames (a test keeps them in step; this
# module cannot import uninstall-server-from-hc's, which imports it). A recorded
# run read only an old holder, which is in its set, so it replays unchanged.
_INSTALL_HOLDERS = frozenset({"add-server-to-mce", "install-server"})
_UNINSTALL_HOLDERS = frozenset({"uninstall-server-from-hc", "uninstall-server"})
# The workflow type of every run started before the rename.
_LEGACY_WORKFLOW_TYPE = "RemoveServerWorkflow"


def _cause(err: ActivityError) -> str:
    """The failure behind an activity error, as `Type: message` for the result."""
    cause = err.cause
    if isinstance(cause, ApplicationError):
        return f"{cause.type}: {cause.message}"
    return f"{type(cause).__name__ if cause else 'ActivityError'}: {cause or err}"


def _describe_leftover(state: InventoryHostState) -> str:
    parts = []
    if state.bmh_found:
        parts.append("BareMetalHost")
    if state.nmstate_found:
        parts.append("NMStateConfig")
    parts += [f"Agent {agent.name}" for agent in state.agents]
    return ", ".join(parts)


class _VmOfHost:
    """A VM's host: where its VM lives (its BareMetalHost's labels), and delete-vm's run.

    `labelled`: the inspection reported at least one of the two labels (a limb
    predating them reports neither key). Built in workflow code; the child is
    started as a task of its own and awaited through `workflow.wait`, which
    leaves it alone when the removal is cancelled: delete-vm must outlive a
    cancelled removal, since the host — and its labels — may be gone already.
    """

    def __init__(self, request: RemoveServerFromMceInput, state: InventoryHostState) -> None:
        reported = "vm_kv_cluster" in state.model_fields_set
        self.labelled = reported and bool(state.vm_kv_cluster or state.vm_created_by)
        self.kv_cluster = state.vm_kv_cluster or ""
        self.created_by = state.vm_created_by or ""
        self.request = request
        self.name = k8s_resource_name(request.server_name)
        self.child_id = delete_vm_workflow_id(self.kv_cluster, self.name) if self.kv_cluster else ""
        self.found = True
        # The host's delete was made: from here the labels may go at any moment.
        self.host_delete_sent = False
        self._start: asyncio.Future | None = None
        self.removed = False
        self.storage_left: str | None = None
        self.failure: str | None = None
        self.failure_type = DeleteVmFailedError.__name__
        if self.labelled and not (self.kv_cluster and self.created_by):
            missing = KV_CLUSTER_LABEL if not self.kv_cluster else CREATED_BY_LABEL
            raise ApplicationError(
                f"BareMetalHost {self.name} on MCE {request.mce_cluster} carries "
                f"{CREATED_BY_LABEL if not self.kv_cluster else KV_CLUSTER_LABEL} but not {missing}: "
                "it is a VM's host whose VM cannot be found from it, and removing it would lose the only "
                "record of the VM. NOTHING was changed — set the missing label (add-server-to-mce writes "
                "both: the KV cluster's day1 file name and the create-vm run id the VM carries), then re-run",
                type=VmHostLabelsIncompleteError.__name__,
            )

    def removal_request(self) -> VmRemovalRequest:
        return VmRemovalRequest(
            kv_cluster=self.kv_cluster, namespace=self.request.namespace, name=self.name,
            mce=self.request.mce_cluster, created_by=self.created_by,
        )

    def start(self) -> None:
        """delete-vm, started now and awaited in finish(): ABANDON, never cancelled by this run."""
        self._start = asyncio.ensure_future(self._start_child())

    @property
    def needs_start(self) -> bool:
        """The host's delete was sent and delete-vm is not started: the labels may be lost."""
        return self.found and self.host_delete_sent and self._start is None

    async def start_on_the_way_out(self) -> None:
        """The run is ending (a failure, or its own cancel) after the host's delete was sent:
        delete-vm is started all the same — ABANDON, so it outlives this run — and the run ends.
        metal3 then lets the host go the slow way (through error states) if it had not yet."""
        try:
            await self._start_child()
        except WorkflowAlreadyStartedError:
            pass  # one is running: it deletes the VM
        workflow.logger.warning(
            "removal of %s ended before its VM was deleted: started %s to delete VM %s on %s",
            self.request.server_name, self.child_id, self.name, self.kv_cluster,
        )

    def _start_child(self):
        return workflow.start_child_workflow(
                DeleteVmWorkflow.run,
                DeleteVmRunArgs(
                    input=DeleteVmInput(
                        kv_cluster=self.kv_cluster,
                        namespace=self.request.namespace,
                        vm_name=self.name,
                        mce_cluster=self.request.mce_cluster,
                        created_by=self.created_by,
                        why=(
                            f"its host {self.request.server_name} left MCE {self.request.mce_cluster} "
                            f"({workflow.info().workflow_id})"
                        ),
                    )
                ),
                id=self.child_id,
                task_queue=DELETE_VM_WORKFLOW_QUEUE,
                parent_close_policy=ParentClosePolicy.ABANDON,
            )

    async def finish(self) -> None:
        """Wait for delete-vm; what it did is kept here, never raised (the MCE half goes on)."""
        where = f"VM {self.name} on KV cluster {self.kv_cluster} (label {CREATED_BY_LABEL}={self.created_by})"
        if not self.found:
            self.removed = True  # the check found nothing of it: already gone
            return
        if self._start is None:
            # metal3 never let the host go in a run that is not a VM's: nothing started.
            return
        await workflow.wait([self._start])
        try:
            handle = self._start.result()
        except WorkflowAlreadyStartedError:
            self.failure_type = DeleteVmAlreadyRunningError.__name__
            self.failure = (
                f"delete-vm is already running as {self.child_id}, started by hand or by an earlier "
                f"removal: it deletes {where} by itself — watch that run"
            )
            return
        await workflow.wait([handle])
        try:
            deleted: DeleteVmResult = handle.result()
        except ChildWorkflowError as err:
            cause = err.cause.cause if isinstance(err.cause, ActivityError) else err.cause
            if isinstance(cause, ApplicationError) and cause.type == VmVolumesLeftInStorageError.__name__:
                # The VM, its DataVolumes and its claims are deleted; the array is not clean.
                self.removed = True
                self.storage_left = str(cause.message)[:_CHILD_MESSAGE_CHARS]
                workflow.logger.warning("%s deleted; storage left: %s", where, self.storage_left)
                return
            said = (
                f"{cause.type}: {cause.message}" if isinstance(cause, ApplicationError)
                else f"{type(cause or err).__name__}: {cause or err}"
            )
            self.failure = (
                f"{self.child_id} failed — {said[:_CHILD_MESSAGE_CHARS]}. {where} may remain: start delete-vm "
                f"again with kv_cluster={self.kv_cluster}, namespace={self.request.namespace}, "
                f"vm_name={self.name}, mce_cluster={self.request.mce_cluster}, created_by={self.created_by}"
            )
            workflow.logger.error("delete-vm of %s: %s", self.name, self.failure)
            return
        self.removed = True
        workflow.logger.info(
            "%s deleted by %s: %s", where, self.child_id,
            "nothing was there" if not deleted.found else f"{len(deleted.volumes_released)} volume(s) released",
        )

    def result_fields(self) -> dict:
        return {
            "vm_removed": self.removed,
            "vm_kv_cluster": self.kv_cluster,
            "vm_name": self.name,
            "delete_vm_workflow_id": self.child_id if self.found else None,
            "vm_storage_left": self.storage_left,
        }


@workflow.defn
class RemoveServerFromMceWorkflow:
    def __init__(self) -> None:
        self._phase = "pending"
        self._run_id: str | None = None
        self._activity_queue: str | None = None
        self._pxe_cleanup = False
        self._pxe_own_site = False
        self._delete_without_power_off = False
        # A VM's host: no MCE call of the run may fail for want of a worker.
        self._schedule_to_start: timedelta | None = _SCHEDULE_TO_START_TIMEOUT
        self._vm_kv_cluster: str | None = None
        self._delete_vm_id: str | None = None
        self._waiting_on: str | None = None

    @workflow.query
    def progress(self) -> RemoveServerFromMceProgress:
        return RemoveServerFromMceProgress(
            phase=self._phase,
            activity_queue=self._activity_queue,
            vm_kv_cluster=self._vm_kv_cluster,
            delete_vm_workflow_id=self._delete_vm_id,
            waiting_on=self._waiting_on,
        )

    @workflow.run
    async def run(self, run_args: RemoveServerFromMceRunArgs) -> RemoveServerFromMceResult:
        request = run_args.input
        self._run_id = workflow.info().run_id
        activity_queue = server_lifecycle_activity_queue(request.mce_cluster)
        self._activity_queue = activity_queue
        self._pxe_cleanup = workflow.patched(_PXE_CLEANUP_PATCH)
        self._pxe_own_site = workflow.patched(_PXE_OWN_SITE_PATCH)
        self._delete_without_power_off = workflow.patched(_DELETE_WITHOUT_POWER_OFF_PATCH)
        ref = BmhRef(server_name=request.server_name, namespace=request.namespace)

        def result(**fields) -> RemoveServerFromMceResult:
            # `vm_removed` is always SET, so a caller tells an older removal apart.
            fields.setdefault("vm_removed", False)
            return RemoveServerFromMceResult(
                server_name=request.server_name,
                namespace=request.namespace,
                mce_cluster=request.mce_cluster,
                **fields,
            )

        # Step 1 — what is there.
        self._phase = "inspecting"
        state: InventoryHostState = await self._call(
            inspect_inventory_host, ref, activity_queue
        )
        if not (state.bmh_found or state.nmstate_found or state.agents):
            self._phase = "completed"
            workflow.logger.info(
                "%s has nothing on MCE %s in %s — nothing to remove",
                request.server_name,
                request.mce_cluster,
                request.namespace,
            )
            return result(found=False)

        # Step 2 — only inventory may be removed.
        bound = state.bound_agents
        if bound:
            raise ApplicationError(
                f"{request.server_name} is not just inventory on MCE "
                f"{request.mce_cluster}: "
                + "; ".join(f"Agent {a.name} is bound to {a.cluster_deployment}" for a in bound)
                + ". Nothing was changed — remove it from that cluster first",
                type=AgentBoundToClusterError.__name__,
            )
        agent_names = [agent.name for agent in state.agents]

        powered_off = False
        resources_removed: list[str] = []
        vm = _VmOfHost(request, state) if self._delete_without_power_off else None
        if vm is not None and not vm.labelled:
            vm = None
        if vm is not None and workflow.patched(_DELETES_VM_PATCH):
            # A VM's host: its VM must be the one its labels name, checked before
            # anything is written; from here on no MCE call may fail for want of
            # a worker (the labels are about to go with the host).
            self._vm_kv_cluster = vm.kv_cluster
            await self._check_vm(vm)
            self._schedule_to_start = None
        else:
            vm = None
        if self._delete_without_power_off:
            # Steps 3-4 — the NMStateConfig and the BMH deleted, and metal3 left
            # to deprovision the host: its delete powers the host off. A VM's
            # delete-vm starts the moment metal3 let the host go.
            if state.bmh_found or state.nmstate_found:
                try:
                    resources_removed = await self._delete_host(request, ref, agent_names, activity_queue, vm)
                except BaseException as err:
                    # The host's delete was sent and delete-vm is not running: it is
                    # started on the way out, or the VM could be left with no record.
                    # Only on a failure or on THIS run's own cancel (WF017).
                    if vm is not None and vm.needs_start and (isinstance(err, Exception) or self._cancel_requested()):
                        await vm.start_on_the_way_out()
                    raise
        else:
            # A run recorded before `remove-server-delete-without-power-off`:
            # step 3, power off, so the host cannot re-register its Agent ...
            if state.bmh_found:
                self._phase = "powering-off"
                await self._call(
                    set_host_online,
                    HostPowerRequest(
                        server_name=request.server_name,
                        namespace=request.namespace,
                        online=False,
                        agents_must_be_unbound=agent_names,
                    ),
                    activity_queue,
                )
                if not await self._await_power_off(ref, activity_queue):
                    raise ApplicationError(
                        f"BareMetalHost {request.server_name} in {request.namespace} on "
                        f"MCE {request.mce_cluster} did not report powered off within "
                        f"{_POWER_OFF_DEADLINE}. It is left with online: false and "
                        "NOTHING was deleted — check its BMC, then re-run",
                        type=HostPowerOffTimeoutError.__name__,
                    )
                powered_off = True

            # ... and step 4, the BMH (+ its Secret) and the NMStateConfig.
            if state.bmh_found or state.nmstate_found:
                self._phase = "removing-host"
                teardown = await self._call(teardown_bmh_resources, ref, activity_queue)
                resources_removed = list(teardown.removed)

        # Step 4b — a VM's host: its VM, by delete-vm, started once the host was let go.
        if vm is not None:
            self._phase = "deleting-vm"
            await vm.finish()

        # Step 5 — the Agent, last, once nothing can bring it back.
        agents_removed: list[str] = []
        if agent_names:
            self._phase = "removing-agent"
            deletion = await self._call(
                delete_agents,
                AgentDeleteRequest(namespace=request.namespace, names=agent_names),
                activity_queue,
            )
            agents_removed = list(deletion.deleted)

        # Step 5b — the host's MACs off the site PXE VMs, once nothing on the
        # MCE drives it any more: a host left mapped would PXE-boot this MCE's
        # discovery image on its next power-on and re-register its Agent.
        pxe_cleared: list[str] = []
        pxe_kept: list[str] = []
        pxe_failed: list[str] = []
        if self._pxe_cleanup:
            # A limb that predates `macs` sent only server-scan's (CLAUDE.md §5).
            macs = (
                state.macs if "macs" in state.model_fields_set else state.server_scan_macs
            )
            if macs and self._pxe_own_site:
                self._phase = "removing-pxe-boot"
                pxe_cleared, pxe_kept, pxe_failed = await self._clear_pxe_own_site(
                    request.server_name, request.mce_cluster, macs, activity_queue
                )
            elif macs:
                # A run recorded before `remove-server-pxe-own-site`.
                self._phase = "removing-pxe-boot"
                removal = await self._call(
                    remove_host_pxe_entries,
                    PxeHostEntriesRef(
                        server_name=request.server_name,
                        mce_cluster=request.mce_cluster,
                        macs=macs,
                    ),
                    activity_queue,
                )
                pxe_cleared = list(removal.cleared)
                pxe_kept = list(removal.kept)
                if removal.kept:
                    workflow.logger.warning(
                        "Left %s mapped on the PXE VM: another MCE's boot entry — %s",
                        request.server_name,
                        removal.kept,
                    )
                if removal.detail:
                    workflow.logger.info("PXE map cleanup: %s", removal.detail)

        # Step 6 — nothing of the server may be left on the MCE.
        self._phase = "verifying"
        leftover = await self._await_gone(ref, activity_queue)
        if leftover is not None:
            remaining = _describe_leftover(leftover)
            hint = ""
            if leftover.agents and self._delete_without_power_off and state.bmh_found:
                hint = (
                    " metal3 let the BareMetalHost go without the host powering off, "
                    "and it is likely still running the discovery image, re-registering "
                    "its Agent: power it off through its BMC, then re-run."
                )
            elif leftover.agents and not powered_off:
                hint = (
                    " The host could not be powered off (there was no BareMetalHost "
                    "to do it through) and is likely still running the discovery "
                    "image, re-registering its Agent: power it off through its BMC, "
                    "then re-run."
                )
            raise ApplicationError(
                f"{request.server_name} is still on MCE {request.mce_cluster} in "
                f"{request.namespace} {_GONE_DEADLINE} after the deletes: {remaining}.{hint}"
                + (f" Its VM: {vm.failure}" if vm is not None and vm.failure else ""),
                type=ServerStillPresentError.__name__,
            )
        if vm is not None and vm.failure:
            # The MCE half is done; the VM is not deleted, for a reason no wait fixes.
            raise ApplicationError(
                f"{request.server_name} is out of MCE {request.mce_cluster} (agents {agents_removed}, "
                f"resources {resources_removed}), but its VM was NOT deleted: {vm.failure}",
                type=vm.failure_type,
            )

        # Step 7 — a DELL host powered on (best effort; the removal is done).
        powered_on = False
        power_on_failed: str | None = None
        power_on_detail: str | None = None
        if vm is None and workflow.patched(_POWERS_ON_PATCH):
            self._phase = "powering-on"
            # The BareMetalHost's own address when the inspection reported one (a limb
            # predating the field sends no key: server-scan is asked instead).
            bmc_address = state.bmc_address if "bmc_address" in state.model_fields_set else None
            powered_on, power_on_failed, power_on_detail = await self._power_on(
                request.server_name, bmc_address, activity_queue
            )

        # Step 8, on a run recorded before it was retired only — add-server-to-mce's
        # hold on the host for THIS MCE given back. A lock is its holder's now.
        lock_released = False
        lock_detail: str | None = None
        if not workflow.patched(_NO_LOCK_RELEASE_PATCH) and workflow.patched(_RELEASE_LOCK_PATCH):
            lock_released, lock_detail = await self._release_own_mce_lock(
                request, pxe_failed, activity_queue
            )

        self._phase = "completed"
        workflow.logger.info(
            "Removed %s from MCE %s inventory: agents %s, resources %s, lock: %s",
            request.server_name,
            request.mce_cluster,
            agents_removed,
            resources_removed,
            lock_detail,
        )
        return result(
            found=True,
            powered_off=powered_off,
            agents_removed=agents_removed,
            resources_removed=resources_removed,
            pxe_cleared=pxe_cleared,
            pxe_kept=pxe_kept,
            pxe_failed=pxe_failed,
            lock_released=lock_released,
            lock_detail=lock_detail,
            powered_on=powered_on,
            power_on_failed=power_on_failed,
            power_on_detail=power_on_detail,
            **(vm.result_fields() if vm is not None else {}),
        )

    def _own_task(self) -> bool:
        """Whether this code runs inside THIS run's own workflow task (create_vm.py, WF017)."""
        return workflow.in_workflow() and workflow.info().run_id == self._run_id

    def _cancel_requested(self) -> bool:
        """A cancel asked of THIS run — never a dropped cache entry, never another run's."""
        return self._own_task() and workflow.cancellation_reason() is not None

    async def _check_vm(self, vm: _VmOfHost) -> None:
        """The VM the host's labels name, checked on its KV cluster BEFORE anything is written.

        delete-vm's own read-only inspection: a VM that is not create-vm's for
        this MCE with this run id fails the run here — VmIdentityConflictError,
        or KvClusterMismatchError from a worker of another cluster — with
        nothing changed, so a re-run works once the cause is fixed. A worker
        that is away is waited for, a 403 retried: nothing is held meanwhile.
        """
        self._phase = "checking-vm"
        kv_queue = vm_lifecycle_activity_queue(vm.kv_cluster)
        checked: VmDeletionState = await workflow.execute_activity(
            inspect_vm_for_deletion,
            vm.removal_request(),
            task_queue=kv_queue,
            start_to_close_timeout=_VM_CHECK_TIMEOUT,
            retry_policy=_VM_RETRY_POLICY,
        )
        vm.found = checked.found
        workflow.logger.info(
            "VM %s on KV cluster %s: %s", vm.name, vm.kv_cluster,
            "is the host's, to delete once metal3 lets the host go" if checked.found else "already gone",
        )

    async def _release_own_mce_lock(
        self, request: RemoveServerFromMceInput, pxe_failed: list[str], task_queue: str
    ) -> tuple[bool, str]:
        """(released, what was found) for server-scan's install lock, the host gone.

        Released ONLY when live, held by add-server-to-mce, and for this run's
        MCE — with the holder and workflow id just read, so server-scan's
        compare-and-delete gives back exactly that lock, and one taken since
        is answered 409 and left. uninstall-server-from-hc's lock is its own run's to
        release (this run is then its child, and must not race it); another
        MCE's is an install this run knows nothing about. Nothing is read
        when the PXE cleanup failed: the host's MACs may still chain to this
        MCE's discovery image, so the hold stays. Never fails the run — the
        removal is done and the lock expires on its own — so a refusal from
        server-scan is reported, not raised.
        """
        server = request.server_name
        if pxe_failed:
            return self._kept(
                server,
                "kept: the PXE cleanup failed, so the host may still boot this MCE's "
                "discovery image; the lock runs to its expiry",
            )
        self._phase = "releasing-server"
        try:
            membership: ServerMembership = await self._call(
                lookup_server_membership, ServerMembershipRequest(server_name=server), task_queue
            )
        except ActivityError as err:
            return self._kept(server, f"not read: {_cause(err)}")
        if "lock" not in membership.model_fields_set:
            # A limb predating the lock read (CLAUDE.md §5): nothing to go on.
            return self._kept(server, "not read: the server-lifecycle worker predates the lock read")
        if not membership.found or not membership.server_id:
            return False, f"server-scan has no server named {server}: no lock to release"
        lock = membership.lock
        if not lock.live:
            return False, "no live lock in server-scan: nothing to release"
        held = f"{lock.holder!r} (run {lock.workflow_id!r}, MCE {lock.mce_cluster!r})"
        if lock.holder in _UNINSTALL_HOLDERS:
            return False, (
                f"left to uninstall-server-from-hc: held by {held}, which releases its own lock "
                "once its remove-server-from-mce child completes"
            )
        if lock.holder not in _INSTALL_HOLDERS or not lock.workflow_id:
            return self._kept(server, f"left alone: held by {held}, not an add-server-to-mce run")
        if not lock.mce_cluster or canonical_mce_cluster(lock.mce_cluster) != canonical_mce_cluster(
            request.mce_cluster
        ):
            return self._kept(server, f"left alone: held by {held}, an install into another MCE")
        try:
            released: ServerReservation = await self._call(
                release_server,
                ReleaseServerRequest(
                    server_id=membership.server_id,
                    server_name=membership.server_name or server,
                    holder=lock.holder,
                    workflow_id=lock.workflow_id,
                ),
                task_queue,
            )
        except ActivityError as err:
            return self._kept(server, f"release refused: {_cause(err)}; the lock runs to its expiry")
        if released.detail:
            return self._kept(server, f"not released: {released.detail}")
        workflow.logger.info("Released the install lock on %s in server-scan: %s", server, held)
        return True, f"released {held}"

    @staticmethod
    def _kept(server: str, why: str) -> tuple[bool, str]:
        workflow.logger.warning("server-scan's install lock on %s was not released — %s", server, why)
        return False, why

    async def _clear_pxe_own_site(
        self, server_name: str, mce_cluster: str, macs: list[str], task_queue: str
    ) -> tuple[list[str], list[str], list[str]]:
        """(cleared, kept, failed) for the host's MACs on its OWN site's PXE VM.

        The site is the MCE's inventory segment's — the same rule
        add-server-to-mce maps the host by, so this is the one VM that can hold
        its entries, and the one whose token and network path the worker has.
        BEST EFFORT throughout: a missing segment, a rejected token or request,
        or a VM unreachable for the whole deadline is recorded as `failed`, and
        the removal still completes.
        """
        try:
            segment = await workflow.execute_activity(
                get_inventory_segment,
                mce_cluster,
                task_queue=SEGMENT_LIFECYCLE_ACTIVITY_QUEUE,
                start_to_close_timeout=_ACTIVITY_TIMEOUT,
                schedule_to_close_timeout=_PXE_CLEANUP_DEADLINE,
                retry_policy=_RETRY_POLICY,
            )
        except ActivityError as err:
            reason = f"no site to clean: inventory segment lookup failed ({_cause(err)})"
            workflow.logger.warning("PXE map cleanup of %s skipped — %s", server_name, reason)
            return [], [], [reason]
        if segment.cluster_name != mce_cluster:
            reason = (
                f"no site to clean: the Segments Manager returned segment "
                f"{segment.segment} of {segment.cluster_name!r}, not {mce_cluster!r}"
            )
            workflow.logger.warning("PXE map cleanup of %s skipped — %s", server_name, reason)
            return [], [], [reason]

        try:
            removal = await workflow.execute_activity(
                remove_host_pxe_entries,
                PxeHostEntriesRef(
                    server_name=server_name,
                    mce_cluster=mce_cluster,
                    macs=macs,
                    site=segment.site,
                ),
                task_queue=task_queue,
                start_to_close_timeout=_ACTIVITY_TIMEOUT,
                schedule_to_start_timeout=_SCHEDULE_TO_START_TIMEOUT,
                schedule_to_close_timeout=_PXE_CLEANUP_DEADLINE,
                retry_policy=_RETRY_POLICY,
            )
        except ActivityError as err:
            reason = f"{segment.site}: {_cause(err)}"
            workflow.logger.warning(
                "PXE map cleanup of %s failed, entries may remain — %s", server_name, reason
            )
            return [], [], [reason]

        if removal.kept:
            workflow.logger.warning(
                "Left %s mapped on the PXE VM: another MCE's boot entry — %s",
                server_name,
                removal.kept,
            )
        if removal.detail:
            workflow.logger.info("PXE map cleanup: %s", removal.detail)
        return list(removal.cleared), list(removal.kept), []

    async def _power_on(
        self, server_name: str, bmc_address: str | None, task_queue: str
    ) -> tuple[bool, str | None, str | None]:
        """(powered_on, failed, detail) for the host's iDRAC power-on.

        BEST EFFORT: the removal is done by now, so an iDRAC that refuses the
        login or cannot be reached for the whole deadline is `failed`, never a
        failed run.
        """
        try:
            outcome = await workflow.execute_activity(
                power_on_server,
                PowerOnRequest(server_name=server_name, bmc_address=bmc_address),
                task_queue=task_queue,
                start_to_close_timeout=_ACTIVITY_TIMEOUT,
                schedule_to_start_timeout=_SCHEDULE_TO_START_TIMEOUT,
                schedule_to_close_timeout=_POWER_ON_DEADLINE,
                retry_policy=_POWER_ON_RETRY_POLICY,
            )
        except ActivityError as err:
            reason = _cause(err)
            workflow.logger.warning("Power-on of %s failed, it may be left off — %s", server_name, reason)
            return False, reason, None
        if not outcome.attempted:
            workflow.logger.info("Power-on of %s skipped — %s", server_name, outcome.skipped)
            return False, None, outcome.skipped
        detail = "already On" if not outcome.changed else "powered on"
        return True, None, f"{detail} (PowerState {outcome.power_state})"

    async def _call(self, activity_fn, arg, task_queue: str):
        """One cluster call on the target MCE's queue, under the domain's budget.

        No schedule-to-start limit once a VM's host is being removed: a run
        that failed for want of a worker could lose the VM's only record.
        """
        return await workflow.execute_activity(
            activity_fn,
            arg,
            task_queue=task_queue,
            start_to_close_timeout=_ACTIVITY_TIMEOUT,
            schedule_to_start_timeout=self._schedule_to_start,
            retry_policy=_RETRY_POLICY,
        )

    async def _await_gone(self, ref: BmhRef, task_queue: str) -> InventoryHostState | None:
        """Re-inspect until no Agent, BMH or NMStateConfig is left; the leftover on timeout."""
        started_at = workflow.now()
        while True:
            state: InventoryHostState = await self._call(inspect_inventory_host, ref, task_queue)
            if not (state.bmh_found or state.nmstate_found or state.agents):
                return None
            if workflow.now() - started_at >= _GONE_DEADLINE:
                return state
            await workflow.sleep(_GONE_POLL_INTERVAL)  # durable, replay-safe

    async def _await_power_off(self, ref: BmhRef, task_queue: str) -> bool:
        """Poll the BMH until metal3 reports the host off (or the BMH is gone)."""
        started_at = workflow.now()
        while True:
            bmh = await self._call(get_baremetal_host, ref, task_queue)
            if not bmh.found or bmh.powered_on is False:
                return True
            if workflow.now() - started_at >= _POWER_OFF_DEADLINE:
                return False
            await workflow.sleep(_POWER_POLL_INTERVAL)  # durable, replay-safe

    async def _delete_host(
        self,
        request: RemoveServerFromMceInput,
        ref: BmhRef,
        agent_names: list[str],
        task_queue: str,
        vm: _VmOfHost | None = None,
    ) -> list[str]:
        """Steps 3-4: delete the NMStateConfig and the BMH, wait for metal3, then the Secret.

        What was deleted, as `Kind/name`. metal3's finalizer is never touched:
        a BMH still there at the deadline fails the run, the Agent untouched —
        except a VM's host, which is waited on for as long as it takes. A VM's
        delete-vm is STARTED the moment metal3 let the host go, before anything
        else (the Secret's delete included), and awaited by the caller.
        """
        self._phase = "removing-host"
        deletion: HostDeletion = await self._call(
            delete_host_resources,
            HostDeleteRequest(
                server_name=request.server_name,
                namespace=request.namespace,
                agents_must_be_unbound=agent_names,
            ),
            task_queue,
        )
        if vm is not None:
            # Recorded once the delete is known to have been made — never on a refusal
            # (an Agent bound since the inspection deletes nothing): delete-vm must not
            # take the VM of a host that is still there. A cancel that cuts this very
            # call off is the one window left (seconds).
            vm.host_delete_sent = True
        removed = list(deletion.removed)

        self._phase = "awaiting-bmh-deletion"
        stuck = await self._await_bmh_deleted(ref, task_queue, forever=vm is not None)
        if vm is not None and vm.found:
            self._delete_vm_id = vm.child_id
            vm.start()
        if stuck is not None:
            raise ApplicationError(
                f"BareMetalHost {request.server_name} in {request.namespace} on MCE "
                f"{request.mce_cluster} is still deleting {BMH_DELETION_DEADLINE} after "
                f"the delete (metal3: {describe_metal3(stuck)}). Its finalizer is "
                "left to metal3, which lets the host go only once it has powered it off "
                "and deleted its ironic node — usually it cannot reach the BMC. The "
                "NMStateConfig is deleted; the Agent was NOT. Fix the BMC, then re-run: "
                "the run waits for the same delete",
                type=BmhDeletionTimeoutError.__name__,
            )

        # metal3 needed the Secret for the power-off; it normally goes with the
        # host, and is deleted here only when it outlived it.
        if deletion.bmc_secret and await self._call(
            delete_bmc_secret,
            BmcSecretRef(namespace=request.namespace, name=deletion.bmc_secret),
            task_queue,
        ):
            removed.append(f"Secret/{deletion.bmc_secret}")
        return removed

    async def _await_bmh_deleted(self, ref: BmhRef, task_queue: str, *, forever: bool = False) -> BmhState | None:
        """Poll the BMH until metal3 has let it go: None, or its last read at the deadline.

        `forever` (a VM's host): past the deadline it is read every five minutes
        instead, for as long as it takes, `progress.waiting_on` saying why.
        """
        started_at = workflow.now()
        while True:
            bmh: BmhState = await self._call(get_baremetal_host, ref, task_queue)
            if not bmh.found:
                self._waiting_on = None
                return None
            if workflow.now() - started_at >= BMH_DELETION_DEADLINE:
                if not forever:
                    return bmh
                self._waiting_on = (
                    f"BareMetalHost {ref.server_name} still deleting (metal3: {describe_metal3(bmh)}): its VM "
                    "is deleted only once metal3 lets the host go — usually it cannot reach the VM's "
                    "kubevirt-redfish"
                )
                await workflow.sleep(BMH_DELETION_STUCK_POLL_INTERVAL)  # durable, replay-safe
                continue
            await workflow.sleep(BMH_DELETION_POLL_INTERVAL)  # durable, replay-safe


@workflow.defn(name=_LEGACY_WORKFLOW_TYPE)
class RemoveServerWorkflow(RemoveServerFromMceWorkflow):
    """remove-server-from-mce under its old type, for runs started before the rename.

    Their history names `RemoveServerWorkflow` on the old queue
    (LEGACY_REMOVE_SERVER_WORKFLOW_QUEUE) — a remove-server run started on its
    own, or the child an uninstall started before the rename starts there —
    and only a worker registering that type there can replay them;
    tests/histories/remove_server/ is the proof. Nothing new starts it except
    such an uninstall: delete it, and its registration in main_worker_init.py,
    once neither `RemoveServerWorkflow` nor `UninstallServerWorkflow` has a run
    open.
    """

    # The SDK takes @workflow.run only from the class it registers, not a base.
    @workflow.run
    async def run(self, run_args: RemoveServerFromMceRunArgs) -> RemoveServerFromMceResult:
        return await super().run(run_args)
