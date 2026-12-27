"""add-server-to-upi — ONE bare-metal server joined to a running UPI cluster as a Node.

What the operator did by hand ("Creation MCE 4.20", page 2) and cluster-expender
tried as a CLI: `oc adm node-image create` with the server's network, the ISO on
the server's virtual media, the boot, the CSRs, the Node. Designed with the
operator 2026-11-27: bond0 over the two link-UP NICs (802.3ad by default), the
cluster's node VLAN on it, the address by DHCP. Every call to the cluster runs on
the upi-server worker INSIDE it (`upi-server-activity-<cluster>`).

Shape of the run:

  1. resolving-network   — the cluster's node segment in the Segments Manager (its
                           MCE segment, else its UPI one), on the segment-lifecycle
                           queue: the VLAN for `bond0.<vlan>`. A segment that says
                           `dhcp: false` is refused — the node takes its address by
                           DHCP. Nothing is allocated before this.
  2. checking-cluster    — the server's Node (its name, lowercased) already Ready:
                           the server is in (a re-run), straight to finishing.
                           Before the allocation: server-scan refuses a server a
                           cluster holds. (Skipped for a pool draw: no server yet.)
  3. allocating-server   — server-scan's `POST /servers/available`: the NAMED server,
                           or a POOL DRAW (2026-12-27) — a free server named
                           `ocp-<flavor>-mtl-<site>-…` (the site the segment's,
                           `mtl` every bare-metal server's size in the naming
                           convention), in `zone` when given. Locked for the run
                           (TTL _LOCK_TTL), live-checked. A named server's lock from
                           an earlier run of the same workflow id is taken over. A
                           drawn server is given back when no Node can have its name,
                           and never booted when it is already a Ready Node.
  4. selecting-bond      — select_bond_members (add-server-to-mce's policy, reused):
                           two link-UP NICs on two distinct physical ports, nic1
                           the boot MAC. A server whose BMC vendor cannot boot an
                           ISO (_ISO_BOOT_VENDORS) is refused and its lock given
                           back. How it will boot is decided here: Redfish virtual
                           media (DELL, HP, INTERSIGHT), or — a UCS-managed CISCO
                           server, which has no Redfish — its KVM virtual DVD (step 6).
  5. building-iso        — the host's nodes-config.yaml and its ISO, by the worker.
  6. booting             — first the lock again, for the join timeout and an hour:
                           the boot wipes the server, so it must still be this
                           run's. Then boot-from-iso, a CHILD (id `boot-from-iso-<server>`): the
                           step that boots the server from the ISO, whatever its
                           BMC — Redfish virtual media with a one-time boot, or
                           a UCS server's KVM virtual DVD and a hard power
                           cycle; both on this cluster's worker, which holds
                           the ISO.
  7. joining             — this host's CSRs approved (only this host's) until its
                           Node is Ready (heartbeating, `join_timeout_minutes`,
                           which also covers the child's boot). A child that FAILS first cancels the
                           wait and fails the run.
     releasing-iso       — the child is told the Node is Ready (its `release`
                           signal): it ejects the ISO (Redfish) or unmaps it
                           (UCS), and the run waits for it.
  8. finishing           — server-scan's lock extended for a day, so the server is
                           not drawn again before server-scan sees it in the
                           cluster; the ISO deleted.
  9. completed.

THE UCS REBOOT. A UCS server's KVM vDVD comes before its disk in the boot order
(the child changes no UCS policy, so it must) and has no one-time override like
Redfish's, and the ISO is unmapped only once the Node is Ready — after the
installer's own reboot. Whether that reboot
boots the disk (the installer's UEFI boot entry) or the ISO again (a loop until
the join times out) is the first thing to see in the lab.

On a failure after the allocation the lock is LEFT to its TTL (half-done work may
still name the machine — add-server-to-mce's rule), and nothing is undone. A re-run of
the same named server takes that lock over and starts from the ISO (the one already
built is reused) and the boot; a pool draw sent again picks another server. A cancel
undoes nothing either.

2026-12-27 changed the order of these steps without `workflow.patched`: no run may be
in flight when it is deployed.
"""

from __future__ import annotations

import asyncio
import contextlib
import re
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ApplicationError, ChildWorkflowError, FailureError, WorkflowAlreadyStartedError
from temporalio.workflow import ChildWorkflowHandle, ParentClosePolicy

with workflow.unsafe.imports_passed_through():
    from shared.consts import (
        BOOT_FROM_ISO_WORKFLOW_QUEUE,
        SEGMENT_LIFECYCLE_ACTIVITY_QUEUE,
        upi_server_activity_queue,
    )
    from shared.exceptions import (
        AmbiguousAllocationError,
        AmbiguousServerNameError,
        BootFromIsoBusyError,
        BootFromIsoFailedError,
        InvalidServerNameError,
        NodeImageBuildError,
        NodeJoinTimeoutError,
        NoBondableInterfacesError,
        SegmentsManagerAuthError,
        SegmentWithoutDhcpError,
        ServerNotAvailableError,
        ServerReservedError,
        ServerScanAuthError,
        ServerScanRequestInvalidError,
        UnknownBmcVendorError,
        UpiNetworkNotFoundError,
        UpiNodeAccessError,
    )
    from shared.interfaces.segment_lifecycle import find_cluster_allocation
    from shared.interfaces.upi_server import (
        allocate_upi_server,
        await_node_joined,
        build_node_iso,
        extend_upi_server_lock,
        finish_upi_node,
        inspect_upi_node,
        release_upi_server,
    )
    from shared.models.segment_lifecycle import ClusterAllocationLookupRequest, SegmentEntry, SegmentType
    from shared.models.server_lifecycle import AcquiredServer
    from shared.models.upi_lifecycle import (
        AddServerToUpiInput,
        AddServerToUpiProgress,
        AddServerToUpiResult,
        AddServerToUpiRunArgs,
        AllocateUpiServerRequest,
        BootFromIsoInput,
        BootFromIsoResult,
        BootFromIsoRunArgs,
        FinishedUpiNode,
        FinishUpiNodeRequest,
        NodeIso,
        NodeIsoRequest,
        NodeJoined,
        NodeJoinRequest,
        UpiNode,
        UpiNodeInspectRequest,
        UpiServerLockRequest,
    )
    from shared.workflow_ids import boot_from_iso_workflow_id
    from workflow_domains.server_lifecycle.bond_selection import describe_candidate, select_bond_members
    from workflow_domains.upi_lifecycle.boot_from_iso import BootFromIsoWorkflow, media_for

# server-scan's install lock: up to the boot; from the boot, the join timeout and
# this margin; a day once it joined.
_LOCK_TTL = timedelta(hours=4)
_LOCK_JOIN_MARGIN = timedelta(hours=1)
_LOCK_HOLD_AFTER_JOIN = timedelta(hours=24)
# A short call to the cluster, server-scan or a BMC.
_SHORT_TIMEOUT = timedelta(minutes=3)
# server-scan's allocation live-checks the server while locked: up to ~22 min.
_ALLOCATE_TIMEOUT = timedelta(minutes=30)
_HEARTBEAT = timedelta(minutes=2)
_BUILD_TIMEOUT = timedelta(minutes=40)
_SEGMENT_TIMEOUT = timedelta(seconds=90)
# The BMC vendors boot-from-iso can boot: Redfish, or a UCS-managed CISCO's KVM.
# Not STANDALONE (server-scan's name for a machine no manager owns): it has no
# service profile, so the KVM path cannot find it.
_ISO_BOOT_VENDORS = frozenset({"DELL", "HP", "INTERSIGHT", "CISCO"})
# The node segment, in this order: an MCE's, then a standalone UPI cluster's.
_NODE_SEGMENT_TYPES = (SegmentType.MCE, SegmentType.UPI)
# A Node's name (a DNS-1123 label), for a drawn server's: the router checks a named one.
_NODE_NAME = re.compile(r"^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$")
# Every bare-metal server's size word in the naming convention (`kv<cpu>` is a VM's).
_BARE_METAL_SIZE = "mtl"


def pool_pattern(flavor: str, site: str) -> str:
    """server-scan's pattern for a pool draw: `^ocp-<flavor>-mtl-<site>-`.

    Escaped (caller data in a regex), and ending in `-` so site `five` does not
    also draw `five2` (add-server-to-mce's rule, the operator 2026-11-17).
    """
    return f"^ocp-{re.escape(flavor)}-{_BARE_METAL_SIZE}-{re.escape(site)}-"


def pool_name(flavor: str, zone: str | None) -> str:
    """A pool's name in its runs' slot ids: `<flavor>-mtl[-<zone>]`, as an InfraEnv of it would be named."""
    return "-".join(part for part in (flavor, _BARE_METAL_SIZE, zone) if part)


_PERMANENT_ACTIVITY_ERRORS: tuple[type[Exception], ...] = (
    SegmentsManagerAuthError,
    AmbiguousAllocationError,
    ServerNotAvailableError,
    ServerScanAuthError,
    ServerScanRequestInvalidError,
    AmbiguousServerNameError,
    ServerReservedError,
    UpiNodeAccessError,
    NodeImageBuildError,
    NodeJoinTimeoutError,
)
_RETRY_POLICY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(minutes=1),
    non_retryable_error_types=[error.__name__ for error in _PERMANENT_ACTIVITY_ERRORS],
)


def _child_failure(err: ChildWorkflowError) -> str:
    """The child's own failure, as `<type>: <message>`."""
    cause = err.cause
    while cause is not None and not isinstance(cause, ApplicationError) and cause.cause is not None:
        cause = cause.cause
    if isinstance(cause, ApplicationError):
        return f"{cause.type}: {cause.message}"[:500]
    return str(cause or err)[:500]


@workflow.defn
class AddServerToUpiWorkflow:
    def __init__(self) -> None:
        self._phase = "pending"
        self._input: AddServerToUpiInput | None = None
        self._server_name: str | None = None
        self._hostname: str | None = None
        self._vlan_id: int | None = None
        self._bond_macs: list[str] = []
        self._iso_url: str | None = None
        self._boot_media: str | None = None
        self._boot_from_iso: str | None = None

    @workflow.query
    def progress(self) -> AddServerToUpiProgress:
        request = self._input
        return AddServerToUpiProgress(
            phase=self._phase,
            cluster=request.cluster if request else None,
            server_name=self._server_name or (request.server_name if request else None),
            hostname=self._hostname,
            vlan_id=self._vlan_id,
            bond_macs=list(self._bond_macs),
            iso_url=self._iso_url,
            boot_media=self._boot_media,
            boot_from_iso=self._boot_from_iso,
            requested_by=request.requested_by if request else None,
        )

    @workflow.run
    async def run(self, run_args: AddServerToUpiRunArgs) -> AddServerToUpiResult:
        request = run_args.input
        self._input = request
        cluster = request.cluster
        queue = upi_server_activity_queue(cluster)
        # A named server's Node name is known now; a drawn one's once it is drawn.
        named = request.server_name
        hostname = (request.hostname or named).lower() if named else ""
        self._hostname = hostname or None
        workflow_id = workflow.info().workflow_id

        # Step 1 — the VLAN of the cluster's node network.
        self._phase = "resolving-network"
        segment = await self._node_segment(cluster)
        self._vlan_id = segment.vlan_id

        # Step 2 — already in? (a re-run after the join)
        self._phase = "checking-cluster"
        if named and await self._is_ready_node(hostname, queue):
            finished = await self._finish(request, hostname, queue)
            self._phase = "completed"
            workflow.logger.info("%s is already a Ready Node of %s", hostname, cluster)
            return AddServerToUpiResult(
                cluster=cluster, server_name=named, hostname=hostname, vlan_id=segment.vlan_id,
                segment=segment.segment, node=UpiNode(name=hostname, ready=True), already_joined=True,
                finished=finished, requested_by=request.requested_by,
            )

        # Step 3 — the server, locked for this run.
        self._phase = "allocating-server"
        server: AcquiredServer = await workflow.execute_activity(
            allocate_upi_server,
            AllocateUpiServerRequest(
                server_name=named,
                pattern=None if named else pool_pattern(request.flavor or "", segment.site),
                zone=None if named else request.zone,
                cluster=cluster, workflow_id=workflow_id, ttl_seconds=int(_LOCK_TTL.total_seconds()),
            ),
            task_queue=queue,
            start_to_close_timeout=_ALLOCATE_TIMEOUT,
            retry_policy=_RETRY_POLICY,
        )

        self._server_name = server.name
        if not named:
            hostname = await self._drawn_hostname(server, request.flavor, cluster, workflow_id, queue)
            self._hostname = hostname

        # Step 4 — two NICs on two ports, and a BMC that can boot an ISO.
        self._phase = "selecting-bond"
        vendor = (server.bmc_vendor or "").upper()
        if vendor not in _ISO_BOOT_VENDORS:
            await self._give_back(server, cluster, workflow_id, queue)
            raise ApplicationError(
                f"server-scan reports BMC vendor {server.bmc_vendor!r} for {server.name}: this workflow boots an ISO "
                f"on {', '.join(sorted(_ISO_BOOT_VENDORS))} only. Its server-scan lock was given back; nothing was "
                "written",
                type=UnknownBmcVendorError.__name__,
            )
        # How it will boot (boot-from-iso decides the same way): Redfish virtual
        # media, or — a UCS-managed Cisco server, IPMI with no Redfish — its KVM.
        self._boot_media = media_for(vendor)
        members = select_bond_members(server, allow_link_down=True)
        if members is None:
            await self._give_back(server, cluster, workflow_id, queue)
            raise ApplicationError(
                f"{server.name} has no two NICs with a MAC on distinct physical ports: "
                f"{describe_candidate(server)}. Its server-scan lock was given back; nothing was written",
                type=NoBondableInterfacesError.__name__,
            )
        self._bond_macs = [m.mac for m in members]

        # Step 5 — the ISO.
        self._phase = "building-iso"
        iso: NodeIso = await workflow.execute_activity(
            build_node_iso,
            NodeIsoRequest(hostname=hostname, root_device=request.root_device, members=members,
                           bond_mode=request.bond_mode, vlan_id=segment.vlan_id),
            task_queue=queue,
            start_to_close_timeout=_BUILD_TIMEOUT,
            heartbeat_timeout=_HEARTBEAT,
            retry_policy=_RETRY_POLICY,
        )
        self._iso_url = iso.url

        # Step 6 — the lock, still ours and until after the join; then the boot, a
        # child: Redfish or the UCS KVM, its choice.
        self._phase = "booting"
        join_timeout = timedelta(minutes=request.join_timeout_minutes)
        await self._extend_lock(server, cluster, workflow_id, queue, join_timeout + _LOCK_JOIN_MARGIN)
        session = await self._start_boot(cluster, server, iso.url, request.join_timeout_minutes, workflow_id)

        # Step 7 — the join.
        self._phase = "joining"
        join = workflow.start_activity(
            await_node_joined,
            NodeJoinRequest(hostname=hostname, timeout_seconds=int(join_timeout.total_seconds())),
            task_queue=queue,
            start_to_close_timeout=join_timeout + timedelta(minutes=10),
            heartbeat_timeout=_HEARTBEAT,
            retry_policy=_RETRY_POLICY,
        )
        await self._join_or_boot_failure(join, session)
        joined: NodeJoined = await join

        # Step 7b — the ISO out once the Node is Ready.
        self._phase = "releasing-iso"
        boot, boot_note = await self._release_iso(session, hostname, cluster)

        # Step 8 — the lock held until server-scan sees the node, then the ISO deleted.
        self._phase = "finishing"
        await self._extend_lock(server, cluster, workflow_id, queue, _LOCK_HOLD_AFTER_JOIN)
        finished = await self._finish(request, hostname, queue)

        self._phase = "completed"
        workflow.logger.info("%s joined %s as Node %s (vlan %d)", server.name, cluster, hostname, segment.vlan_id)
        return AddServerToUpiResult(
            cluster=cluster,
            server_name=server.name,
            server_id=server.id,
            hostname=hostname,
            vlan_id=segment.vlan_id,
            segment=segment.segment,
            bond_macs=list(self._bond_macs),
            bmc_vendor=vendor,
            iso_url=iso.url,
            node=joined.node,
            csrs_approved=list(joined.csrs_approved),
            finished=finished,
            boot_media=self._boot_media,
            boot_from_iso=self._boot_from_iso,
            boot=boot,
            boot_note=boot_note,
            requested_by=request.requested_by,
        )

    async def _is_ready_node(self, hostname: str, queue: str) -> bool:
        state = await workflow.execute_activity(
            inspect_upi_node, UpiNodeInspectRequest(hostname=hostname),
            task_queue=queue, start_to_close_timeout=_SHORT_TIMEOUT, retry_policy=_RETRY_POLICY,
        )
        return state.exists and state.ready

    async def _drawn_hostname(self, server: AcquiredServer, flavor: str | None, cluster: str, workflow_id: str,
                              queue: str) -> str:
        """The Node name of the server the pool picked, once it is known that it may be booted."""
        hostname = server.name.lower()
        if not _NODE_NAME.fullmatch(hostname):
            await self._give_back(server, cluster, workflow_id, queue)
            raise ApplicationError(
                f"server-scan drew {server.name} from the {flavor} pool, and its name cannot be a Node's (a DNS "
                "label of at most 63 characters). Its server-scan lock was given back; nothing was written",
                type=InvalidServerNameError.__name__,
            )
        if await self._is_ready_node(hostname, queue):
            # Not given back: the next draw would pick it again.
            await self._extend_lock(server, cluster, workflow_id, queue, _LOCK_HOLD_AFTER_JOIN)
            raise ApplicationError(
                f"server-scan drew {server.name}, which is already a Ready Node of {cluster}: its inventory does not "
                "know yet. It was not touched and is locked for a day; send the request again for another server",
                type=ServerNotAvailableError.__name__,
            )
        return hostname

    async def _finish(self, request: AddServerToUpiInput, hostname: str, queue: str) -> FinishedUpiNode:
        self._phase = "finishing"
        return await workflow.execute_activity(
            finish_upi_node, FinishUpiNodeRequest(hostname=hostname, node_labels=request.node_labels),
            task_queue=queue, start_to_close_timeout=_SHORT_TIMEOUT, retry_policy=_RETRY_POLICY,
        )

    async def _extend_lock(self, server: AcquiredServer, cluster: str, workflow_id: str, queue: str,
                           ttl: timedelta) -> None:
        """This run's server-scan lock for `ttl` from now; ServerReservedError when another run holds it."""
        await workflow.execute_activity(
            extend_upi_server_lock,
            UpiServerLockRequest(server=server, cluster=cluster, workflow_id=workflow_id,
                                 ttl_seconds=int(ttl.total_seconds())),
            task_queue=queue, start_to_close_timeout=_SHORT_TIMEOUT, retry_policy=_RETRY_POLICY,
        )

    async def _start_boot(self, cluster: str, server: AcquiredServer, iso_url: str, join_minutes: int,
                          workflow_id: str) -> ChildWorkflowHandle:
        """boot-from-iso as a child: the server booted from the ISO, held until this run releases it."""
        child_id = boot_from_iso_workflow_id(server.name)
        self._boot_from_iso = child_id
        try:
            return await workflow.start_child_workflow(
                BootFromIsoWorkflow.run,
                BootFromIsoRunArgs(input=BootFromIsoInput(
                    cluster=cluster,
                    server=server,
                    iso_url=iso_url,
                    # A cap on a UCS KVM session only: this run releases the ISO
                    # once the Node is Ready.
                    hold_hours=min(24, join_minutes // 60 + 2),
                    started_by=workflow_id,
                )),
                id=child_id,
                task_queue=BOOT_FROM_ISO_WORKFLOW_QUEUE,
                # The boot never outlives the run that needs it: a failed or
                # cancelled run cancels its child (a UCS session then unmaps).
                parent_close_policy=ParentClosePolicy.REQUEST_CANCEL,
            )
        except WorkflowAlreadyStartedError:
            raise ApplicationError(
                f"{child_id} is already running: another boot holds {server.name}'s media. Let it end, then run "
                "again. The server's server-scan lock is left to its TTL",
                type=BootFromIsoBusyError.__name__,
            ) from None

    async def _join_or_boot_failure(self, join: workflow.ActivityHandle, session: ChildWorkflowHandle) -> None:
        """Wait for the join, but fail at once when the boot fails first."""
        await workflow.wait([join, session], return_when=asyncio.FIRST_COMPLETED)
        if join.done() or not session.done():
            return
        try:
            await session  # ended on its own (a UCS hold ran out): the join goes on
        except ChildWorkflowError as err:
            join.cancel()
            raise ApplicationError(
                f"booting from the ISO ({self._boot_from_iso}) failed before the Node joined: "
                f"{_child_failure(err)}. The server's server-scan lock is left to its TTL",
                type=BootFromIsoFailedError.__name__,
            ) from None

    async def _release_iso(self, session: ChildWorkflowHandle, hostname: str,
                           cluster: str) -> tuple[BootFromIsoResult | None, str | None]:
        """Tell the child the Node is Ready and wait for the eject; a failure now is only a note."""
        if not session.done():
            # A child that closed on its own in the same moment cannot be signalled;
            # how it ended, the await below says.
            with contextlib.suppress(FailureError):
                await session.signal(BootFromIsoWorkflow.release, f"Node {hostname} is Ready in {cluster}")
        try:
            return await session, None
        except ChildWorkflowError as err:
            return None, f"the ISO's eject ({self._boot_from_iso}) failed after the join: {_child_failure(err)}"

    async def _give_back(self, server: AcquiredServer, cluster: str, workflow_id: str, queue: str) -> None:
        """Release the run's server-scan lock on a server it cannot use."""
        await workflow.execute_activity(
            release_upi_server,
            UpiServerLockRequest(server=server, cluster=cluster, workflow_id=workflow_id,
                                 ttl_seconds=int(_LOCK_TTL.total_seconds())),
            task_queue=queue,
            start_to_close_timeout=_SHORT_TIMEOUT,
            retry_policy=_RETRY_POLICY,
        )

    async def _node_segment(self, cluster: str) -> SegmentEntry:
        """The cluster's node segment: its MCE one, else its UPI one."""
        for segment_type in _NODE_SEGMENT_TYPES:
            lookup = await workflow.execute_activity(
                find_cluster_allocation,
                ClusterAllocationLookupRequest(cluster=cluster, type=segment_type),
                task_queue=SEGMENT_LIFECYCLE_ACTIVITY_QUEUE,
                start_to_close_timeout=_SEGMENT_TIMEOUT,
                retry_policy=_RETRY_POLICY,
            )
            if lookup.found and lookup.entry is not None:
                if lookup.entry.dhcp is False:
                    raise ApplicationError(
                        f"{cluster}'s {segment_type.value} segment {lookup.entry.segment} (vlan "
                        f"{lookup.entry.vlan_id}) says dhcp: false in the Segments Manager, and a node added "
                        "here takes its address by DHCP on bond0.<vlan>. Nothing was allocated",
                        type=SegmentWithoutDhcpError.__name__,
                    )
                return lookup.entry
        raise ApplicationError(
            f"{cluster} holds no {' or '.join(t.value for t in _NODE_SEGMENT_TYPES)} segment in the Segments "
            "Manager, so there is no VLAN for its node's bond (create-upi-cluster allocates it). Nothing was allocated",
            type=UpiNetworkNotFoundError.__name__,
        )
