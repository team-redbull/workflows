"""allocate-pflex-segment — a cluster's PowerFlex storage networks, from the block sig's csi
folder to the redbull sig's nncp-pf values, in one durable run.

The FOURTH workflow of the `segment-lifecycle` domain. In day2 the `block`
tenant deploys its `csi` operator to a cluster by adding a `csi/` folder for
it; a cluster that mounts a PowerFlex array also needs a
NodeNetworkConfigurationPolicy for the array's four storage VLANs, which the
`redbull` tenant deploys as operator `nncp-pf`. This run closes the gap between
the two: given the csi folder, it allocates the cluster's layer 2 segments on
the array csi.yaml points at (the Segments Manager's storage arrays) and writes
`nncp-pf/values.yaml` for the same cluster in the redbull sig. Block's pipeline
starts it from a feature branch and reads the result.

The csi path is parsed ONCE at the API edge (shared/day2_paths.py) and the run
carries its parts. The Segments Manager knows the cluster as `ocp4-` + its day2
folder name without the prefix — its layer 3 segment (as provision-cluster
allocates an HC segment) and its attachment to the array alike; the run's own
name, its workflow id and every git path stay without it. Hosted cluster and
MCE alike.

Shape of the run. Whatever can refuse it without the allocation comes first:

  1. reading-csi-folder          — (cluster-lifecycle queue) csi.yaml on the
                                   request's branch of the block sig; the
                                   storage array is the file name of its
                                   `extraValuesFile`, `values-<name>.yaml`.
  2. checking-nncp-target        — (cluster-lifecycle queue) the cluster must
                                   already have its folder in the redbull sig:
                                   a folder is a registration, and registering
                                   is not this run's. Fails before anything is
                                   allocated.
  3. resolving-cluster-segment   — the cluster's layer 3 segment (HC for a
                                   hosted cluster, MCE for an MCE): its first
                                   three octets are values.yaml's cluster_seg.
                                   None, not a /24, or at another site: fails.
  4. checking-storage-array      — the array exists, is PowerFlex, at the csi
                                   path's site, with four networks.
  5. allocating-layer2-segments  — attach the cluster to the array; idempotent
                                   server-side per (array, cluster).
  6. verifying-allocation        — read back BEFORE anything records it: the
                                   cluster is on exactly this one array with
                                   exactly those segments, one /24 per network
                                   on that network's VLAN.
  7. publishing-nncp-values      — (cluster-lifecycle queue) values.yaml on the
                                   redbull sig's default branch: written, or
                                   already recording exactly this. A file that
                                   records anything else fails the run; it is
                                   never overwritten. A hosted cluster also
                                   gets an empty nmstate/values.yaml whenever
                                   it is missing, on every run (the limb's).

Two limbs, by where each credential lives (CLAUDE.md §2): the Segments Manager
on the segment-lifecycle queue, git on the cluster-lifecycle queue (the day2
token). Two retry policies for ONE difference: a missing branch is permanent
for the csi read — the caller named it — and retried everywhere else, where the
branch is the redbull sig's default one (a repo to fix, not a run to fail).

Nothing is undone on failure or cancel: the attachment is idempotent, so a
re-run takes it up again and converges. A csi merge request that is dropped
leaves the allocation and the values in place: release-pflex-segment
(release_pflex_segment.py) takes them away once block's branch deletes the
csi folder. The route refuses (423) while that release runs for the cluster.

Never: a write to the block sig, a registration of a cluster in the redbull
sig, an overwrite of an existing values.yaml, a choice of sig, operator or
vendor by the caller (constants: the API has no auth and the run ends in a
push).
"""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ApplicationError

with workflow.unsafe.imports_passed_through():
    from shared.consts import CLUSTER_LIFECYCLE_ACTIVITY_QUEUE, SEGMENT_LIFECYCLE_ACTIVITY_QUEUE
    from shared.day2_paths import CLUSTER_PREFIX, KIND_HOSTED, POWERFLEX_VENDOR, REDBULL_SIG
    from shared.exceptions import (
        AllocationNotConfirmed,
        AmbiguousAllocationError,
        ClusterSegmentNotFoundError,
        ClusterSegmentUnusableError,
        CsiFileNotFoundError,
        CsiStorageNameError,
        Day2PathInvalidError,
        Layer2AllocationRejectedError,
        Layer2ArrayFullError,
        Layer2ArrayMismatchError,
        Layer2ArrayNotFoundError,
        Layer2ClusterOnAnotherArrayError,
        NncpClusterFolderMissingError,
        NncpValuesConflictError,
        NncpValuesInvalidError,
        SegmentsManagerAuthError,
        ValuesBranchNotFoundError,
    )
    from shared.interfaces.cluster_lifecycle import (
        inspect_nncp_target,
        publish_nncp_values,
        read_csi_folder,
    )
    from shared.interfaces.segment_lifecycle import (
        allocate_layer2_segments,
        find_cluster_allocation,
        find_layer2_allocation,
        get_layer2_array,
    )
    from shared.models.segment_lifecycle import (
        AllocatedPflexSegment,
        AllocatePflexSegmentProgress,
        AllocatePflexSegmentResult,
        AllocatePflexSegmentRunArgs,
        ClusterAllocationLookupRequest,
        CsiFolderRequest,
        Layer2AllocationLookupRequest,
        Layer2AllocationRequest,
        NncpTargetRequest,
        NncpValuesRequest,
    )
    from workflow_domains.segment_lifecycle import layer2_values

# The Segments Manager's calls: its HTTP client times out below this (20 s a
# call, at most two calls an attempt). Git: git_repo's 150 s per command.
_SEGMENTS_MANAGER_TIMEOUT = timedelta(seconds=90)
_GIT_TIMEOUT = timedelta(seconds=180)

# Activity-raised failures no retry can fix, as CLASSES (CLAUDE.md §5): a wrong
# name is an ImportError at worker start, never a silent "retryable".
_PERMANENT_ACTIVITY_ERRORS: tuple[type[Exception], ...] = (
    # the Segments Manager
    SegmentsManagerAuthError,
    AmbiguousAllocationError,
    Layer2ArrayNotFoundError,
    Layer2ArrayFullError,
    Layer2ClusterOnAnotherArrayError,
    Layer2AllocationRejectedError,
    # the sigs
    Day2PathInvalidError,
    CsiFileNotFoundError,
    CsiStorageNameError,
    NncpClusterFolderMissingError,
    NncpValuesConflictError,
    NncpValuesInvalidError,
)
_RETRY_POLICY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(minutes=1),
    non_retryable_error_types=[error.__name__ for error in _PERMANENT_ACTIVITY_ERRORS],
)
# The csi read alone: its branch is the CALLER's, so one that does not exist is
# a wrong request. Everywhere else a missing branch is the redbull sig's
# default one, and is retried like every other workflow's (a repo to fix).
_CSI_READ_PERMANENT_ERRORS: tuple[type[Exception], ...] = (*_PERMANENT_ACTIVITY_ERRORS, ValuesBranchNotFoundError)
_CSI_READ_RETRY_POLICY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(minutes=1),
    non_retryable_error_types=[error.__name__ for error in _CSI_READ_PERMANENT_ERRORS],
)


@workflow.defn
class AllocatePflexSegmentWorkflow:
    def __init__(self) -> None:
        self._phase = "pending"
        self._cluster: str | None = None
        self._storage_name: str | None = None

    @workflow.query
    def progress(self) -> AllocatePflexSegmentProgress:
        """Cheap progress surface for the async caller (GET status endpoint)."""
        return AllocatePflexSegmentProgress(
            phase=self._phase, cluster=self._cluster, storage_name=self._storage_name
        )

    @workflow.run
    async def run(self, run_args: AllocatePflexSegmentRunArgs) -> AllocatePflexSegmentResult:
        request = run_args.input
        cluster = request.cluster
        self._cluster = cluster
        location = {
            "site": request.site, "env": request.env, "kind": request.kind,
            "mce": request.mce, "cluster_folder": request.cluster_folder,
        }
        workflow.logger.info(
            "PowerFlex storage networks for %s cluster %s (site %s, env %s, MCE folder %s), csi read on branch %s",
            request.kind, cluster, request.site, request.env, request.mce, request.branch,
        )

        # Step 1 — which storage array, from the csi folder block pushed.
        self._phase = "reading-csi-folder"
        csi = await workflow.execute_activity(
            read_csi_folder,
            CsiFolderRequest(**location, branch=request.branch),
            task_queue=CLUSTER_LIFECYCLE_ACTIVITY_QUEUE,
            start_to_close_timeout=_GIT_TIMEOUT,
            retry_policy=_CSI_READ_RETRY_POLICY,
        )
        self._storage_name = csi.storage_name

        # Step 2 — the cluster must be registered in the redbull sig BEFORE
        # anything is allocated: nothing this run could write would be rendered.
        self._phase = "checking-nncp-target"
        target = await workflow.execute_activity(
            inspect_nncp_target,
            NncpTargetRequest(**location),
            task_queue=CLUSTER_LIFECYCLE_ACTIVITY_QUEUE,
            start_to_close_timeout=_GIT_TIMEOUT,
            retry_policy=_RETRY_POLICY,
        )

        # Every Segments Manager call (steps 3, 5, 6) names the cluster WITH
        # `ocp4-`, as it records a layer 3 segment (provision-cluster allocates
        # HC with the day1 file stem) — the layer 2 attachment in that same
        # spelling, and only that one.
        sm_cluster = f"{CLUSTER_PREFIX}{cluster}"

        # Step 3 — the cluster's layer 3 segment, the Segments Manager's.
        self._phase = "resolving-cluster-segment"
        segment_type = layer2_values.segment_type_of(request.kind)
        if segment_type is None:
            # Unreachable through the router, and the limb refused such a kind
            # in step 1; a lookup that raised here would hang the run instead.
            raise ApplicationError(
                f"kind {request.kind!r} names no layer 3 segment type (a hosted cluster holds HC, an MCE holds MCE)",
                type=ClusterSegmentNotFoundError.__name__,
            )
        layer3 = await workflow.execute_activity(
            find_cluster_allocation,
            ClusterAllocationLookupRequest(cluster=sm_cluster, type=segment_type),
            task_queue=SEGMENT_LIFECYCLE_ACTIVITY_QUEUE,
            start_to_close_timeout=_SEGMENTS_MANAGER_TIMEOUT,
            retry_policy=_RETRY_POLICY,
        )
        if not layer3.found or layer3.entry is None:
            raise ApplicationError(
                f"The Segments Manager holds no {segment_type.value} segment for cluster {sm_cluster!r} "
                "(looked up WITH the `ocp4-` prefix): its layer 3 segment is nncp-pf's cluster_seg, so it "
                "must be allocated under that name first. Nothing was allocated or written",
                type=ClusterSegmentNotFoundError.__name__,
            )
        entry = layer3.entry
        cluster_seg = layer2_values.three_octets(entry.segment)
        unusable = []
        if cluster_seg is None:
            unusable.append(f"{entry.segment} is not an IPv4 /24, and cluster_seg is a /24's first three octets")
        if entry.site != request.site:
            unusable.append(
                f"the Segments Manager holds it at site {entry.site!r}, the csi folder is under site {request.site!r}"
            )
        if unusable or cluster_seg is None:
            raise ApplicationError(
                f"Cluster {cluster!r}'s {segment_type.value} segment {entry.segment} cannot be used: "
                + "; ".join(unusable) + ". Nothing was allocated or written",
                type=ClusterSegmentUnusableError.__name__,
            )

        # Step 4 — the storage array csi.yaml points at.
        self._phase = "checking-storage-array"
        array = await workflow.execute_activity(
            get_layer2_array,
            csi.storage_name,
            task_queue=SEGMENT_LIFECYCLE_ACTIVITY_QUEUE,
            start_to_close_timeout=_SEGMENTS_MANAGER_TIMEOUT,
            retry_policy=_RETRY_POLICY,
        )
        array_problems = layer2_values.array_problems(array, request.site)
        if array_problems:
            raise ApplicationError(
                f"Storage array {array.storage_name!r} ({csi.path} names it) cannot serve cluster {cluster!r}: "
                + "; ".join(array_problems) + ". Nothing was allocated or written",
                type=Layer2ArrayMismatchError.__name__,
            )

        # Step 5 — attach the cluster (idempotent per array and cluster), under
        # its Segments Manager name.
        self._phase = "allocating-layer2-segments"
        allocation = await workflow.execute_activity(
            allocate_layer2_segments,
            Layer2AllocationRequest(
                cluster=sm_cluster, site=array.site, vendor=POWERFLEX_VENDOR, storage_name=array.storage_name
            ),
            task_queue=SEGMENT_LIFECYCLE_ACTIVITY_QUEUE,
            start_to_close_timeout=_SEGMENTS_MANAGER_TIMEOUT,
            retry_policy=_RETRY_POLICY,
        )

        # Step 6 — verify by read-back BEFORE git records it: values.yaml must
        # never carry a network the Segments Manager does not confirm as this
        # cluster's, on this array.
        self._phase = "verifying-allocation"
        lookup = await workflow.execute_activity(
            find_layer2_allocation,
            Layer2AllocationLookupRequest(cluster=sm_cluster, vendor=POWERFLEX_VENDOR),
            task_queue=SEGMENT_LIFECYCLE_ACTIVITY_QUEUE,
            start_to_close_timeout=_SEGMENTS_MANAGER_TIMEOUT,
            retry_policy=_RETRY_POLICY,
        )
        mismatches = layer2_values.allocation_problems(allocation, array, lookup)
        written = layer2_values.nncp_segments(allocation.segments)
        if mismatches or written is None:
            raise ApplicationError(
                f"Allocation of cluster {sm_cluster!r} on storage array {array.storage_name!r} did not verify: "
                + "; ".join(mismatches or ["a segment is not an IPv4 /24"])
                + ". Nothing was written to git",
                type=AllocationNotConfirmed.__name__,
            )

        # Step 7 — record it: the csi folder's sibling in the redbull sig.
        self._phase = "publishing-nncp-values"
        publication = await workflow.execute_activity(
            publish_nncp_values,
            NncpValuesRequest(
                **location, cluster=cluster, storage_name=array.storage_name,
                cluster_seg=cluster_seg, segments=written,
            ),
            task_queue=CLUSTER_LIFECYCLE_ACTIVITY_QUEUE,
            start_to_close_timeout=_GIT_TIMEOUT,
            retry_policy=_RETRY_POLICY,
        )

        warnings = []
        if request.kind == KIND_HOSTED and "nmstate_path" not in publication.model_fields_set:
            # A cluster-lifecycle limb from before nmstate (the brain ships first):
            # it wrote nncp-pf alone. A run on the new limb adds the missing file.
            warnings.append(
                f"the {REDBULL_SIG} sig's nmstate/values.yaml for this hosted cluster was not checked: the "
                "cluster-lifecycle worker predates it. Run again once the worker is updated, and it is added if missing"
            )
        if target.deploy_config is None:
            warnings.append(
                f"the {REDBULL_SIG} sig has no deploy config for nncp-pf for this cluster (looked for "
                f"{', '.join(target.deploy_config_candidates)}): values.yaml is written, but day2 renders no "
                "nncp-pf for the cluster until one exists"
            )

        self._phase = "completed"
        workflow.logger.info(
            "Cluster %s on storage array %s: %s; %s %s",
            cluster, array.storage_name,
            ", ".join(f"vlan {segment.id} {segment.ip}" for segment in written),
            "pushed" if publication.changed else "already recorded in", publication.path,
        )
        return AllocatePflexSegmentResult(
            cluster=cluster,
            kind=request.kind,
            site=request.site,
            env=request.env,
            mce=request.mce,
            vendor=POWERFLEX_VENDOR,
            storage_name=array.storage_name,
            cluster_segment=entry.segment,
            cluster_seg=cluster_seg,
            segments=[
                AllocatedPflexSegment(vlan_id=pair.vlan_id, segment=pair.segment, ip=nncp.ip)
                for pair, nncp in zip(allocation.segments, written)
            ],
            csi_path=csi.path,
            csi_branch=csi.branch,
            csi_revision=csi.revision,
            values_path=publication.path,
            values_branch=publication.branch,
            changed=publication.changed,
            commit_sha=publication.commit_sha,
            warnings=warnings,
            nmstate_path=publication.nmstate_path,
        )
