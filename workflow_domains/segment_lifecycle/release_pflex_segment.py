"""release-pflex-segment — allocate-pflex-segment's undo: a cluster's PowerFlex storage
networks out of the redbull sig and back to the Segments Manager's pool, in one durable run.

The FIFTH workflow of the `segment-lifecycle` domain. allocate-pflex-segment
attaches a cluster to the storage array its csi folder names and writes its
`nncp-pf/values.yaml` (and a hosted cluster's empty `nmstate/values.yaml`) in
the `redbull` sig. When block takes the cluster's csi operator away — a
feature branch that deletes the cluster's WHOLE `csi/` folder, then a merge
request to main — this run removes those folders and detaches the cluster.
Block's pipeline starts it from that branch with the request allocate takes,
`{csi_path, branch}`, and reads the result (deploy/block-sig-ci/, its
release job).

The csi path is parsed ONCE at the API edge (shared/day2_paths.py), into the
same parts allocate carries. The Segments Manager knows the cluster as `ocp4-`
+ its day2 folder name without the prefix, and only that spelling is looked up
(CLAUDE.md: never both); the run's own name, its id and every git path stay
without it.

Shape of the run. Whatever can refuse it comes before anything is changed:

  1. checking-csi-removal       — (cluster-lifecycle queue) the request's
                                  branch of the block sig has NOTHING left of
                                  the cluster's csi folder (csi.yaml deleted
                                  alone is refused), and csi.yaml on the sig's
                                  DEFAULT branch — where it stays until the
                                  merge — names the array allocate used.
  2. locating-allocation        — the PowerFlex array the Segments Manager has
                                  the cluster on, and its /24s there. It must
                                  be the array csi.yaml names (when the default
                                  branch still has one) and at the csi path's
                                  site; two arrays fail the run. None: nothing
                                  to release (already released, or never
                                  attached) — the folders are still removed.
  3. removing-nncp-folders      — (cluster-lifecycle queue) the cluster's
                                  `nncp-pf/` and, for a hosted cluster,
                                  `nmstate/` deleted WHOLE on the redbull sig's
                                  default branch, in one commit; already gone
                                  is success. An MCE's nmstate is the sig's
                                  `defaults/mces/`, never touched.
  4. releasing-layer2-segments  — detach the cluster from its array (only when
                                  step 2 found it attached).
  5. verifying-release          — read back: the cluster is on no PowerFlex
                                  array any more.

Git BEFORE the pool, release-segment's order: the cluster's network config is
gone from git before its /24s can be handed to another cluster.

Two limbs, as allocate's: the Segments Manager on the segment-lifecycle queue,
git on the cluster-lifecycle queue (the day2 token). A missing branch is
permanent for step 1 alone — the caller named it — and retried in step 3,
where it is the redbull sig's default one.

Nothing is undone on failure or cancel: every step is idempotent, so a re-run
converges, and a run with nothing left to do completes (`released: false`,
`changed: false`), so a repeated pipeline stays green.

Never: a write to the block sig, anything of the cluster's redbull folder but
`nncp-pf/` and a hosted cluster's `nmstate/`, a release of an array the
cluster is not on, a choice of sig, operator or vendor by the caller.
"""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ApplicationError

with workflow.unsafe.imports_passed_through():
    from shared.consts import CLUSTER_LIFECYCLE_ACTIVITY_QUEUE, SEGMENT_LIFECYCLE_ACTIVITY_QUEUE
    from shared.day2_paths import BLOCK_SIG, CLUSTER_PREFIX, POWERFLEX_VENDOR, REDBULL_SIG
    from shared.exceptions import (
        CsiFolderStillPresentError,
        CsiStorageNameError,
        CsiStorageNameMismatchError,
        Day2PathInvalidError,
        Layer2AllocationAmbiguousError,
        Layer2ArrayNotFoundError,
        Layer2ReleaseNotConfirmedError,
        Layer2ReleaseRejectedError,
        NncpValuesConflictError,
        SegmentsManagerAuthError,
        ValuesBranchNotFoundError,
    )
    from shared.interfaces.cluster_lifecycle import inspect_csi_removal, remove_nncp_folders
    from shared.interfaces.segment_lifecycle import find_layer2_allocation, release_layer2_segments
    from shared.models.segment_lifecycle import (
        CsiRemovalRequest,
        Layer2AllocationLookupRequest,
        Layer2ReleaseRequest,
        NncpRemovalRequest,
        ReleasePflexSegmentProgress,
        ReleasePflexSegmentResult,
        ReleasePflexSegmentRunArgs,
    )

# The Segments Manager's calls: its HTTP client times out below this (20 s a
# call, at most two calls an attempt). Git: git_repo's 150 s per command.
_SEGMENTS_MANAGER_TIMEOUT = timedelta(seconds=90)
_GIT_TIMEOUT = timedelta(seconds=180)

# Activity-raised failures no retry can fix, as CLASSES (CLAUDE.md §5).
_PERMANENT_ACTIVITY_ERRORS: tuple[type[Exception], ...] = (
    # the Segments Manager
    SegmentsManagerAuthError,
    Layer2ArrayNotFoundError,
    Layer2ReleaseRejectedError,
    # the sigs
    Day2PathInvalidError,
    CsiFolderStillPresentError,
    CsiStorageNameError,
    NncpValuesConflictError,
)
_RETRY_POLICY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(minutes=1),
    non_retryable_error_types=[error.__name__ for error in _PERMANENT_ACTIVITY_ERRORS],
)
# The block read alone: its branch is the CALLER's, so one that does not exist
# is a wrong request. In step 3 a missing branch is the redbull sig's default
# one, and is retried (a repo to fix).
_CSI_READ_PERMANENT_ERRORS: tuple[type[Exception], ...] = (*_PERMANENT_ACTIVITY_ERRORS, ValuesBranchNotFoundError)
_CSI_READ_RETRY_POLICY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(minutes=1),
    non_retryable_error_types=[error.__name__ for error in _CSI_READ_PERMANENT_ERRORS],
)


@workflow.defn
class ReleasePflexSegmentWorkflow:
    def __init__(self) -> None:
        self._phase = "pending"
        self._cluster: str | None = None
        self._storage_name: str | None = None

    @workflow.query
    def progress(self) -> ReleasePflexSegmentProgress:
        """Cheap progress surface for the async caller (GET status endpoint)."""
        return ReleasePflexSegmentProgress(phase=self._phase, cluster=self._cluster, storage_name=self._storage_name)

    @workflow.run
    async def run(self, run_args: ReleasePflexSegmentRunArgs) -> ReleasePflexSegmentResult:
        request = run_args.input
        cluster = request.cluster
        self._cluster = cluster
        location = {
            "site": request.site, "env": request.env, "kind": request.kind,
            "mce": request.mce, "cluster_folder": request.cluster_folder,
        }
        workflow.logger.info(
            "Releasing the PowerFlex storage networks of %s cluster %s (site %s, env %s, MCE folder %s), "
            "csi folder removed on branch %s",
            request.kind, cluster, request.site, request.env, request.mce, request.branch,
        )

        # Step 1 — the branch must have removed the whole csi folder; the default
        # branch's csi.yaml says which array allocate attached the cluster to.
        self._phase = "checking-csi-removal"
        csi = await workflow.execute_activity(
            inspect_csi_removal,
            CsiRemovalRequest(**location, branch=request.branch),
            task_queue=CLUSTER_LIFECYCLE_ACTIVITY_QUEUE,
            start_to_close_timeout=_GIT_TIMEOUT,
            retry_policy=_CSI_READ_RETRY_POLICY,
        )

        # Step 2 — which array the Segments Manager has the cluster on: the only
        # thing that is released, and it must agree with csi.yaml.
        self._phase = "locating-allocation"
        sm_cluster = f"{CLUSTER_PREFIX}{cluster}"
        lookup = Layer2AllocationLookupRequest(cluster=sm_cluster, vendor=POWERFLEX_VENDOR)
        before = await workflow.execute_activity(
            find_layer2_allocation,
            lookup,
            task_queue=SEGMENT_LIFECYCLE_ACTIVITY_QUEUE,
            start_to_close_timeout=_SEGMENTS_MANAGER_TIMEOUT,
            retry_policy=_RETRY_POLICY,
        )
        if len(before.allocations) > 1:
            raise ApplicationError(
                f"The Segments Manager lists cluster {sm_cluster!r} on {len(before.allocations)} "
                f"{POWERFLEX_VENDOR} arrays ({', '.join(a.storage_name for a in before.allocations)}), "
                "which it does not allow: decide there which is right. Nothing was deleted or released",
                type=Layer2AllocationAmbiguousError.__name__,
            )
        held = before.allocations[0] if before.allocations else None
        if held is not None:
            self._storage_name = held.storage_name
            disagreements = []
            if csi.storage_name is not None and csi.storage_name != held.storage_name:
                disagreements.append(
                    f"{csi.csi_file} on the {BLOCK_SIG} sig's {csi.default_branch} names storage array "
                    f"{csi.storage_name!r}, and the Segments Manager has the cluster on {held.storage_name!r}"
                )
            if held.site != request.site:
                disagreements.append(
                    f"the Segments Manager has it on {held.storage_name!r} at site {held.site!r}, and the csi "
                    f"path is under site {request.site!r}"
                )
            if disagreements:
                raise ApplicationError(
                    f"Cluster {sm_cluster!r} cannot be released: " + "; ".join(disagreements)
                    + ". allocate-pflex-segment attached it to the array csi.yaml names, so the two must agree — "
                    "correct whichever is wrong, then run again. Nothing was deleted or released",
                    type=CsiStorageNameMismatchError.__name__,
                )

        # Step 3 — the redbull sig first: the network config leaves git before
        # its /24s can go to another cluster.
        self._phase = "removing-nncp-folders"
        removal = await workflow.execute_activity(
            remove_nncp_folders,
            NncpRemovalRequest(**location, cluster=cluster, storage_name=held.storage_name if held else None),
            task_queue=CLUSTER_LIFECYCLE_ACTIVITY_QUEUE,
            start_to_close_timeout=_GIT_TIMEOUT,
            retry_policy=_RETRY_POLICY,
        )

        # Steps 4 and 5 — detach, then verify by read-back.
        if held is not None:
            self._phase = "releasing-layer2-segments"
            await workflow.execute_activity(
                release_layer2_segments,
                Layer2ReleaseRequest(cluster=sm_cluster, storage_name=held.storage_name),
                task_queue=SEGMENT_LIFECYCLE_ACTIVITY_QUEUE,
                start_to_close_timeout=_SEGMENTS_MANAGER_TIMEOUT,
                retry_policy=_RETRY_POLICY,
            )
            self._phase = "verifying-release"
            after = await workflow.execute_activity(
                find_layer2_allocation,
                lookup,
                task_queue=SEGMENT_LIFECYCLE_ACTIVITY_QUEUE,
                start_to_close_timeout=_SEGMENTS_MANAGER_TIMEOUT,
                retry_policy=_RETRY_POLICY,
            )
            if after.allocations:
                raise ApplicationError(
                    f"After the release, the Segments Manager still lists cluster {sm_cluster!r} on "
                    f"{', '.join(repr(a.storage_name) for a in after.allocations)}. The {REDBULL_SIG} sig's "
                    "folders are already deleted; run again to release it",
                    type=Layer2ReleaseNotConfirmedError.__name__,
                )

        warnings = []
        if held is None:
            named = (
                f"; {csi.csi_file} on the {BLOCK_SIG} sig's {csi.default_branch} still names {csi.storage_name!r}"
                if csi.storage_name else ""
            )
            warnings.append(
                f"the Segments Manager lists {sm_cluster!r} on no {POWERFLEX_VENDOR} array, so nothing was released "
                f"(already released, or never attached){named}. Only that spelling is looked up: an attachment "
                f"made under {cluster!r}, without `{CLUSTER_PREFIX}`, is released by hand"
            )
        if removal.cluster_folder_emptied:
            warnings.append(
                f"the folder registering the cluster in the {REDBULL_SIG} sig held nothing else, so git dropped it "
                "with them: the "
                f"cluster is no longer registered there, and allocate-pflex-segment refuses it until it is again"
            )

        self._phase = "completed"
        workflow.logger.info(
            "Cluster %s: %s; %s",
            cluster,
            f"released from {held.storage_name}" if held else "on no array, nothing released",
            f"removed {len(removal.removed)} file(s) from the {REDBULL_SIG} sig" if removal.changed
            else f"nothing left in the {REDBULL_SIG} sig",
        )
        return ReleasePflexSegmentResult(
            cluster=cluster,
            kind=request.kind,
            site=request.site,
            env=request.env,
            mce=request.mce,
            vendor=POWERFLEX_VENDOR,
            released=held is not None,
            storage_name=held.storage_name if held else None,
            segments=list(held.segments) if held else [],
            csi_path=csi.path,
            csi_branch=csi.branch,
            csi_revision=csi.revision,
            csi_storage_name=csi.storage_name,
            values_branch=removal.branch,
            changed=removal.changed,
            commit_sha=removal.commit_sha,
            removed_paths=removal.removed,
            warnings=warnings,
        )
