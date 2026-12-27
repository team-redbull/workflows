"""Workflow tests: the real ReleasePflexSegmentWorkflow, mock activities, time-skipping env.

Three workers, exactly like production: the workflow's own queue, the
segment-lifecycle activity queue (the Segments Manager) and the
cluster-lifecycle activity queue (git). Pinned: which limb each call lands on
and what it is handed; that everything able to refuse the run does so BEFORE
anything is deleted or released; git before the pool; the read-back gating the
result; each permanent error failing the run after ONE attempt; each
workflow-raised type; a missing branch permanent at the block read and retried
at the removal; and the result block's pipeline will read.
"""

from __future__ import annotations

import asyncio
import uuid

import pytest
from temporalio import activity
from temporalio.client import Client, WorkflowFailureError
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.exceptions import ActivityError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from shared.consts import (
    CLUSTER_LIFECYCLE_ACTIVITY_QUEUE,
    RELEASE_PFLEX_SEGMENT_WORKFLOW_QUEUE,
    SEGMENT_LIFECYCLE_ACTIVITY_QUEUE,
)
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
    SegmentsManagerError,
    ValuesBranchNotFoundError,
    ValuesRepoGitError,
)
from shared.models.segment_lifecycle import (
    CsiRemoval,
    CsiRemovalRequest,
    Layer2Allocation,
    Layer2AllocationLookup,
    Layer2AllocationLookupRequest,
    Layer2ReleaseRequest,
    Layer2Segment,
    NncpRemoval,
    NncpRemovalRequest,
    ReleasePflexSegmentInput,
    ReleasePflexSegmentResult,
    ReleasePflexSegmentRunArgs,
)
from workflow_domains.segment_lifecycle.release_pflex_segment import ReleasePflexSegmentWorkflow

SITE = "site1"
MCE_FOLDER = "ocp4-prod-mce-site1-a"
CLUSTER_FOLDER = "ocp4-prod-herzi-site1"
CLUSTER = "prod-herzi-site1"
MCE_CLUSTER = "prod-mce-site1-a"
BRANCH = "remove-csi-herzi"
STORAGE = "pflex-site1-a"
HOSTED_FOLDER = f"sites/{SITE}/prod/mces/{MCE_FOLDER}/{CLUSTER_FOLDER}"
IN_CLUSTER_FOLDER = f"sites/{SITE}/prod/mces/{MCE_FOLDER}/in-cluster"
SEGMENTS = [Layer2Segment(vlan_id=347 + index, segment=f"10.{index + 1}.2.0/24") for index in range(4)]

HOSTED_INPUT = ReleasePflexSegmentInput(
    site=SITE, env="prod", kind="hosted", mce=MCE_FOLDER, cluster_folder=CLUSTER_FOLDER, cluster=CLUSTER, branch=BRANCH,
)
MCE_INPUT = ReleasePflexSegmentInput(
    site=SITE, env="prod", kind="mce", mce=MCE_FOLDER, cluster_folder=None, cluster=MCE_CLUSTER, branch=BRANCH,
)

_ACTIVITIES = ("inspect_csi_removal", "find_layer2_allocation", "remove_nncp_folders", "release_layer2_segments")
_DEFAULT = object()


def _held(cluster: str = f"ocp4-{CLUSTER}", **changes) -> Layer2Allocation:
    fields = {"storage_name": STORAGE, "vendor": "PowerFlex", "site": SITE, "cluster": cluster, "segments": SEGMENTS}
    return Layer2Allocation(**{**fields, **changes})


def make_mocks(
    *,
    errors: dict[str, Exception] | None = None,
    fail_times: dict[str, int] | None = None,
    transient: dict[str, Exception] | None = None,
    csi_storage_name: str | None | object = _DEFAULT,
    before: list[Layer2Allocation] | None | object = _DEFAULT,
    after: list[Layer2Allocation] | None = None,
    changed: bool = True,
    emptied: bool = False,
):
    """The four activities of both limbs, a recorder of what each was handed, and the order of every call.

    errors: an exception an activity raises on EVERY call. fail_times: how many
    calls of an activity raise `transient[name]` (a plain outage by default)
    before it answers. `before` / `after`: the arrays find_layer2_allocation
    lists the cluster on, before and after the release (default: on STORAGE,
    then on none).
    """
    calls: dict[str, list] = {name: [] for name in _ACTIVITIES}
    order: list[str] = []
    errors = errors or {}
    left = dict(fail_times or {})
    transient = transient or {}
    released = {"done": False}

    def _enter(name: str, request) -> None:
        calls[name].append(request)
        order.append(name)
        if name in errors:
            raise errors[name]
        if left.get(name, 0) > 0:
            left[name] -= 1
            raise transient.get(name, RuntimeError(f"simulated outage in {name}"))

    def _folder(request) -> str:
        return IN_CLUSTER_FOLDER if request.kind == "mce" else f"sites/{request.site}/{request.env}/mces/{request.mce}/{request.cluster_folder}"

    @activity.defn
    async def inspect_csi_removal(request: CsiRemovalRequest) -> CsiRemoval:
        _enter("inspect_csi_removal", request)
        name = STORAGE if csi_storage_name is _DEFAULT else csi_storage_name
        return CsiRemoval(
            path=f"{_folder(request)}/csi", branch=request.branch, revision="c" * 40,
            default_branch="main", default_revision="d" * 40, csi_file=f"{_folder(request)}/csi/csi.yaml",
            extra_values_file=f"pflex_cluster_values/values-{name}.yaml" if name else None, storage_name=name,
        )

    @activity.defn
    async def find_layer2_allocation(request: Layer2AllocationLookupRequest) -> Layer2AllocationLookup:
        _enter("find_layer2_allocation", request)
        if released["done"]:
            return Layer2AllocationLookup(allocations=after or [])
        found = [_held(request.cluster)] if before is _DEFAULT else (before or [])
        return Layer2AllocationLookup(allocations=found)

    @activity.defn
    async def remove_nncp_folders(request: NncpRemovalRequest) -> NncpRemoval:
        _enter("remove_nncp_folders", request)
        folders = [f"{_folder(request)}/nncp-pf"] + ([f"{_folder(request)}/nmstate"] if request.kind == "hosted" else [])
        removed = [f"{folder}/values.yaml" for folder in folders] if changed else []
        return NncpRemoval(
            branch="main", folders=folders, removed=removed, changed=changed,
            commit_sha="e" * 40 if changed else None, cluster_folder_emptied=emptied,
        )

    @activity.defn
    async def release_layer2_segments(request: Layer2ReleaseRequest) -> None:
        _enter("release_layer2_segments", request)
        released["done"] = True

    segment_limb = [find_layer2_allocation, release_layer2_segments]
    cluster_limb = [inspect_csi_removal, remove_nncp_folders]
    return calls, order, segment_limb, cluster_limb


class _Harness:
    """One time-skipping env and the three production-shaped workers."""

    def __init__(self, segment_limb, cluster_limb):
        self._segment_limb = segment_limb
        self._cluster_limb = cluster_limb

    async def __aenter__(self) -> Client:
        self._env = await WorkflowEnvironment.start_time_skipping()
        config = self._env.client.config()
        config["data_converter"] = pydantic_data_converter
        client = Client(**config)
        self._workers = [
            Worker(client, task_queue=RELEASE_PFLEX_SEGMENT_WORKFLOW_QUEUE, workflows=[ReleasePflexSegmentWorkflow]),
            Worker(client, task_queue=SEGMENT_LIFECYCLE_ACTIVITY_QUEUE, activities=self._segment_limb),
            Worker(client, task_queue=CLUSTER_LIFECYCLE_ACTIVITY_QUEUE, activities=self._cluster_limb),
        ]
        for worker in self._workers:
            await worker.__aenter__()
        return client

    async def __aexit__(self, *exc_info):
        for worker in reversed(self._workers):
            await worker.__aexit__(*exc_info)
        await self._env.shutdown()


def _error(failure: WorkflowFailureError):
    """Unwrap WorkflowFailureError -> (ActivityError ->) the root ApplicationError."""
    cause = failure.cause
    if isinstance(cause, ActivityError):
        cause = cause.cause
    return cause


async def _start(client: Client, run_input: ReleasePflexSegmentInput = HOSTED_INPUT):
    return await client.start_workflow(
        ReleasePflexSegmentWorkflow.run,
        ReleasePflexSegmentRunArgs(input=run_input),
        id=f"release-pflex-segment-test-{uuid.uuid4()}",
        task_queue=RELEASE_PFLEX_SEGMENT_WORKFLOW_QUEUE,
    )


async def _run(run_input: ReleasePflexSegmentInput = HOSTED_INPUT, **mocks):
    """Run to the end: (calls, order, result, progress). A misclassified error fails the wait instead of hanging."""
    calls, order, segment_limb, cluster_limb = make_mocks(**mocks)
    async with _Harness(segment_limb, cluster_limb) as client:
        handle = await _start(client, run_input)
        result = await asyncio.wait_for(handle.result(), timeout=60)
        progress = await handle.query(ReleasePflexSegmentWorkflow.progress)
    return calls, order, result, progress


async def _fails(run_input: ReleasePflexSegmentInput = HOSTED_INPUT, **mocks):
    """Run to its failure: (calls, the root ApplicationError)."""
    calls, _, segment_limb, cluster_limb = make_mocks(**mocks)
    async with _Harness(segment_limb, cluster_limb) as client:
        handle = await _start(client, run_input)
        with pytest.raises(WorkflowFailureError) as excinfo:
            await asyncio.wait_for(handle.result(), timeout=60)
    return calls, _error(excinfo.value)


def _called(calls: dict[str, list]) -> list[str]:
    return [name for name in _ACTIVITIES if calls[name]]


class TestTheWholeRun:
    async def test_a_hosted_cluster(self):
        calls, order, result, progress = await _run()
        assert result == ReleasePflexSegmentResult(
            cluster=CLUSTER, kind="hosted", site=SITE, env="prod", mce=MCE_FOLDER, vendor="PowerFlex",
            released=True, storage_name=STORAGE, segments=SEGMENTS,
            csi_path=f"{HOSTED_FOLDER}/csi", csi_branch=BRANCH, csi_revision="c" * 40, csi_storage_name=STORAGE,
            values_branch="main", changed=True, commit_sha="e" * 40,
            removed_paths=[f"{HOSTED_FOLDER}/nncp-pf/values.yaml", f"{HOSTED_FOLDER}/nmstate/values.yaml"],
            warnings=[],
        )
        assert (progress.phase, progress.cluster, progress.storage_name) == ("completed", CLUSTER, STORAGE)
        # The read twice (before and after); every other call once.
        assert [len(calls[name]) for name in _ACTIVITIES] == [1, 2, 1, 1]

    async def test_git_goes_before_the_pool(self):
        """The network config leaves git before its /24s can be handed to another cluster."""
        _, order, _, _ = await _run()
        assert order == [
            "inspect_csi_removal", "find_layer2_allocation", "remove_nncp_folders",
            "release_layer2_segments", "find_layer2_allocation",
        ]

    async def test_what_each_limb_is_handed(self):
        calls, _, _, _ = await _run()
        location = {"site": SITE, "env": "prod", "kind": "hosted", "mce": MCE_FOLDER, "cluster_folder": CLUSTER_FOLDER}
        assert calls["inspect_csi_removal"] == [CsiRemovalRequest(**location, branch=BRANCH)]
        # Every Segments Manager call names the cluster WITH ocp4-, and only so; git keeps the folder name.
        lookup = Layer2AllocationLookupRequest(cluster=f"ocp4-{CLUSTER}", vendor="PowerFlex")
        assert calls["find_layer2_allocation"] == [lookup, lookup]
        assert calls["remove_nncp_folders"] == [NncpRemovalRequest(**location, cluster=CLUSTER, storage_name=STORAGE)]
        assert calls["release_layer2_segments"] == [Layer2ReleaseRequest(cluster=f"ocp4-{CLUSTER}", storage_name=STORAGE)]

    async def test_an_mces_own_csi_folder(self):
        calls, _, result, _ = await _run(MCE_INPUT)
        assert calls["find_layer2_allocation"][0].cluster == f"ocp4-{MCE_CLUSTER}"
        assert calls["release_layer2_segments"][0].cluster == f"ocp4-{MCE_CLUSTER}"
        assert calls["remove_nncp_folders"][0].kind == "mce" and calls["remove_nncp_folders"][0].cluster_folder is None
        assert (result.cluster, result.kind, result.released) == (MCE_CLUSTER, "mce", True)
        assert result.removed_paths == [f"{IN_CLUSTER_FOLDER}/nncp-pf/values.yaml"]

    async def test_no_csi_yaml_on_main_releases_what_the_segments_manager_holds(self):
        """After the merge (a re-run by hand) there is nothing to cross-check against."""
        _, _, result, _ = await _run(csi_storage_name=None)
        assert (result.released, result.storage_name, result.csi_storage_name) == (True, STORAGE, None)
        assert result.warnings == []

    async def test_folders_already_gone_still_release_the_array(self):
        calls, _, result, _ = await _run(changed=False)
        assert (result.changed, result.commit_sha, result.removed_paths, result.released) == (False, None, [], True)
        assert len(calls["release_layer2_segments"]) == 1

    async def test_a_cluster_on_no_array_still_loses_its_folders_and_releases_nothing(self):
        calls, _, result, progress = await _run(before=[])
        assert calls["release_layer2_segments"] == []
        assert len(calls["find_layer2_allocation"]) == 1  # nothing released, nothing to read back
        assert calls["remove_nncp_folders"][0].storage_name is None
        assert (result.released, result.storage_name, result.segments, result.changed) == (False, None, [], True)
        (warning,) = result.warnings
        assert "on no PowerFlex array" in warning and f"'ocp4-{CLUSTER}'" in warning
        assert f"still names '{STORAGE}'" in warning and "without `ocp4-`" in warning
        assert progress.storage_name is None

    async def test_a_second_run_with_nothing_left_completes(self):
        """A repeated pipeline stays green."""
        _, _, result, _ = await _run(before=[], changed=False, csi_storage_name=None)
        assert (result.released, result.changed, result.commit_sha) == (False, False, None)
        assert len(result.warnings) == 1 and "still names" not in result.warnings[0]

    async def test_a_cluster_folder_left_empty_is_a_warning(self):
        _, _, result, _ = await _run(emptied=True)
        (warning,) = result.warnings
        assert "no longer registered" in warning and "allocate-pflex-segment refuses it" in warning


class TestWhatRefusesTheRunDoesSoBeforeAnythingChanges:
    async def test_the_csi_folder_still_on_the_branch(self):
        calls, error = await _fails(errors={"inspect_csi_removal": CsiFolderStillPresentError("csi/values.yaml left")})
        assert error.type == "CsiFolderStillPresentError" and "csi/values.yaml left" in error.message
        assert _called(calls) == ["inspect_csi_removal"] and len(calls["inspect_csi_removal"]) == 1

    async def test_csi_yaml_naming_another_array(self):
        calls, error = await _fails(csi_storage_name="pflex-site1-b")
        assert error.type == CsiStorageNameMismatchError.__name__
        assert "'pflex-site1-b'" in error.message and f"'{STORAGE}'" in error.message
        assert "Nothing was deleted or released" in error.message
        assert _called(calls) == ["inspect_csi_removal", "find_layer2_allocation"]

    async def test_an_array_at_another_site_than_the_path(self):
        calls, error = await _fails(before=[_held(site="site2")])
        assert error.type == CsiStorageNameMismatchError.__name__ and "site 'site2'" in error.message
        assert _called(calls) == ["inspect_csi_removal", "find_layer2_allocation"]

    async def test_two_arrays(self):
        calls, error = await _fails(before=[_held(), _held(storage_name="pflex-site1-b")])
        assert error.type == Layer2AllocationAmbiguousError.__name__
        assert STORAGE in error.message and "pflex-site1-b" in error.message
        assert _called(calls) == ["inspect_csi_removal", "find_layer2_allocation"]


class TestTheReadBackGatesTheResult:
    async def test_still_listed_after_the_release_fails_and_says_the_folders_are_gone(self):
        calls, error = await _fails(after=[_held()])
        assert error.type == Layer2ReleaseNotConfirmedError.__name__
        assert "folders are already deleted" in error.message
        assert len(calls["remove_nncp_folders"]) == 1 and len(calls["release_layer2_segments"]) == 1


class TestOutagesAreOutWaited:
    @pytest.mark.parametrize("name", _ACTIVITIES)
    async def test_a_transient_failure_of_any_call_is_retried(self, name):
        calls, _, result, _ = await _run(fail_times={name: 2})
        assert result.released is True
        assert len(calls[name]) == (4 if name == "find_layer2_allocation" else 3)

    @pytest.mark.parametrize("name", ["find_layer2_allocation", "release_layer2_segments"])
    async def test_the_segments_managers_retryable_error_is_retried(self, name):
        calls, _, _, _ = await _run(fail_times={name: 2}, transient={name: SegmentsManagerError("503 database down")})
        assert len(calls[name]) >= 3

    @pytest.mark.parametrize("name", ["inspect_csi_removal", "remove_nncp_folders"])
    async def test_an_unreachable_git_remote_is_retried(self, name):
        calls, _, _, _ = await _run(fail_times={name: 2}, transient={name: ValuesRepoGitError("git ls-remote failed")})
        assert len(calls[name]) == 3

    async def test_the_redbull_sigs_missing_default_branch_is_retried(self):
        calls, _, _, _ = await _run(
            fail_times={"remove_nncp_folders": 2},
            transient={"remove_nncp_folders": ValuesBranchNotFoundError("no main")},
        )
        assert len(calls["remove_nncp_folders"]) == 3


class TestPermanentErrorsStopTheRunAfterOneAttempt:
    @pytest.mark.parametrize(
        ("name", "error"),
        [
            ("inspect_csi_removal", Day2PathInvalidError("bad parts")),
            ("inspect_csi_removal", CsiStorageNameError("main's csi.yaml names nothing")),
            ("inspect_csi_removal", ValuesBranchNotFoundError("the block sig has no branch 'x'")),
            ("find_layer2_allocation", SegmentsManagerAuthError("401")),
            ("remove_nncp_folders", NncpValuesConflictError("a symbolic link")),
            ("remove_nncp_folders", Day2PathInvalidError("bad parts")),
            ("release_layer2_segments", Layer2ReleaseRejectedError("422")),
            ("release_layer2_segments", Layer2ArrayNotFoundError("gone")),
            ("release_layer2_segments", SegmentsManagerAuthError("403")),
        ],
    )
    async def test_it(self, name, error):
        calls, failure = await _fails(errors={name: error})
        assert failure.type == type(error).__name__
        assert len(calls[name]) == 1


class TestProgress:
    async def test_the_phase_and_the_array_are_visible_while_it_waits(self):
        calls, order, segment_limb, cluster_limb = make_mocks(
            fail_times={"release_layer2_segments": 1_000_000},
            transient={"release_layer2_segments": SegmentsManagerError("database down")},
        )
        async with _Harness(segment_limb, cluster_limb) as client:
            handle = await _start(client)
            for _ in range(200):
                progress = await handle.query(ReleasePflexSegmentWorkflow.progress)
                if progress.phase == "releasing-layer2-segments":
                    break
                await asyncio.sleep(0.05)
            assert (progress.phase, progress.cluster, progress.storage_name) == (
                "releasing-layer2-segments", CLUSTER, STORAGE,
            )
            await handle.terminate("test over")
