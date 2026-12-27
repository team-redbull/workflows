"""Workflow tests: the real AllocatePflexSegmentWorkflow, mock activities, time-skipping env.

Three workers, exactly like production: the workflow's own queue, the
segment-lifecycle activity queue (the Segments Manager) and the
cluster-lifecycle activity queue (git). Pinned: which limb each call lands on
and what it is handed; that everything able to refuse the run does so BEFORE
the allocation; each permanent error failing the run after ONE attempt; each
workflow-raised type; a missing branch permanent at the csi read and retried at
the publish; and the result block's pipeline reads.
"""

from __future__ import annotations

import asyncio
import uuid

import pytest
from pydantic import BaseModel
from temporalio import activity
from temporalio.client import Client, WorkflowFailureError
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.exceptions import ActivityError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from shared.consts import (
    ALLOCATE_PFLEX_SEGMENT_WORKFLOW_QUEUE,
    CLUSTER_LIFECYCLE_ACTIVITY_QUEUE,
    SEGMENT_LIFECYCLE_ACTIVITY_QUEUE,
)
from shared.exceptions import (
    AmbiguousAllocationError,
    CsiFileNotFoundError,
    CsiStorageNameError,
    Day2PathInvalidError,
    Layer2AllocationRejectedError,
    Layer2ArrayFullError,
    Layer2ArrayNotFoundError,
    Layer2ClusterOnAnotherArrayError,
    NncpClusterFolderMissingError,
    NncpValuesConflictError,
    NncpValuesInvalidError,
    SegmentsManagerAuthError,
    SegmentsManagerError,
    ValuesBranchNotFoundError,
    ValuesRepoGitError,
)
from shared.models.segment_lifecycle import (
    AllocatedPflexSegment,
    AllocatePflexSegmentInput,
    AllocatePflexSegmentResult,
    AllocatePflexSegmentRunArgs,
    ClusterAllocationLookup,
    ClusterAllocationLookupRequest,
    CsiFolder,
    CsiFolderRequest,
    Layer2Allocation,
    Layer2AllocationLookup,
    Layer2AllocationLookupRequest,
    Layer2AllocationRequest,
    Layer2Array,
    Layer2Segment,
    NncpSegment,
    NncpTarget,
    NncpTargetRequest,
    NncpValuesPublication,
    NncpValuesRequest,
    SegmentEntry,
    SegmentType,
)
from workflow_domains.segment_lifecycle.allocate_pflex_segment import AllocatePflexSegmentWorkflow

SITE = "site1"
MCE_FOLDER = "ocp4-prod-mce-site1-a"
CLUSTER_FOLDER = "ocp4-prod-herzi-site1"
CLUSTER = "prod-herzi-site1"
MCE_CLUSTER = "prod-mce-site1-a"
BRANCH = "feature/add-csi-herzi"
STORAGE = "pflex-site1-a"
LAYER3 = "111.43.2.0/24"
HOSTED_FOLDER = f"sites/{SITE}/prod/mces/{MCE_FOLDER}/{CLUSTER_FOLDER}"
IN_CLUSTER_FOLDER = f"sites/{SITE}/prod/mces/{MCE_FOLDER}/in-cluster"
NETWORKS = [Layer2Segment(vlan_id=347 + index, segment=f"10.{index + 1}.0.0/16") for index in range(4)]
SEGMENTS = [Layer2Segment(vlan_id=347 + index, segment=f"10.{index + 1}.2.0/24") for index in range(4)]
WRITTEN = [NncpSegment(id=347 + index, ip=f"10.{index + 1}.2") for index in range(4)]
CANDIDATES = ["operators/nncp-pf/nncp-pf.yaml", f"{HOSTED_FOLDER}/nncp-pf/nncp-pf.yaml"]

HOSTED_INPUT = AllocatePflexSegmentInput(
    site=SITE, env="prod", kind="hosted", mce=MCE_FOLDER, cluster_folder=CLUSTER_FOLDER, cluster=CLUSTER, branch=BRANCH,
)
MCE_INPUT = AllocatePflexSegmentInput(
    site=SITE, env="prod", kind="mce", mce=MCE_FOLDER, cluster_folder=None, cluster=MCE_CLUSTER, branch=BRANCH,
)

_ACTIVITIES = (
    "read_csi_folder", "inspect_nncp_target", "find_cluster_allocation", "get_layer2_array",
    "allocate_layer2_segments", "find_layer2_allocation", "publish_nncp_values",
)


class _PublicationBeforeNmstate(BaseModel):
    """NncpValuesPublication as a limb from before nmstate sends it: no `nmstate_path` key."""

    path: str
    branch: str
    changed: bool
    commit_sha: str | None = None


def _allocation(cluster: str = f"ocp4-{CLUSTER}", **changes) -> Layer2Allocation:
    fields = {"storage_name": STORAGE, "vendor": "PowerFlex", "site": SITE, "cluster": cluster, "segments": SEGMENTS}
    return Layer2Allocation(**{**fields, **changes})


def make_mocks(
    *,
    errors: dict[str, Exception] | None = None,
    fail_times: dict[str, int] | None = None,
    transient: dict[str, Exception] | None = None,
    layer3: SegmentEntry | None | str = "default",
    array: Layer2Array | None = None,
    allocation: Layer2Allocation | None = None,
    read_back: list[Layer2Allocation] | None = None,
    deploy_config: str | None = "operators/nncp-pf/nncp-pf.yaml",
    changed: bool = True,
    old_limb: bool = False,
):
    """The seven activities of both limbs, and a recorder of what each was handed.

    errors: an exception an activity raises on EVERY call. fail_times: how many
    calls of an activity raise `transient[name]` (a plain outage by default)
    before it answers. The other arguments distort one answer.
    """
    calls: dict[str, list] = {name: [] for name in _ACTIVITIES}
    errors = errors or {}
    left = dict(fail_times or {})
    transient = transient or {}

    def _enter(name: str, request) -> None:
        calls[name].append(request)
        if name in errors:
            raise errors[name]
        if left.get(name, 0) > 0:
            left[name] -= 1
            raise transient.get(name, RuntimeError(f"simulated outage in {name}"))

    def _folder(request) -> str:
        return IN_CLUSTER_FOLDER if request.kind == "mce" else f"sites/{request.site}/{request.env}/mces/{request.mce}/{request.cluster_folder}"

    @activity.defn
    async def read_csi_folder(request: CsiFolderRequest) -> CsiFolder:
        _enter("read_csi_folder", request)
        return CsiFolder(
            path=f"{_folder(request)}/csi/csi.yaml", branch=request.branch, revision="c" * 40,
            extra_values_file=f"pflex_cluster_values/values-{STORAGE}.yaml", storage_name=STORAGE,
        )

    @activity.defn
    async def inspect_nncp_target(request: NncpTargetRequest) -> NncpTarget:
        _enter("inspect_nncp_target", request)
        return NncpTarget(
            branch="main", revision="d" * 40, registering_folder=_folder(request).removesuffix("/in-cluster"),
            values_path=f"{_folder(request)}/nncp-pf/values.yaml", values_exists=not changed,
            deploy_config=deploy_config, deploy_config_candidates=CANDIDATES,
        )

    @activity.defn
    async def find_cluster_allocation(request: ClusterAllocationLookupRequest) -> ClusterAllocationLookup:
        _enter("find_cluster_allocation", request)
        if layer3 is None:
            return ClusterAllocationLookup(found=False)
        if layer3 != "default":
            return ClusterAllocationLookup(found=True, entry=layer3)
        return ClusterAllocationLookup(found=True, entry=SegmentEntry(
            segment=LAYER3, site=SITE, vlan_id=23, status="Allocated", type=request.type.value, cluster_name=request.cluster,
        ))

    @activity.defn
    async def get_layer2_array(storage_name: str) -> Layer2Array:
        _enter("get_layer2_array", storage_name)
        return array or Layer2Array(storage_name=storage_name, vendor="PowerFlex", site=SITE, networks=NETWORKS, free=250)

    @activity.defn
    async def allocate_layer2_segments(request: Layer2AllocationRequest) -> Layer2Allocation:
        _enter("allocate_layer2_segments", request)
        return allocation or _allocation(request.cluster)

    @activity.defn
    async def find_layer2_allocation(request: Layer2AllocationLookupRequest) -> Layer2AllocationLookup:
        _enter("find_layer2_allocation", request)
        found = read_back if read_back is not None else [allocation or _allocation(request.cluster)]
        return Layer2AllocationLookup(allocations=found)

    @activity.defn
    async def publish_nncp_values(request: NncpValuesRequest) -> NncpValuesPublication:
        _enter("publish_nncp_values", request)
        fields = {
            "path": f"{_folder(request)}/nncp-pf/values.yaml", "branch": "main", "changed": changed,
            "commit_sha": "e" * 40 if changed else None,
        }
        if old_limb:
            return _PublicationBeforeNmstate(**fields)
        hosted = request.kind == "hosted" and changed
        return NncpValuesPublication(**fields, nmstate_path=f"{_folder(request)}/nmstate/values.yaml" if hosted else None)

    segment_limb = [find_cluster_allocation, get_layer2_array, allocate_layer2_segments, find_layer2_allocation]
    cluster_limb = [read_csi_folder, inspect_nncp_target, publish_nncp_values]
    return calls, segment_limb, cluster_limb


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
            Worker(client, task_queue=ALLOCATE_PFLEX_SEGMENT_WORKFLOW_QUEUE, workflows=[AllocatePflexSegmentWorkflow]),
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


async def _start(client: Client, run_input: AllocatePflexSegmentInput = HOSTED_INPUT):
    return await client.start_workflow(
        AllocatePflexSegmentWorkflow.run,
        AllocatePflexSegmentRunArgs(input=run_input),
        id=f"allocate-pflex-segment-test-{uuid.uuid4()}",
        task_queue=ALLOCATE_PFLEX_SEGMENT_WORKFLOW_QUEUE,
    )


async def _run(run_input: AllocatePflexSegmentInput = HOSTED_INPUT, **mocks):
    """Run to the end: (calls, result). A misclassified error fails the wait instead of hanging."""
    calls, segment_limb, cluster_limb = make_mocks(**mocks)
    async with _Harness(segment_limb, cluster_limb) as client:
        handle = await _start(client, run_input)
        result = await asyncio.wait_for(handle.result(), timeout=60)
        progress = await handle.query(AllocatePflexSegmentWorkflow.progress)
    return calls, result, progress


async def _fails(run_input: AllocatePflexSegmentInput = HOSTED_INPUT, **mocks):
    """Run to its failure: (calls, the root ApplicationError)."""
    calls, segment_limb, cluster_limb = make_mocks(**mocks)
    async with _Harness(segment_limb, cluster_limb) as client:
        handle = await _start(client, run_input)
        with pytest.raises(WorkflowFailureError) as excinfo:
            await asyncio.wait_for(handle.result(), timeout=60)
    return calls, _error(excinfo.value)


def _after(calls: dict[str, list]) -> list[str]:
    """The activities that were called at all, in the run's order."""
    return [name for name in _ACTIVITIES if calls[name]]


class TestTheWholeRun:
    async def test_a_hosted_cluster(self):
        calls, result, progress = await _run()
        assert isinstance(result, AllocatePflexSegmentResult)
        assert result == AllocatePflexSegmentResult(
            cluster=CLUSTER, kind="hosted", site=SITE, env="prod", mce=MCE_FOLDER, vendor="PowerFlex",
            storage_name=STORAGE, cluster_segment=LAYER3, cluster_seg="111.43.2",
            segments=[
                AllocatedPflexSegment(vlan_id=347, segment="10.1.2.0/24", ip="10.1.2"),
                AllocatedPflexSegment(vlan_id=348, segment="10.2.2.0/24", ip="10.2.2"),
                AllocatedPflexSegment(vlan_id=349, segment="10.3.2.0/24", ip="10.3.2"),
                AllocatedPflexSegment(vlan_id=350, segment="10.4.2.0/24", ip="10.4.2"),
            ],
            csi_path=f"{HOSTED_FOLDER}/csi/csi.yaml", csi_branch=BRANCH, csi_revision="c" * 40,
            values_path=f"{HOSTED_FOLDER}/nncp-pf/values.yaml", values_branch="main", changed=True,
            commit_sha="e" * 40, warnings=[], nmstate_path=f"{HOSTED_FOLDER}/nmstate/values.yaml",
        )
        assert (progress.phase, progress.cluster, progress.storage_name) == ("completed", CLUSTER, STORAGE)
        assert all(len(calls[name]) == 1 for name in _ACTIVITIES), calls

    async def test_what_each_limb_is_handed(self):
        calls, _, _ = await _run()
        location = {"site": SITE, "env": "prod", "kind": "hosted", "mce": MCE_FOLDER, "cluster_folder": CLUSTER_FOLDER}
        assert calls["read_csi_folder"] == [CsiFolderRequest(**location, branch=BRANCH)]
        assert calls["inspect_nncp_target"] == [NncpTargetRequest(**location)]
        # Every Segments Manager call names the cluster WITH ocp4- — its layer 3 segment (as an HC
        # segment) and its attachment to the array alike; git keeps the day2 folder name.
        assert calls["find_cluster_allocation"] == [
            ClusterAllocationLookupRequest(cluster=f"ocp4-{CLUSTER}", type=SegmentType.HC)
        ]
        assert calls["get_layer2_array"] == [STORAGE]
        assert calls["allocate_layer2_segments"] == [
            Layer2AllocationRequest(cluster=f"ocp4-{CLUSTER}", site=SITE, vendor="PowerFlex", storage_name=STORAGE)
        ]
        assert calls["find_layer2_allocation"] == [
            Layer2AllocationLookupRequest(cluster=f"ocp4-{CLUSTER}", vendor="PowerFlex")
        ]
        assert calls["publish_nncp_values"] == [NncpValuesRequest(
            **location, cluster=CLUSTER, storage_name=STORAGE, cluster_seg="111.43.2", segments=WRITTEN,
        )]

    async def test_an_mces_own_csi_folder(self):
        calls, result, _ = await _run(MCE_INPUT)
        # The MCE's layer 3 segment is looked up by ITS folder name, with ocp4-, as an MCE segment.
        assert calls["find_cluster_allocation"] == [
            ClusterAllocationLookupRequest(cluster=f"ocp4-{MCE_CLUSTER}", type=SegmentType.MCE)
        ]
        assert calls["allocate_layer2_segments"][0].cluster == f"ocp4-{MCE_CLUSTER}"
        assert calls["find_layer2_allocation"][0].cluster == f"ocp4-{MCE_CLUSTER}"
        assert calls["read_csi_folder"][0].cluster_folder is None and calls["read_csi_folder"][0].kind == "mce"
        assert (result.cluster, result.kind, result.mce) == (MCE_CLUSTER, "mce", MCE_FOLDER)
        assert result.csi_path == f"{IN_CLUSTER_FOLDER}/csi/csi.yaml"
        assert result.values_path == f"{IN_CLUSTER_FOLDER}/nncp-pf/values.yaml"
        assert result.nmstate_path is None and result.warnings == []

    async def test_a_re_run_that_finds_its_file_completes_with_nothing_changed(self):
        _, result, _ = await _run(changed=False)
        assert (result.changed, result.commit_sha) == (False, None)
        assert result.cluster_seg == "111.43.2" and len(result.segments) == 4

    async def test_a_limb_predating_nmstate_is_named_in_a_warning(self):
        _, result, _ = await _run(old_limb=True)
        assert result.nmstate_path is None
        assert len(result.warnings) == 1 and "nmstate/values.yaml" in result.warnings[0]

    async def test_a_limb_predating_nmstate_is_no_warning_for_an_mce(self):
        _, result, _ = await _run(MCE_INPUT, old_limb=True)
        assert result.warnings == []

    async def test_no_deploy_config_for_nncp_pf_is_a_warning_not_a_failure(self):
        _, result, _ = await _run(deploy_config=None)
        assert len(result.warnings) == 1
        assert "no deploy config for nncp-pf" in result.warnings[0]
        assert all(candidate in result.warnings[0] for candidate in CANDIDATES)

    async def test_the_segments_keep_the_arrays_order(self):
        shuffled = Layer2Array(storage_name=STORAGE, vendor="PowerFlex", site=SITE, networks=NETWORKS[::-1], free=1)
        allocation = _allocation(segments=SEGMENTS[::-1])
        calls, result, _ = await _run(array=shuffled, allocation=allocation)
        assert [segment.vlan_id for segment in result.segments] == [350, 349, 348, 347]
        assert [segment.id for segment in calls["publish_nncp_values"][0].segments] == [350, 349, 348, 347]


class TestOutagesAreOutWaited:
    @pytest.mark.parametrize("name", _ACTIVITIES)
    async def test_a_transient_failure_of_any_call_is_retried(self, name):
        calls, result, _ = await _run(fail_times={name: 2})
        assert len(calls[name]) == 3 and result.changed is True

    @pytest.mark.parametrize("name", ["get_layer2_array", "allocate_layer2_segments", "find_layer2_allocation"])
    async def test_the_segments_managers_retryable_error_is_retried(self, name):
        calls, _, _ = await _run(fail_times={name: 2}, transient={name: SegmentsManagerError("503 database unreachable")})
        assert len(calls[name]) == 3

    @pytest.mark.parametrize("name", ["read_csi_folder", "inspect_nncp_target", "publish_nncp_values"])
    async def test_an_unreachable_git_remote_is_retried(self, name):
        calls, _, _ = await _run(fail_times={name: 2}, transient={name: ValuesRepoGitError("git ls-remote failed")})
        assert len(calls[name]) == 3

    @pytest.mark.parametrize("name", ["inspect_nncp_target", "publish_nncp_values"])
    async def test_a_missing_default_branch_of_the_redbull_sig_is_retried(self, name):
        calls, result, _ = await _run(
            fail_times={name: 2}, transient={name: ValuesBranchNotFoundError("the redbull sig has no `main` branch")},
        )
        assert len(calls[name]) == 3 and result.changed is True


class TestPermanentErrorsStopTheRunAfterOneAttempt:
    @pytest.mark.parametrize(
        ("name", "error"),
        [
            ("read_csi_folder", Day2PathInvalidError("not a day2 cluster folder")),
            ("read_csi_folder", CsiFileNotFoundError("no csi.yaml on that branch")),
            ("read_csi_folder", CsiStorageNameError("csi.yaml has no `extraValuesFile`")),
            # The caller named the branch: one that does not exist is a wrong request.
            ("read_csi_folder", ValuesBranchNotFoundError("the block sig has no branch 'feature/nope'")),
            ("inspect_nncp_target", NncpClusterFolderMissingError("the redbull sig has no such folder")),
            ("inspect_nncp_target", Day2PathInvalidError("not a day2 cluster folder")),
            ("find_cluster_allocation", AmbiguousAllocationError("two HC segments")),
            ("get_layer2_array", Layer2ArrayNotFoundError("no storage array named 'pflex-site1-a'")),
            ("allocate_layer2_segments", Layer2ArrayNotFoundError("the array is gone")),
            ("allocate_layer2_segments", Layer2ArrayFullError("no free cluster slot")),
            ("allocate_layer2_segments", Layer2ClusterOnAnotherArrayError("already attached to 'pflex-site1-b'")),
            ("allocate_layer2_segments", Layer2AllocationRejectedError("400: invalid cluster name")),
            ("allocate_layer2_segments", SegmentsManagerAuthError("401: check SEGMENTS_MANAGER_API_TOKEN")),
            ("publish_nncp_values", NncpValuesConflictError("values.yaml records other values")),
            ("publish_nncp_values", NncpClusterFolderMissingError("the folder is gone")),
            ("publish_nncp_values", NncpValuesInvalidError("cluster_seg is not three octets")),
        ],
        ids=lambda value: value if isinstance(value, str) else type(value).__name__,
    )
    async def test_each_classified_error_fails_with_its_own_type(self, name, error):
        calls, failure = await _fails(errors={name: error})
        assert failure.type == type(error).__name__
        assert str(error) in failure.message
        assert len(calls[name]) == 1, "a permanent error is not retried"
        assert _after(calls)[-1] == name, "nothing runs after the failure"


class TestWhatRefusesTheRunDoesSoBeforeTheAllocation:
    @pytest.mark.parametrize(
        ("name", "error"),
        [
            ("read_csi_folder", CsiFileNotFoundError("no csi.yaml")),
            ("inspect_nncp_target", NncpClusterFolderMissingError("no folder")),
            ("get_layer2_array", Layer2ArrayNotFoundError("no array")),
        ],
    )
    async def test_a_refusal_of_an_early_call_allocates_and_writes_nothing(self, name, error):
        calls, _ = await _fails(errors={name: error})
        assert calls["allocate_layer2_segments"] == [] and calls["publish_nncp_values"] == []

    async def test_the_redbull_folder_is_checked_before_the_segments_manager_is_asked_anything(self):
        calls, _ = await _fails(errors={"inspect_nncp_target": NncpClusterFolderMissingError("no folder")})
        assert _after(calls) == ["read_csi_folder", "inspect_nncp_target"]

    async def test_no_layer3_segment_under_the_name_with_ocp4(self):
        calls, failure = await _fails(layer3=None)
        assert failure.type == "ClusterSegmentNotFoundError"
        assert "no HC segment for cluster 'ocp4-prod-herzi-site1'" in failure.message
        assert "WITH the `ocp4-` prefix" in failure.message
        assert _after(calls) == ["read_csi_folder", "inspect_nncp_target", "find_cluster_allocation"]

    async def test_an_mce_without_its_mce_segment(self):
        _, failure = await _fails(MCE_INPUT, layer3=None)
        assert failure.type == "ClusterSegmentNotFoundError" and "no MCE segment for cluster 'ocp4-prod-mce-site1-a'" in failure.message

    @pytest.mark.parametrize(
        ("entry", "why"),
        [
            ({"segment": "111.43.0.0/23"}, "111.43.0.0/23 is not an IPv4 /24"),
            ({"segment": "111.43.2.7/24"}, "is not an IPv4 /24"),
            ({"site": "site2"}, "holds it at site 'site2', the csi folder is under site 'site1'"),
        ],
    )
    async def test_a_layer3_segment_that_cannot_be_cluster_seg(self, entry, why):
        fields = {"segment": LAYER3, "site": SITE, "vlan_id": 23, "status": "Allocated", "type": "HC", "cluster_name": CLUSTER}
        calls, failure = await _fails(layer3=SegmentEntry(**{**fields, **entry}))
        assert failure.type == "ClusterSegmentUnusableError" and why in failure.message
        assert calls["get_layer2_array"] == [] and calls["allocate_layer2_segments"] == []

    async def test_both_reasons_are_reported_together(self):
        entry = SegmentEntry(segment="111.43.0.0/16", site="site9", vlan_id=1, status="Allocated", type="HC", cluster_name=CLUSTER)
        _, failure = await _fails(layer3=entry)
        assert "not an IPv4 /24" in failure.message and "site9" in failure.message

    @pytest.mark.parametrize(
        ("changes", "why"),
        [
            ({"vendor": "NetApp"}, "it is a 'NetApp' array, not PowerFlex"),
            ({"site": "site2"}, "it is at site 'site2'"),
            ({"networks": NETWORKS[:2]}, "it has 2 networks, a PowerFlex array has 4"),
        ],
    )
    async def test_an_array_that_cannot_serve_the_cluster(self, changes, why):
        fields = {"storage_name": STORAGE, "vendor": "PowerFlex", "site": SITE, "networks": NETWORKS, "free": 5}
        calls, failure = await _fails(array=Layer2Array(**{**fields, **changes}))
        assert failure.type == "Layer2ArrayMismatchError" and why in failure.message
        assert calls["allocate_layer2_segments"] == [] and calls["publish_nncp_values"] == []


class TestTheReadBackGatesTheWrite:
    @pytest.mark.parametrize(
        ("mocks", "why"),
        [
            ({"read_back": []}, "listed on 0 PowerFlex arrays"),
            ({"read_back": [_allocation(), _allocation(storage_name="pflex-site1-b")]}, "listed on 2 PowerFlex arrays"),
            ({"read_back": [_allocation(storage_name="pflex-site1-b")]}, "listed on array 'pflex-site1-b'"),
            ({"read_back": [_allocation(segments=SEGMENTS[:3])]}, "are not the ones allocated"),
            ({"allocation": _allocation(segments=SEGMENTS[:3])}, "are not the array's"),
            ({"allocation": _allocation(segments=[
                Layer2Segment(vlan_id=pair.vlan_id, segment=pair.segment.replace("/24", "/25")) for pair in SEGMENTS
            ])}, "is not an IPv4 /24"),
        ],
        ids=["on-no-array", "on-two-arrays", "on-another-array", "other-segments", "fewer-than-networks", "not-a-24"],
    )
    async def test_an_allocation_that_does_not_verify_writes_nothing(self, mocks, why):
        calls, failure = await _fails(**mocks)
        assert failure.type == "AllocationNotConfirmed" and why in failure.message
        assert "Nothing was written to git" in failure.message
        assert calls["publish_nncp_values"] == []


class TestProgress:
    async def test_the_phase_is_the_step_the_run_waits_in(self):
        gate = asyncio.Event()
        entered = asyncio.Event()
        calls, segment_limb, cluster_limb = make_mocks()

        @activity.defn(name="allocate_layer2_segments")
        async def held(request: Layer2AllocationRequest) -> Layer2Allocation:
            entered.set()
            await gate.wait()
            return _allocation(request.cluster)

        segment_limb = [held if act.__name__ == "allocate_layer2_segments" else act for act in segment_limb]
        async with _Harness(segment_limb, cluster_limb) as client:
            handle = await _start(client)
            await asyncio.wait_for(entered.wait(), timeout=30)
            progress = await handle.query(AllocatePflexSegmentWorkflow.progress)
            assert (progress.phase, progress.cluster, progress.storage_name) == (
                "allocating-layer2-segments", CLUSTER, STORAGE,
            )
            gate.set()
            await asyncio.wait_for(handle.result(), timeout=60)

    def test_every_phase_the_page_lists_is_one_the_workflow_sets(self):
        import pathlib
        import re

        source = pathlib.Path(AllocatePflexSegmentWorkflow.__module__.replace(".", "/") + ".py").read_text()
        assert re.findall(r'self\._phase = "([a-z0-9-]+)"', source) == [
            "pending", "reading-csi-folder", "checking-nncp-target", "resolving-cluster-segment",
            "checking-storage-array", "allocating-layer2-segments", "verifying-allocation",
            "publishing-nncp-values", "completed",
        ]
