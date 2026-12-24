"""Segment-lifecycle HTTP surface — the domain's workflows, one path each.

This is where a segment's life starts: the caller POSTs the segment
DEFINITION here, and the workflow creates it in the Segments Manager itself.
The Segments Manager never triggers anything — so creation is one Temporal
run, visible in the Temporal UI and retried until it succeeds.

ASYNC trigger throughout: POST returns 202 with the workflow id immediately and
the caller polls GET /workflows/runs/{workflow_id}
(workflow_domains/routers/runs.py) for status/result. Async even though the
workflows are short now — the id IS the dedup key, so handing it back at once
is what lets a caller re-poll (or recognise a duplicate) rather than depending
on holding one HTTP connection open.

PATHS ARE `/workflows/<domain>/<workflow>`. The DOMAIN prefix lives in exactly
one place (this router, mounted by workflow_domains/api.py) and every workflow in the
domain adds its own path under it — a domain holds many workflows, so it can
never be the endpoint of one of them. Each workflow (initialize, allocate,
release, allocate-pflex, release-pflex) is one route here, and the next one is another
route, not a redesign.
"""

from __future__ import annotations

import asyncio
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from pydantic.json_schema import SkipJsonSchema
from temporalio.client import Client, WorkflowExecutionStatus
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from shared.cluster_names import name_token
from shared.consts import (
    ALLOCATE_PFLEX_SEGMENT_WORKFLOW_QUEUE,
    ALLOCATE_SEGMENT_WORKFLOW_QUEUE,
    INITIALIZE_SEGMENT_WORKFLOW_QUEUE,
    RELEASE_PFLEX_SEGMENT_WORKFLOW_QUEUE,
    RELEASE_SEGMENT_WORKFLOW_QUEUE,
)
from shared.day2_paths import EXAMPLE_BRANCH, EXAMPLE_CSI_PATH, branch_problem, parse_csi_path
from shared.models.segment_lifecycle import (
    AllocatePflexSegmentInput,
    AllocatePflexSegmentRunArgs,
    AllocateSegmentInput,
    AllocateSegmentRunArgs,
    InitializeSegmentInput,
    InitializeSegmentRunArgs,
    ReleasePflexSegmentInput,
    ReleasePflexSegmentRunArgs,
    ReleaseSegmentInput,
    ReleaseSegmentRunArgs,
)
from shared.workflow_ids import (
    allocate_pflex_segment_workflow_id,
    allocate_segment_workflow_id,
    initialize_segment_workflow_id,
    release_pflex_segment_workflow_id,
    release_segment_workflow_id,
)
from workflow_domains.routers.deps import get_temporal_client
from workflow_domains.routers.models import StartWorkflowResponse
from workflow_domains.segment_lifecycle.allocate_pflex_segment import (
    AllocatePflexSegmentWorkflow,
)
from workflow_domains.segment_lifecycle.allocate_segment import (
    AllocateSegmentWorkflow,
)
from workflow_domains.segment_lifecycle.initialize_segment import (
    InitializeSegmentWorkflow,
)
from workflow_domains.segment_lifecycle.release_pflex_segment import (
    ReleasePflexSegmentWorkflow,
)
from workflow_domains.segment_lifecycle.release_segment import (
    ReleaseSegmentWorkflow,
)

router = APIRouter(prefix="/workflows/segment-lifecycle", tags=["segment-lifecycle"])

# One workflow of this domain = one path under the domain prefix.
_INITIALIZE_SEGMENT_PATH = "/initialize-segment"
_ALLOCATE_SEGMENT_PATH = "/allocate-segment"
_RELEASE_SEGMENT_PATH = "/release-segment"
_ALLOCATE_PFLEX_SEGMENT_PATH = "/allocate-pflex-segment"
_RELEASE_PFLEX_SEGMENT_PATH = "/release-pflex-segment"


# API-layer request/response models — these never cross the workflow boundary.
# Named after the WORKFLOW, not the domain: they describe one workflow's input
# and its per-segment outcome, so a sibling workflow in this domain could not
# reuse them. The domain-agnostic StartWorkflowResponse comes from
# workflow_domains/routers/models.py instead.
class InitializeSegmentRequest(InitializeSegmentInput):
    """The initialize-segment request body: InitializeSegmentInput, refusing
    unknown fields.

    Chiefly a `type`: a segment is born typeless and allocate-segment stamps
    the type on, so a caller still sending one expects it to mean something.
    Ignoring it would create the segment and silently drop what they asked
    for; the Segments Manager rejects it on create for the same reason.

    The strictness lives HERE, at the edge, not on InitializeSegmentInput:
    that model is decoded from Temporal history on every replay and from every
    scheduled activity input, and a run started before the type was removed
    carries one in its payload — a forbidding model would fail to decode it
    and wedge the run.
    """

    model_config = ConfigDict(extra="forbid")


class AllocateSegmentRequest(AllocateSegmentInput):
    """The allocate-segment request body: AllocateSegmentInput with the site
    REQUIRED, the retired `values_branch` refused, and unknown fields refused.

    `site` is required HERE, not on AllocateSegmentInput: that model is
    decoded from Temporal history on every replay, and a run started before
    the field existed carries none — a required field there would fail to
    decode it and wedge the run. At the edge, a caller omitting it gets a 422
    now instead of a run that fails SiteMissingError later. It is held to the
    naming convention's token shape (lowercase letters, digits, single dashes),
    which is also what a day1 folder name is.

    `values_branch` was the day1 branch the run pushed the allocation block to
    (until 2026-11-11). provision-cluster owns the cluster file now, so a
    caller still sending it expects a push that will not happen: refused with
    a 422 saying what replaced it, never silently ignored.

    `extra="forbid"` refuses a misspelt field (`branch`, `cluster_name`)
    instead of silently allocating as if it had not been sent.
    """

    # The ipWhitelist knob is taken but left out of the OpenAPI schema (the
    # operator, 2026-12-23): provision-cluster sets it from the name (`-kv-`),
    # and a person allocating by hand for a cluster not provisioned by that
    # flow sends it knowingly. Not named in this docstring or the endpoint's
    # either — FastAPI publishes both in Swagger. A misspelling of it is still
    # a 422 (extra="forbid").
    model_config = ConfigDict(extra="forbid")

    site: str = Field(min_length=1)
    temporal_grpc_whitelist: SkipJsonSchema[bool] = False

    @field_validator("site")
    @classmethod
    def _site_is_a_name_token(cls, value: str) -> str:
        return name_token(value, "site")  # MceNameError is a ValueError: a 422

    @model_validator(mode="before")
    @classmethod
    def _values_branch_is_retired(cls, data):
        if isinstance(data, dict) and "values_branch" in data:
            raise ValueError(
                "values_branch is retired: allocate-segment no longer writes the cluster "
                "file — provision-cluster (POST /workflows/cluster-lifecycle/provision-cluster) "
                "publishes it with the allocation; send `site` instead"
            )
        return data


class ReleaseSegmentRequest(ReleaseSegmentInput):
    """The release-segment request body: ReleaseSegmentInput, refusing
    unknown fields.

    Release is keyed by CLUSTER (+ type): the segment's CIDR, site and vlan
    come from the Segments Manager, so a caller sending `segment` or `site`
    expects it to narrow something it does not — refused here instead of
    silently ignored. The strictness lives at the edge, never on
    ReleaseSegmentInput, which is decoded from Temporal history.
    """

    model_config = ConfigDict(extra="forbid")


class _PflexRequest(BaseModel):
    """The body allocate- and release-pflex-segment share: a cluster's csi folder in the block
    sig, and the branch of the block sig that added it (allocate) or deleted it (release).

    Not an *Input subclass: a caller sends a PATH, and the run carries that
    path's typed parts. It is parsed here, once (shared/day2_paths.py), so a
    run never parses a path on replay and a path that names no hosted cluster
    or MCE is a 422 now instead of a failed run.

    Nothing else can be sent. Which sig is read and which is written, the
    operator folders and the vendor are constants: this API has no auth and
    the run ends in a push, so a caller chooses a cluster, never a repo.
    `extra="forbid"` refuses a misspelt or hopeful field (`storage_name`,
    `sig`) instead of silently ignoring it.
    """

    model_config = ConfigDict(extra="forbid")

    csi_path: str = Field(
        min_length=1,
        description=(
            "The csi folder (or its csi.yaml) from the root of the block sig: "
            "sites/<site>/<env>/mces/<mce>/<cluster>/csi for a hosted cluster, "
            "sites/<site>/<env>/mces/<mce>/in-cluster/csi for the MCE itself."
        ),
        examples=[EXAMPLE_CSI_PATH],
    )
    branch: str = Field(
        min_length=1,
        description="The branch of the block sig the csi folder was pushed to.",
        examples=[EXAMPLE_BRANCH],
    )

    @field_validator("csi_path")
    @classmethod
    def _csi_path_names_a_cluster_folder(cls, value: str) -> str:
        parse_csi_path(value)  # Day2PathError is a ValueError: a 422 saying which shape is served
        return value

    @field_validator("branch")
    @classmethod
    def _branch_is_a_plain_branch_name(cls, value: str) -> str:
        problem = branch_problem(value)
        if problem is not None:
            raise ValueError(problem)
        return value

    def _parts(self) -> dict[str, str | None]:
        """The path's parts and the branch, as both runs' inputs take them."""
        location = parse_csi_path(self.csi_path)
        return {
            "site": location.site, "env": location.env, "kind": location.kind, "mce": location.mce,
            "cluster_folder": location.cluster_folder, "cluster": location.cluster, "branch": self.branch,
        }


class AllocatePflexSegmentRequest(_PflexRequest):
    """The allocate-pflex-segment request body: the csi folder block added, and
    the branch of the block sig it is on."""

    def run_input(self) -> AllocatePflexSegmentInput:
        """The run's input: the path's parts, and the branch."""
        return AllocatePflexSegmentInput(**self._parts())


class ReleasePflexSegmentRequest(_PflexRequest):
    """The release-pflex-segment request body: the csi folder block deleted, and
    the branch of the block sig that deleted it — the same body as allocate's."""

    branch: str = Field(
        min_length=1,
        description="The branch of the block sig that deleted the cluster's whole csi folder.",
        examples=["remove-csi-prod-herzi-site1"],
    )

    def run_input(self) -> ReleasePflexSegmentInput:
        """The run's input: the path's parts, and the branch."""
        return ReleasePflexSegmentInput(**self._parts())


class BulkInitializeSegmentInput(BaseModel):
    """Many segment definitions in one request (e.g. a CSV import).

    Fans out to one workflow PER SEGMENT rather than one workflow for the
    batch: each segment gets its own deterministic id (natural dedup), its own
    run status and its own failure — a bad definition in row 7 must not hold up
    or fail row 8, and a batch-shaped workflow could offer none of that.
    """

    segments: list[InitializeSegmentRequest] = Field(min_length=1)


class BulkInitializeSegmentItem(BaseModel):
    """Per-segment outcome of the FAN-OUT only — not of the workflow, which by
    definition has barely begun. `started` means Temporal accepted the run."""

    segment: str
    workflow_id: str
    status: Literal["started", "already_running", "failed"]
    run_id: str | None = None
    error: str | None = None


class BulkStartInitializeSegmentResponse(BaseModel):
    started: int
    already_running: int
    failed: int
    results: list[BulkInitializeSegmentItem]


# Deterministic workflow ids come from shared/workflow_ids.py — the ONE
# definition per scheme, so the id a route builds and the id anything else
# builds for the same segment can never drift apart.
def _workflow_id(rules_input: InitializeSegmentInput) -> str:
    return initialize_segment_workflow_id(rules_input.segment)


async def _start(client: Client, rules_input: InitializeSegmentInput):
    """Start one run. The single and bulk routes differ only in how they
    report the outcome, never in how the workflow is started."""
    return await client.start_workflow(
        InitializeSegmentWorkflow.run,
        InitializeSegmentRunArgs(input=rules_input),
        id=_workflow_id(rules_input),
        task_queue=INITIALIZE_SEGMENT_WORKFLOW_QUEUE,
    )


@router.post(
    _INITIALIZE_SEGMENT_PATH,
    response_model=StartWorkflowResponse,
    status_code=202,
)
async def start_initialize_segment(
    rules_input: InitializeSegmentRequest,
    client: Client = Depends(get_temporal_client),
) -> StartWorkflowResponse:
    """Create a segment — returns immediately (202).

    The body is the full segment definition; the workflow creates it in the
    Segments Manager, and the segment is Available as soon as the run
    completes. Semantic validation (site, CIDR, overlap, VLAN) belongs to the
    Segments Manager, so an invalid definition surfaces as a FAILED workflow on
    GET /workflows/runs/{workflow_id}, not as a 4xx here — this route only
    rejects a body that does not fit InitializeSegmentRequest at all.

    The definition carries no type: a segment gets one only when
    allocate-segment reserves it. Re-POSTing a definition for a segment that
    already exists is harmless (the activity is idempotent); doing so while its
    run is still going gets a 409 on the dedup id.
    """
    try:
        handle = await _start(client, rules_input)
    except WorkflowAlreadyStartedError:
        raise HTTPException(
            status_code=409,
            detail=(
                "Segment-lifecycle workflow already running: "
                f"{_workflow_id(rules_input)}"
            ),
        )
    return StartWorkflowResponse(
        workflow_id=handle.id, run_id=handle.result_run_id or ""
    )


@router.post(
    f"{_INITIALIZE_SEGMENT_PATH}/bulk",
    response_model=BulkStartInitializeSegmentResponse,
    status_code=202,
)
async def start_initialize_segment_bulk(
    bulk_input: BulkInitializeSegmentInput,
    client: Client = Depends(get_temporal_client),
) -> BulkStartInitializeSegmentResponse:
    """Start one workflow per segment definition — returns immediately (202).

    Always 202 with a per-item report, never a single pass/fail status: the
    fan-out is partial by nature (some runs start, some are already running,
    some are rejected by Temporal), and collapsing that into one status code
    would hide which segments actually got a workflow. Duplicate CIDRs within
    one request collapse onto the same deterministic workflow id, so the
    second occurrence reports `already_running`.
    """

    async def _start_one(
        rules_input: InitializeSegmentRequest,
    ) -> BulkInitializeSegmentItem:
        workflow_id = _workflow_id(rules_input)
        try:
            handle = await _start(client, rules_input)
        except WorkflowAlreadyStartedError:
            return BulkInitializeSegmentItem(
                segment=rules_input.segment,
                workflow_id=workflow_id,
                status="already_running",
            )
        except Exception as exc:  # noqa: BLE001 — one bad row must not sink the batch
            return BulkInitializeSegmentItem(
                segment=rules_input.segment,
                workflow_id=workflow_id,
                status="failed",
                error=str(exc),
            )
        return BulkInitializeSegmentItem(
            segment=rules_input.segment,
            workflow_id=handle.id,
            status="started",
            run_id=handle.result_run_id or "",
        )

    results = list(await asyncio.gather(*(_start_one(s) for s in bulk_input.segments)))
    counts = {status: 0 for status in ("started", "already_running", "failed")}
    for item in results:
        counts[item.status] += 1
    return BulkStartInitializeSegmentResponse(
        started=counts["started"],
        already_running=counts["already_running"],
        failed=counts["failed"],
        results=results,
    )


def _allocate_segment_workflow_id(allocate_input: AllocateSegmentInput) -> str:
    # The site is deliberately NOT part of the id: the Segments Manager's
    # allocation is per (cluster, site, type) and a cluster lives at one site,
    # so two requests for one cluster must dedup onto one run and one segment
    # — including provision-cluster's child and a manual run started here.
    return allocate_segment_workflow_id(allocate_input.type, allocate_input.cluster)


@router.post(
    _ALLOCATE_SEGMENT_PATH,
    response_model=StartWorkflowResponse,
    status_code=202,
)
async def start_allocate_segment(
    allocate_input: AllocateSegmentRequest,
    client: Client = Depends(get_temporal_client),
) -> StartWorkflowResponse:
    """Allocate a VLAN segment for a hosted cluster — returns immediately (202).

    The body names the CLUSTER, the SITE to allocate at (the day1 folder the
    cluster file goes in, as the Segments Manager spells it) and the TYPE to
    allocate it as (default HC). The segment is whichever Available one the
    Segments Manager reserves at the site — it becomes that type in the same
    step — and the run completes once the allocation reads back verified.
    The cluster file is not written here: provision-cluster (which starts this
    run as a child) records the allocation in the cluster file it publishes,
    and the DHCP scope follows when a human merges that file to main. Poll
    GET /workflows/runs/{workflow_id} for progress/result; an unknown site, a
    bad cluster name or an exhausted pool surfaces there as a FAILED run, not
    as a 4xx here. `values_branch`, the branch the run used to push to, is a
    422 saying what replaced it.
    """
    try:
        handle = await client.start_workflow(
            AllocateSegmentWorkflow.run,
            AllocateSegmentRunArgs(input=allocate_input),
            id=_allocate_segment_workflow_id(allocate_input),
            task_queue=ALLOCATE_SEGMENT_WORKFLOW_QUEUE,
        )
    except WorkflowAlreadyStartedError:
        raise HTTPException(
            status_code=409,
            detail=(
                "Segment-lifecycle workflow already running: "
                f"{_allocate_segment_workflow_id(allocate_input)}"
            ),
        )
    return StartWorkflowResponse(
        workflow_id=handle.id, run_id=handle.result_run_id or ""
    )


def _release_segment_workflow_id(release_input: ReleaseSegmentInput) -> str:
    return release_segment_workflow_id(release_input.type, release_input.cluster)


@router.post(
    _RELEASE_SEGMENT_PATH,
    response_model=StartWorkflowResponse,
    status_code=202,
)
async def start_release_segment(
    release_input: ReleaseSegmentRequest,
    client: Client = Depends(get_temporal_client),
) -> StartWorkflowResponse:
    """Give a decommissioned cluster's segment back to the pool — returns
    immediately (202).

    Call it only AFTER the cluster's Argo CD Application and everything it
    managed are gone: the run deletes the cluster's DHCP scope if it is still
    there, and a Crossplane Request that still exists would re-create it. The
    hostedcluster-setup chart's PostDelete hook calls this route at exactly
    that point (a 409 means a run for the cluster is already going, which the
    hook treats as success).

    The body names the CLUSTER and the TYPE (default HC); the segment is
    looked up in the Segments Manager. A cluster holding no such segment
    COMPLETES as a no-op (released=false) rather than failing, so a repeated
    trigger is harmless. Poll GET /workflows/runs/{workflow_id} for
    progress/result.

    This API has no auth of its own (CLAUDE.md §9), and this route ends in a
    DHCP scope DELETE and a segment release.
    """
    try:
        handle = await client.start_workflow(
            ReleaseSegmentWorkflow.run,
            ReleaseSegmentRunArgs(input=release_input),
            id=_release_segment_workflow_id(release_input),
            task_queue=RELEASE_SEGMENT_WORKFLOW_QUEUE,
        )
    except WorkflowAlreadyStartedError:
        raise HTTPException(
            status_code=409,
            detail=(
                "Segment-lifecycle workflow already running: "
                f"{_release_segment_workflow_id(release_input)}"
            ),
        )
    return StartWorkflowResponse(
        workflow_id=handle.id, run_id=handle.result_run_id or ""
    )


@router.post(
    _ALLOCATE_PFLEX_SEGMENT_PATH,
    response_model=StartWorkflowResponse,
    status_code=202,
)
async def start_allocate_pflex_segment(
    pflex_request: AllocatePflexSegmentRequest,
    client: Client = Depends(get_temporal_client),
) -> StartWorkflowResponse:
    """Allocate a cluster's PowerFlex storage networks and write its nncp-pf
    values — returns immediately (202).

    The body names the csi folder the block sig added for the cluster
    (`csi_path`, a hosted cluster's or an MCE's `in-cluster` one) and the
    `branch` of the block sig it is on. The run reads the storage array's name
    from that folder's csi.yaml (`extraValuesFile: values-<storage-name>.yaml`),
    attaches the cluster to the array in the Segments Manager, and writes
    `nncp-pf/values.yaml` beside the csi folder's place in the redbull sig, on
    its default branch: the cluster's layer 3 segment as `cluster_seg` and one
    `id`/`ip` pair per storage network.

    Poll GET /workflows/runs/{workflow_id} for progress and the result. A
    cluster with no folder in the redbull sig, no layer 3 segment, an unknown
    or full array, or an existing values.yaml recording something else is a
    FAILED run there, not a 4xx here: this route refuses only a path that is
    not a hosted cluster's or an MCE's csi folder (a UPI cluster's included)
    and a branch that is not a plain branch name. A second request for the
    cluster while its run is going is a 409; one after it completed converges
    (`changed: false`, nothing pushed). While release-pflex-segment runs for
    the cluster, it is a 423 naming that run.

    This API has no auth of its own (CLAUDE.md §9), and this route ends in a
    Segments Manager allocation and a push to the redbull sig's default branch.
    """
    run_input = pflex_request.run_input()
    workflow_id = allocate_pflex_segment_workflow_id(run_input.cluster)
    await _refuse_while_running(
        client, release_pflex_segment_workflow_id(run_input.cluster),
        "it is taking the cluster's storage networks away. Run allocate-pflex-segment once it has finished",
    )
    try:
        handle = await client.start_workflow(
            AllocatePflexSegmentWorkflow.run,
            AllocatePflexSegmentRunArgs(input=run_input),
            id=workflow_id,
            task_queue=ALLOCATE_PFLEX_SEGMENT_WORKFLOW_QUEUE,
        )
    except WorkflowAlreadyStartedError:
        raise HTTPException(
            status_code=409,
            detail=f"Segment-lifecycle workflow already running: {workflow_id}",
        )
    return StartWorkflowResponse(
        workflow_id=handle.id, run_id=handle.result_run_id or ""
    )


async def _running(client: Client, workflow_id: str) -> bool:
    """Whether the run of that id is RUNNING (none ever started: no)."""
    try:
        description = await client.get_workflow_handle(workflow_id).describe()
    except RPCError as exc:
        if exc.status == RPCStatusCode.NOT_FOUND:
            return False
        raise
    return description.status == WorkflowExecutionStatus.RUNNING


async def _refuse_while_running(client: Client, sibling_id: str, why: str) -> None:
    """423 while the cluster's SIBLING run (allocate's for a release, release's for an
    allocation) is RUNNING: the two would race on one cluster's folders and array.

    423, not 409, on purpose: block's pipeline takes any 409 from the allocate
    route as "my run is already going" and adopts its id, so a 409 for a
    RUNNING release would make it report an old allocate run's outcome. A 423
    is a refused start there — the job fails, and a push after the run ends
    starts it again. A small window between this check and the start remains."""
    if await _running(client, sibling_id):
        raise HTTPException(status_code=423, detail=f"{sibling_id} is running: {why}")


@router.post(
    _RELEASE_PFLEX_SEGMENT_PATH,
    response_model=StartWorkflowResponse,
    status_code=202,
)
async def start_release_pflex_segment(
    pflex_request: ReleasePflexSegmentRequest,
    client: Client = Depends(get_temporal_client),
) -> StartWorkflowResponse:
    """Take a cluster's PowerFlex storage networks away: delete its nncp-pf
    (and a hosted cluster's nmstate) folder in the redbull sig, and release
    it from its array — returns immediately (202).

    The body is allocate-pflex-segment's: the cluster's csi folder in the
    block sig (`csi_path`) and the `branch` of the block sig that DELETED the
    whole folder. The run refuses while anything of the folder is left on that
    branch. The array released is the one the Segments Manager has the
    cluster on, which must be the one csi.yaml on the block sig's default
    branch names while it is still there.

    Poll GET /workflows/runs/{workflow_id} for progress and the result. The
    csi folder still on the branch, csi.yaml naming another array, or a
    symbolic link in the redbull sig is a FAILED run there, not a 4xx here:
    this route refuses only a path that is not a hosted cluster's or an MCE's
    csi folder (a UPI cluster's included) and a branch that is not a plain
    branch name (422). A second request while the cluster's release runs is a
    409; while its allocate-pflex-segment runs, a 423. A run with nothing left
    to do completes (`released: false`, `changed: false`).

    This API has no auth of its own (CLAUDE.md §9), and this route ends in a
    push to the redbull sig's default branch and a Segments Manager release.
    """
    run_input = pflex_request.run_input()
    workflow_id = release_pflex_segment_workflow_id(run_input.cluster)
    await _refuse_while_running(
        client, allocate_pflex_segment_workflow_id(run_input.cluster),
        "it is giving the cluster its storage networks. Run release-pflex-segment once it has finished",
    )
    try:
        handle = await client.start_workflow(
            ReleasePflexSegmentWorkflow.run,
            ReleasePflexSegmentRunArgs(input=run_input),
            id=workflow_id,
            task_queue=RELEASE_PFLEX_SEGMENT_WORKFLOW_QUEUE,
        )
    except WorkflowAlreadyStartedError:
        raise HTTPException(
            status_code=409,
            detail=f"Segment-lifecycle workflow already running: {workflow_id}",
        )
    return StartWorkflowResponse(
        workflow_id=handle.id, run_id=handle.result_run_id or ""
    )
