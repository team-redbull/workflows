"""Typed state for the segment-lifecycle workflow — the contract between brain and limbs.

Everything that crosses the workflow/activity boundary is a Pydantic model (or a
list of primitives), never an untyped dict.
"""

from __future__ import annotations

from enum import Enum

from pydantic import BaseModel, Field


class SegmentType(str, Enum):
    """Segment types known to the Segments Manager.

    A type is ALLOCATION state, not part of a segment's definition: a segment
    is created with none, the Segments Manager stamps the requested type on
    when allocate-segment reserves it, and release clears it again. So the type
    appears only on the allocation path (AllocateSegmentInput and what follows
    from it), never on initialize-segment's input. (It used to be fixed at
    creation, which is why there was once a convert-segment workflow to re-type
    Available segments between pools. There are no per-type pools any more, so
    there is nothing to convert.)
    """

    MCE = "MCE"
    HC = "HC"
    # ONE inventory type, keyed by CLUSTER NAME. It was briefly split by how a
    # server's BMC is driven — INVENTORY_REDFISH and INVENTORY_IPMI — because
    # Ironic reaches a Redfish BMC on one network and a UCS-managed blade over
    # IPMI on another. Reverted with the Segments Manager: the team keeps one
    # inventory scope per cluster, so an MCE's inventory VLAN is a property of
    # the CLUSTER alone and add-server-to-mce resolves it once per run.
    INVENTORY = "INVENTORY"
    PXE = "PXE"


class InitializeSegmentInput(BaseModel):
    """Input to InitializeSegmentWorkflow: the segment to CREATE in the
    Segments Manager.

    This workflow is the single entry point for bringing a segment into
    existence — the Segments Manager is a dependency the workflow calls
    (create_segment), never the trigger. So the input is the full segment
    definition, not a reference to an existing one, and creation is visible in
    one Temporal run instead of happening outside it.

    Field names and constraints mirror the Segments Manager's own Segment
    schema (POST /api/segments, extra="forbid"): the shapes must match for the
    create_segment activity to post this straight through. Semantic validation
    (site is configured, CIDR matches the site prefix, no overlap, VLAN free)
    stays the Segments Manager's job — it is the validator of record, and
    re-deriving its rules here would only let the two drift.

    There is no `type`: a segment is born without one and gets it when it is
    allocated (see SegmentType). The manager rejects a type on create.
    """

    segment: str = Field(min_length=1)  # CIDR, e.g. "130.154.20.0/24"
    site: str = Field(min_length=1)
    vlan_id: int = Field(ge=1, le=4094)
    epg_name: str = Field(min_length=1)
    dhcp: bool = True


class InitializeSegmentRunArgs(BaseModel):
    """The workflow's single argument.

    A single-model argument is the Temporal-recommended shape. It also avoids
    an SDK gotcha: typed payload conversion is silently SKIPPED whenever the
    number of payloads differs from the number of declared run() parameters —
    a two-parameter run(input, resume=None) started with one payload receives
    a raw dict instead of a Pydantic model. The wrapper stays even though
    `input` is now its only field: it is the shape the run() signature is
    pinned to, and the next piece of internal state has somewhere to go.
    """

    input: InitializeSegmentInput


class InitializeSegmentProgress(BaseModel):
    """Returned by the workflow's `progress` query (surfaced by the status API)."""

    phase: str


class InitializeSegmentResult(BaseModel):
    """The run's outcome: the segment that now exists.

    A completed run means the segment is in the Segments Manager and
    Available — there is no second thing to report."""

    segment: str


# --- allocate-segment -------------------------------------------------------
# The domain's second workflow: allocate a VLAN segment for a hosted cluster
# and verify it. Workflow-scoped models carry the workflow name; models any
# sibling could reuse (the allocation request/response, the segment
# read-back, the DHCP shapes) do not.


class AllocateSegmentInput(BaseModel):
    """Input to AllocateSegmentWorkflow: which cluster to allocate for, at
    which site, as which type.

    `site` is the caller's: provision-cluster reads it from the day1 folder
    the cluster file goes in (`sites/<site>/mces/<mce>/`) and passes it on, and
    the run cross-checks it against the Segments Manager's site list. It
    defaults to None solely so history recorded before the field existed
    still decodes (CLAUDE.md §5): the router's AllocateSegmentRequest makes it
    required, and the workflow fails SiteMissingError if a run ever arrives
    without one. `type` is the ONE place a segment's type enters the system:
    Available segments have none, and the Segments Manager stamps this one
    onto whichever segment it reserves. It defaults to HC, the only supported
    type; anything else is rejected up front with UnsupportedSegmentType.

    `values_branch` is RETIRED (2026-11-11): the run used to locate the
    cluster file on that branch and push the allocation block to it; since
    provision-cluster owns the cluster file, allocate-segment allocates and
    verifies only. The field stays, ignored, so history recorded before still
    decodes; the router refuses it with a 422 that says so.

    `temporal_grpc_whitelist` (the operator, 2026-12-22): true = the cluster
    will run a remote activity worker (server-lifecycle-worker) that dials the
    hub's Temporal through the temporal-grpc Route, so once the allocation is
    verified the run adds the segment to that Route's `ipWhitelist` in git.
    False by default: a hosted cluster that runs no worker must never reach a
    Temporal with no authentication of its own. A run recorded before the
    field decodes as False and replays as it ran. provision-cluster sets it
    for a cluster whose name holds `-kv-` (2026-12-23); the HTTP body still
    takes it, for a cluster not provisioned by that flow, but Swagger does
    not show it (AllocateSegmentRequest).
    """

    cluster: str = Field(min_length=1)
    type: SegmentType = SegmentType.HC
    site: str | None = Field(default=None, min_length=1)
    values_branch: str | None = Field(default=None, min_length=1)
    temporal_grpc_whitelist: bool = False


class AllocateSegmentRunArgs(BaseModel):
    """The workflow's single argument (same single-model rule as
    InitializeSegmentRunArgs — typed conversion is silently skipped when
    payload count differs from the declared parameter count)."""

    input: AllocateSegmentInput


class AllocateSegmentProgress(BaseModel):
    """Returned by the workflow's `progress` query (surfaced by the status API)."""

    phase: str


class SegmentAllocationRequest(BaseModel):
    """Input to allocate_segment: who is asking, where, and as what type.
    The type does not narrow the pool (Available segments carry none) — the
    manager stamps it onto the segment it reserves. Scoped by (cluster, site,
    type) exactly like the Segments Manager's idempotency, so a Temporal retry
    can never double-allocate."""

    cluster: str = Field(min_length=1)
    site: str = Field(min_length=1)
    type: SegmentType


class SegmentAllocation(BaseModel):
    """The Segments Manager's answer to an allocation: the reserved segment."""

    vlan_id: int
    segment: str = Field(min_length=1)  # CIDR
    epg_name: str


class SegmentEntry(BaseModel):
    """A segment as read back from the Segments Manager (GET
    /api/segments/by-segment) — what the verification step compares against
    the allocation it was just handed.

    `type` is None on an Available segment and set on an Allocated one — the
    allocation wrote it, so the read-back checks it like cluster_name. Release
    clears both again, so release-segment's read-back expects None for each."""

    segment: str = Field(min_length=1)
    site: str
    vlan_id: int
    status: str
    type: str | None = None
    cluster_name: str | None = None


class DhcpExclusion(BaseModel):
    """One excluded address range inside the DHCP scope."""

    start_address: str
    end_address: str


class DhcpValues(BaseModel):
    """The dhcp_values block written to the cluster's file, derived from the
    allocated segment + that type's DHCP_EXCLUSION_OCTET_RANGES policy (by the
    cluster-lifecycle limb, which writes the file). `network` is the
    mask-stripped network address (10.20.90.0, never 10.20.90.0/24) — the DHCP
    scope's identity.

    No startRange/endRange: dhcp_scope_manager derives .1-.253 when both are
    absent, and the exclusions carve the ends back out of it. `exclusions` is
    empty for a type whose policy defines none — a legitimate block, not a
    missing one."""

    network: str = Field(min_length=1)
    exclusions: list[DhcpExclusion] = Field(default_factory=list)


class TemporalGrpcWhitelistRequest(BaseModel):
    """Input to add_temporal_grpc_whitelist_entry and
    remove_temporal_grpc_whitelist_entry (the cluster-lifecycle limb, which
    holds the git token): which segment, for which cluster. `cluster` is
    written as the entry's `# comment` on add, so a person reading the file
    sees whose network each line is; a removal matches on the CIDR alone."""

    cidr: str = Field(min_length=1)
    cluster: str = Field(min_length=1)


class TemporalGrpcWhitelistChange(BaseModel):
    """What an add or a remove did to the temporal-grpc-route values file.

    `configured=False` (every other field empty, nothing done) is a removal on
    a worker with no TEMPORAL_GRPC_VALUES_* keys: nothing to remove from. An add
    in that state is TemporalGrpcWhitelistNotConfiguredError instead.
    `present` is whether the file lists the CIDR now; `changed=False` means it
    already said so and nothing was pushed."""

    configured: bool
    present: bool = False
    changed: bool = False
    path: str | None = None
    branch: str | None = None
    commit_sha: str | None = None


class AllocateSegmentResult(BaseModel):
    """What the run did: the segment the Segments Manager holds for the cluster,
    verified by read-back. Nothing about git: provision-cluster records the
    allocation in the cluster file it publishes (the `values_branch`,
    `commit_sha` and `values_updated` fields went with that, 2026-11-11; a
    result recorded before still decodes, extras ignored). The DHCP scope is
    NOT part of this result either: it appears only after a human merges the
    cluster file to main (Argo CD reads main only), outside this run.

    `temporal_grpc_whitelist` is None unless the input asked for it; then it
    says what the add did in redbull-platform (pushed, or already listed)."""

    cluster: str
    site: str
    type: SegmentType
    vlan_id: int
    segment: str
    epg_name: str
    temporal_grpc_whitelist: TemporalGrpcWhitelistChange | None = None


# --- release-segment --------------------------------------------------------
# The domain's third workflow: give a decommissioned cluster's segment back to
# the pool — delete its DHCP scope if one survived the Argo CD cascade, then
# release it in the Segments Manager. Workflow-scoped models carry the
# workflow name; the lookup and DHCP shapes do not (a future deprovision- or
# create-cluster workflow reuses them).


class ReleaseSegmentInput(BaseModel):
    """Input to ReleaseSegmentWorkflow: which cluster's segment to give back,
    of which type.

    Keyed by CLUSTER, symmetric with allocate-segment: the caller (today the
    hostedcluster-setup chart's PostDelete hook, later a deprovision-cluster
    workflow) knows the cluster it just tore down, never the CIDR. The segment
    is looked up in the Segments Manager. `type` scopes the lookup — a cluster
    holds at most one segment per type — and defaults to HC, the only type
    allocate-segment allocates; anything else is rejected up front with
    UnsupportedSegmentType.
    """

    cluster: str = Field(min_length=1)
    type: SegmentType = SegmentType.HC


class ReleaseSegmentRunArgs(BaseModel):
    """The workflow's single argument (same single-model rule as
    InitializeSegmentRunArgs)."""

    input: ReleaseSegmentInput


class ReleaseSegmentProgress(BaseModel):
    """Returned by the workflow's `progress` query (surfaced by the status API)."""

    phase: str


class ReleaseSegmentResult(BaseModel):
    """What the run did.

    `released=False` with segment/vlan_id/site None means the Segments
    Manager held NO allocation of this type for the cluster — already
    released, or never allocated. That is a completed no-op, not a failure, so
    a late or repeated trigger stays green.

    `dhcp_scope_removed=True` means the safety net fired: the scope was still
    there when the run looked, and the run deleted it. Normally False — the
    Argo CD cascade (Application -> Request CR -> provider-http DELETE) has
    already removed it by the time the run starts.

    `temporal_grpc_whitelist` says what the removal of the segment from the
    temporal-grpc Route's `ipWhitelist` did (usually `present=False,
    changed=False`: the cluster never asked for it). None when nothing was
    allocated, or for a run recorded before the step existed."""

    cluster: str
    type: SegmentType
    released: bool
    segment: str | None
    vlan_id: int | None
    site: str | None
    dhcp_scope_removed: bool
    temporal_grpc_whitelist: TemporalGrpcWhitelistChange | None = None


class ClusterAllocationLookupRequest(BaseModel):
    """Input to find_cluster_allocation: whose allocation, of which type."""

    cluster: str = Field(min_length=1)
    type: SegmentType


class ClusterAllocationLookup(BaseModel):
    """The Segments Manager's allocation for one (cluster, type), if any.
    `found=False` (entry None) is a normal answer — nothing to release — never
    an error."""

    found: bool
    entry: SegmentEntry | None = None


class DhcpScopeState(BaseModel):
    """A read-only observation of the DHCP scope API: does a scope exist for
    this network, and with which exclusions? `found=False` (a 404) is a normal
    answer, never an error.

    Release-segment reads only `found`. The exclusions are kept because they
    are what a scope check compares against what was written to git — the
    shape a future create-cluster convergence check needs (CLAUDE.md §4)."""

    found: bool
    exclusions: list[DhcpExclusion] = Field(default_factory=list)


# --- allocate-pflex-segment -------------------------------------------------
# The domain's fourth workflow: a cluster's PowerFlex storage networks. Given
# the csi folder the `block` sig added for a cluster, it allocates the
# cluster's layer 2 segments on the storage array csi.yaml points at and
# writes `nncp-pf/values.yaml` for the same cluster in the `redbull` sig — and,
# for a hosted cluster, an empty `nmstate/values.yaml` beside it when missing.
# Models carrying "Layer2" are the Segments Manager's own shapes (its word for
# a storage array's networks) and take the vendor as a value; the Csi* and
# Nncp* ones cross to the cluster-lifecycle limb, which holds the day2 token.


class Day2ClusterLocation(BaseModel):
    """Where a cluster's operator folders sit in a day2 sig, as typed parts
    (shared/day2_paths.py builds every path from them).

    `mce` and `cluster_folder` are day2 FOLDER names, verbatim. `kind` is
    `hosted` (a hosted cluster's own folder under the MCE's) or `mce` (the
    MCE's `in-cluster` folder, `cluster_folder` None).
    """

    site: str = Field(min_length=1)
    env: str = Field(min_length=1)
    kind: str = Field(min_length=1)
    mce: str = Field(min_length=1)
    cluster_folder: str | None = None


class AllocatePflexSegmentInput(Day2ClusterLocation):
    """Input to AllocatePflexSegmentWorkflow: the csi folder, already parsed.

    The router parses the request's `csi_path` ONCE (shared/day2_paths.py) and
    the run carries the parts, never parsing a path again on replay.
    `cluster` is the name the Segments Manager knows the cluster by: the
    folder name without `ocp4-` (the hosted cluster's, or the MCE's for
    `kind` mce). `branch` is the branch of the block sig the csi folder is
    read from: block's main cannot be pushed to, so its pipeline runs on a
    feature branch.
    """

    cluster: str = Field(min_length=1)
    branch: str = Field(min_length=1)


class AllocatePflexSegmentRunArgs(BaseModel):
    """The workflow's single argument (same single-model rule as
    InitializeSegmentRunArgs)."""

    input: AllocatePflexSegmentInput


class AllocatePflexSegmentProgress(BaseModel):
    """Returned by the workflow's `progress` query (surfaced by the status
    API). `storage_name` is set once csi.yaml has been read."""

    phase: str
    cluster: str | None = None
    storage_name: str | None = None


class Layer2Segment(BaseModel):
    """One VLAN and the subnet carried on it, as the Segments Manager pairs
    them: a /16 for an array's network, a /24 for a cluster's share of it."""

    vlan_id: int
    segment: str = Field(min_length=1)  # CIDR


class Layer2Array(BaseModel):
    """A storage array as the Segments Manager lists it
    (GET /api/layer2-segments). `networks` keep the array's own order, which
    is the order a cluster's segments come back in. `free` is the number of
    cluster slots left (None from a Segments Manager that does not report it)."""

    storage_name: str = Field(min_length=1)
    vendor: str
    site: str
    networks: list[Layer2Segment] = Field(default_factory=list)
    free: int | None = None


class Layer2AllocationRequest(BaseModel):
    """Input to allocate_layer2_segments: attach `cluster` to the array.
    Scoped like the Segments Manager's idempotency, (storage_name, cluster),
    so a Temporal retry gets the first attempt's segments back. `site` and
    `vendor` must be the array's own."""

    cluster: str = Field(min_length=1)
    site: str = Field(min_length=1)
    vendor: str = Field(min_length=1)
    storage_name: str = Field(min_length=1)


class Layer2Allocation(BaseModel):
    """A cluster's share of one array: one /24 per network of the array, on
    that network's VLAN, in the array's network order."""

    storage_name: str = Field(min_length=1)
    vendor: str
    site: str
    cluster: str
    segments: list[Layer2Segment] = Field(default_factory=list)


class Layer2AllocationLookupRequest(BaseModel):
    """Input to find_layer2_allocation: whose attachment, of which vendor."""

    cluster: str = Field(min_length=1)
    vendor: str = Field(min_length=1)


class Layer2AllocationLookup(BaseModel):
    """EVERY array of the vendor the Segments Manager lists the cluster on,
    with the cluster's segments there. The workflow requires exactly one, the
    one it asked for: an empty list and two arrays are both answers it must
    see, never errors of the read."""

    allocations: list[Layer2Allocation] = Field(default_factory=list)


class CsiFolderRequest(Day2ClusterLocation):
    """Input to read_csi_folder: which cluster's csi folder, on which branch
    of the block sig."""

    branch: str = Field(min_length=1)


class CsiFolder(BaseModel):
    """What the csi folder says: the storage array's name, taken from
    csi.yaml's `extraValuesFile` (`values-<storage-name>.yaml`), with the file
    and the commit it was read at."""

    path: str
    branch: str
    revision: str
    extra_values_file: str
    storage_name: str = Field(min_length=1)


class NncpTargetRequest(Day2ClusterLocation):
    """Input to inspect_nncp_target: the cluster whose folder must exist in
    the redbull sig."""


class NncpTarget(BaseModel):
    """The redbull sig as it stands for the cluster, read at `revision` of
    its default branch. `deploy_config` is the first deploy config for
    nncp-pf day2 would find for this cluster (None: its Application has no
    chart to render yet, which the run reports as a warning, not a failure)."""

    branch: str
    revision: str
    registering_folder: str
    values_path: str
    values_exists: bool
    deploy_config: str | None = None
    deploy_config_candidates: list[str] = Field(default_factory=list)


class NncpSegment(BaseModel):
    """One storage network as nncp-pf's values.yaml records it: `id` is the
    VLAN, `ip` the cluster's /24 there WITHOUT its fourth octet (`10.1.2`):
    the chart appends each node's own."""

    id: int
    ip: str = Field(min_length=1)


class NncpValuesRequest(Day2ClusterLocation):
    """Input to publish_nncp_values: the values the file must record.
    `cluster_seg` is the cluster's layer 3 /24 without its fourth octet.
    `cluster` and `storage_name` are for the commit message only."""

    cluster: str = Field(min_length=1)
    storage_name: str = Field(min_length=1)
    cluster_seg: str = Field(min_length=1)
    segments: list[NncpSegment] = Field(min_length=1)


class NncpValuesPublication(BaseModel):
    """The file as it now stands on the redbull sig's default branch.
    `changed=True`: something was pushed, in ONE commit — nncp-pf's file,
    nmstate's, or both. `changed=False` (commit_sha None): nothing was.
    `nmstate_path` is the nmstate values file THIS push wrote, None when it
    wrote none; the limb always emits the key, so its ABSENCE means a limb
    predating nmstate (the workflow gates on `model_fields_set`, §5)."""

    path: str
    branch: str
    changed: bool
    commit_sha: str | None = None
    nmstate_path: str | None = None


class AllocatedPflexSegment(BaseModel):
    """One of the cluster's storage networks: the Segments Manager's pair,
    and the `ip` written to values.yaml for it."""

    vlan_id: int
    segment: str
    ip: str


class AllocatePflexSegmentResult(BaseModel):
    """What the run did, for the pipeline that started it.

    `cluster_segment` is the cluster's layer 3 /24 and `cluster_seg` its
    first three octets as written; `segments` the four storage networks in
    the array's order. `changed=False` means git already recorded exactly
    this (a re-run): nothing was pushed and `commit_sha` is None.
    `warnings` are things a person should look at that do not make the run
    wrong, e.g. no deploy config for nncp-pf in the redbull sig yet.

    `nmstate_path`: the empty nmstate values file this run pushed — a hosted
    cluster's, only when it was missing (None: nothing pushed for it).
    """

    cluster: str
    kind: str
    site: str
    env: str
    mce: str
    vendor: str
    storage_name: str
    cluster_segment: str
    cluster_seg: str
    segments: list[AllocatedPflexSegment]
    csi_path: str
    csi_branch: str
    csi_revision: str
    values_path: str
    values_branch: str
    changed: bool
    commit_sha: str | None = None
    warnings: list[str] = Field(default_factory=list)
    nmstate_path: str | None = None


# --- release-pflex-segment --------------------------------------------------
# The domain's fifth workflow, allocate-pflex-segment's undo: once the `block`
# sig's branch has deleted the cluster's whole `csi/` folder, it deletes the
# cluster's `nncp-pf/` folder (and a hosted cluster's `nmstate/`) in the
# `redbull` sig and releases the cluster from its PowerFlex array. Takes the
# same request as allocate, parsed into the same parts.


class ReleasePflexSegmentInput(Day2ClusterLocation):
    """Input to ReleasePflexSegmentWorkflow: the csi folder the branch removed, already parsed.

    The same parts as AllocatePflexSegmentInput: `cluster` is the day2 folder
    name without `ocp4-` (the hosted cluster's, or the MCE's for `kind` mce);
    `branch` is the block sig branch that deleted the csi folder.
    """

    cluster: str = Field(min_length=1)
    branch: str = Field(min_length=1)


class ReleasePflexSegmentRunArgs(BaseModel):
    """The workflow's single argument (same single-model rule as
    InitializeSegmentRunArgs)."""

    input: ReleasePflexSegmentInput


class ReleasePflexSegmentProgress(BaseModel):
    """Returned by the workflow's `progress` query. `storage_name` is set once
    the Segments Manager has said which array the cluster is on."""

    phase: str
    cluster: str | None = None
    storage_name: str | None = None


class CsiRemovalRequest(Day2ClusterLocation):
    """Input to inspect_csi_removal: which cluster's csi folder must be gone,
    on which branch of the block sig."""

    branch: str = Field(min_length=1)


class CsiRemoval(BaseModel):
    """The block sig as release-pflex-segment needs it: the csi folder is gone
    from `branch` (at `revision`), and what csi.yaml on the sig's DEFAULT
    branch (at `default_revision`) still says. `storage_name` is the array that
    file names, None when the default branch has no csi.yaml for the cluster
    (the merge already happened, or it was never there)."""

    path: str
    branch: str
    revision: str
    default_branch: str
    default_revision: str
    csi_file: str
    extra_values_file: str | None = None
    storage_name: str | None = None


class NncpRemovalRequest(Day2ClusterLocation):
    """Input to remove_nncp_folders. `cluster` and `storage_name` are for the
    commit message only (`storage_name` None: the cluster is on no array)."""

    cluster: str = Field(min_length=1)
    storage_name: str | None = None


class NncpRemoval(BaseModel):
    """The redbull sig's default branch after the removal.

    `folders` are the ones this run deletes for the cluster, whether or not
    they were there; `removed` every FILE the push deleted (empty when nothing
    was there: `changed=False`, `commit_sha` None). `cluster_folder_emptied`:
    the folder that registers the cluster (a hosted cluster's own, an MCE's
    MCE folder) holds nothing more once they are gone, so git drops it — the
    cluster is then no longer registered in the sig."""

    branch: str
    folders: list[str] = Field(default_factory=list)
    removed: list[str] = Field(default_factory=list)
    changed: bool
    commit_sha: str | None = None
    cluster_folder_emptied: bool = False


class Layer2ReleaseRequest(BaseModel):
    """Input to release_layer2_segments: detach `cluster` (its Segments
    Manager name, with `ocp4-`) from the array."""

    cluster: str = Field(min_length=1)
    storage_name: str = Field(min_length=1)


class ReleasePflexSegmentResult(BaseModel):
    """What the run did, for the pipeline that started it.

    `released=True`: the cluster WAS on `storage_name` and is on no PowerFlex
    array any more; `segments` are the /24s that were freed (each VLAN and
    subnet). `released=False`: the Segments Manager listed the cluster on no
    array (`storage_name` None) — already released, or never attached.
    `changed`: this run pushed the removal of `removed_paths` to the redbull
    sig's `values_branch` (`commit_sha`); False when nothing was there.
    `csi_storage_name` is the array csi.yaml on the block sig's default branch
    names (None: no csi.yaml there). `warnings` are things a person should look
    at that do not make the run wrong.
    """

    cluster: str
    kind: str
    site: str
    env: str
    mce: str
    vendor: str
    released: bool
    storage_name: str | None = None
    segments: list[Layer2Segment] = Field(default_factory=list)
    csi_path: str
    csi_branch: str
    csi_revision: str
    csi_storage_name: str | None = None
    values_branch: str
    changed: bool
    commit_sha: str | None = None
    removed_paths: list[str] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)
