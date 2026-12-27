"""Segment-lifecycle activity signatures — the typed contract, no implementations.

The real implementations live in activities/segment_lifecycle/activities.py and are
registered against these names on the segment-lifecycle activity queue. Workflows
import THESE for type-checked activity references.
"""

from __future__ import annotations

from temporalio import activity

from shared.models.segment_lifecycle import (
    ClusterAllocationLookup,
    ClusterAllocationLookupRequest,
    DhcpScopeState,
    InitializeSegmentInput,
    Layer2Allocation,
    Layer2AllocationLookup,
    Layer2AllocationLookupRequest,
    Layer2AllocationRequest,
    Layer2Array,
    Layer2ReleaseRequest,
    SegmentAllocation,
    SegmentAllocationRequest,
    SegmentEntry,
)


@activity.defn
async def create_segment(rules_input: InitializeSegmentInput) -> None:
    """Create the segment in the Segments Manager (POST /api/segments).

    The whole of initialize-segment, and the reason that workflow exists: the
    segment is created here, Available immediately and with no type (the type
    is stamped on at allocation), with the creation recorded in a durable
    Temporal run instead of a caller's fire-and-forget call.

    Idempotent by check-after-conflict: a create rejected because the CIDR
    already exists is looked up and, if the stored segment matches this
    definition, treated as success — which covers both a Temporal retry of an
    accepted-but-unacknowledged POST and an operator re-running the workflow
    for a segment that already exists.

    Raises SegmentValidationError (definition rejected) or SegmentConflictError
    (CIDR exists with different attributes) — both deterministic, marked
    non-retryable by the workflow so a bad input fails fast instead of
    retrying forever.
    """
    ...


# --- allocate-segment -------------------------------------------------------


@activity.defn
async def get_valid_sites() -> list[str]:
    """Return the Segments Manager's configured site list (GET /api/sites).

    The workflow cross-checks the site it was given (provision-cluster reads
    it from the day1 folder the cluster file goes in) against this list, so a
    folder or spelling mismatch fails loudly as UnknownSite before anything is
    allocated.
    """
    ...


@activity.defn
async def allocate_segment(request: SegmentAllocationRequest) -> SegmentAllocation:
    """Reserve a segment in the Segments Manager (POST /api/segments/allocate).

    Any Available segment at the site qualifies; the manager stamps
    request.type onto the one it reserves. Idempotent server-side per
    (cluster, site, type): a repeat call — a
    Temporal retry, or a re-run — returns the existing allocation rather than
    reserving a second segment. Raises SegmentPoolExhaustedError (503, no
    Available segment at the site) or SegmentValidationError
    (400/422, e.g. a bad cluster name) — both non-retryable.
    """
    ...


@activity.defn
async def get_segment(segment: str) -> SegmentEntry:
    """Read one segment back from the Segments Manager
    (GET /api/segments/by-segment) — the verification step's read-back, used
    by allocate-segment after allocating and by release-segment before and
    after releasing.

    Raises SegmentNotFoundError on 404 (the segment the manager just reported
    is gone — deterministic, non-retryable). Read-only, so trivially
    idempotent.
    """
    ...


# --- shared with the server-lifecycle domain --------------------------------


@activity.defn
async def get_inventory_segment(mce_cluster: str) -> SegmentEntry:
    """Find the INVENTORY segment allocated to one MCE cluster (GET /api/segments).

    Lives in THIS domain, not server-lifecycle, because it reads the Segments
    Manager — whose base URL and token already sit on the segment-lifecycle
    limb. add-server-to-mce calls it across domains with
    task_queue=SEGMENT_LIFECYCLE_ACTIVITY_QUEUE rather than a second
    deployment holding a copy of that credential.

    Each MCE owns ONE inventory network, so its VLAN is a property of the
    cluster — not of the server being installed, and not of the caller's
    request. The cluster NAME is therefore the whole lookup. (It briefly took a
    BMC protocol class as well, while INVENTORY was split into
    INVENTORY_REDFISH and INVENTORY_IPMI; that split is reverted on both sides.)

    The Segments Manager's list endpoint filters by `type` but has no
    `cluster_name` parameter (verified against its OpenAPI: site, status, type,
    fresh), so the cluster match is made client-side over the returned list.
    The type is re-checked there too — a filter the server ignores must not
    silently yield some other cluster's segment. Exactly one match is required.

    Raises InventorySegmentNotFoundError when the MCE has no INVENTORY segment
    and AmbiguousInventorySegmentError when several do; both deterministic and
    non-retryable.
    """
    ...


# --- release-segment --------------------------------------------------------


@activity.defn
async def find_cluster_allocation(
    request: ClusterAllocationLookupRequest,
) -> ClusterAllocationLookup:
    """Find the segment the Segments Manager holds for (request.cluster,
    request.type) — GET /api/segments?status=Allocated&type=<T>&fresh=true,
    matched on the EXACT cluster_name here.

    The Segments Manager has no cluster filter on that route (a
    `cluster_name` query parameter is silently ignored and returns every
    segment), and its search is a substring match, so the exact match has to
    be ours. Observe-only and idempotent: no allocation is found=False, a
    normal answer. More than one raises AmbiguousAllocationError
    (non-retryable).
    """
    ...


@activity.defn
async def release_segment(segment: str) -> None:
    """Release the segment (POST /api/segments/release {"segment": <CIDR>}):
    status back to Available, cluster_name and type cleared.

    Idempotent server-side: an already-Available segment answers 200 "already
    released". The Segments Manager does NOT check who holds the segment, so
    the workflow re-reads its owner first. Raises SegmentNotFoundError (404)
    or SegmentValidationError (400/422) — both non-retryable; a 500 (a lost
    release race) is retried and lands on "already released".
    """
    ...


@activity.defn
async def get_dhcp_scope(network: str) -> DhcpScopeState:
    """Observe the DHCP scope for a network address (GET
    /api/v1/scopes/{network}, anonymous; `network` is the mask-stripped
    address, e.g. 10.20.90.0).

    404 is NOT an error — it returns found=False. Raises
    DhcpScopeInvalidError (400, non-retryable); any outage is the retryable
    DhcpApiError. Read-only, so trivially idempotent.
    """
    ...


@activity.defn
async def delete_dhcp_scope(network: str) -> None:
    """Delete the DHCP scope for a network address (DELETE
    /api/v1/scopes/{network}, bearer DHCP_API_TOKEN).

    Idempotent server-side: the API answers 204 whether or not the scope
    existed. Raises DhcpApiAuthError (401/403) or DhcpScopeInvalidError (400)
    — both non-retryable; any outage is the retryable DhcpApiError. The
    workflow verifies the deletion with get_dhcp_scope afterwards.
    """
    ...


# --- allocate-pflex-segment -------------------------------------------------
# The Segments Manager's LAYER 2 routes: storage arrays and the clusters
# attached to them. The vendor is a value of each request (PowerFlex is the
# only one today), so these three serve the next vendor unchanged.


@activity.defn
async def get_layer2_array(storage_name: str) -> Layer2Array:
    """The storage array of that name, as the Segments Manager lists it
    (GET /api/layer2-segments?storage_name=<name>, public), matched on the
    exact name here.

    Through the LIST route on purpose: an empty list is "no such array", while
    a 404 there can only mean a Segments Manager without the layer 2 routes —
    the by-name route answers 404 for both. Observe-only, so trivially
    idempotent. Raises Layer2ArrayNotFoundError (no array of that name;
    deterministic, non-retryable). A 404, any other status, an outage or an
    answer that is not an array list is the retryable SegmentsManagerError.
    """
    ...


@activity.defn
async def allocate_layer2_segments(request: Layer2AllocationRequest) -> Layer2Allocation:
    """Attach the cluster to the storage array and return its segments: one
    /24 per network of the array, on that network's VLAN, in the array's order
    (POST /api/layer2-segments/allocate, bearer SEGMENTS_MANAGER_API_TOKEN).

    Idempotent SERVER-side per (storage_name, cluster): a repeat returns the
    segments the first call carved. A status the Segments Manager uses for two
    things is told apart by a follow-up READ, never by its message text:
      * 409 — the cluster is listed on ANOTHER array of the vendor:
        Layer2ClusterOnAnotherArrayError; otherwise a concurrent allocation,
        retried;
      * 503 — the array reads `free == 0`: Layer2ArrayFullError; otherwise
        its database is unreachable, retried;
      * 404 — the list has no array of the name: Layer2ArrayNotFoundError;
        the list is a 404 too (no layer 2 routes): retried.
    Also raises Layer2AllocationRejectedError (400/422: a site, cluster or
    storage name it refuses, or an array of another site or vendor) and
    SegmentsManagerAuthError (401/403). All of those deterministic,
    non-retryable; everything else — and an answer for another cluster or
    array than asked — is the retryable SegmentsManagerError.
    """
    ...


@activity.defn
async def find_layer2_allocation(request: Layer2AllocationLookupRequest) -> Layer2AllocationLookup:
    """EVERY array of the vendor the Segments Manager lists the cluster on,
    with the cluster's segments there
    (GET /api/layer2-segments?cluster_name=<c>&vendor=<v>, public).

    The route returns whole arrays, so the cluster is picked out of each
    array's `clusters` by its EXACT name here, and the vendor re-checked — a
    filter the server ignored must not yield another cluster's segments. No
    array holding the cluster is an EMPTY list, a normal answer: the workflow
    decides what the count means. Observe-only. Any failure is the retryable
    SegmentsManagerError.
    """
    ...


# --- release-pflex-segment --------------------------------------------------
# allocate-pflex-segment's undo. It reads the cluster's arrays through
# find_layer2_allocation above (before, to know which array, and after, to
# verify), and detaches it with the one call below.


@activity.defn
async def release_layer2_segments(request: Layer2ReleaseRequest) -> None:
    """Detach the cluster from the storage array; its /24s become free again
    (POST /api/layer2-segments/release, bearer SEGMENTS_MANAGER_API_TOKEN).

    Idempotent SERVER-side: a cluster that is not attached is a 200 too. The
    two 200 answers differ only in their message text, which is never read —
    the workflow tells "released" from "was not attached" by
    find_layer2_allocation before and after. A 404 is told apart by a
    follow-up READ: the list has no array of the name, Layer2ArrayNotFoundError;
    otherwise retried. Also raises Layer2ReleaseRejectedError (400/422) and
    SegmentsManagerAuthError (401/403), both deterministic, non-retryable;
    everything else is the retryable SegmentsManagerError.
    """
    ...
