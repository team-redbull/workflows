"""The Segments Manager's LAYER 2 routes — storage arrays and the clusters attached to them.

One technology (httpx against the Segments Manager), taking its endpoint and
token as PARAMETERS rather than reading settings, like dhcp_api.py: tests drive
it with respx against any base URL, and the @activity.defn wrappers in
activities.py own the settings and the logging.

A storage ARRAY (`storage_name`, a vendor, a site) exposes its vendor's
networks — PowerFlex: four VLAN + /16 pairs. A cluster ATTACHED to it gets one
/24 out of each network, on that network's VLAN, at the same offset in all of
them. Three calls are the whole surface:

  * GET  /api/layer2-segments?storage_name=<name>            — public. The LIST
    route on purpose: an empty list is "no such array", where the by-name
    route's 404 could also be a Segments Manager without layer 2 routes.
  * POST /api/layer2-segments/allocate                       — Bearer token.
    Idempotent server-side per (storage_name, cluster_name).
  * GET  /api/layer2-segments?cluster_name=<c>&vendor=<v>    — public. Returns
    WHOLE arrays; the cluster is picked out of each one's `clusters` here.
  * POST /api/layer2-segments/release                        — Bearer token.
    release-pflex-segment's. Idempotent server-side: a cluster that is not
    attached is a 200 as well, and the two 200s differ only in message text,
    which is never read — the workflow reads the arrays before and after.

The allocation answers three statuses that each mean two things, one permanent
and one transient. They are told apart by a follow-up READ, never by the
message text (which the Segments Manager is free to reword):

  409  the cluster is listed on ANOTHER array of the vendor  -> permanent
       no other array lists it (a concurrent allocation)     -> retried
  503  the array reads `free == 0`                           -> permanent
       it reports a free slot (its database is unreachable)  -> retried
  404  the list has no array of that name                    -> permanent
       the list is a 404 too (no layer 2 routes deployed)    -> retried

The release's 404 is told apart the same way: the list has no array of that
name -> permanent; the array is listed -> retried.

A follow-up read that itself fails is the retryable SegmentsManagerError: the
next attempt asks again.
"""

from __future__ import annotations

from typing import Any, NoReturn

import httpx

from shared.exceptions import (
    Layer2AllocationRejectedError,
    Layer2ArrayFullError,
    Layer2ArrayNotFoundError,
    Layer2ClusterOnAnotherArrayError,
    Layer2ReleaseRejectedError,
    SegmentsManagerAuthError,
    SegmentsManagerError,
)
from shared.models.segment_lifecycle import (
    Layer2Allocation,
    Layer2AllocationLookup,
    Layer2AllocationRequest,
    Layer2Array,
    Layer2ReleaseRequest,
    Layer2Segment,
)

# One attempt of the allocation is at most TWO calls (the POST and its
# follow-up read), so each gets a budget that lets both end inside the
# workflow's 90s start_to_close_timeout — the shortcuts client's rule.
_HTTP_TIMEOUT = httpx.Timeout(20.0)

# See activities.py's _TLS_VERIFY: the airgapped internal CA is not in this
# image's trust store, and with unbounded retries a handshake failure would
# retry forever.
_TLS_VERIFY = False

_ARRAYS_PATH = "/api/layer2-segments"
_ALLOCATE_PATH = "/api/layer2-segments/allocate"
_RELEASE_PATH = "/api/layer2-segments/release"

# The most of an answer's text an error carries (history records it verbatim).
_MAX_DETAIL_CHARS = 500


def _bounded(text: str) -> str:
    """The start of `text` an operator reads, saying how much was cut."""
    if len(text) <= _MAX_DETAIL_CHARS:
        return text
    return f"{text[:_MAX_DETAIL_CHARS]}… ({len(text) - _MAX_DETAIL_CHARS} more characters cut)"


def _client(base_url: str) -> httpx.AsyncClient:
    """A fresh, per-invocation client — created inside each call."""
    return httpx.AsyncClient(base_url=base_url, timeout=_HTTP_TIMEOUT, verify=_TLS_VERIFY)


def _detail(resp: httpx.Response) -> str:
    """The Segments Manager's own words (`{"detail": ...}`), else the raw body; bounded."""
    try:
        body = resp.json()
    except ValueError:
        return _bounded(resp.text)
    detail = body.get("detail") if isinstance(body, dict) else None
    return _bounded(detail if isinstance(detail, str) and detail else resp.text)


def _unexpected(action: str, resp: httpx.Response) -> NoReturn:
    """A status no rule above names: a credentials problem is permanent, the rest is retried."""
    if resp.status_code in (401, 403):
        raise SegmentsManagerAuthError(
            f"{action} unauthorized ({resp.status_code}): check SEGMENTS_MANAGER_API_TOKEN"
        )
    raise SegmentsManagerError(f"{action} failed: {resp.status_code} {_detail(resp)}")


async def _list_arrays(client: httpx.AsyncClient, action: str, params: dict[str, str]) -> list[dict[str, Any]]:
    """The arrays the list route answers with for `params`. Anything but a 200
    carrying a list of objects is the retryable SegmentsManagerError — a 404
    included: the route exists on every Segments Manager that has layer 2."""
    try:
        resp = await client.get(_ARRAYS_PATH, params=params)
    except httpx.HTTPError as exc:
        raise SegmentsManagerError(f"{action} failed: {_bounded(str(exc))}") from exc
    if resp.status_code == 404:
        raise SegmentsManagerError(
            f"{action} failed: GET {_ARRAYS_PATH} answered 404 — this Segments Manager has no "
            f"layer 2 routes (deploy the version that has them): {_detail(resp)}"
        )
    if resp.status_code != 200:
        _unexpected(action, resp)
    try:
        body = resp.json()
    except ValueError:
        body = None
    if not isinstance(body, list) or not all(isinstance(row, dict) for row in body):
        raise SegmentsManagerError(f"{action}: GET {_ARRAYS_PATH} returned no array list: {_bounded(resp.text)}")
    return body


def _segments(rows: Any, what: str) -> list[Layer2Segment]:
    """VLAN + subnet pairs, in the order given. Raises ValueError for anything else."""
    if not isinstance(rows, list):
        raise ValueError(f"{what} is not a list")
    pairs = []
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError(f"{what} holds something that is not a VLAN/segment pair")
        vlan_id, segment = row.get("vlan_id"), row.get("segment")
        if isinstance(vlan_id, bool) or not isinstance(vlan_id, int) or not isinstance(segment, str) or not segment:
            raise ValueError(f"{what} holds a pair without an integer vlan_id and a segment")
        pairs.append(Layer2Segment(vlan_id=vlan_id, segment=segment))
    return pairs


def _array(row: dict[str, Any]) -> Layer2Array:
    """One row of the list as a Layer2Array. Raises ValueError for a row that is not one."""
    storage_name, vendor, site = row.get("storage_name"), row.get("vendor"), row.get("site")
    if not all(isinstance(value, str) and value for value in (storage_name, vendor, site)):
        raise ValueError("an array without a storage_name, vendor and site")
    free = row.get("free")
    return Layer2Array(
        storage_name=storage_name, vendor=vendor, site=site,
        networks=_segments(row.get("networks"), f"array {storage_name!r}'s networks"),
        free=free if isinstance(free, int) and not isinstance(free, bool) else None,
    )


def _named(rows: list[dict[str, Any]], storage_name: str) -> dict[str, Any] | None:
    """The row whose storage_name is EXACTLY the one asked for (a filter the server
    ignored must not hand back some other array)."""
    return next((row for row in rows if row.get("storage_name") == storage_name), None)


def _holding(rows: list[dict[str, Any]], cluster: str, vendor: str) -> list[tuple[dict[str, Any], dict[str, Any]]]:
    """(array, the cluster's entry in it) for every array of the vendor that lists the cluster by its exact name."""
    held = []
    for row in rows:
        if row.get("vendor") != vendor:
            continue
        clusters = row.get("clusters")
        for entry in clusters if isinstance(clusters, list) else []:
            if isinstance(entry, dict) and entry.get("cluster_name") == cluster:
                held.append((row, entry))
                break
    return held


async def fetch_array(base_url: str, storage_name: str) -> Layer2Array:
    """The storage array of that name; Layer2ArrayNotFoundError when the list has none."""
    action = f"Storage array lookup for {storage_name!r}"
    async with _client(base_url) as client:
        rows = await _list_arrays(client, action, {"storage_name": storage_name})
    row = _named(rows, storage_name)
    if row is None:
        raise Layer2ArrayNotFoundError(
            f"The Segments Manager has no storage array named {storage_name!r} — create it there first "
            f"(POST {_ARRAYS_PATH}), or csi.yaml's extraValuesFile names the wrong array"
        )
    try:
        return _array(row)
    except ValueError as exc:
        raise SegmentsManagerError(f"{action}: invalid array in the answer: {_bounded(str(exc))}") from exc


async def find_allocations(base_url: str, cluster: str, vendor: str) -> Layer2AllocationLookup:
    """Every array of the vendor that lists the cluster, with the cluster's segments there."""
    action = f"Layer 2 allocation lookup for cluster {cluster!r}"
    async with _client(base_url) as client:
        rows = await _list_arrays(client, action, {"cluster_name": cluster, "vendor": vendor})
    allocations = []
    try:
        for row, entry in _holding(rows, cluster, vendor):
            array = _array(row)
            allocations.append(Layer2Allocation(
                storage_name=array.storage_name, vendor=array.vendor, site=array.site, cluster=cluster,
                segments=_segments(entry.get("segments"), f"cluster {cluster!r}'s segments on {array.storage_name!r}"),
            ))
    except ValueError as exc:
        raise SegmentsManagerError(f"{action}: invalid array in the answer: {_bounded(str(exc))}") from exc
    return Layer2AllocationLookup(allocations=allocations)


async def allocate(base_url: str, token: str, request: Layer2AllocationRequest) -> Layer2Allocation:
    """Attach the cluster to the array and return its segments (the module docstring has the classification)."""
    action = f"Layer 2 allocation of {request.cluster!r} on storage array {request.storage_name!r}"
    async with _client(base_url) as client:
        try:
            resp = await client.post(
                _ALLOCATE_PATH,
                json={
                    "cluster_name": request.cluster,
                    "site": request.site,
                    "vendor": request.vendor,
                    "storage_name": request.storage_name,
                },
                headers={"Authorization": f"Bearer {token}"},
            )
        except httpx.HTTPError as exc:
            raise SegmentsManagerError(f"{action} failed: {_bounded(str(exc))}") from exc
        if resp.status_code == 200:
            return _allocation(action, resp, request)
        if resp.status_code in (400, 422):
            raise Layer2AllocationRejectedError(f"{action} rejected ({resp.status_code}): {_detail(resp)}")
        if resp.status_code == 404:
            rows = await _list_arrays(client, action, {"storage_name": request.storage_name})
            if _named(rows, request.storage_name) is None:
                raise Layer2ArrayNotFoundError(
                    f"{action}: the Segments Manager has no storage array named {request.storage_name!r} — "
                    f"create it there first (POST {_ARRAYS_PATH}), or csi.yaml's extraValuesFile names the wrong array"
                )
            raise SegmentsManagerError(
                f"{action} answered 404 though the array is listed; asking again: {_detail(resp)}"
            )
        if resp.status_code == 409:
            rows = await _list_arrays(client, action, {"cluster_name": request.cluster, "vendor": request.vendor})
            others = sorted(
                str(row.get("storage_name")) for row, _ in _holding(rows, request.cluster, request.vendor)
                if row.get("storage_name") != request.storage_name
            )
            if others:
                raise Layer2ClusterOnAnotherArrayError(
                    f"{action}: the cluster is already attached to {request.vendor} array "
                    f"{', '.join(repr(name) for name in others)} — a cluster is on one {request.vendor} array only; "
                    "release it there first, or csi.yaml's extraValuesFile names the wrong array"
                )
            raise SegmentsManagerError(
                f"{action} answered 409 and no other array lists the cluster (a concurrent allocation); "
                f"asking again: {_detail(resp)}"
            )
        if resp.status_code == 503:
            rows = await _list_arrays(client, action, {"storage_name": request.storage_name})
            row = _named(rows, request.storage_name)
            free = row.get("free") if row is not None else None
            if isinstance(free, int) and not isinstance(free, bool) and free <= 0:
                raise Layer2ArrayFullError(
                    f"{action}: the array has no free cluster slot (capacity {row.get('capacity')!r}) — "
                    "release a cluster from it in the Segments Manager, or use another array"
                )
            raise SegmentsManagerError(f"{action} answered 503 while the array reports room; asking again: {_detail(resp)}")
        _unexpected(action, resp)


def _allocation(action: str, resp: httpx.Response, request: Layer2AllocationRequest) -> Layer2Allocation:
    """The 200 answer as a Layer2Allocation — for the cluster and the array asked for, or retried."""
    try:
        body = resp.json()
        if not isinstance(body, dict):
            raise ValueError("the answer is not an object")
        segments = _segments(body.get("segments"), "the answer's segments")
        answered = (body.get("cluster_name"), body.get("storage_name"))
        vendor, site = body.get("vendor"), body.get("site")
        if not isinstance(vendor, str) or not isinstance(site, str):
            raise ValueError("the answer names no vendor and site")
    except ValueError as exc:
        raise SegmentsManagerError(f"{action}: invalid answer: {_bounded(str(exc))}") from exc
    if answered != (request.cluster, request.storage_name):
        raise SegmentsManagerError(
            f"{action}: the answer is for cluster {_bounded(repr(answered[0]))} on array "
            f"{_bounded(repr(answered[1]))}, not the ones asked for"
        )
    return Layer2Allocation(
        storage_name=request.storage_name, vendor=vendor, site=site, cluster=request.cluster, segments=segments,
    )


async def release(base_url: str, token: str, request: Layer2ReleaseRequest) -> None:
    """Detach the cluster from the array. Any 200 is success — whether the
    cluster was attached is the caller's to read, never this answer's text."""
    action = f"Layer 2 release of {request.cluster!r} from storage array {request.storage_name!r}"
    async with _client(base_url) as client:
        try:
            resp = await client.post(
                _RELEASE_PATH,
                json={"storage_name": request.storage_name, "cluster_name": request.cluster},
                headers={"Authorization": f"Bearer {token}"},
            )
        except httpx.HTTPError as exc:
            raise SegmentsManagerError(f"{action} failed: {_bounded(str(exc))}") from exc
        if resp.status_code == 200:
            return
        if resp.status_code in (400, 422):
            raise Layer2ReleaseRejectedError(f"{action} rejected ({resp.status_code}): {_detail(resp)}")
        if resp.status_code == 404:
            rows = await _list_arrays(client, action, {"storage_name": request.storage_name})
            if _named(rows, request.storage_name) is None:
                raise Layer2ArrayNotFoundError(
                    f"{action}: the Segments Manager has no storage array named {request.storage_name!r} any more "
                    "— it was deleted after the cluster was read on it (an array with a cluster attached cannot be). "
                    "Run again: a re-run finds the cluster on no array and completes"
                )
            raise SegmentsManagerError(f"{action} answered 404 though the array is listed; asking again: {_detail(resp)}")
        _unexpected(action, resp)
