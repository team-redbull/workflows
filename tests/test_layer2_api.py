"""layer2_api: the Segments Manager's layer 2 routes, mocked at the httpx layer, and the
three activities over it.

Pinned: the requests sent (route, query, body, bearer token on the POST only),
and the CLASSIFICATION — above all the three statuses the allocation uses for
two things each, told apart by a follow-up read and never by the message text:
409 (on another array / a concurrent allocation), 503 (full / database down),
404 (no such array / no layer 2 routes). Bodies are bounded and the token is
never in an error.
"""

from __future__ import annotations

import json

import httpx
import pytest
import respx
from temporalio.testing import ActivityEnvironment

from activities.segment_lifecycle import layer2_api
from shared.exceptions import (
    Layer2AllocationRejectedError,
    Layer2ArrayFullError,
    Layer2ArrayNotFoundError,
    Layer2ClusterOnAnotherArrayError,
    Layer2ReleaseRejectedError,
    SegmentsManagerAuthError,
    SegmentsManagerError,
)
from shared.models.segment_lifecycle import Layer2AllocationRequest, Layer2ReleaseRequest, Layer2Segment

BASE = "https://segments.example.internal"
TOKEN = "sm-token-not-real"
ARRAYS = f"{BASE}/api/layer2-segments"
ALLOCATE = f"{BASE}/api/layer2-segments/allocate"
RELEASE = f"{BASE}/api/layer2-segments/release"
CLUSTER = "prod-herzi-site1"
STORAGE = "pflex-site1-a"
REQUEST = Layer2AllocationRequest(cluster=CLUSTER, site="site1", vendor="PowerFlex", storage_name=STORAGE)
NETWORKS = [{"vlan_id": 347 + index, "segment": f"10.{index + 1}.0.0/16"} for index in range(4)]
SEGMENTS = [{"vlan_id": 347 + index, "segment": f"10.{index + 1}.2.0/24"} for index in range(4)]
PAIRS = [Layer2Segment(**pair) for pair in SEGMENTS]


def _array(storage_name: str = STORAGE, *, clusters: list[dict] | None = None, free: int = 250, **changes) -> dict:
    return {
        "_id": "65f0", "vendor": "PowerFlex", "site": "site1", "storage_name": storage_name, "networks": NETWORKS,
        "clusters": clusters or [], "status": "Allocated" if clusters else "Available", "capacity": 253, "free": free,
        **changes,
    }


def _attached(cluster: str = CLUSTER, segments: list[dict] | None = None) -> dict:
    return {"cluster_name": cluster, "allocated_at": "2026-12-06T10:00:00Z", "segments": segments or SEGMENTS}


def _allocated() -> httpx.Response:
    return httpx.Response(200, json={
        "vendor": "PowerFlex", "site": "site1", "storage_name": STORAGE, "cluster_name": CLUSTER,
        "allocated_at": "2026-12-06T10:00:00Z", "segments": SEGMENTS,
    })


@pytest.fixture
def mocked():
    # Not `@respx.mock` on the class: a decorated class is no longer collected by pytest.
    with respx.mock:
        yield


@pytest.mark.usefixtures("mocked")
class TestTheArrayLookup:
    async def test_it_asks_the_list_route_by_name_and_sends_no_token(self):
        route = respx.get(ARRAYS).mock(return_value=httpx.Response(200, json=[_array()]))
        array = await layer2_api.fetch_array(BASE, STORAGE)
        assert (array.storage_name, array.vendor, array.site, array.free) == (STORAGE, "PowerFlex", "site1", 250)
        assert [(n.vlan_id, n.segment) for n in array.networks] == [(n["vlan_id"], n["segment"]) for n in NETWORKS]
        request = route.calls.last.request
        assert dict(request.url.params) == {"storage_name": STORAGE}
        assert "authorization" not in request.headers

    async def test_an_empty_list_is_no_such_array_permanent(self):
        respx.get(ARRAYS).mock(return_value=httpx.Response(200, json=[]))
        with pytest.raises(Layer2ArrayNotFoundError, match="no storage array named 'pflex-site1-a'"):
            await layer2_api.fetch_array(BASE, STORAGE)

    async def test_a_filter_the_server_ignored_never_yields_another_array(self):
        respx.get(ARRAYS).mock(return_value=httpx.Response(200, json=[_array("pflex-site1-b")]))
        with pytest.raises(Layer2ArrayNotFoundError):
            await layer2_api.fetch_array(BASE, STORAGE)

    async def test_a_404_is_a_segments_manager_without_layer2_routes_and_is_retried(self):
        respx.get(ARRAYS).mock(return_value=httpx.Response(404, json={"detail": "Not Found"}))
        with pytest.raises(SegmentsManagerError, match="no layer 2 routes"):
            await layer2_api.fetch_array(BASE, STORAGE)

    @pytest.mark.parametrize("answer", [
        httpx.Response(500, text="boom"), httpx.Response(503, json={"detail": "Database unreachable"}),
        httpx.Response(200, text="<html>proxy</html>"), httpx.Response(200, json={"arrays": []}),
        httpx.Response(200, json=["pflex-site1-a"]),
        httpx.Response(200, json=[_array(networks="none")]),
        httpx.Response(200, json=[_array(networks=[{"vlan_id": "347", "segment": "10.1.0.0/16"}])]),
        httpx.Response(200, json=[_array(vendor=None)]),
    ])
    async def test_every_other_answer_is_the_retryable_error(self, answer):
        respx.get(ARRAYS).mock(return_value=answer)
        with pytest.raises(SegmentsManagerError):
            await layer2_api.fetch_array(BASE, STORAGE)

    async def test_an_unreachable_segments_manager_is_retryable(self):
        respx.get(ARRAYS).mock(side_effect=httpx.ConnectError("refused"))
        with pytest.raises(SegmentsManagerError, match="refused"):
            await layer2_api.fetch_array(BASE, STORAGE)

    async def test_an_array_that_reports_no_free_count_is_read_with_none(self):
        row = _array()
        del row["free"]
        respx.get(ARRAYS).mock(return_value=httpx.Response(200, json=[row]))
        assert (await layer2_api.fetch_array(BASE, STORAGE)).free is None

    async def test_a_huge_answer_is_bounded_in_the_error(self):
        respx.get(ARRAYS).mock(return_value=httpx.Response(500, text="x" * 3_000_000))
        with pytest.raises(SegmentsManagerError) as excinfo:
            await layer2_api.fetch_array(BASE, STORAGE)
        assert len(str(excinfo.value)) < 1000


@pytest.mark.usefixtures("mocked")
class TestTheAllocation:
    async def test_it_posts_the_four_fields_with_the_bearer_token(self):
        route = respx.post(ALLOCATE).mock(return_value=_allocated())
        allocation = await layer2_api.allocate(BASE, TOKEN, REQUEST)
        assert (allocation.storage_name, allocation.cluster, allocation.vendor, allocation.site) == (
            STORAGE, CLUSTER, "PowerFlex", "site1",
        )
        assert allocation.segments == PAIRS
        request = route.calls.last.request
        assert json.loads(request.content) == {
            "cluster_name": CLUSTER, "site": "site1", "vendor": "PowerFlex", "storage_name": STORAGE,
        }
        assert request.headers["authorization"] == f"Bearer {TOKEN}"

    @pytest.mark.parametrize("status", [400, 422])
    async def test_a_refused_request_is_permanent_with_the_managers_words(self, status):
        respx.post(ALLOCATE).mock(return_value=httpx.Response(status, json={
            "detail": "Storage array 'pflex-site1-a' is a PowerFlex array at site2, not a PowerFlex array at site1",
        }))
        with pytest.raises(Layer2AllocationRejectedError, match="at site2, not a PowerFlex array at site1"):
            await layer2_api.allocate(BASE, TOKEN, REQUEST)

    @pytest.mark.parametrize("status", [401, 403])
    async def test_a_refused_token_is_permanent_and_the_token_is_not_quoted(self, status):
        respx.post(ALLOCATE).mock(return_value=httpx.Response(status, json={"detail": f"bad token {TOKEN}"}))
        with pytest.raises(SegmentsManagerAuthError) as excinfo:
            await layer2_api.allocate(BASE, TOKEN, REQUEST)
        assert TOKEN not in str(excinfo.value)

    # --- 409: on another array (permanent) or a concurrent allocation (retried) ---

    async def test_a_409_with_the_cluster_on_another_array_is_permanent(self):
        respx.post(ALLOCATE).mock(return_value=httpx.Response(409, json={"detail": "whatever it says today"}))
        lookup = respx.get(ARRAYS).mock(return_value=httpx.Response(200, json=[
            _array("pflex-site1-b", clusters=[_attached()]),
        ]))
        with pytest.raises(Layer2ClusterOnAnotherArrayError, match="already attached to PowerFlex array 'pflex-site1-b'"):
            await layer2_api.allocate(BASE, TOKEN, REQUEST)
        assert dict(lookup.calls.last.request.url.params) == {"cluster_name": CLUSTER, "vendor": "PowerFlex"}

    @pytest.mark.parametrize("rows", [
        [],
        [_array(clusters=[_attached()])],  # on OUR array meanwhile: the retry returns it
        [_array("pflex-site1-b", clusters=[_attached("prod-herzi-site10")])],  # another cluster, never a substring
        [_array("netapp-1", vendor="NetApp", clusters=[_attached()])],  # another vendor's array is allowed
    ])
    async def test_a_409_with_no_other_array_holding_the_cluster_is_retried(self, rows):
        # The message is the one the Segments Manager sends for the PERMANENT case: text decides nothing.
        respx.post(ALLOCATE).mock(return_value=httpx.Response(409, json={
            "detail": "Cluster prod-herzi-site1 is already attached to PowerFlex array 'pflex-site1-b'",
        }))
        respx.get(ARRAYS).mock(return_value=httpx.Response(200, json=rows))
        with pytest.raises(SegmentsManagerError, match="concurrent allocation"):
            await layer2_api.allocate(BASE, TOKEN, REQUEST)

    # --- 503: full (permanent) or the database (retried) ---

    async def test_a_503_with_no_free_slot_is_permanent(self):
        respx.post(ALLOCATE).mock(return_value=httpx.Response(503, json={"detail": "anything"}))
        lookup = respx.get(ARRAYS).mock(return_value=httpx.Response(200, json=[_array(free=0)]))
        with pytest.raises(Layer2ArrayFullError, match="no free cluster slot"):
            await layer2_api.allocate(BASE, TOKEN, REQUEST)
        assert dict(lookup.calls.last.request.url.params) == {"storage_name": STORAGE}

    @pytest.mark.parametrize("rows", [[_array(free=3)], [], [{k: v for k, v in _array().items() if k != "free"}]])
    async def test_a_503_while_the_array_reports_room_or_nothing_is_retried(self, rows):
        respx.post(ALLOCATE).mock(return_value=httpx.Response(503, json={
            "detail": "Storage array 'pflex-site1-a' is full (all 253 cluster slots taken)",
        }))
        respx.get(ARRAYS).mock(return_value=httpx.Response(200, json=rows))
        with pytest.raises(SegmentsManagerError, match="503"):
            await layer2_api.allocate(BASE, TOKEN, REQUEST)

    async def test_a_503_whose_follow_up_read_fails_too_is_retried(self):
        respx.post(ALLOCATE).mock(return_value=httpx.Response(503, json={"detail": "Database unreachable"}))
        respx.get(ARRAYS).mock(return_value=httpx.Response(503, json={"detail": "Database unreachable"}))
        with pytest.raises(SegmentsManagerError):
            await layer2_api.allocate(BASE, TOKEN, REQUEST)

    # --- 404: no such array (permanent) or no layer 2 routes (retried) ---

    async def test_a_404_with_the_array_not_listed_is_permanent(self):
        respx.post(ALLOCATE).mock(return_value=httpx.Response(404, json={"detail": "Storage array not found"}))
        respx.get(ARRAYS).mock(return_value=httpx.Response(200, json=[]))
        with pytest.raises(Layer2ArrayNotFoundError):
            await layer2_api.allocate(BASE, TOKEN, REQUEST)

    async def test_a_404_from_a_segments_manager_without_the_routes_is_retried(self):
        respx.post(ALLOCATE).mock(return_value=httpx.Response(404, json={"detail": "Not Found"}))
        respx.get(ARRAYS).mock(return_value=httpx.Response(404, json={"detail": "Not Found"}))
        with pytest.raises(SegmentsManagerError, match="no layer 2 routes"):
            await layer2_api.allocate(BASE, TOKEN, REQUEST)

    async def test_a_404_though_the_array_is_listed_is_retried(self):
        respx.post(ALLOCATE).mock(return_value=httpx.Response(404, json={"detail": "Storage array not found"}))
        respx.get(ARRAYS).mock(return_value=httpx.Response(200, json=[_array()]))
        with pytest.raises(SegmentsManagerError, match="though the array is listed"):
            await layer2_api.allocate(BASE, TOKEN, REQUEST)

    # --- everything else ---

    @pytest.mark.parametrize("answer", [
        httpx.Response(500, text="boom"), httpx.Response(502, text="<html>bad gateway</html>"),
        httpx.Response(200, text="not json"), httpx.Response(200, json=[]),
        httpx.Response(200, json={"cluster_name": CLUSTER, "storage_name": STORAGE, "vendor": "PowerFlex", "site": "site1"}),
        httpx.Response(200, json={"cluster_name": CLUSTER, "storage_name": STORAGE, "segments": SEGMENTS}),
    ])
    async def test_an_answer_that_is_no_allocation_is_retried(self, answer):
        respx.post(ALLOCATE).mock(return_value=answer)
        with pytest.raises(SegmentsManagerError):
            await layer2_api.allocate(BASE, TOKEN, REQUEST)

    @pytest.mark.parametrize("field", ["cluster_name", "storage_name"])
    async def test_an_answer_for_another_cluster_or_array_is_never_returned(self, field):
        body = {"vendor": "PowerFlex", "site": "site1", "storage_name": STORAGE, "cluster_name": CLUSTER, "segments": SEGMENTS}
        respx.post(ALLOCATE).mock(return_value=httpx.Response(200, json={**body, field: "someone-else"}))
        with pytest.raises(SegmentsManagerError, match="not the ones asked for"):
            await layer2_api.allocate(BASE, TOKEN, REQUEST)

    async def test_an_unreachable_segments_manager_is_retryable(self):
        respx.post(ALLOCATE).mock(side_effect=httpx.ReadTimeout("timed out"))
        with pytest.raises(SegmentsManagerError, match="timed out"):
            await layer2_api.allocate(BASE, TOKEN, REQUEST)

    async def test_one_attempts_two_calls_fit_the_activitys_timeout(self):
        from workflow_domains.segment_lifecycle.allocate_pflex_segment import _SEGMENTS_MANAGER_TIMEOUT

        per_call = layer2_api._HTTP_TIMEOUT
        slowest = (per_call.connect + per_call.read) * 2
        assert slowest < _SEGMENTS_MANAGER_TIMEOUT.total_seconds()


@pytest.mark.usefixtures("mocked")
class TestTheReadBack:
    async def test_it_lists_by_cluster_and_vendor_and_picks_the_cluster_out_of_each_array(self):
        route = respx.get(ARRAYS).mock(return_value=httpx.Response(200, json=[
            _array(clusters=[_attached("prod-other-site1", [{"vlan_id": 347, "segment": "10.1.9.0/24"}]), _attached()]),
        ]))
        lookup = await layer2_api.find_allocations(BASE, CLUSTER, "PowerFlex")
        assert [(a.storage_name, a.cluster, a.vendor, a.site) for a in lookup.allocations] == [
            (STORAGE, CLUSTER, "PowerFlex", "site1"),
        ]
        assert lookup.allocations[0].segments == PAIRS
        request = route.calls.last.request
        assert dict(request.url.params) == {"cluster_name": CLUSTER, "vendor": "PowerFlex"}
        assert "authorization" not in request.headers

    async def test_no_array_holding_the_cluster_is_an_empty_list_not_an_error(self):
        respx.get(ARRAYS).mock(return_value=httpx.Response(200, json=[]))
        assert (await layer2_api.find_allocations(BASE, CLUSTER, "PowerFlex")).allocations == []

    async def test_every_array_holding_it_is_reported(self):
        respx.get(ARRAYS).mock(return_value=httpx.Response(200, json=[
            _array(clusters=[_attached()]), _array("pflex-site1-b", clusters=[_attached()]),
        ]))
        lookup = await layer2_api.find_allocations(BASE, CLUSTER, "PowerFlex")
        assert [a.storage_name for a in lookup.allocations] == [STORAGE, "pflex-site1-b"]

    async def test_a_filter_the_server_ignored_yields_no_other_clusters_segments(self):
        respx.get(ARRAYS).mock(return_value=httpx.Response(200, json=[
            _array(clusters=[_attached("prod-herzi-site10")]),  # a longer name
            _array("netapp-1", vendor="NetApp", clusters=[_attached()]),  # another vendor
            _array("pflex-site1-c"),  # nobody attached
        ]))
        assert (await layer2_api.find_allocations(BASE, CLUSTER, "PowerFlex")).allocations == []

    @pytest.mark.parametrize("answer", [
        httpx.Response(500, text="boom"), httpx.Response(404, json={"detail": "Not Found"}),
        httpx.Response(200, json={"detail": "x"}),
        httpx.Response(200, json=[_array(clusters=[{"cluster_name": CLUSTER, "segments": "none"}])]),
    ])
    async def test_every_failure_is_the_retryable_error(self, answer):
        respx.get(ARRAYS).mock(return_value=answer)
        with pytest.raises(SegmentsManagerError):
            await layer2_api.find_allocations(BASE, CLUSTER, "PowerFlex")


@pytest.mark.usefixtures("mocked")
class TestTheActivities:
    """The @activity.defn wrappers: this worker's own URL and token, nothing else."""

    async def test_the_three_activities_call_the_configured_segments_manager(self):
        from activities.segment_lifecycle import activities

        base = activities._settings.segments_manager_url.rstrip("/")
        arrays = respx.get(f"{base}/api/layer2-segments").mock(
            return_value=httpx.Response(200, json=[_array(clusters=[_attached()])])
        )
        allocate = respx.post(f"{base}/api/layer2-segments/allocate").mock(return_value=_allocated())
        env = ActivityEnvironment()
        array = await env.run(activities.get_layer2_array, STORAGE)
        allocation = await env.run(activities.allocate_layer2_segments, REQUEST)
        from shared.models.segment_lifecycle import Layer2AllocationLookupRequest

        lookup = await env.run(
            activities.find_layer2_allocation, Layer2AllocationLookupRequest(cluster=CLUSTER, vendor="PowerFlex")
        )
        assert array.storage_name == STORAGE and allocation.segments == PAIRS
        assert [a.storage_name for a in lookup.allocations] == [STORAGE]
        assert arrays.call_count == 2
        assert allocate.calls.last.request.headers["authorization"] == (
            f"Bearer {activities._settings.segments_manager_api_token}"
        )


@pytest.mark.usefixtures("mocked")
class TestTheRelease:
    """release-pflex-segment's call. Any 200 is success and its text is never read:
    "released" and "was not attached" are the workflow's to tell, from the arrays."""

    RELEASE_REQUEST = Layer2ReleaseRequest(cluster=f"ocp4-{CLUSTER}", storage_name=STORAGE)

    @pytest.mark.parametrize(
        "message", [f"Cluster ocp4-{CLUSTER} released from '{STORAGE}'", f"Cluster ocp4-{CLUSTER} is not attached to '{STORAGE}'"],
    )
    async def test_it_posts_the_array_and_the_cluster_with_the_bearer_token_and_any_200_is_success(self, message):
        route = respx.post(RELEASE).mock(return_value=httpx.Response(200, json={"message": message}))
        assert await layer2_api.release(BASE, TOKEN, self.RELEASE_REQUEST) is None
        request = route.calls.last.request
        assert json.loads(request.content) == {"storage_name": STORAGE, "cluster_name": f"ocp4-{CLUSTER}"}
        assert request.headers["authorization"] == f"Bearer {TOKEN}"

    @pytest.mark.parametrize("status", [400, 422])
    async def test_a_refused_request_is_permanent_with_the_managers_words(self, status):
        respx.post(RELEASE).mock(return_value=httpx.Response(status, json={"detail": "Extra inputs are not permitted"}))
        with pytest.raises(Layer2ReleaseRejectedError, match="Extra inputs are not permitted"):
            await layer2_api.release(BASE, TOKEN, self.RELEASE_REQUEST)

    @pytest.mark.parametrize("status", [401, 403])
    async def test_a_refused_token_is_permanent_and_the_token_is_not_quoted(self, status):
        respx.post(RELEASE).mock(return_value=httpx.Response(status, json={"detail": f"bad token {TOKEN}"}))
        with pytest.raises(SegmentsManagerAuthError) as excinfo:
            await layer2_api.release(BASE, TOKEN, self.RELEASE_REQUEST)
        assert TOKEN not in str(excinfo.value)

    async def test_a_404_with_the_array_not_listed_is_permanent_and_says_a_re_run_completes(self):
        respx.post(RELEASE).mock(return_value=httpx.Response(404, json={"detail": "Storage array not found"}))
        listed = respx.get(ARRAYS).mock(return_value=httpx.Response(200, json=[]))
        with pytest.raises(Layer2ArrayNotFoundError, match="Run again"):
            await layer2_api.release(BASE, TOKEN, self.RELEASE_REQUEST)
        assert listed.calls.last.request.url.params["storage_name"] == STORAGE

    async def test_a_404_though_the_array_is_listed_is_retried(self):
        respx.post(RELEASE).mock(return_value=httpx.Response(404, json={"detail": "Storage array not found"}))
        respx.get(ARRAYS).mock(return_value=httpx.Response(200, json=[_array()]))
        with pytest.raises(SegmentsManagerError, match="asking again"):
            await layer2_api.release(BASE, TOKEN, self.RELEASE_REQUEST)

    @pytest.mark.parametrize("answer", [httpx.Response(500, text="boom"), httpx.Response(503, text="db down"),
                                        httpx.Response(409, text="?"), httpx.ConnectError("refused")])
    async def test_everything_else_is_the_retryable_error(self, answer):
        if isinstance(answer, Exception):
            respx.post(RELEASE).mock(side_effect=answer)
        else:
            respx.post(RELEASE).mock(return_value=answer)
        with pytest.raises(SegmentsManagerError):
            await layer2_api.release(BASE, TOKEN, self.RELEASE_REQUEST)

    async def test_the_activity_calls_the_configured_segments_manager(self):
        from activities.segment_lifecycle import activities

        base = activities._settings.segments_manager_url.rstrip("/")
        route = respx.post(f"{base}/api/layer2-segments/release").mock(
            return_value=httpx.Response(200, json={"message": "released"})
        )
        assert await ActivityEnvironment().run(activities.release_layer2_segments, self.RELEASE_REQUEST) is None
        assert route.calls.last.request.headers["authorization"] == (
            f"Bearer {activities._settings.segments_manager_api_token}"
        )
