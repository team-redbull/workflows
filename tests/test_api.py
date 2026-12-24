"""Trigger-API tests: real routes, a stand-in Temporal client.

The API is now the single entry point for a segment's whole lifecycle, so what
matters here is the fan-out and reporting contract — which segments got a
workflow, and under which deterministic id. The workflow itself is covered by
test_workflow.py; nothing here starts a real one.

The router is mounted on a bare app rather than workflow_domains.api:app so the test
never runs that module's lifespan, which would try to connect to Temporal.
"""

from __future__ import annotations

import json

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from temporalio.client import WorkflowExecutionStatus
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from shared.consts import (
    ALLOCATE_PFLEX_SEGMENT_WORKFLOW_QUEUE,
    ALLOCATE_SEGMENT_WORKFLOW_QUEUE,
    INITIALIZE_SEGMENT_WORKFLOW_QUEUE,
    RELEASE_PFLEX_SEGMENT_WORKFLOW_QUEUE,
    RELEASE_SEGMENT_WORKFLOW_QUEUE,
)
from shared.models.segment_lifecycle import (
    AllocatePflexSegmentInput,
    AllocatePflexSegmentRunArgs,
    ReleasePflexSegmentInput,
    ReleasePflexSegmentRunArgs,
    AllocateSegmentRunArgs,
    ReleaseSegmentRunArgs,
    SegmentType,
)
from workflow_domains.routers.deps import get_temporal_client
from workflow_domains.segment_lifecycle import router as router_module


def _definition(segment: str, vlan_id: int) -> dict:
    return {
        "segment": segment,
        "site": "site-a",
        "vlan_id": vlan_id,
        "epg_name": "EPG_TEST_01",
    }


class _FakeHandle:
    def __init__(self, workflow_id: str) -> None:
        self.id = workflow_id
        self.result_run_id = "run-1"


class _FakeClient:
    """Records start_workflow calls; raises for ids in `already_started`.

    `running`: ids a describe() reports RUNNING (any other id was never started:
    NOT_FOUND), for the routes that look at a sibling run before starting."""

    def __init__(
        self,
        already_started: set[str] = frozenset(),
        fail: bool = False,
        expected_queue: str = INITIALIZE_SEGMENT_WORKFLOW_QUEUE,
        running: set[str] = frozenset(),
        closed: set[str] = frozenset(),
    ) -> None:
        self.started: list[str] = []
        self.args: list = []
        self._already_started = set(already_started)
        self._fail = fail
        self._expected_queue = expected_queue
        self._running = set(running)
        self._closed = set(closed)

    def get_workflow_handle(self, workflow_id: str):
        client = self

        class _Handle:
            async def describe(self):
                if workflow_id in client._running:
                    status = WorkflowExecutionStatus.RUNNING
                elif workflow_id in client._closed:
                    status = WorkflowExecutionStatus.COMPLETED
                else:
                    raise RPCError("not found", RPCStatusCode.NOT_FOUND, b"")
                return type("Description", (), {"status": status})()

        return _Handle()

    async def start_workflow(self, _run, args, *, id: str, task_queue: str):
        assert task_queue == self._expected_queue
        if self._fail:
            raise RuntimeError("temporal unavailable")
        if id in self._already_started:
            raise WorkflowAlreadyStartedError(id, "InitializeSegmentWorkflow")
        # A second start of the same id within one request must also conflict,
        # exactly as the server would.
        self._already_started.add(id)
        self.started.append(id)
        self.args.append(args)
        return _FakeHandle(id)


@pytest.fixture
def make_client():
    def _make(fake: _FakeClient) -> TestClient:
        app = FastAPI()
        app.include_router(router_module.router)
        app.dependency_overrides[get_temporal_client] = lambda: fake
        return TestClient(app)

    return _make


def test_start_uses_the_deterministic_workflow_id(make_client):
    fake = _FakeClient()
    response = make_client(fake).post(
        "/workflows/segment-lifecycle/initialize-segment",
        json=_definition("130.154.20.0/24", 100),
    )

    assert response.status_code == 202
    # CIDR mask dropped: the same network requested with a different mask dedups.
    assert response.json()["workflow_id"] == "initialize-segment-130.154.20.0"
    assert fake.started == ["initialize-segment-130.154.20.0"]


def test_start_rejects_a_type_in_the_definition(make_client):
    """A segment is born typeless — allocate-segment stamps the type on. The
    Segments Manager would reject a type on create (extra="forbid"), so the
    route refuses it up front rather than start a run bound to fail."""
    response = make_client(_FakeClient()).post(
        "/workflows/segment-lifecycle/initialize-segment",
        json={**_definition("10.0.0.0/24", 100), "type": "HC"},
    )
    assert response.status_code == 422


def test_start_rejects_an_incomplete_definition(make_client):
    """The definition must be complete here — the workflow creates the segment,
    so a missing vlan_id can no longer be filled in by the Segments Manager."""
    response = make_client(_FakeClient()).post(
        "/workflows/segment-lifecycle/initialize-segment",
        json={"segment": "10.0.0.0/24", "site": "site-a"},
    )
    assert response.status_code == 422


def test_start_conflicts_when_already_running(make_client):
    fake = _FakeClient(already_started={"initialize-segment-10.0.0.0"})
    response = make_client(fake).post(
        "/workflows/segment-lifecycle/initialize-segment",
        json=_definition("10.0.0.0/24", 100),
    )
    assert response.status_code == 409


def test_routes_are_scoped_to_the_workflow_not_the_domain():
    """The domain prefix must stay free for the domain's OTHER workflows: no
    route may sit on the bare `/workflows/<domain>`, and none may claim a
    `{workflow_id}`-style catch-all under it (that swallows every sibling's
    path). Status lives on the shared /workflows/runs router instead."""
    paths = {route.path for route in router_module.router.routes}

    assert paths == {
        "/workflows/segment-lifecycle/initialize-segment",
        "/workflows/segment-lifecycle/initialize-segment/bulk",
        "/workflows/segment-lifecycle/allocate-segment",
        "/workflows/segment-lifecycle/release-segment",
        "/workflows/segment-lifecycle/allocate-pflex-segment",
        "/workflows/segment-lifecycle/release-pflex-segment",
    }


def test_bulk_starts_one_workflow_per_segment(make_client):
    fake = _FakeClient()
    response = make_client(fake).post(
        "/workflows/segment-lifecycle/initialize-segment/bulk",
        json={
            "segments": [
                _definition("10.0.0.0/24", 100),
                _definition("10.1.0.0/24", 101),
            ]
        },
    )

    assert response.status_code == 202
    body = response.json()
    assert (body["started"], body["already_running"], body["failed"]) == (2, 0, 0)
    assert sorted(fake.started) == [
        "initialize-segment-10.0.0.0",
        "initialize-segment-10.1.0.0",
    ]


def test_bulk_reports_per_segment_instead_of_failing_the_batch(make_client):
    """One already-running segment must not stop the others — the whole point
    of reporting per item rather than with a single status code."""
    fake = _FakeClient(already_started={"initialize-segment-10.0.0.0"})
    response = make_client(fake).post(
        "/workflows/segment-lifecycle/initialize-segment/bulk",
        json={
            "segments": [
                _definition("10.0.0.0/24", 100),
                _definition("10.1.0.0/24", 101),
            ]
        },
    )

    assert response.status_code == 202
    body = response.json()
    assert (body["started"], body["already_running"], body["failed"]) == (1, 1, 0)
    outcomes = {item["segment"]: item["status"] for item in body["results"]}
    assert outcomes == {"10.0.0.0/24": "already_running", "10.1.0.0/24": "started"}
    assert fake.started == ["initialize-segment-10.1.0.0"]


def test_bulk_duplicate_cidrs_collapse_onto_one_workflow(make_client):
    fake = _FakeClient()
    response = make_client(fake).post(
        "/workflows/segment-lifecycle/initialize-segment/bulk",
        json={"segments": [_definition("10.0.0.0/24", 100)] * 2},
    )

    body = response.json()
    assert (body["started"], body["already_running"]) == (1, 1)
    assert fake.started == ["initialize-segment-10.0.0.0"]


def test_bulk_start_failure_is_reported_not_raised(make_client):
    fake = _FakeClient(fail=True)
    response = make_client(fake).post(
        "/workflows/segment-lifecycle/initialize-segment/bulk",
        json={"segments": [_definition("10.0.0.0/24", 100)]},
    )

    assert response.status_code == 202
    body = response.json()
    assert body["failed"] == 1
    assert "temporal unavailable" in body["results"][0]["error"]


def test_bulk_rejects_an_empty_batch(make_client):
    response = make_client(_FakeClient()).post(
        "/workflows/segment-lifecycle/initialize-segment/bulk", json={"segments": []}
    )
    assert response.status_code == 422


# --- allocate-segment ------------------------------------------------------

_ALLOCATE = "/workflows/segment-lifecycle/allocate-segment"
_ALLOCATE_BODY = {"cluster": "ocp4-prep-a", "site": "site1"}


def test_allocate_start_uses_the_deterministic_id_and_carries_the_site(make_client):
    fake = _FakeClient(expected_queue=ALLOCATE_SEGMENT_WORKFLOW_QUEUE)
    response = make_client(fake).post(_ALLOCATE, json=_ALLOCATE_BODY)

    assert response.status_code == 202
    assert response.json()["workflow_id"] == "allocate-segment-HC-ocp4-prep-a"
    (run_args,) = fake.args
    assert isinstance(run_args, AllocateSegmentRunArgs)
    assert run_args.input.type == SegmentType.HC
    assert run_args.input.site == "site1"
    # The site survives the trip through the boundary model — what the data
    # converter serializes is AllocateSegmentRunArgs, not the request.
    decoded = AllocateSegmentRunArgs.model_validate_json(run_args.model_dump_json())
    assert decoded.input.site == "site1"


def test_allocate_requires_the_site(make_client):
    """Nothing derives the site any more (the cluster file is provision-cluster's),
    so a request without one never starts a run."""
    fake = _FakeClient(expected_queue=ALLOCATE_SEGMENT_WORKFLOW_QUEUE)
    response = make_client(fake).post(_ALLOCATE, json={"cluster": "ocp4-prep-a"})
    assert response.status_code == 422
    assert fake.started == []


@pytest.mark.parametrize("site", ["", "Site1", "site 1", "site1/", "../site1", "site_1"])
def test_allocate_rejects_a_site_that_is_not_a_name_token(make_client, site):
    """The site names a day1 folder and a Segments Manager site: the convention's
    token shape, nothing a path or a query could be smuggled in."""
    fake = _FakeClient(expected_queue=ALLOCATE_SEGMENT_WORKFLOW_QUEUE)
    response = make_client(fake).post(_ALLOCATE, json={**_ALLOCATE_BODY, "site": site})
    assert response.status_code == 422
    assert fake.started == []


def test_allocate_refuses_the_retired_values_branch_and_says_what_replaced_it(make_client):
    """A caller still sending the branch expects a push that will not happen:
    refused, naming provision-cluster, never silently ignored."""
    fake = _FakeClient(expected_queue=ALLOCATE_SEGMENT_WORKFLOW_QUEUE)
    response = make_client(fake).post(
        _ALLOCATE, json={**_ALLOCATE_BODY, "values_branch": "feature/ocp4-prep-a"}
    )
    assert response.status_code == 422
    assert "provision-cluster" in response.text
    assert fake.started == []


def test_allocate_rejects_unknown_fields(make_client):
    """A misspelt or retired field (a `branch`, a `cluster_name`) is refused rather
    than silently ignored."""
    response = make_client(
        _FakeClient(expected_queue=ALLOCATE_SEGMENT_WORKFLOW_QUEUE)
    ).post(_ALLOCATE, json={**_ALLOCATE_BODY, "branch": "x"})
    assert response.status_code == 422


def test_allocate_takes_the_whitelist_flag_but_swagger_does_not_show_it(make_client):
    """The operator, 2026-12-23: provision-cluster sets it from the name (`-kv-`);
    a person allocating by hand for a cluster not provisioned by that flow may
    still send it, but Swagger offers it to no one."""
    fake = _FakeClient(expected_queue=ALLOCATE_SEGMENT_WORKFLOW_QUEUE)
    client = make_client(fake)
    assert client.post(_ALLOCATE, json=_ALLOCATE_BODY).status_code == 202
    assert client.post(
        _ALLOCATE, json={**_ALLOCATE_BODY, "cluster": "ocp4-prep-b", "temporal_grpc_whitelist": True}
    ).status_code == 202
    assert [args.input.temporal_grpc_whitelist for args in fake.args] == [False, True]

    spec = client.get("/openapi.json").json()
    assert "temporal_grpc_whitelist" not in json.dumps(spec)
    # The rest of the body is still there.
    assert {"cluster", "site", "type"} <= set(spec["components"]["schemas"]["AllocateSegmentRequest"]["properties"])


def test_allocate_dedups_whatever_the_site(make_client):
    """The id carries cluster and type, never the site: a cluster lives at one
    site and the Segments Manager allocates per (cluster, site, type), so two
    requests for one cluster must collide on one run — a manual run and
    provision-cluster's child included."""
    fake = _FakeClient(expected_queue=ALLOCATE_SEGMENT_WORKFLOW_QUEUE)
    client = make_client(fake)
    assert client.post(_ALLOCATE, json=_ALLOCATE_BODY).status_code == 202
    response = client.post(_ALLOCATE, json={**_ALLOCATE_BODY, "site": "site2"})
    assert response.status_code == 409
    assert fake.started == ["allocate-segment-HC-ocp4-prep-a"]


# --- release-segment ---

_RELEASE = "/workflows/segment-lifecycle/release-segment"


def test_release_starts_with_the_deterministic_id(make_client):
    fake = _FakeClient(expected_queue=RELEASE_SEGMENT_WORKFLOW_QUEUE)
    response = make_client(fake).post(_RELEASE, json={"cluster": "ocp4-prep-a-site1"})

    assert response.status_code == 202
    assert response.json()["workflow_id"] == "release-segment-HC-ocp4-prep-a-site1"
    (args,) = fake.args
    assert isinstance(args, ReleaseSegmentRunArgs)
    # The type defaults to HC — what the day1 hook releases.
    assert args.input.type == SegmentType.HC


def test_release_id_carries_the_type(make_client):
    """The router does not gate the type (the workflow does, as a FAILED run);
    it only keys the id on it, as allocate-segment does."""
    fake = _FakeClient(expected_queue=RELEASE_SEGMENT_WORKFLOW_QUEUE)
    response = make_client(fake).post(
        _RELEASE, json={"cluster": "ocp4-prep-a-site1", "type": "MCE"}
    )
    assert response.status_code == 202
    assert response.json()["workflow_id"] == "release-segment-MCE-ocp4-prep-a-site1"


def test_release_conflicts_when_already_running(make_client):
    """The PostDelete hook treats this 409 as success: a run for the cluster
    is already going."""
    fake = _FakeClient(
        already_started={"release-segment-HC-ocp4-prep-a-site1"},
        expected_queue=RELEASE_SEGMENT_WORKFLOW_QUEUE,
    )
    response = make_client(fake).post(_RELEASE, json={"cluster": "ocp4-prep-a-site1"})
    assert response.status_code == 409
    assert "release-segment-HC-ocp4-prep-a-site1" in response.json()["detail"]


@pytest.mark.parametrize(
    "body",
    [
        {"cluster": "ocp4-prep-a-site1", "segment": "10.0.0.0/24"},
        {"cluster": "ocp4-prep-a-site1", "site": "site1"},
        {"type": "HC"},
        {"cluster": ""},
    ],
    ids=["segment", "site", "no cluster", "empty cluster"],
)
def test_release_rejects_a_body_that_does_not_fit(make_client, body):
    """Release is keyed by cluster: a CIDR or site would not narrow anything,
    so the edge refuses it rather than silently ignoring it."""
    fake = _FakeClient(expected_queue=RELEASE_SEGMENT_WORKFLOW_QUEUE)
    response = make_client(fake).post(_RELEASE, json=body)
    assert response.status_code == 422
    assert fake.started == []


# --- allocate-pflex-segment ---

_PFLEX = "/workflows/segment-lifecycle/allocate-pflex-segment"
_HOSTED_CSI = "sites/site1/prod/mces/ocp4-prod-mce-site1-a/ocp4-prod-herzi-site1/csi/csi.yaml"
_IN_CLUSTER_CSI = "sites/site1/prod/mces/ocp4-prod-mce-site1-a/in-cluster/csi/csi.yaml"
_PFLEX_BODY = {"csi_path": _HOSTED_CSI, "branch": "feature/add-csi-herzi"}


def _pflex_client() -> _FakeClient:
    return _FakeClient(expected_queue=ALLOCATE_PFLEX_SEGMENT_WORKFLOW_QUEUE)


def test_pflex_starts_on_the_clusters_id_and_carries_the_paths_parts(make_client):
    fake = _pflex_client()
    response = make_client(fake).post(_PFLEX, json=_PFLEX_BODY)

    assert response.status_code == 202
    # The run carries the day2 folder name without ocp4- (the workflow prefixes it for the Segments Manager).
    assert response.json() == {"workflow_id": "allocate-pflex-segment-prod-herzi-site1", "run_id": "run-1"}
    (run_args,) = fake.args
    assert isinstance(run_args, AllocatePflexSegmentRunArgs)
    assert run_args.input == AllocatePflexSegmentInput(
        site="site1", env="prod", kind="hosted", mce="ocp4-prod-mce-site1-a",
        cluster_folder="ocp4-prod-herzi-site1", cluster="prod-herzi-site1", branch="feature/add-csi-herzi",
    )
    # What the data converter serializes survives the trip: the run never parses a path.
    assert AllocatePflexSegmentRunArgs.model_validate_json(run_args.model_dump_json()) == run_args


def test_pflex_an_mces_own_folder_is_keyed_on_the_mce(make_client):
    fake = _pflex_client()
    response = make_client(fake).post(_PFLEX, json={**_PFLEX_BODY, "csi_path": _IN_CLUSTER_CSI})

    assert response.status_code == 202
    assert response.json()["workflow_id"] == "allocate-pflex-segment-prod-mce-site1-a"
    (run_args,) = fake.args
    assert (run_args.input.kind, run_args.input.cluster, run_args.input.cluster_folder) == ("mce", "prod-mce-site1-a", None)


def test_pflex_takes_the_folder_as_well_as_the_file(make_client):
    fake = _pflex_client()
    response = make_client(fake).post(_PFLEX, json={**_PFLEX_BODY, "csi_path": _HOSTED_CSI.removesuffix("/csi.yaml")})
    assert response.status_code == 202
    assert fake.started == ["allocate-pflex-segment-prod-herzi-site1"]


def test_pflex_conflicts_while_the_clusters_run_is_going(make_client):
    """The id carries no branch: one cluster, one PowerFlex array, one run at a
    time — a second pipeline on another branch meets the first one's run."""
    fake = _pflex_client()
    client = make_client(fake)
    assert client.post(_PFLEX, json=_PFLEX_BODY).status_code == 202
    response = client.post(_PFLEX, json={**_PFLEX_BODY, "branch": "another-branch"})
    assert response.status_code == 409
    assert "allocate-pflex-segment-prod-herzi-site1" in response.json()["detail"]
    assert fake.started == ["allocate-pflex-segment-prod-herzi-site1"]


def test_pflex_refuses_a_upi_clusters_folder_and_says_so(make_client):
    fake = _pflex_client()
    response = make_client(fake).post(
        _PFLEX, json={**_PFLEX_BODY, "csi_path": "sites/site1/prod/upi/ocp4-prod-upi-site1-a/csi/csi.yaml"},
    )
    assert response.status_code == 422
    assert "UPI" in response.text and "not supported" in response.text
    assert fake.started == []


@pytest.mark.parametrize(
    "csi_path",
    [
        "",
        "/" + _HOSTED_CSI,
        _HOSTED_CSI.removesuffix("csi.yaml"),
        "sites/site1/prod/mces/ocp4-prod-mce-site1-a/ocp4-prod-herzi-site1",
        "sites/site1/prod/mces/ocp4-prod-mce-site1-a/ocp4-prod-herzi-site1/nncp-pf/values.yaml",
        "sites/site1/prod/mces/ocp4-prod-mce-site1-a/ocp4-prod-herzi-site1/csi/values.yaml",
        "sites/site1/prod/mces/ocp4-prod-mce-site1-a/csi/csi.yaml",
        "sites/site1/staging/mces/ocp4-prod-mce-site1-a/ocp4-prod-herzi-site1/csi/csi.yaml",
        "sites/site1/prod/mces/ocp4-prod-mce-site1-a/../ocp4-prod-herzi-site1/csi/csi.yaml",
        "sites/Site1/prod/mces/ocp4-prod-mce-site1-a/ocp4-prod-herzi-site1/csi/csi.yaml",
        "sites/site1/prod/mces/ocp4-prod-mce-site1-a/ocp4 prod/csi/csi.yaml",
        "defaults/all/csi/csi.yaml",
        "operators/csi/csi.yaml",
    ],
)
def test_pflex_refuses_a_path_that_is_no_clusters_csi_folder(make_client, csi_path):
    fake = _pflex_client()
    response = make_client(fake).post(_PFLEX, json={**_PFLEX_BODY, "csi_path": csi_path})
    assert response.status_code == 422, response.text
    assert fake.started == []


@pytest.mark.parametrize(
    "branch",
    ["", "-leading-dash", "two..dots", "ends.lock", "has space", "tilde~1", "caret^", "colon:x", "refs/heads/", "a//b",
     "back\\slash", "question?", "star*", "bracket[", "at@{0}", "trailing/", "trailing."],
)
def test_pflex_refuses_what_is_no_plain_branch_name(make_client, branch):
    """The branch goes to git on an API with no auth: a plain branch name or nothing."""
    fake = _pflex_client()
    response = make_client(fake).post(_PFLEX, json={**_PFLEX_BODY, "branch": branch})
    assert response.status_code == 422, branch
    assert fake.started == []


@pytest.mark.parametrize(
    "body",
    [
        {"csi_path": _HOSTED_CSI},
        {"branch": "feature/add-csi-herzi"},
        {**_PFLEX_BODY, "vendor": "NetApp"},
        {**_PFLEX_BODY, "storage_name": "pflex-site1-a"},
        {**_PFLEX_BODY, "sig": "redbull"},
        {**_PFLEX_BODY, "cluster": "prod-herzi-site1"},
    ],
    ids=["no branch", "no path", "a vendor", "a storage name", "a sig", "a cluster"],
)
def test_pflex_takes_the_path_and_the_branch_and_nothing_else(make_client, body):
    """Both are required, and nothing a caller could steer the push with is accepted:
    the sigs, the operators and the vendor are constants."""
    fake = _pflex_client()
    response = make_client(fake).post(_PFLEX, json=body)
    assert response.status_code == 422
    assert fake.started == []


def test_pflex_is_refused_with_a_423_while_the_clusters_release_runs(make_client):
    """Not a 409: block's pipeline adopts a 409 as its own run going and would report an old one."""
    fake = _FakeClient(expected_queue=ALLOCATE_PFLEX_SEGMENT_WORKFLOW_QUEUE, running={"release-pflex-segment-prod-herzi-site1"})
    response = make_client(fake).post(_PFLEX, json=_PFLEX_BODY)
    assert response.status_code == 423
    assert "release-pflex-segment-prod-herzi-site1 is running" in response.json()["detail"]
    assert fake.started == []


def test_pflex_starts_once_the_clusters_release_has_closed(make_client):
    fake = _FakeClient(expected_queue=ALLOCATE_PFLEX_SEGMENT_WORKFLOW_QUEUE, closed={"release-pflex-segment-prod-herzi-site1"})
    assert make_client(fake).post(_PFLEX, json=_PFLEX_BODY).status_code == 202


# --- release-pflex-segment ---

_RELEASE_PFLEX = "/workflows/segment-lifecycle/release-pflex-segment"
_RELEASE_PFLEX_BODY = {"csi_path": _HOSTED_CSI, "branch": "remove-csi-herzi"}


def _release_pflex_client(**kwargs) -> _FakeClient:
    return _FakeClient(expected_queue=RELEASE_PFLEX_SEGMENT_WORKFLOW_QUEUE, **kwargs)


def test_release_pflex_starts_on_the_clusters_id_and_carries_the_paths_parts(make_client):
    fake = _release_pflex_client()
    response = make_client(fake).post(_RELEASE_PFLEX, json=_RELEASE_PFLEX_BODY)

    assert response.status_code == 202
    assert response.json() == {"workflow_id": "release-pflex-segment-prod-herzi-site1", "run_id": "run-1"}
    (run_args,) = fake.args
    assert isinstance(run_args, ReleasePflexSegmentRunArgs)
    assert run_args.input == ReleasePflexSegmentInput(
        site="site1", env="prod", kind="hosted", mce="ocp4-prod-mce-site1-a",
        cluster_folder="ocp4-prod-herzi-site1", cluster="prod-herzi-site1", branch="remove-csi-herzi",
    )
    assert ReleasePflexSegmentRunArgs.model_validate_json(run_args.model_dump_json()) == run_args


def test_release_pflex_takes_the_folder_and_an_mces_own(make_client):
    fake = _release_pflex_client()
    client = make_client(fake)
    assert client.post(_RELEASE_PFLEX, json={**_RELEASE_PFLEX_BODY, "csi_path": _IN_CLUSTER_CSI.removesuffix("/csi.yaml")}).status_code == 202
    (run_args,) = fake.args
    assert (run_args.input.kind, run_args.input.cluster, run_args.input.cluster_folder) == ("mce", "prod-mce-site1-a", None)
    assert fake.started == ["release-pflex-segment-prod-mce-site1-a"]


def test_release_pflex_conflicts_while_its_own_run_is_going(make_client):
    fake = _release_pflex_client()
    client = make_client(fake)
    assert client.post(_RELEASE_PFLEX, json=_RELEASE_PFLEX_BODY).status_code == 202
    response = client.post(_RELEASE_PFLEX, json=_RELEASE_PFLEX_BODY)
    assert response.status_code == 409
    assert "release-pflex-segment-prod-herzi-site1" in response.json()["detail"]


def test_release_pflex_is_refused_with_a_423_while_the_clusters_allocation_runs(make_client):
    fake = _release_pflex_client(running={"allocate-pflex-segment-prod-herzi-site1"})
    response = make_client(fake).post(_RELEASE_PFLEX, json=_RELEASE_PFLEX_BODY)
    assert response.status_code == 423
    assert "allocate-pflex-segment-prod-herzi-site1 is running" in response.json()["detail"]
    assert fake.started == []


def test_release_pflex_starts_once_the_clusters_allocation_has_closed(make_client):
    fake = _release_pflex_client(closed={"allocate-pflex-segment-prod-herzi-site1"})
    assert make_client(fake).post(_RELEASE_PFLEX, json=_RELEASE_PFLEX_BODY).status_code == 202


@pytest.mark.parametrize(
    "body",
    [
        {"csi_path": _HOSTED_CSI},
        {"branch": "remove-csi-herzi"},
        {**_RELEASE_PFLEX_BODY, "storage_name": "pflex-site1-a"},
        {**_RELEASE_PFLEX_BODY, "cluster": "prod-herzi-site1"},
        {**_RELEASE_PFLEX_BODY, "csi_path": "sites/site1/prod/upi/ocp4-prod-upi-site1-a/csi/csi.yaml"},
        {**_RELEASE_PFLEX_BODY, "csi_path": "sites/site1/prod/mces/ocp4-prod-mce-site1-a/ocp4-prod-herzi-site1/nncp-pf"},
        {**_RELEASE_PFLEX_BODY, "branch": "two..dots"},
    ],
    ids=["no branch", "no path", "a storage name", "a cluster", "a UPI cluster", "not a csi folder", "a bad branch"],
)
def test_release_pflex_takes_allocates_body_and_nothing_else(make_client, body):
    fake = _release_pflex_client()
    response = make_client(fake).post(_RELEASE_PFLEX, json=body)
    assert response.status_code == 422
    assert fake.started == []
