"""boot-iso-ucs routes: the real router, a stand-in Temporal client.

The edge contract: a request is checked before any run exists (an http(s) ISO
URL, a UCS name, the hold's bounds), the dedup id is the server's,
and the eject route maps the run's answer — refused 409, no run 404.
"""

from __future__ import annotations

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from temporalio.client import WorkflowUpdateFailedError
from temporalio.exceptions import ApplicationError, WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from shared.consts import BOOT_ISO_UCS_WORKFLOW_QUEUE
from shared.exceptions import BootIsoUpdateRefusedError
from workflow_domains.routers.deps import get_temporal_client
from workflow_domains.server_provisioning import router as router_module

UCS = "/workflows/server-provisioning/boot-iso-ucs"
ISO = "http://repo.test/isos/agent.iso"


class _Handle:
    def __init__(self, workflow_id: str, update_error: BaseException | None = None) -> None:
        self.id = workflow_id
        self.result_run_id = "run-1"
        self.updates: list = []
        self._update_error = update_error

    async def execute_update(self, update, arg, *, rpc_timeout=None):
        if self._update_error is not None:
            raise self._update_error
        self.updates.append((update, arg))


class _Client:
    def __init__(self, already: set[str] = frozenset(), update_error: BaseException | None = None) -> None:
        self.started: list[tuple[str, str, object]] = []
        self._already = set(already)
        self.handle: _Handle | None = None
        self._update_error = update_error

    async def start_workflow(self, _run, args, *, id: str, task_queue: str):
        if id in self._already:
            raise WorkflowAlreadyStartedError(id, "BootIso")
        self.started.append((id, task_queue, args))
        return _Handle(id)

    def get_workflow_handle(self, workflow_id: str) -> _Handle:
        self.handle = _Handle(workflow_id, self._update_error)
        return self.handle


@pytest.fixture
def api():
    def _make(client: _Client) -> TestClient:
        app = FastAPI()
        app.include_router(router_module.router)
        app.dependency_overrides[get_temporal_client] = lambda: client
        return TestClient(app)

    return _make


def test_boot_iso_ucs_starts_one_run_per_service_profile(api):
    client = _Client()
    resp = api(client).post(UCS, json={"service_profile": "OCP-c220_07", "iso_url": ISO, "hold_hours": 8,
                                       "auto_eject": True})
    assert resp.status_code == 202 and resp.json()["workflow_id"] == "boot-iso-ucs-OCP-c220_07"
    _, queue, args = client.started[0]
    assert queue == BOOT_ISO_UCS_WORKFLOW_QUEUE
    assert (args.input.hold_hours, args.input.auto_eject) == (8, True)


@pytest.mark.parametrize(
    ("path", "body"),
    [
        (UCS, {"service_profile": "sp1", "iso_url": "ftp://repo.test/a.iso"}),
        (UCS, {"service_profile": "sp1", "iso_url": ISO, "extra": 1}),
        (UCS, {"service_profile": 'sp" or 1', "iso_url": ISO}),
        (UCS, {"service_profile": "x" * 33, "iso_url": ISO}),
        (UCS, {"service_profile": "sp1", "iso_url": "http:///no-host.iso"}),
        (UCS, {"service_profile": "sp1", "iso_url": ISO, "hold_hours": 0}),
        (UCS, {"service_profile": "sp1", "iso_url": ISO, "hold_hours": 25}),
        (UCS, {"service_profile": "sp1", "iso_url": ISO, "started_by": "add-server-to-upi-x"}),
    ],
)
def test_a_bad_request_is_422_and_starts_nothing(api, path, body):
    client = _Client()
    assert api(client).post(path, json=body).status_code == 422
    assert client.started == []


def test_a_second_run_on_the_same_server_is_409(api):
    client = _Client(already={"boot-iso-ucs-sp1"})
    resp = api(client).post(UCS, json={"service_profile": "sp1", "iso_url": ISO})
    assert resp.status_code == 409 and "sp1" in resp.json()["detail"]


def test_eject_sends_the_update(api):
    client = _Client()
    resp = api(client).post(f"{UCS}/boot-iso-ucs-sp1/eject", json={"by": "roi", "reason": "done"})
    assert resp.status_code == 200 and resp.json() == {"workflow_id": "boot-iso-ucs-sp1", "decision": "eject"}
    update, decision = client.handle.updates[0]
    assert update.__name__ == "eject" and (decision.by, decision.reason) == ("roi", "done")


def test_eject_of_another_workflows_id_is_404_and_sends_nothing(api):
    client = _Client()
    assert api(client).post(f"{UCS}/provision-dell-server-134.1.2.1/eject", json={"by": "roi"}).status_code == 404
    assert client.handle is None


def test_eject_refused_by_the_run_is_409_with_its_reason(api):
    refused = WorkflowUpdateFailedError(
        ApplicationError("eject is not waited for: the run is preparing-iso", type=BootIsoUpdateRefusedError.__name__)
    )
    client = _Client(update_error=refused)
    resp = api(client).post(f"{UCS}/boot-iso-ucs-sp1/eject", json={"by": "roi"})
    assert resp.status_code == 409 and "preparing-iso" in resp.json()["detail"]


def test_eject_of_no_such_run_is_404(api):
    client = _Client(update_error=RPCError("not found", RPCStatusCode.NOT_FOUND, b""))
    assert api(client).post(f"{UCS}/boot-iso-ucs-sp1/eject", json={"by": "roi"}).status_code == 404


def test_eject_needs_who(api):
    client = _Client()
    assert api(client).post(f"{UCS}/boot-iso-ucs-sp1/eject", json={"by": ""}).status_code == 422
