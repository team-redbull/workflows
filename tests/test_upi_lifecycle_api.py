"""add-server-to-upi's route: QUERY parameters, no body; root_device required (2026-12-27)."""

from __future__ import annotations

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from shared.consts import ADD_SERVER_TO_UPI_WORKFLOW_QUEUE
from workflow_domains.routers.deps import get_temporal_client
from workflow_domains.upi_lifecycle import router as router_module

PATH = "/workflows/upi-lifecycle/add-server-to-upi"
DISK = "/dev/disk/by-path/pci-0000:00:17.0-ata-1"
PARAMS = {"cluster": "ocp4-prod-mce-tlv-a", "server_name": "OCP-R760-TLV-ABC1234", "root_device": DISK}


class _FakeHandle:
    def __init__(self, workflow_id: str) -> None:
        self.id = workflow_id
        self.result_run_id = "run-1"


class _FakeClient:
    def __init__(self) -> None:
        self.args: list = []

    async def start_workflow(self, _run, args, *, id: str, task_queue: str):
        assert task_queue == ADD_SERVER_TO_UPI_WORKFLOW_QUEUE
        self.args.append(args)
        return _FakeHandle(id)


@pytest.fixture
def fake() -> _FakeClient:
    return _FakeClient()


@pytest.fixture
def client(fake: _FakeClient) -> TestClient:
    app = FastAPI()
    app.include_router(router_module.router)
    app.dependency_overrides[get_temporal_client] = lambda: fake
    return TestClient(app)


def test_the_required_parameters_start_a_run_with_the_defaults(client, fake):
    response = client.post(PATH, params=PARAMS)

    assert response.status_code == 202, response.text
    run = fake.args[0].input
    assert (run.cluster, run.server_name, run.root_device) == ("ocp4-prod-mce-tlv-a", "OCP-R760-TLV-ABC1234", DISK)
    assert (run.hostname, run.bond_mode, run.join_timeout_minutes, run.node_labels) == (None, "802.3ad", 90, {})


def test_an_empty_optional_parameter_is_not_given(client, fake):
    response = client.post(PATH, params={**PARAMS, "requested_by": "", "bond_mode": "active-backup"})

    assert response.status_code == 202, response.text
    assert (fake.args[0].input.requested_by, fake.args[0].input.bond_mode) == (None, "active-backup")


@pytest.mark.parametrize("params", [
    {k: v for k, v in PARAMS.items() if k != "root_device"},   # no default install disk
    {**PARAMS, "root_device": "sda"},                          # not a /dev/ path
    {**PARAMS, "node_labels": "a=b"},                          # not a parameter
    {**PARAMS, "hostname": "worker-1"},                        # nor this: the Node is named after its server
    {**PARAMS, "server_name": "ocp_r760"},                     # so the server's name must be one a Node can have
    {**PARAMS, "bond_mode": "balance-rr"},
])
def test_the_edge_refuses(client, fake, params):
    assert client.post(PATH, params=params).status_code == 422
    assert fake.args == []


def test_swagger_shows_one_query_parameter_per_field_and_no_body(client):
    operation = client.get("/openapi.json").json()["paths"][PATH]["post"]

    assert "requestBody" not in operation
    params = {p["name"]: p for p in operation["parameters"]}
    assert set(params) == {"cluster", "server_name", "root_device", "bond_mode",
                           "join_timeout_minutes", "requested_by"}
    assert {name for name, p in params.items() if p["required"]} == {"cluster", "server_name", "root_device"}
    assert all(p["in"] == "query" and p.get("description") for p in params.values())
