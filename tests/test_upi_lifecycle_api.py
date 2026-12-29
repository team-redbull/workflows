"""add-server-to-upi's route: QUERY parameters, no body; root_device optional; a pool draw (2026-12-27)."""

from __future__ import annotations

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from temporalio.exceptions import WorkflowAlreadyStartedError

from shared.consts import ADD_SERVER_TO_UPI_WORKFLOW_QUEUE
from shared.models.upi_lifecycle import AddServerToUpiInput
from workflow_domains.routers.deps import get_temporal_client
from workflow_domains.upi_lifecycle import router as router_module

PATH = "/workflows/upi-lifecycle/add-server-to-upi"
DISK = "/dev/disk/by-path/pci-0000:18:00.0-scsi-0:2:0:0"
POOL = {"cluster": "ocp4-prod-mce-tlv-a", "flavor": "c203", "root_device": DISK}
SLOT = "add-server-to-upi-ocp4-prod-mce-tlv-a_c203-mtl"
PARAMS = {"cluster": "ocp4-prod-mce-tlv-a", "server_names": "OCP-R760-TLV-ABC1234", "root_device": DISK}


class _FakeHandle:
    def __init__(self, workflow_id: str) -> None:
        self.id = workflow_id
        self.result_run_id = "run-1"


class _FakeClient:
    def __init__(self) -> None:
        self.args: list = []
        self.busy: set[str] = set()
        self.refuse: str | None = None

    async def start_workflow(self, _run, args, *, id: str, task_queue: str):
        assert task_queue == ADD_SERVER_TO_UPI_WORKFLOW_QUEUE
        if id in self.busy:
            raise WorkflowAlreadyStartedError(id, "AddServerToUpiWorkflow")
        if id == self.refuse:
            raise RuntimeError("temporal is down")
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


@pytest.mark.parametrize("disk", ["/dev/sda", "/dev/nvme0n1", "/dev/disk/by-path/pci-0000:3b:00.0-nvme-1"])
def test_the_disk_forms_the_installer_takes(client, fake, disk):
    assert client.post(PATH, params={**PARAMS, "root_device": disk}).status_code == 202
    assert fake.args[0].input.root_device == disk


@pytest.mark.parametrize("sent", [{}, {"root_device": ""}, {"root_device": " "}])
def test_without_a_root_device_the_run_names_no_disk(client, fake, sent):
    named = {k: v for k, v in PARAMS.items() if k != "root_device"}
    assert client.post(PATH, params={**named, **sent}).status_code == 202
    assert fake.args[0].input == AddServerToUpiInput(cluster=PARAMS["cluster"], server_name=PARAMS["server_names"])


def test_an_empty_optional_parameter_is_not_given(client, fake):
    response = client.post(PATH, params={**PARAMS, "requested_by": "", "bond_mode": "active-backup"})

    assert response.status_code == 202, response.text
    assert (fake.args[0].input.requested_by, fake.args[0].input.bond_mode) == (None, "active-backup")


@pytest.mark.parametrize("params", [
    {**PARAMS, "root_device": "sda"},                          # not a /dev/ path
    {**PARAMS, "root_device": "/dev/disk/by-id/wwn-0x5000"},   # the installer takes no by-id link
    {**PARAMS, "root_device": [DISK, "/dev/sda"]},             # the last one would win
    {**PARAMS, "node_labels": "a=b"},                          # not a parameter
    {**PARAMS, "hostname": "worker-1"},                        # nor this: the Node is named after its server
    {**PARAMS, "server_names": "ocp_r760"},                     # so the server's name must be one a Node can have
    {**PARAMS, "flavor": "c203"},                              # a machine AND a pool
    {**PARAMS, "server_names": ""},                             # neither
    {**PARAMS, "count": 2},                                    # count is a pool's
    {**PARAMS, "zone": "az1"},                                 # so is zone
    {**POOL, "zone": "zone-1"},
    {**POOL, "flavor": "c203-az1"},                            # the zone is its own parameter
    {**POOL, "count": 21},
    {**POOL, "count": 0},
    {**PARAMS, "bond_mode": "balance-rr"},
    {**PARAMS, "server_name": "ocp-r760-tlv-abc1234"},         # the old spelling
    {**PARAMS, "server_names": ["ocp-a", "OCP-A"]},            # one server, twice
    {**PARAMS, "server_names": ["ocp-a", "ocp_b"]},
    {**PARAMS, "server_names": "ocp-a,ocp-b"},                 # a list is the parameter repeated
    {**PARAMS, "server_names": [f"ocp-{n}" for n in range(21)]},
])
def test_the_edge_refuses(client, fake, params):
    assert client.post(PATH, params=params).status_code == 422
    assert fake.args == []


def test_swagger_shows_one_query_parameter_per_field_and_no_body(client):
    operation = client.get("/openapi.json").json()["paths"][PATH]["post"]

    assert "requestBody" not in operation
    params = {p["name"]: p for p in operation["parameters"]}
    assert set(params) == {"cluster", "server_names", "flavor", "zone", "count", "root_device", "bond_mode",
                           "join_timeout_minutes", "requested_by"}
    assert {name for name, p in params.items() if p["required"]} == {"cluster"}
    assert all(p["in"] == "query" and p.get("description") for p in params.values())


def test_a_named_server_already_joining_is_a_409(client, fake):
    fake.busy = {"add-server-to-upi-ocp4-prod-mce-tlv-a_ocp-r760-tlv-abc1234"}
    assert client.post(PATH, params=PARAMS).status_code == 409


def test_several_names_start_one_run_each_and_report_each(client, fake):
    prefix = "add-server-to-upi-ocp4-prod-mce-tlv-a_"
    fake.busy, fake.refuse = {f"{prefix}ocp-b"}, f"{prefix}ocp-c"
    response = client.post(PATH, params={**PARAMS, "server_names": ["OCP-A", "ocp-b", "ocp-c", "ocp-d"]})

    assert response.status_code == 202, response.text
    report = response.json()
    assert (report["started"], report["already_running"], report["failed"]) == (2, 1, 1)
    assert [(r["server_name"], r["workflow_id"], r["status"], r["slot"]) for r in report["results"]] == [
        ("OCP-A", f"{prefix}ocp-a", "started", None), ("ocp-b", f"{prefix}ocp-b", "already_running", None),
        ("ocp-c", f"{prefix}ocp-c", "failed", None), ("ocp-d", f"{prefix}ocp-d", "started", None)]
    assert [(a.input.server_name, a.input.flavor, a.input.root_device) for a in fake.args] == [
        ("OCP-A", None, DISK), ("ocp-d", None, DISK)]


def test_a_flavor_starts_one_run_in_the_first_free_slot(client, fake):
    fake.busy = {f"{SLOT}-az1_1"}
    response = client.post(PATH, params={**POOL, "zone": "AZ1"})

    assert response.status_code == 202, response.text
    assert response.json() == {"workflow_id": f"{SLOT}-az1_2", "run_id": "run-1"}
    run = fake.args[0].input
    assert (run.server_name, run.flavor, run.zone, run.root_device) == (None, "c203", "az1", DISK)


def test_count_starts_that_many_runs_and_reports_each(client, fake):
    fake.busy = {f"{SLOT}_2"}
    report = client.post(PATH, params={**POOL, "count": 3}).json()

    assert (report["started"], report["already_running"], report["failed"]) == (3, 1, 0)
    assert [(r["slot"], r["workflow_id"], r["status"]) for r in report["results"]] == [
        (1, f"{SLOT}_1", "started"), (2, f"{SLOT}_2", "already_running"),
        (3, f"{SLOT}_3", "started"), (4, f"{SLOT}_4", "started")]


def test_a_start_temporal_refuses_ends_the_walk(client, fake):
    fake.refuse = f"{SLOT}_2"
    report = client.post(PATH, params={**POOL, "count": 3}).json()
    assert [r["status"] for r in report["results"]] == ["started", "failed"]

    fake.refuse = f"{SLOT}_1"
    assert client.post(PATH, params=POOL).status_code == 502


def test_a_pool_with_every_slot_busy_is_a_409(client, fake):
    fake.busy = {f"{SLOT}_{slot}" for slot in range(1, 101)}
    assert client.post(PATH, params=POOL).status_code == 409
