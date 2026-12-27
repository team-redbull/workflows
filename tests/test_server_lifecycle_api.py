"""add-server-to-mce trigger: real route, a stand-in Temporal client.

The router is mounted on a bare app so workflow_domains.api's lifespan, which
would connect to Temporal, never runs.
"""

from __future__ import annotations

import json

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic_core import to_json
from temporalio.exceptions import WorkflowAlreadyStartedError

from shared.consts import ADD_SERVER_TO_MCE_WORKFLOW_QUEUE
from shared.models.server_lifecycle import AddServerToMceInput
from workflow_domains.routers.deps import get_temporal_client
from workflow_domains.server_lifecycle import router as router_module

PATH = "/workflows/server-lifecycle/add-server-to-mce"
BODY = {"infra_env": "cisco-m6-bat-yam-64c-512gb", "mce_cluster": "ocp4-mce-bat-yam-01"}


class _FakeHandle:
    def __init__(self, workflow_id: str) -> None:
        self.id = workflow_id
        self.result_run_id = "run-1"


class _FakeClient:
    def __init__(self) -> None:
        self.args: list = []

    async def start_workflow(self, _run, args, *, id: str, task_queue: str):
        assert task_queue == ADD_SERVER_TO_MCE_WORKFLOW_QUEUE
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


def test_without_a_namespace_the_run_targets_inventory(client, fake):
    response = client.post(PATH, json=BODY)

    assert response.status_code == 202
    # The default is written INTO the run's input, so a later change of the
    # default never changes what a recorded run targets.
    assert fake.args[0].input.namespace == "inventory"


def test_an_explicit_namespace_is_kept(client, fake):
    response = client.post(PATH, json={**BODY, "namespace": "multicluster-engine"})

    assert response.status_code == 202
    assert fake.args[0].input.namespace == "multicluster-engine"


def test_an_empty_namespace_is_refused(client):
    assert client.post(PATH, json={**BODY, "namespace": ""}).status_code == 422


@pytest.mark.parametrize("typed", ["prod-mce-bat-yam", "ocp4-prod-mce-bat-yam"])
def test_the_mce_is_accepted_with_or_without_its_ocp4_prefix(client, fake, typed):
    response = client.post(PATH, json={**BODY, "mce_cluster": typed})

    assert response.status_code == 202
    # The run always carries the canonical name — the one the Segments
    # Manager knows and the one the MCE's worker builds its queue from.
    assert fake.args[0].input.mce_cluster == "ocp4-prod-mce-bat-yam"


def test_a_vlan_is_still_refused(client):
    # The edge model stays strict: the VLAN comes from the MCE's segment.
    assert client.post(PATH, json={**BODY, "vlan_id": 24}).status_code == 422


_RENAMED = {
    "install-server": "add-server-to-mce",
    "remove-server": "remove-server-from-mce",
    "uninstall-server": "uninstall-server-from-hc",
    "publish-infraenv-boot": "publish-infraenv-to-pxe-server",
}


@pytest.mark.parametrize("old, new", sorted(_RENAMED.items()))
@pytest.mark.parametrize("body", [BODY, {"anything": "at all"}])
def test_an_old_route_points_at_its_new_one_and_starts_nothing(client, fake, old, new, body):
    # Renamed 2026-11-01. Not an alias: whatever was sent, nothing starts, and
    # the caller is told where to send it instead.
    response = client.post(f"/workflows/server-lifecycle/{old}", json=body)

    assert response.status_code == 410
    assert f"/workflows/server-lifecycle/{new}" in response.json()["detail"]
    assert fake.args == []


def test_the_old_routes_are_not_in_the_api_schema(client):
    paths = client.get("/openapi.json").json()["paths"]
    for old, new in _RENAMED.items():
        assert f"/workflows/server-lifecycle/{new}" in paths
        assert f"/workflows/server-lifecycle/{old}" not in paths


MCE = BODY["mce_cluster"]
SLOT = "add-server-to-mce-" + MCE + "_cisco-m6-bat-yam-64c-512gb_{}"
NAMES = ["ocp-cisco-m6-bat-yam-64c-512gb-WZP1", "ocp-cisco-m6-bat-yam-64c-512gb-WZP2"]


def _named_id(name: str) -> str:
    return f"add-server-to-mce-{MCE}_{name.lower()}"


def _with_temporal(fake, *, running: set[str], fail_on: str | None = None) -> set[str]:
    """Make the fake behave as Temporal does: one RUNNING workflow per id."""
    original = fake.start_workflow

    async def start_workflow(run, args, *, id: str, task_queue: str):
        if id == fail_on:
            raise RuntimeError("Temporal unavailable")
        if id in running:
            raise WorkflowAlreadyStartedError(id, "AddServerToMceWorkflow")
        running.add(id)
        return await original(run, args, id=id, task_queue=task_queue)

    fake.start_workflow = start_workflow
    return running


def test_without_count_it_is_one_run_in_the_first_slot(client, fake):
    response = client.post(PATH, json=BODY)

    assert response.status_code == 202
    # One run, answered as one run - only `count` asks for the report.
    assert response.json() == {"workflow_id": SLOT.format(1), "run_id": "run-1"}
    # The pool picks the server — server-scan allocates the run ONE, so no
    # spares are sized: candidate_count is not even in the run's payload.
    assert fake.args[0].input.server_name is None
    assert b"candidate_count" not in to_json(fake.args[0].input)


@pytest.mark.parametrize("value", [3, 7])
def test_candidate_count_is_refused_saying_why(client, fake, value):
    # Removed 2026-11-17: each run is allocated one server by server-scan.
    response = client.post(PATH, json={**BODY, "candidate_count": value})

    assert response.status_code == 422
    assert "`candidate_count` was removed" in response.text
    assert "allocated ONE server" in response.text
    assert not fake.args


def test_one_install_after_another_both_start(client, fake):
    # Asking the pool again while an install runs is asking for one MORE
    # server, so it takes the next slot - never a 409 (decided 2026-10-24).
    running = _with_temporal(fake, running=set())
    first = client.post(PATH, json=BODY)
    second = client.post(PATH, json=BODY)

    assert (first.status_code, second.status_code) == (202, 202)
    assert [first.json()["workflow_id"], second.json()["workflow_id"]] == [
        SLOT.format(1), SLOT.format(2),
    ]
    assert running == {SLOT.format(1), SLOT.format(2)}
    # Nothing in the second run's input depends on the first: server-scan
    # allocates each its own server.
    assert fake.args[0].input == fake.args[1].input


def test_a_lone_install_and_count_share_the_slots(client, fake):
    _with_temporal(fake, running=set())
    client.post(PATH, json=BODY)
    body = client.post(PATH, json={**BODY, "count": 2}).json()
    after = client.post(PATH, json=BODY).json()

    assert [r["slot"] for r in body["results"]] == [1, 2, 3]
    assert [r["status"] for r in body["results"]] == ["already_running", "started", "started"]
    assert after["workflow_id"] == SLOT.format(4)


def test_a_finished_install_frees_its_slot(client, fake):
    running = _with_temporal(fake, running=set())
    client.post(PATH, json=BODY)
    running.clear()  # the run on _1 closed
    assert client.post(PATH, json=BODY).json()["workflow_id"] == SLOT.format(1)


def test_a_lone_install_with_every_slot_busy_is_409(client, fake):
    _with_temporal(fake, running={SLOT.format(n) for n in range(1, 101)})
    response = client.post(PATH, json=BODY)

    assert response.status_code == 409
    assert "Every slot" in response.json()["detail"]


@pytest.mark.parametrize("extra", [{}, {"server_names": NAMES[0]}])
def test_a_start_temporal_refuses_is_502_with_its_reason(client, fake, extra):
    wid = _named_id(NAMES[0]) if extra else SLOT.format(1)
    _with_temporal(fake, running=set(), fail_on=wid)
    response = client.post(PATH, json={**BODY, **extra})

    assert response.status_code == 502
    assert wid in response.json()["detail"]
    assert "Temporal unavailable" in response.json()["detail"]


@pytest.mark.parametrize(
    "extra",
    [{}, {"count": 2}, {"server_names": NAMES[0]}, {"server_names": NAMES}],
)
def test_every_run_input_is_exactly_add_server_to_mce_input(client, fake, extra):
    # `count` and a list of names are how many runs the ROUTE starts; a run's
    # input is decoded from history on every replay and must stay exactly
    # AddServerToMceInput, one server per run.
    assert client.post(PATH, json={**BODY, **extra}).status_code == 202
    assert fake.args and all(type(a.input) is AddServerToMceInput for a in fake.args)


def test_every_run_field_can_be_sent():
    # The request is its own model, not a subclass of the run's input, so a
    # field added to AddServerToMceInput must be added to it too. The
    # exceptions: `server_name` (the request takes `server_names`),
    # `candidate_count` (on the input only for runs recorded before the
    # allocation) and `allow_unhealthy` (only for runs recorded before
    # `max_health` replaced it); the request refuses both.
    run_fields = set(AddServerToMceInput.model_fields) - {
        "server_name", "candidate_count", "allow_unhealthy",
    }
    assert run_fields <= set(router_module.AddServerToMceRequest.model_fields)


def test_the_old_server_name_field_points_at_server_names(client, fake):
    response = client.post(PATH, json={**BODY, "server_name": NAMES[0]})

    assert response.status_code == 422
    assert "`server_names`" in response.text
    assert not fake.args


@pytest.mark.parametrize("names", [NAMES[0], NAMES])
def test_count_is_only_for_the_pool(client, fake, names):
    # It sizes a draw from the pool; a named server is drawn alone.
    response = client.post(PATH, json={**BODY, "server_names": names, "count": 2})

    assert response.status_code == 422
    assert "send one or the other" in response.text
    assert not fake.args


class TestInstallServerCount:
    """add-server-to-mce with `count`: N servers from ONE InfraEnv's pool, in parallel."""

    def test_count_runs_start_each_on_its_own_slot_id(self, client, fake):
        response = client.post(PATH, json={**BODY, "count": 3})

        assert response.status_code == 202
        body = response.json()
        assert body["started"] == 3 and body["already_running"] == 0
        assert [(r["slot"], r["workflow_id"]) for r in body["results"]] == [
            (1, SLOT.format(1)), (2, SLOT.format(2)), (3, SLOT.format(3)),
        ]
        # Pool draws: the run picks the machine, so the report names none.
        assert all(r["server_name"] is None for r in body["results"])
        assert all(a.input.server_name is None for a in fake.args)
        assert all(a.input.namespace == "inventory" for a in fake.args)

    def test_a_run_on_the_retired_pool_id_does_not_block_count(self, client, fake):
        # Runs started before 2026-10-24 sit on `install-server-<infraEnv>`.
        _with_temporal(fake, running={"install-server-cisco-m6-bat-yam-64c-512gb"})
        body = client.post(PATH, json={**BODY, "count": 2}).json()

        assert body["started"] == 2
        assert [r["workflow_id"] for r in body["results"]] == [SLOT.format(1), SLOT.format(2)]

    def test_every_run_asks_for_one_server_whatever_else_runs_on_the_pool(self, client, fake):
        # server-scan allocates each run its own server, locked: no run sizes
        # spares for the others, so busy slots change nothing in an input.
        _with_temporal(fake, running={SLOT.format(n) for n in (1, 2, 3)})
        client.post(PATH, json={**BODY, "count": 4})
        assert len(fake.args) == 4
        assert all(a.input == fake.args[0].input for a in fake.args)
        assert all(b"candidate_count" not in to_json(a.input) for a in fake.args)

    def test_a_busy_slot_is_stepped_over_and_count_new_runs_still_start(self, client, fake):
        _with_temporal(fake, running={SLOT.format(2)})
        body = client.post(PATH, json={**BODY, "count": 3}).json()

        assert (body["started"], body["already_running"]) == (3, 1)
        assert [(r["slot"], r["status"]) for r in body["results"]] == [
            (1, "started"), (2, "already_running"), (3, "started"), (4, "started"),
        ]

    def test_a_second_batch_while_the_first_runs_adds_more(self, client, fake):
        # A batch of 5, then another 5 while the first installs: ten runs on
        # ten different ids. Which MACHINE each gets is the install lock's job.
        running = _with_temporal(fake, running=set())
        first = client.post(PATH, json={**BODY, "count": 5}).json()
        second = client.post(PATH, json={**BODY, "count": 5}).json()

        assert first["started"] == 5 and second["started"] == 5
        assert [r["workflow_id"] for r in second["results"] if r["status"] == "started"] == [
            SLOT.format(n) for n in range(6, 11)
        ]
        assert len(running) == 10

    def test_a_start_temporal_refuses_stops_the_scan_and_is_reported(self, client, fake):
        _with_temporal(fake, running=set(), fail_on=SLOT.format(2))
        body = client.post(PATH, json={**BODY, "count": 3}).json()

        assert (body["started"], body["failed"]) == (1, 1)
        assert [r["status"] for r in body["results"]] == ["started", "failed"]
        assert "Temporal unavailable" in body["results"][1]["error"]

    def test_the_mce_is_canonical(self, client, fake):
        client.post(PATH, json={**BODY, "mce_cluster": "prod-mce-bat-yam", "count": 1})
        assert fake.args[0].input.mce_cluster == "ocp4-prod-mce-bat-yam"

    @pytest.mark.parametrize(
        "extra",
        [{"count": 0}, {"count": 21}, {"count": 2, "candidate_count": 5},
         {"count": 2, "vlan_id": 24}],
    )
    def test_invalid_requests_are_422(self, client, extra):
        assert client.post(PATH, json={**BODY, **extra}).status_code == 422


class TestInstallServerByName:
    """add-server-to-mce with `server_names`: SPECIFIC machines, one run per name."""

    def test_one_name_is_one_run_on_its_named_id(self, client, fake):
        response = client.post(PATH, json={**BODY, "server_names": NAMES[0]})

        assert response.status_code == 202
        assert response.json() == {"workflow_id": _named_id(NAMES[0]), "run_id": "run-1"}
        assert fake.args[0].input.server_name == NAMES[0]

    def test_one_name_already_installing_is_409(self, client, fake):
        _with_temporal(fake, running={_named_id(NAMES[0])})
        response = client.post(PATH, json={**BODY, "server_names": NAMES[0]})

        assert response.status_code == 409
        assert NAMES[0] in response.json()["detail"]

    def test_a_list_starts_one_run_per_name(self, client, fake):
        response = client.post(PATH, json={**BODY, "server_names": NAMES})

        assert response.status_code == 202
        body = response.json()
        assert body["started"] == 2
        assert [(r["server_name"], r["workflow_id"], r["slot"]) for r in body["results"]] == [
            (name, _named_id(name), None) for name in NAMES
        ]
        assert sorted(a.input.server_name for a in fake.args) == NAMES
        assert {a.input.infra_env for a in fake.args} == {BODY["infra_env"]}
        assert {a.input.namespace for a in fake.args} == {"inventory"}

    def test_a_list_of_one_is_still_a_report(self, client, fake):
        # The reply follows what was sent: a list is always answered per run,
        # so a caller iterating `results` never meets the single shape.
        body = client.post(PATH, json={**BODY, "server_names": NAMES[:1]}).json()
        assert body["started"] == 1 and len(body["results"]) == 1

    def test_a_name_already_installing_is_reported_and_the_rest_start(self, client, fake):
        _with_temporal(fake, running={_named_id(NAMES[0])})
        body = client.post(PATH, json={**BODY, "server_names": NAMES}).json()

        assert (body["started"], body["already_running"]) == (1, 1)
        assert {r["server_name"]: r["status"] for r in body["results"]} == {
            NAMES[0]: "already_running", NAMES[1]: "started",
        }

    def test_a_name_and_a_list_holding_it_are_one_run(self, client, fake):
        # The same machine asked for twice is ONE run, never two.
        _with_temporal(fake, running=set())
        assert client.post(PATH, json={**BODY, "server_names": NAMES[0]}).status_code == 202
        body = client.post(PATH, json={**BODY, "server_names": NAMES}).json()

        assert [r["status"] for r in body["results"]] == ["already_running", "started"]

    def test_named_runs_and_pool_runs_do_not_collide(self, client, fake):
        # 5 from the pool, then 5 by name: ten runs on ten ids. The ids cannot
        # tell whether a named machine is one a pool run already took — the
        # install lock does, and the named run fails rather than install twice.
        names = [f"ocp-cisco-m6-bat-yam-64c-512gb-WZP{n}" for n in range(1, 6)]
        running = _with_temporal(fake, running=set())
        pool = client.post(PATH, json={**BODY, "count": 5}).json()
        named = client.post(PATH, json={**BODY, "server_names": names}).json()

        assert pool["started"] == 5 and named["started"] == 5
        assert len(running) == 10

    def test_a_refused_start_does_not_stop_the_others(self, client, fake):
        _with_temporal(fake, running=set(), fail_on=_named_id(NAMES[0]))
        body = client.post(PATH, json={**BODY, "server_names": NAMES}).json()

        assert (body["started"], body["failed"]) == (1, 1)
        assert "Temporal unavailable" in body["results"][0]["error"]

    def test_the_mce_is_canonical(self, client, fake):
        client.post(PATH, json={**BODY, "server_names": NAMES, "mce_cluster": "prod-mce-bat-yam"})
        assert {a.input.mce_cluster for a in fake.args} == {"ocp4-prod-mce-bat-yam"}

    def test_a_name_listed_twice_is_refused(self, client, fake):
        # Case-insensitively: the run id lowercases the name.
        names = [NAMES[0], NAMES[0].lower()]
        response = client.post(PATH, json={**BODY, "server_names": names})

        assert response.status_code == 422
        assert not fake.args

    @pytest.mark.parametrize(
        "server_names",
        ["", [], [""], [f"ocp-x-{n}" for n in range(21)], 5, {"name": "ocp-x"}],
    )
    def test_invalid_names_are_422(self, client, fake, server_names):
        response = client.post(PATH, json={**BODY, "server_names": server_names})

        assert response.status_code == 422
        assert not fake.args
        # ONE error saying what is wrong — not one per shape (string, list)
        # the value failed to be, which put "Input should be a valid string"
        # in front of a list's real complaint.
        errors = response.json()["detail"]
        assert len(errors) == 1
        assert "valid string" not in errors[0]["msg"]


class TestRemoveServer:
    """remove-server-from-mce takes `server_names` as add-server-to-mce does (the operator, 2026-11-26).

    One name is one run and a 409 while it runs; a list is one run per name and
    a per-run report. Each run's input is still ONE server.
    """

    PATH = "/workflows/server-lifecycle/remove-server-from-mce"
    SERVER = "ocp-cisco-m6-bat-yam-64c-512gb-FCH0001"
    BODY = {"server_names": SERVER, "mce_cluster": "ocp4-mce-bat-yam-01"}

    @staticmethod
    def _id(name: str) -> str:
        # One id per machine, however its serial was typed.
        return f"remove-server-from-mce-{name.lower()}"

    def _post(self, fake, body):
        # _FakeUninstallClient is Temporal as any start route meets it: one
        # RUNNING workflow per id, the queue and input recorded.
        return _uninstall_client(fake).post(self.PATH, json={**self.BODY, **body})

    def test_one_name_is_one_run_on_its_own_queue_and_id(self):
        from shared.consts import REMOVE_SERVER_FROM_MCE_WORKFLOW_QUEUE
        from shared.models.server_lifecycle import RemoveServerFromMceInput

        fake = _FakeUninstallClient()
        response = self._post(fake, {})

        assert response.status_code == 202
        assert response.json() == {"workflow_id": self._id(self.SERVER), "run_id": "run-1"}
        [(_, queue, run_input)] = fake.started
        assert queue == REMOVE_SERVER_FROM_MCE_WORKFLOW_QUEUE
        # Exactly the history model: one server, the namespace defaulted here.
        assert type(run_input) is RemoveServerFromMceInput
        assert run_input == RemoveServerFromMceInput(
            server_name=self.SERVER, mce_cluster="ocp4-mce-bat-yam-01", namespace="inventory"
        )

    def test_an_explicit_namespace_is_kept(self):
        fake = _FakeUninstallClient()
        self._post(fake, {"namespace": "lab-kv"})
        assert fake.started[0][2].namespace == "lab-kv"

    @pytest.mark.parametrize("typed", ["prod-mce-bat-yam", "ocp4-prod-mce-bat-yam"])
    def test_the_mce_is_accepted_with_or_without_its_ocp4_prefix(self, typed):
        fake = _FakeUninstallClient()
        assert self._post(fake, {"mce_cluster": typed}).status_code == 202
        assert fake.started[0][2].mce_cluster == "ocp4-prod-mce-bat-yam"

    def test_one_name_already_being_removed_is_409(self):
        fake = _FakeUninstallClient(running={self._id(self.SERVER)})
        response = self._post(fake, {"server_names": self.SERVER.lower()})
        assert response.status_code == 409 and self.SERVER.lower() in response.json()["detail"]

    def test_a_start_temporal_refuses_is_502_with_its_reason(self):
        fake = _FakeUninstallClient(fail_on=self._id(self.SERVER))
        response = self._post(fake, {})
        assert response.status_code == 502 and "Temporal unavailable" in response.json()["detail"]

    def test_a_list_is_one_run_per_name_with_a_report(self):
        third = "ocp-cisco-m6-bat-yam-64c-512gb-WZP3"
        fake = _FakeUninstallClient(running={self._id(NAMES[1])}, fail_on=self._id(third))
        response = self._post(fake, {"server_names": [*NAMES, third], "namespace": "lab-kv"})

        assert response.status_code == 202
        body = response.json()
        assert (body["started"], body["already_running"], body["failed"]) == (1, 1, 1)
        assert [(r["server_name"], r["workflow_id"], r["status"]) for r in body["results"]] == [
            (NAMES[0], self._id(NAMES[0]), "started"),
            (NAMES[1], self._id(NAMES[1]), "already_running"),
            (third, self._id(third), "failed"),
        ]
        assert body["results"][2]["error"] == "Temporal unavailable"
        # A refused name stops none of the others; each run is ONE server.
        assert [(i, run_input.server_name, run_input.namespace) for i, _, run_input in fake.started] == [
            (self._id(NAMES[0]), NAMES[0], "lab-kv")
        ]

    def test_a_list_of_one_is_still_a_report(self):
        body = self._post(_FakeUninstallClient(), {"server_names": [self.SERVER]}).json()
        assert body["started"] == 1 and len(body["results"]) == 1

    @pytest.mark.parametrize(
        ("body", "words"),
        [
            ({"server_names": []}, "lists no server"),
            ({"server_names": ""}, "cannot be empty"),
            ({"server_names": [NAMES[0], NAMES[0].lower()]}, "more than once"),
            ({"server_names": [f"ocp-x-{n}" for n in range(21)]}, "at most 20"),
            ({"server_names": None}, "server_names"),
            ({"mce_cluster": ""}, "mce_cluster"),
            ({"force": True}, "extra"),
            ({"count": 2}, "extra"),
        ],
    )
    def test_anything_else_is_422_and_starts_nothing(self, body, words):
        fake = _FakeUninstallClient()
        response = self._post(fake, body)
        assert response.status_code == 422
        assert words in response.text
        assert fake.started == []

    def test_server_names_is_required(self):
        fake = _FakeUninstallClient()
        response = _uninstall_client(fake).post(self.PATH, json={"mce_cluster": "ocp4-mce-bat-yam-01"})
        assert response.status_code == 422 and "server_names" in response.text
        assert fake.started == []

    def test_the_old_server_name_field_points_at_server_names(self):
        fake = _FakeUninstallClient()
        response = _uninstall_client(fake).post(
            self.PATH, json={"server_name": self.SERVER, "mce_cluster": "ocp4-mce-bat-yam-01"}
        )
        assert response.status_code == 422
        assert "`server_name` is now `server_names`" in response.text
        assert fake.started == []

    def test_every_run_field_can_be_sent(self):
        # Its own model, not a subclass of the run's input: a field added to
        # RemoveServerFromMceInput must be added to the request too.
        from shared.models.server_lifecycle import RemoveServerFromMceInput

        run_fields = set(RemoveServerFromMceInput.model_fields) - {"server_name"}
        assert run_fields <= set(router_module.RemoveServerFromMceRequest.model_fields)


class TestPublishInfraEnvBoot:
    PATH = "/workflows/server-lifecycle/publish-infraenv-to-pxe-server"
    BODY = {"mce_cluster": "mce-bat-yam-01", "infra_env": "cisco-m6-bat-yam-64c-512gb"}

    @pytest.fixture
    def client(self, fake: _FakeClient) -> TestClient:
        from shared.consts import PUBLISH_INFRAENV_TO_PXE_SERVER_WORKFLOW_QUEUE

        async def start_workflow(_run, args, *, id: str, task_queue: str):
            assert task_queue == PUBLISH_INFRAENV_TO_PXE_SERVER_WORKFLOW_QUEUE
            fake.args.append(args)
            return _FakeHandle(id)

        fake.start_workflow = start_workflow
        app = FastAPI()
        app.include_router(router_module.router)
        app.dependency_overrides[get_temporal_client] = lambda: fake
        return TestClient(app)

    def test_the_run_carries_the_canonical_mce_and_inventory_by_default(self, client, fake):
        response = client.post(self.PATH, json=self.BODY)
        assert response.status_code == 202
        run_input = fake.args[0].input
        # The MCE name is the entry's directory on the PXE VM, so both
        # spellings must land on one file.
        assert run_input.mce_cluster == "ocp4-mce-bat-yam-01"
        assert run_input.namespace == "inventory"
        assert response.json()["workflow_id"] == (
            "publish-infraenv-to-pxe-server-ocp4-mce-bat-yam-01-cisco-m6-bat-yam-64c-512gb"
        )

    def test_an_explicit_namespace_is_kept(self, client, fake):
        client.post(self.PATH, json={**self.BODY, "namespace": "lab-kv"})
        assert fake.args[0].input.namespace == "lab-kv"

    @pytest.mark.parametrize("missing", ["mce_cluster", "infra_env"])
    def test_both_names_are_required(self, client, missing):
        body = {k: v for k, v in self.BODY.items() if k != missing}
        assert client.post(self.PATH, json=body).status_code == 422

    def test_unknown_fields_are_refused(self, client):
        assert client.post(self.PATH, json={**self.BODY, "ipxe_url": "http://x"}).status_code == 422


# --- update-nodepool ------------------------------------------------------------------------


class _FakeNodePoolClient:
    """Temporal, as the update-nodepool route meets it: runs by id, each RUNNING or closed."""

    def __init__(self, statuses: dict | None = None) -> None:
        self.statuses = statuses or {}
        self.started: list[tuple[str, str, object]] = []

    def get_workflow_handle(self, workflow_id: str):
        client = self

        class _Handle:
            async def describe(self):
                from temporalio.service import RPCError, RPCStatusCode

                if workflow_id not in client.statuses:
                    raise RPCError("not found", RPCStatusCode.NOT_FOUND, b"")
                return type("Description", (), {"status": client.statuses[workflow_id]})()

        return _Handle()

    async def start_workflow(self, _run, args, *, id: str, task_queue: str):
        from temporalio.client import WorkflowExecutionStatus

        if self.statuses.get(id) == WorkflowExecutionStatus.RUNNING:
            raise WorkflowAlreadyStartedError(id, "UpdateNodePoolWorkflow")
        self.started.append((id, task_queue, args.input))
        return _FakeHandle(id)


class TestUpdateNodePool:
    PATH = "/workflows/server-lifecycle/update-nodepool"
    BODY = {"mce_cluster": "mce-a", "cluster": "ocp4-prod-alpha", "replicas": 9, "nodepool": "prod-alpha-zone-c"}

    def _client(self, fake: _FakeNodePoolClient) -> TestClient:
        app = FastAPI()
        app.include_router(router_module.router)
        app.dependency_overrides[get_temporal_client] = lambda: fake
        return TestClient(app)

    def test_it_starts_one_run_per_cluster_with_the_canonical_mce(self):
        from shared.consts import UPDATE_NODEPOOL_WORKFLOW_QUEUE

        fake = _FakeNodePoolClient()
        response = self._client(fake).post(self.PATH, json=self.BODY)
        assert response.status_code == 202
        assert response.json()["workflow_id"] == "update-nodepool-ocp4-prod-alpha"
        [(workflow_id, queue, run_input)] = fake.started
        assert queue == UPDATE_NODEPOOL_WORKFLOW_QUEUE
        assert (run_input.mce_cluster, run_input.cluster, run_input.replicas, run_input.nodepool) == (
            "ocp4-mce-a", "ocp4-prod-alpha", 9, "prod-alpha-zone-c",
        )
        assert (run_input.infra_env_kind, run_input.scale_down_policy, run_input.server_names) == (None, None, None)

    def test_zero_replicas_is_allowed(self):
        fake = _FakeNodePoolClient()
        assert self._client(fake).post(self.PATH, json={**self.BODY, "replicas": 0}).status_code == 202

    def test_a_run_already_in_flight_for_the_cluster_is_a_409(self):
        from temporalio.client import WorkflowExecutionStatus

        fake = _FakeNodePoolClient({"update-nodepool-ocp4-prod-alpha": WorkflowExecutionStatus.RUNNING})
        response = self._client(fake).post(self.PATH, json=self.BODY)
        assert response.status_code == 409 and "already in flight" in response.json()["detail"]

    def test_a_running_upgrade_of_the_cluster_is_a_409_and_starts_nothing(self):
        from temporalio.client import WorkflowExecutionStatus

        fake = _FakeNodePoolClient({"upgrade-cluster-ocp4-prod-alpha": WorkflowExecutionStatus.RUNNING})
        response = self._client(fake).post(self.PATH, json=self.BODY)
        assert response.status_code == 409 and "upgrade-cluster-ocp4-prod-alpha is running" in response.json()["detail"]
        assert fake.started == []

    def test_a_finished_upgrade_is_no_reason_to_wait(self):
        from temporalio.client import WorkflowExecutionStatus

        fake = _FakeNodePoolClient({"upgrade-cluster-ocp4-prod-alpha": WorkflowExecutionStatus.COMPLETED})
        assert self._client(fake).post(self.PATH, json=self.BODY).status_code == 202

    @pytest.mark.parametrize(
        "change",
        [{"replicas": -1}, {"nodepool": "Zone_C"}, {"cluster": "ocp4/prod"}, {"force": True},
         {"scale_down_policy": "random"}, {"server_names": []}, {"server_names": [""]},
         {"server_names": ["ocp-a", "OCP-A"]}, {"server_names": [f"ocp-{n}" for n in range(21)]}],
    )
    def test_what_the_edge_refuses(self, change):
        fake = _FakeNodePoolClient()
        assert self._client(fake).post(self.PATH, json={**self.BODY, **change}).status_code == 422
        assert fake.started == []

    @pytest.mark.parametrize("missing", ["mce_cluster", "cluster", "replicas", "nodepool"])
    def test_every_field_is_required(self, missing):
        body = {k: v for k, v in self.BODY.items() if k != missing}
        assert self._client(_FakeNodePoolClient()).post(self.PATH, json=body).status_code == 422

    @pytest.mark.parametrize("kind", ["dell-r660-128c", None])
    def test_an_infraenv_kind_is_refused_saying_name_the_nodepool(self, kind):
        """Removed on 2026-11-18 (the operator: "no need infraenv kind"), with or without `nodepool`."""
        fake = _FakeNodePoolClient()
        body = {k: v for k, v in self.BODY.items() if k != "nodepool"} | {"infra_env_kind": kind}
        for sent in (body, body | {"nodepool": "prod-alpha-zone-c"}):
            response = self._client(fake).post(self.PATH, json=sent)
            assert response.status_code == 422 and "`infra_env_kind` was removed" in response.text
        assert fake.started == []

    def test_the_kind_is_out_of_the_schema(self):
        app = FastAPI()
        app.include_router(router_module.router)
        schema = TestClient(app).get("/openapi.json").json()["components"]["schemas"]["UpdateNodePoolRequest"]
        assert "infra_env_kind" not in schema["properties"]
        assert {"nodepool", "scale_down_policy", "server_names"} <= set(schema["properties"])

    def test_a_scale_down_policy_reaches_the_run(self):
        fake = _FakeNodePoolClient()
        assert self._client(fake).post(self.PATH, json=self.BODY | {"scale_down_policy": "least-utilized"}).status_code == 202
        [(_id, _queue, run_input)] = fake.started
        assert run_input.scale_down_policy.value == "least-utilized" and run_input.server_names is None

    @pytest.mark.parametrize(("sent", "run"), [("ocp-R660-1", ["ocp-R660-1"]), (["a", "b"], ["a", "b"])])
    def test_server_names_reach_the_run_as_a_list(self, sent, run):
        fake = _FakeNodePoolClient()
        assert self._client(fake).post(self.PATH, json=self.BODY | {"server_names": sent}).status_code == 202
        [(_id, _queue, run_input)] = fake.started
        assert run_input.server_names == run and run_input.scale_down_policy is None

    def test_a_policy_and_names_together_are_refused(self):
        fake = _FakeNodePoolClient()
        response = self._client(fake).post(
            self.PATH, json=self.BODY | {"scale_down_policy": "fewest-pods", "server_names": ["ocp-a"]}
        )
        assert response.status_code == 422 and "`scale_down_policy` OR `server_names`" in response.text
        assert fake.started == []

    _EXAMPLE = {
        "mce_cluster": "string", "cluster": "string", "nodepool": "string",
        "replicas": "integer", "scale_down_policy": "", "server_names": "",
    }

    def test_swagger_offers_placeholders_not_a_made_up_cluster(self):
        # The operator, 2026-11-26: Swagger otherwise makes up a random string
        # matching `cluster`'s and `nodepool`'s pattern for the Example Value.
        spec = self._client(_FakeNodePoolClient()).get("/openapi.json").json()
        body = spec["paths"][self.PATH]["post"]["requestBody"]
        media = body["content"]["application/json"]
        assert media["example"] == self._EXAMPLE
        # Merged into the generated body: the schema is still the model's.
        assert media["schema"] == {"$ref": "#/components/schemas/UpdateNodePoolRequest"}
        assert body["required"] is True

    def test_the_example_sent_unedited_is_a_422_naming_replicas_only(self):
        fake = _FakeNodePoolClient()
        response = self._client(fake).post(self.PATH, json=self._EXAMPLE)
        assert response.status_code == 422
        assert [error["loc"] for error in response.json()["detail"]] == [["body", "replicas"]]
        assert fake.started == []

    def test_the_example_filled_in_leaves_the_empty_fields_unsent(self):
        fake = _FakeNodePoolClient()
        filled = self._EXAMPLE | self.BODY
        assert self._client(fake).post(self.PATH, json=filled).status_code == 202
        [(_id, _queue, run_input)] = fake.started
        assert (run_input.scale_down_policy, run_input.server_names) == (None, None)

    @pytest.mark.parametrize("empty", ["scale_down_policy", "server_names"])
    def test_one_empty_field_next_to_the_other_set_is_no_conflict(self, empty):
        fake = _FakeNodePoolClient()
        other = {"scale_down_policy": "fewest-pods"} if empty == "server_names" else {"server_names": "ocp-a"}
        assert self._client(fake).post(self.PATH, json=self.BODY | other | {empty: ""}).status_code == 202


# --- uninstall-server-from-hc -----------------------------------------------------------------

UNINSTALL = "/workflows/server-lifecycle/uninstall-server-from-hc"
UNINSTALL_BODY = {"mce_cluster": "mce-bat-yam-01"}


class _FakeUninstallClient:
    """Temporal, as the uninstall route meets it: one RUNNING workflow per id."""

    def __init__(self, running: set[str] | None = None, fail_on: str | None = None) -> None:
        self.started: list[tuple[str, str, object]] = []
        self.running = running if running is not None else set()
        self.fail_on = fail_on

    async def start_workflow(self, _run, args, *, id: str, task_queue: str):
        if id == self.fail_on:
            raise RuntimeError("Temporal unavailable")
        if id in self.running:
            raise WorkflowAlreadyStartedError(id, "UninstallServerFromHcWorkflow")
        self.running.add(id)
        self.started.append((id, task_queue, args.input))
        return _FakeHandle(id)


def _uninstall_client(fake) -> TestClient:
    app = FastAPI()
    app.include_router(router_module.router)
    app.dependency_overrides[get_temporal_client] = lambda: fake
    return TestClient(app)


def _uninstall_id(name: str) -> str:
    return f"uninstall-server-from-hc-{name.lower()}"


class TestUninstallServer:
    def test_one_name_is_one_run_on_its_own_queue_and_id(self):
        from shared.consts import UNINSTALL_SERVER_FROM_HC_WORKFLOW_QUEUE
        from shared.models.server_lifecycle import UninstallServerFromHcInput

        fake = _FakeUninstallClient()
        response = _uninstall_client(fake).post(UNINSTALL, json={**UNINSTALL_BODY, "server_names": NAMES[0]})

        assert response.status_code == 202
        assert response.json() == {"workflow_id": _uninstall_id(NAMES[0]), "run_id": "run-1"}
        [(workflow_id, queue, run_input)] = fake.started
        assert queue == UNINSTALL_SERVER_FROM_HC_WORKFLOW_QUEUE
        # The run's input is exactly the history model: one server, the MCE
        # canonical, the namespace defaulted here at the edge.
        assert type(run_input) is UninstallServerFromHcInput
        assert run_input == UninstallServerFromHcInput(
            server_name=NAMES[0], mce_cluster="ocp4-mce-bat-yam-01", namespace="inventory"
        )

    def test_one_name_already_uninstalling_is_409(self):
        fake = _FakeUninstallClient(running={_uninstall_id(NAMES[0])})
        response = _uninstall_client(fake).post(UNINSTALL, json={**UNINSTALL_BODY, "server_names": NAMES[0]})
        assert response.status_code == 409 and NAMES[0] in response.json()["detail"]

    def test_the_same_machine_typed_in_another_case_is_the_same_run(self):
        fake = _FakeUninstallClient(running={_uninstall_id(NAMES[0])})
        response = _uninstall_client(fake).post(
            UNINSTALL, json={**UNINSTALL_BODY, "server_names": NAMES[0].upper()}
        )
        assert response.status_code == 409

    def test_a_start_temporal_refuses_is_502_with_its_reason(self):
        fake = _FakeUninstallClient(fail_on=_uninstall_id(NAMES[0]))
        response = _uninstall_client(fake).post(UNINSTALL, json={**UNINSTALL_BODY, "server_names": NAMES[0]})
        assert response.status_code == 502 and "Temporal unavailable" in response.json()["detail"]

    def test_a_list_is_one_run_per_name_with_a_report(self):
        fake = _FakeUninstallClient(running={_uninstall_id(NAMES[1])})
        response = _uninstall_client(fake).post(
            UNINSTALL, json={**UNINSTALL_BODY, "server_names": NAMES, "namespace": "lab-kv"}
        )

        assert response.status_code == 202
        body = response.json()
        assert (body["started"], body["already_running"], body["failed"]) == (1, 1, 0)
        assert [(r["server_name"], r["workflow_id"], r["status"]) for r in body["results"]] == [
            (NAMES[0], _uninstall_id(NAMES[0]), "started"),
            (NAMES[1], _uninstall_id(NAMES[1]), "already_running"),
        ]
        assert {run_input.namespace for _, _, run_input in fake.started} == {"lab-kv"}

    def test_a_list_of_one_is_still_a_report(self):
        body = _uninstall_client(_FakeUninstallClient()).post(
            UNINSTALL, json={**UNINSTALL_BODY, "server_names": NAMES[:1]}
        ).json()
        assert body["started"] == 1 and len(body["results"]) == 1

    @pytest.mark.parametrize(
        ("body", "words"),
        [
            ({}, "server_names"),
            ({"server_names": []}, "lists no server"),
            ({"server_names": ""}, "cannot be empty"),
            ({"server_names": [NAMES[0], NAMES[0].lower()]}, "more than once"),
            ({"server_names": [f"ocp-x-{n}" for n in range(21)]}, "at most 20"),
            ({"server_names": NAMES[0], "count": 2}, "extra"),
            ({"server_names": NAMES[0], "node_pool": "np-1"}, "extra"),
            ({"server_names": NAMES[0], "hosted_cluster": "hc-01"}, "extra"),
            ({"server_name": NAMES[0]}, "`server_names`"),
            ({"server_names": NAMES[0], "mce_cluster": ""}, "mce_cluster"),
        ],
    )
    def test_anything_else_is_422_and_starts_nothing(self, body, words):
        fake = _FakeUninstallClient()
        response = _uninstall_client(fake).post(UNINSTALL, json={**UNINSTALL_BODY, **body})
        assert response.status_code == 422
        assert words in response.text
        assert fake.started == []

    @pytest.mark.parametrize("keep", [True, False])
    @pytest.mark.parametrize("names", [NAMES[0], NAMES])
    def test_keep_inventory_was_removed_and_says_so(self, keep, names):
        # Removed 2026-11-02: every uninstall ends in remove-server-from-mce.
        # Refused whatever its value, with what to do, and nothing started.
        fake = _FakeUninstallClient()
        response = _uninstall_client(fake).post(
            UNINSTALL, json={**UNINSTALL_BODY, "server_names": names, "keep_inventory": keep}
        )
        assert response.status_code == 422
        assert "`keep_inventory` was removed" in response.text
        assert "remove-server-from-mce" in response.text
        assert fake.started == []

    def test_no_run_is_ever_started_to_stay_in_the_inventory(self):
        fake = _FakeUninstallClient()
        response = _uninstall_client(fake).post(UNINSTALL, json={**UNINSTALL_BODY, "server_names": NAMES})
        assert response.status_code == 202
        assert [run_input.keep_inventory for _, _, run_input in fake.started] == [False, False]

    def test_a_mistyped_field_is_422_never_ignored(self):
        fake = _FakeUninstallClient()
        response = _uninstall_client(fake).post(
            UNINSTALL, json={**UNINSTALL_BODY, "server_names": NAMES[0], "keep_inventry": True}
        )
        assert response.status_code == 422 and fake.started == []

    def test_every_run_field_can_be_sent(self):
        # Its own model, not a subclass of the run's input: a field added to
        # UninstallServerFromHcInput must be added to the request too.
        # `keep_inventory` is retired: on the run's input only for recorded runs.
        from shared.models.server_lifecycle import UninstallServerFromHcInput

        run_fields = set(UninstallServerFromHcInput.model_fields) - {"server_name", "keep_inventory"}
        assert run_fields <= set(router_module.UninstallServerFromHcRequest.model_fields)


class TestMaxHealth:
    """`max_health`: the worst server-scan tier a run accepts (the operator, 2026-11-26).

    It replaced the hidden `allow_unhealthy`: a level, shown in Swagger with its
    default, for a pool draw and named servers alike.
    """

    _TIERS = ["HEALTHY", "WARNING", "MAJOR", "CRITICAL"]

    def test_swagger_shows_it_with_every_tier_and_healthy_as_the_default(self, client):
        schema = client.get("/openapi.json").json()["components"]["schemas"]["AddServerToMceRequest"]
        field = schema["properties"]["max_health"]

        assert field["enum"] == self._TIERS
        assert field["default"] == "HEALTHY"
        assert "max_health" not in schema.get("required", [])
        assert "allow_unhealthy" not in schema["properties"]

    def test_unsent_every_run_asks_for_healthy(self, client, fake):
        assert client.post(PATH, json=BODY).status_code == 202
        assert fake.args[0].input.max_health == "HEALTHY"

    @pytest.mark.parametrize("tier", _TIERS)
    @pytest.mark.parametrize(
        "extra",
        [{}, {"count": 2}, {"server_names": NAMES[0]}, {"server_names": NAMES}],
        ids=["pool", "count", "one-name", "names"],
    )
    def test_each_tier_is_carried_into_every_run(self, client, fake, tier, extra):
        response = client.post(PATH, json={**BODY, **extra, "max_health": tier})

        assert response.status_code == 202
        assert fake.args and all(a.input.max_health == tier for a in fake.args)

    @pytest.mark.parametrize("sent", ["major", "Major", "mAjOr", "MAJOR"])
    def test_any_case_is_accepted_and_the_run_carries_server_scans_spelling(self, client, fake, sent):
        # The operator, 2026-11-26: case does not matter to the caller; the run's
        # input — and so server-scan, history and the Temporal UI — sees MAJOR.
        assert client.post(PATH, json={**BODY, "max_health": sent}).status_code == 202
        assert fake.args[0].input.max_health == "MAJOR"

    @pytest.mark.parametrize("value", ["UNKNOWN", "unknown", "INFO", "high", " MAJOR", "", 2, None])
    def test_anything_but_a_tier_is_422(self, client, fake, value):
        # UNKNOWN is in no tier (server-scan answers it with a 400); whitespace
        # around a tier and a null are not one either.
        response = client.post(PATH, json={**BODY, "max_health": value})
        assert response.status_code == 422
        assert "max_health" in response.text
        assert not fake.args

    @pytest.mark.parametrize("value", [True, False])
    @pytest.mark.parametrize("extra", [{}, {"server_names": NAMES[0]}], ids=["pool", "named"])
    def test_allow_unhealthy_was_replaced_and_says_by_what(self, client, fake, value, extra):
        response = client.post(PATH, json={**BODY, **extra, "allow_unhealthy": value})

        assert response.status_code == 422
        assert "`allow_unhealthy` was removed" in response.text
        assert "`max_health`" in response.text
        assert not fake.args

    def test_no_run_carries_allow_unhealthy_any_more(self, client, fake):
        # On the run's input only for runs recorded with it: quiet at its
        # default, so a new run's payload does not even name it.
        assert client.post(PATH, json={**BODY, "server_names": NAMES[0]}).status_code == 202
        run_input = fake.args[0].input
        assert run_input.allow_unhealthy is False
        assert b"allow_unhealthy" not in to_json(run_input)


class TestTheHiddenExpertFields:
    """`namespace`, `labels`: out of Swagger, still working (the operator, 2026-11-09).

    A request in Swagger is `infra_env` + `mce_cluster` + `count` or `server_names`,
    and `max_health`. The expert knobs are hidden there — and must keep their
    defaults unsent and do exactly what they did when sent, so they are pinned
    here. (`candidate_count` was the third, until each run was allocated one
    server: now a 422.)
    """

    _HIDDEN = ("namespace", "labels")

    def test_they_are_not_in_the_request_schema_nor_named_in_the_route(self, client):
        spec = client.get("/openapi.json").json()
        schema = spec["components"]["schemas"]["AddServerToMceRequest"]
        assert not set(self._HIDDEN) & set(schema["properties"])
        assert set(schema["properties"]) == {
            "infra_env", "mce_cluster", "server_names", "count", "max_health",
        }
        route = json.dumps(spec["paths"][PATH]) + json.dumps(schema)
        assert "candidate_count" not in route and "`labels`" not in route

    def test_unsent_they_keep_their_defaults(self, client, fake):
        assert client.post(PATH, json=BODY).status_code == 202
        run_input = fake.args[0].input
        assert (run_input.namespace, run_input.labels) == ("inventory", {})

    def test_sent_they_are_used(self, client, fake):
        body = {**BODY, "namespace": "lab-kv", "labels": {"team": "redbull"}}
        assert client.post(PATH, json=body).status_code == 202
        run_input = fake.args[0].input
        assert (run_input.namespace, run_input.labels) == ("lab-kv", {"team": "redbull"})

    @pytest.mark.parametrize(
        "bad", [{"namespace": ""}, {"labels": {"a": 1}}],
        ids=["empty-namespace", "non-string-label"],
    )
    def test_sent_they_are_still_validated(self, client, fake, bad):
        assert client.post(PATH, json={**BODY, **bad}).status_code == 422
        assert not fake.args
