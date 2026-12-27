"""Server-lifecycle HTTP surface — the domain's workflows, one path each.

ASYNC trigger: POST returns 202 with the workflow id immediately and the caller
polls GET /workflows/runs/{workflow_id} (workflow_domains/routers/runs.py) for
progress/result. Async even though the run is short, because the id IS the
dedup key — handing it back at once is what lets a caller re-poll, or recognise
a duplicate, rather than holding one HTTP connection open through a bounded
registration wait that can take minutes.

PATHS ARE `/workflows/<domain>/<workflow>`. The domain prefix lives here and
every workflow in the domain adds its own path under it — a domain holds many
workflows, so it can never be the endpoint of one of them: add-server-to-mce,
remove-server-from-mce, uninstall-server-from-hc, publish-infraenv-to-pxe-server
and update-nodepool each add a path (update-nodepool's two children,
scale-up-nodepool and scale-down-nodepool, have none: the parent plans them).

Their paths before 2026-11-01 — install-server, remove-server, uninstall-server
and publish-infraenv-boot — answer 410 naming the new one, whatever the body
(_RENAMED_PATHS, at the bottom). Never aliases: nothing keeps an old name alive
in the API by default.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from functools import partial
from typing import Annotated, Any, Literal, TypeVar

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from pydantic.json_schema import SkipJsonSchema
from temporalio.client import Client, WorkflowExecutionStatus
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from shared.cluster_names import canonical_mce_cluster
from shared.consts import (
    ADD_SERVER_TO_MCE_WORKFLOW_QUEUE,
    PUBLISH_INFRAENV_TO_PXE_SERVER_WORKFLOW_QUEUE,
    REMOVE_SERVER_FROM_MCE_WORKFLOW_QUEUE,
    UNINSTALL_SERVER_FROM_HC_WORKFLOW_QUEUE,
    UPDATE_NODEPOOL_WORKFLOW_QUEUE,
)
from shared.models.server_lifecycle import (
    AddServerToMceInput,
    AddServerToMceRunArgs,
    MaxHealth,
    PublishInfraEnvToPxeServerInput,
    PublishInfraEnvToPxeServerRunArgs,
    RemoveServerFromMceInput,
    RemoveServerFromMceRunArgs,
    ScaleDownPolicy,
    UninstallServerFromHcInput,
    UninstallServerFromHcRunArgs,
    UpdateNodePoolInput,
    UpdateNodePoolRunArgs,
)
from shared.workflow_ids import (
    add_server_to_mce_name_workflow_id,
    add_server_to_mce_slot_workflow_id,
    publish_infraenv_to_pxe_server_workflow_id,
    remove_server_from_mce_workflow_id,
    uninstall_server_from_hc_workflow_id,
    update_nodepool_workflow_id,
    upgrade_cluster_workflow_id,
)
from workflow_domains.routers.deps import get_temporal_client
from workflow_domains.routers.models import StartWorkflowResponse
from workflow_domains.server_lifecycle.add_server_to_mce import AddServerToMceWorkflow
from workflow_domains.server_lifecycle.publish_infraenv_to_pxe_server import (
    PublishInfraEnvToPxeServerWorkflow,
)
from workflow_domains.server_lifecycle.remove_server_from_mce import RemoveServerFromMceWorkflow
from workflow_domains.server_lifecycle.uninstall_server_from_hc import UninstallServerFromHcWorkflow
from workflow_domains.server_lifecycle.update_nodepool import UpdateNodePoolWorkflow

router = APIRouter(prefix="/workflows/server-lifecycle", tags=["server-lifecycle"])

_ADD_SERVER_TO_MCE_PATH = "/add-server-to-mce"
_REMOVE_SERVER_FROM_MCE_PATH = "/remove-server-from-mce"
_UNINSTALL_SERVER_FROM_HC_PATH = "/uninstall-server-from-hc"
_PUBLISH_INFRAENV_TO_PXE_SERVER_PATH = "/publish-infraenv-to-pxe-server"
_UPDATE_NODEPOOL_PATH = "/update-nodepool"

# Where the inventory InfraEnvs live on an MCE unless the caller says otherwise.
_DEFAULT_NAMESPACE = "inventory"

_MCE_CLUSTER_DESCRIPTION = (
    "The target MCE, with or without its `ocp4-` prefix: `prod-mce-bat-yam` "
    "and `ocp4-prod-mce-bat-yam` name the same cluster, and the run always "
    "uses the prefixed name."
)


# The most runs one request starts: `count` and a `server_names` list alike.
_MAX_INSTALLS_PER_REQUEST = 20
# Slots a pool request looks through for free ones: `_1` … `_100`. Far more
# than can run at once on one pool; it only bounds the scan.
_MAX_SLOTS = 100

_StartStatus = Literal["started", "already_running", "failed"]

_ServerName = Annotated[str, Field(min_length=1)]
_ServerNameList = Annotated[
    list[_ServerName], Field(min_length=1, max_length=_MAX_INSTALLS_PER_REQUEST)
]


def _check_server_names(value: Any, *, empty_hint: str) -> Any:
    """`server_names` is one name or a list of 1-20 non-empty names.

    Called BEFORE the str-or-list union is tried, so a bad value gets ONE error
    saying what is wrong, not one per shape it failed to be ("Input should be a
    valid string" next to the list's real complaint).
    """
    if value is None:
        return value
    names = [value] if isinstance(value, str) else value
    if not isinstance(names, list) or not all(isinstance(name, str) for name in names):
        raise ValueError("`server_names` takes one server name or a list of them")
    if not names:
        raise ValueError(f"`server_names` lists no server{empty_hint}")
    if len(names) > _MAX_INSTALLS_PER_REQUEST:
        raise ValueError(
            f"`server_names` lists {len(names)} servers; at most "
            f"{_MAX_INSTALLS_PER_REQUEST} per request"
        )
    if not all(names):
        raise ValueError("a server name cannot be empty")
    return value


def _check_each_server_once(names: str | list[str] | None) -> str | list[str] | None:
    """Case-insensitive, because the run id lowercases the name: `ocp-X` and
    `ocp-x` are one run, and the second would only report already_running."""
    if isinstance(names, list):
        seen: set[str] = set()
        for name in names:
            if name.lower() in seen:
                raise ValueError(f"server {name} is listed more than once")
            seen.add(name.lower())
    return names


def _refuse_server_name(data: Any) -> Any:
    """`server_name` (one machine) is spelled `server_names` on these routes.
    A caller sending it is told what to send, not just "extra field"."""
    if isinstance(data, dict) and "server_name" in data:
        raise ValueError("`server_name` is now `server_names`, which takes one name or a list")
    return data


def _refuse_candidate_count(data: Any) -> Any:
    """`candidate_count` was removed on 2026-11-17: server-scan ALLOCATES each run
    one server, locked and live-checked (its ADR-0063), so there are no spare
    candidates to size. A caller still sending it is told so."""
    if isinstance(data, dict) and "candidate_count" in data:
        raise ValueError(
            "`candidate_count` was removed: each run is allocated ONE server by "
            "server-scan, already locked and live-checked — drop the field"
        )
    return data


def _refuse_allow_unhealthy(data: Any) -> Any:
    """`allow_unhealthy` was replaced by `max_health` on 2026-11-26 (the operator):
    a health LEVEL, for a pool draw and named servers alike. A caller still
    sending it is told so, whatever its value, rather than given a bare "extra
    field"."""
    if isinstance(data, dict) and "allow_unhealthy" in data:
        raise ValueError(
            "`allow_unhealthy` was removed: send `max_health` (WARNING, MAJOR or CRITICAL) "
            "for the worst server-scan health tier to accept — the network must still be "
            "HEALTHY at every tier"
        )
    return data


def _refuse_keep_inventory(data: Any) -> Any:
    """`keep_inventory` was removed on 2026-11-02, and since 2026-11-19 every
    uninstall leaves the server in the MCE as a free Agent: there is nothing
    for it to choose. A caller still sending it is told so, whatever its value,
    rather than given a bare "extra field"."""
    if isinstance(data, dict) and "keep_inventory" in data:
        raise ValueError(
            "`keep_inventory` was removed: every uninstall now leaves the server in the "
            "MCE as a free Agent; take it out with remove-server-from-mce — drop the field"
        )
    return data


# Deterministic ids come from shared/workflow_ids.py — the ONE definition per
# scheme, so the id this route builds and the id anything else builds for the
# same target can never drift apart: a pool run is on a slot of its InfraEnv on
# its MCE (add_server_to_mce_slot_workflow_id), a named run on its machine on its
# MCE (add_server_to_mce_name_workflow_id).


async def _start(client: Client, run_input: AddServerToMceInput, workflow_id: str):
    """Start one add-server-to-mce run. The ways of asking differ only in which id
    each run gets and how the outcome is reported, never in how a run starts."""
    return await client.start_workflow(
        AddServerToMceWorkflow.run,
        AddServerToMceRunArgs(input=run_input),
        id=workflow_id,
        task_queue=ADD_SERVER_TO_MCE_WORKFLOW_QUEUE,
    )


def _count_statuses(results: list[Any]) -> dict[str, int]:
    counts = {status: 0 for status in ("started", "already_running", "failed")}
    for item in results:
        counts[item.status] += 1
    return counts


class AddServerToMceRequest(BaseModel):
    """The add-server-to-mce request body: one shape for every way of asking.

    Which servers: with none named, the InfraEnv's pool picks `count` of them
    (1 unless sent); `server_names` names the machines instead, one or a list.
    Either way every server is a run of its own (`run_input`), at the
    `max_health` asked (HEALTHY unless sent).

    Deliberately NOT AddServerToMceInput, nor a subclass of it: a request is no
    longer one run. That model is decoded from Temporal history on every
    replay, so it keeps its shape (`server_name` singular, no `count`) and the
    strictness lives here, at the edge, instead — chiefly a `vlan_id` is
    refused: the VLAN belongs to the MCE's inventory segment, so a caller
    supplying one expects it to be used, and ignoring it would tag the host
    with a different VLAN than was asked for.
    """

    model_config = ConfigDict(extra="forbid")

    infra_env: str = Field(
        min_length=1,
        description=(
            "The InfraEnv to fill. Its agentLabels (`redbull.io/flavor`, `size`, "
            "`site`) state the hardware, so they are also the pool: the unclaimed "
            "servers server-scan lists as `ocp-<flavor>-<size>-<site>-…`."
        ),
    )
    mce_cluster: str = Field(min_length=1, description=_MCE_CLUSTER_DESCRIPTION)
    # `namespace` and `labels` are HIDDEN from the OpenAPI schema and Swagger
    # (the operator, 2026-11-09): expert knobs, so a request is `infra_env` +
    # `mce_cluster` + `count` or `server_names`, and `max_health` for a tier
    # worse than HEALTHY. Sent anyway, each is validated
    # and used exactly as before, and unsent each keeps its default. Pinned by
    # TestTheHiddenExpertFields in test_server_lifecycle_api.py. (`candidate_count`
    # was the third, until each run was allocated one server: now a 422.)
    #
    # Defaulted HERE, at the edge: the run's input always carries the
    # namespace it was started with, so a later change of this default never
    # alters what a recorded run targets on replay.
    namespace: SkipJsonSchema[str] = Field(
        default=_DEFAULT_NAMESPACE,
        min_length=1,
        description=(
            "Namespace of the InfraEnv on the MCE, where the BareMetalHost, its "
            f"Secret and NMStateConfig are created. Defaults to `{_DEFAULT_NAMESPACE}`."
        ),
    )
    server_names: _ServerName | _ServerNameList | None = Field(
        default=None,
        description=(
            "Install exactly these machines (server-scan names) instead of letting "
            f"the pool pick: one name, or a list of up to {_MAX_INSTALLS_PER_REQUEST}, "
            "each once. Each is its own run. Not with `count`."
        ),
    )
    # None, not 1: it must stay unset next to `server_names` (a 422 there),
    # and sending it is what asks for the per-run report.
    count: int | None = Field(
        default=None,
        ge=1,
        le=_MAX_INSTALLS_PER_REQUEST,
        description=(
            "Let the pool pick this many servers (at `max_health`) and install them "
            "IN PARALLEL, one run each. Omitted, the pool picks one. Runs already "
            "going on the pool are stepped over, so asking again — with or "
            "without `count` — adds installs rather than colliding."
        ),
    )
    # Replaced the hidden `allow_unhealthy` (the operator, 2026-11-26): a level,
    # shown in Swagger, for a pool draw and named servers alike. server-scan
    # tries the best tier first and never hands out a server whose network is
    # not HEALTHY, at any tier — so a server with one NIC up is not installable
    # through any level.
    max_health: MaxHealth = Field(
        default="HEALTHY",
        description=(
            "The worst server-scan health tier a server may have, in any case "
            "(`major` = `MAJOR`). `HEALTHY` (the "
            "default) takes healthy servers only; `WARNING`, `MAJOR` or `CRITICAL` "
            "also accept that tier and every better one, best first — for `MAJOR`, "
            "a HEALTHY server, else a WARNING one, else a MAJOR one. For a pool draw "
            "and `server_names` alike. The network must be HEALTHY at every tier "
            "(two link-up NICs read). A server installed below HEALTHY is named in "
            "the run's `allowed_unhealthy`."
        ),
    )
    labels: SkipJsonSchema[dict[str, str]] = Field(
        default_factory=dict, description="Extra labels for each BareMetalHost."
    )

    @model_validator(mode="before")
    @classmethod
    def _retired_fields(cls, data: Any) -> Any:
        # The field was `server_name`, one machine; `candidate_count` is gone;
        # `allow_unhealthy` is `max_health` now.
        return _refuse_allow_unhealthy(_refuse_candidate_count(_refuse_server_name(data)))

    @field_validator("mce_cluster")
    @classmethod
    def _canonical_mce_cluster(cls, value: str) -> str:
        """Canonical before the run starts: the name finds the VLAN in the
        Segments Manager and builds the queue only that MCE's worker polls."""
        return canonical_mce_cluster(value)

    @field_validator("max_health", mode="before")
    @classmethod
    def _tier_in_any_case(cls, value: Any) -> Any:
        """`major`, `Major` and `MAJOR` are one tier (the operator, 2026-11-26), and
        the run always carries server-scan's spelling. Anything else is left for
        the enum to refuse."""
        return value.upper() if isinstance(value, str) else value

    @field_validator("server_names", mode="before")
    @classmethod
    def _one_name_or_a_list(cls, value: Any) -> Any:
        return _check_server_names(value, empty_hint="; omit it to let the pool pick")

    @field_validator("server_names")
    @classmethod
    def _each_server_once(cls, names: str | list[str] | None) -> str | list[str] | None:
        return _check_each_server_once(names)

    @model_validator(mode="after")
    def _pool_options_need_the_pool(self) -> AddServerToMceRequest:
        # `count` sizes a draw from the pool. A named server is drawn alone, so
        # `count` next to `server_names` could only be ignored.
        if self.server_names is not None and self.count is not None:
            raise ValueError(
                "`count` only applies when the pool picks the servers, and "
                "`server_names` installs exactly the machines named; send one or the other"
            )
        return self

    def run_input(self, *, server_name: str | None = None) -> AddServerToMceInput:
        """The input ONE run is started with: one named server, or one server from the pool."""
        return AddServerToMceInput(
            infra_env=self.infra_env,
            mce_cluster=self.mce_cluster,
            namespace=self.namespace,
            server_name=server_name,
            labels=self.labels,
            max_health=self.max_health,
        )


class ServerRunItem(BaseModel):
    """One run of a multi-server request: its START only — the run has barely begun.

    The shape every per-server report in this domain shares: add-server-to-mce's
    and uninstall-server-from-hc's alike, so a caller reads one the way it reads the
    other.
    """

    workflow_id: str
    status: _StartStatus
    server_name: str | None = None
    run_id: str | None = None
    error: str | None = None


class AddServerToMceItem(ServerRunItem):
    """One install of a multi-server request.

    `server_name` for a named server; `slot` for a pool run, whose machine the
    run itself picks (its progress and result name it).
    """

    slot: int | None = None


class AddServerToMceBatchResponse(BaseModel):
    """The answer to `count` or a `server_names` list: one item per run.

    Always 202 with a per-run report, never one pass/fail code: starting
    several runs is partial by nature (some start, some are already running,
    Temporal may refuse one), and one status code would hide which got a run.

    For `count`, `results` lists every slot looked at, in order: the busy ones
    stepped over, the ones started, and a `failed` start if any. `started` <
    `count` means not enough free slots were found, or a start failed (the
    scan stops there rather than failing slot after slot). For a list of
    names, one item per name, in order; a refused name does not stop the rest.
    """

    started: int
    already_running: int
    failed: int
    results: list[AddServerToMceItem]


@router.post(
    _ADD_SERVER_TO_MCE_PATH,
    response_model=StartWorkflowResponse | AddServerToMceBatchResponse,
    status_code=202,
)
async def start_add_server_to_mce(
    install_request: AddServerToMceRequest,
    client: Client = Depends(get_temporal_client),
) -> StartWorkflowResponse | AddServerToMceBatchResponse:
    """Install servers into an InfraEnv — returns immediately (202).

    The body names the INFRAENV to fill and the MCE cluster it belongs to. The
    InfraEnv's agentLabels (`redbull.io/flavor`, `size`, `site`) state which
    hardware it is for, so they also select the servers: the unclaimed
    machines server-scan lists as `ocp-<flavor>-<size>-<site>-…`. The VLAN is
    not an input: it is read from the MCE's own inventory segment in the
    Segments Manager.

    **`max_health`** is the worst server-scan health tier a server may have:
    `HEALTHY` unless sent; `WARNING`, `MAJOR` or `CRITICAL` also accept that
    tier and every better one, the best first (for `MAJOR`: HEALTHY, else
    WARNING, else MAJOR). The network must be HEALTHY at every tier.

    EVERY SERVER IS ITS OWN WORKFLOW RUN, with its own id, status and failure;
    there is never one run for a batch. The body decides how many:

    - **Neither `count` nor `server_names`**: the pool picks ONE server, in
      the first free slot (`add-server-to-mce-<mce>_<infraEnv>_<slot>`), answered with
      `{workflow_id, run_id}`. Slots still running are stepped over, so the
      same request sent again while it installs starts a SECOND install — it
      is never a 409 (only when all 100 slots are busy).
    - **`count: N`**: the pool picks N, installed IN PARALLEL, one per free
      slot, answered with a per-run report. A second request adds N more.
    - **`server_names: "<name>"`**: that one machine
      (`add-server-to-mce-<mce>_<server>`), answered with `{workflow_id, run_id}`;
      a 409 while it is already installing.
    - **`server_names: [...]`**: each named machine in parallel, answered with
      a per-run report — always, even for a list of one — in which a machine
      already installing is `already_running`.

    Runs cannot take the same machine, whichever way they were asked for: each
    is ALLOCATED its one server by server-scan, which locks it for that run
    (an atomic compare-and-set there) and live-checks it before handing it
    over, and never hands out a locked machine. A pool with fewer free servers
    than runs fails the runs it cannot serve (ServerNotAvailableError, with
    server-scan's reasons); a named machine another run holds fails its own run.

    Poll GET /workflows/runs/{workflow_id} (one per run) for progress/result.
    No server matching at `max_health`, a server without two link-up NICs on
    distinct physical ports, or a host that never registers an Agent all surface there
    as a FAILED run — not as a 4xx here. A failed run has given its server
    back; asking again starts a new run with a new server.
    """
    if isinstance(install_request.server_names, list):
        return await _start_named_installs(client, install_request, install_request.server_names)
    if install_request.server_names is not None:
        return await _start_named_install(client, install_request, install_request.server_names)

    results = await _start_pool_installs(client, install_request, install_request.count or 1)
    if install_request.count is not None:
        return AddServerToMceBatchResponse(**_count_statuses(results), results=results)
    # A lone pool install answers like any single run.
    last = results[-1]
    if last.status == "started":
        return StartWorkflowResponse(workflow_id=last.workflow_id, run_id=last.run_id or "")
    if last.status == "failed":
        raise HTTPException(status_code=502, detail=_temporal_refused(last.workflow_id, last.error))
    raise HTTPException(
        status_code=409,
        detail=(
            f"Every slot of InfraEnv {install_request.infra_env} (`_1` to "
            f"`_{_MAX_SLOTS}`) has an add-server-to-mce run in flight"
        ),
    )


def _temporal_refused(workflow_id: str, error: str | None) -> str:
    return f"Temporal did not start {workflow_id}: {error}"


_Item = TypeVar("_Item", bound=ServerRunItem)


async def _start_one_by_name(
    start: Callable[[], Awaitable[Any]], workflow_id: str, in_flight: str
) -> StartWorkflowResponse:
    """One named machine, answered as one run: a 409 while it already runs."""
    try:
        handle = await start()
    except WorkflowAlreadyStartedError:
        raise HTTPException(status_code=409, detail=in_flight)
    except Exception as exc:  # noqa: BLE001 — answered with its reason, not a bare 500
        raise HTTPException(status_code=502, detail=_temporal_refused(workflow_id, str(exc)))
    return StartWorkflowResponse(workflow_id=handle.id, run_id=handle.result_run_id or "")


async def _start_each_by_name(
    server_names: list[str],
    start: Callable[[str], Awaitable[Any]],
    workflow_id_for: Callable[[str], str],
    item: type[_Item],
) -> list[_Item]:
    """One run per name, all started at once, each reported — never one pass/fail.

    A name already running is `already_running`; one Temporal refuses is
    `failed` with its reason, and does not stop the rest.
    """

    async def _start_one(server_name: str) -> _Item:
        workflow_id = workflow_id_for(server_name)
        try:
            handle = await start(server_name)
        except WorkflowAlreadyStartedError:
            return item(server_name=server_name, workflow_id=workflow_id, status="already_running")
        except Exception as exc:  # noqa: BLE001 — one bad name must not sink the rest
            return item(
                server_name=server_name, workflow_id=workflow_id, status="failed", error=str(exc)
            )
        return item(
            server_name=server_name,
            workflow_id=handle.id,
            status="started",
            run_id=handle.result_run_id or "",
        )

    return list(await asyncio.gather(*(_start_one(name) for name in server_names)))


async def _start_named_install(
    client: Client, request: AddServerToMceRequest, server_name: str
) -> StartWorkflowResponse:
    """One named machine, answered as one run: a 409 while it is installing."""
    workflow_id = add_server_to_mce_name_workflow_id(request.mce_cluster, server_name)
    return await _start_one_by_name(
        lambda: _start(client, request.run_input(server_name=server_name), workflow_id),
        workflow_id,
        f"An add-server-to-mce run is already in flight for server {server_name}",
    )


async def _start_pool_installs(
    client: Client, request: AddServerToMceRequest, count: int
) -> list[AddServerToMceItem]:
    """`count` NEW runs from the InfraEnv's pool, each in the first free slot.

    Walks the slots from `_1` up and steps over every one whose run is still
    going. A slot whose run has finished is free again (Temporal reuses the id
    of a closed run), and two requests at once cannot start one slot twice:
    Temporal allows one running workflow per id, and the loser moves on.
    """
    results: list[AddServerToMceItem] = []
    started = 0
    # Each run is allocated its own server by server-scan, so every run's input
    # is the same: no spares to size by how many runs share the pool.
    run_input = request.run_input()
    for slot in range(1, _MAX_SLOTS + 1):
        if started == count:
            break
        workflow_id = add_server_to_mce_slot_workflow_id(request.mce_cluster, request.infra_env, slot)
        try:
            handle = await _start(client, run_input, workflow_id)
        except WorkflowAlreadyStartedError:
            results.append(
                AddServerToMceItem(slot=slot, workflow_id=workflow_id, status="already_running")
            )
            continue
        except Exception as exc:  # noqa: BLE001 — reported, not raised
            # Not a busy slot: Temporal itself refused. Every further slot would
            # fail the same way, so stop and report what did start.
            results.append(
                AddServerToMceItem(
                    slot=slot, workflow_id=workflow_id, status="failed", error=str(exc)
                )
            )
            break
        started += 1
        results.append(
            AddServerToMceItem(
                slot=slot,
                workflow_id=handle.id,
                status="started",
                run_id=handle.result_run_id or "",
            )
        )

    return results


async def _start_named_installs(
    client: Client, request: AddServerToMceRequest, server_names: list[str]
) -> AddServerToMceBatchResponse:
    """One run per named server, all started at once, on the same id a single
    named install uses — so one machine is one run however it was asked for."""
    results = await _start_each_by_name(
        server_names,
        lambda name: _start(
            client,
            request.run_input(server_name=name),
            add_server_to_mce_name_workflow_id(request.mce_cluster, name),
        ),
        partial(add_server_to_mce_name_workflow_id, request.mce_cluster),
        AddServerToMceItem,
    )
    return AddServerToMceBatchResponse(**_count_statuses(results), results=results)


class RemoveServerFromMceRequest(BaseModel):
    """The remove-server-from-mce request body: which machines, on which MCE.

    `server_names`, as add-server-to-mce and uninstall-server-from-hc take it
    (the operator, 2026-11-26): one name or a list, each its own run. Its OWN
    model, not a RemoveServerFromMceInput subclass, for add-server-to-mce's
    reason: one request is many runs, each built by `run_input` with ONE
    `server_name`.
    """

    model_config = ConfigDict(extra="forbid")

    server_names: _ServerName | _ServerNameList = Field(
        description=(
            "The machines to take out of the MCE's inventory (server-scan names): one "
            f"name, or a list of up to {_MAX_INSTALLS_PER_REQUEST}, each once. Each is "
            "its own run."
        ),
    )
    mce_cluster: str = Field(min_length=1, description=_MCE_CLUSTER_DESCRIPTION)
    # Defaulted HERE, at the edge, for the reason AddServerToMceRequest gives.
    namespace: str = Field(
        default=_DEFAULT_NAMESPACE,
        min_length=1,
        description=(
            "Namespace of the server's BareMetalHost, NMStateConfig and Agent on "
            f"the MCE. Defaults to `{_DEFAULT_NAMESPACE}`."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _retired_fields(cls, data: Any) -> Any:
        # The field was `server_name`, one machine.
        return _refuse_server_name(data)

    @field_validator("mce_cluster")
    @classmethod
    def _canonical_mce_cluster(cls, value: str) -> str:
        """Canonical before the run starts: the name builds the queue only
        that MCE's worker polls."""
        return canonical_mce_cluster(value)

    @field_validator("server_names", mode="before")
    @classmethod
    def _one_name_or_a_list(cls, value: Any) -> Any:
        return _check_server_names(value, empty_hint="")

    @field_validator("server_names")
    @classmethod
    def _each_server_once(cls, names: str | list[str]) -> str | list[str]:
        return _check_each_server_once(names)

    def run_input(self, server_name: str) -> RemoveServerFromMceInput:
        """The input ONE run is started with: one server."""
        return RemoveServerFromMceInput(
            server_name=server_name,
            mce_cluster=self.mce_cluster,
            namespace=self.namespace,
        )


class RemoveServerFromMceBatchResponse(BaseModel):
    """The answer to a `server_names` list: one item per server, in order.

    Always 202 with a per-run report (see AddServerToMceBatchResponse); a name
    already being removed is `already_running`, and a refused one does not stop
    the rest.
    """

    started: int
    already_running: int
    failed: int
    results: list[ServerRunItem]


async def _start_removal(client: Client, run_input: RemoveServerFromMceInput):
    return await client.start_workflow(
        RemoveServerFromMceWorkflow.run,
        RemoveServerFromMceRunArgs(input=run_input),
        id=remove_server_from_mce_workflow_id(run_input.server_name),
        task_queue=REMOVE_SERVER_FROM_MCE_WORKFLOW_QUEUE,
    )


@router.post(
    _REMOVE_SERVER_FROM_MCE_PATH,
    response_model=StartWorkflowResponse | RemoveServerFromMceBatchResponse,
    status_code=202,
)
async def start_remove_server_from_mce(
    remove_request: RemoveServerFromMceRequest,
    client: Client = Depends(get_temporal_client),
) -> StartWorkflowResponse | RemoveServerFromMceBatchResponse:
    """Take servers out of an MCE's inventory — returns immediately (202).

    For each server: its NMStateConfig (`<server>`, or `nmstate-config-<server>`
    from before 2026-11-25) and BareMetalHost (`<server>`) are deleted and metal3 deprovisions the host —
    powers it off — before letting the BareMetalHost go; then its BMC Secret,
    then its Agent, and its MACs are cleared from the site's PXE VM. Only for
    a server that is just inventory: if its Agent is bound to a cluster the run
    FAILS having changed nothing (`AgentBoundToClusterError`). A server with
    nothing on the MCE completes as a no-op (`found: false`).

    The reply follows what was sent: one name is `{workflow_id, run_id}` on
    `remove-server-from-mce-<server>` and a 409 while that server is being
    removed; a list (1-20, each once) is a per-run report, even for a list of
    one, in which a server already being removed is `already_running`. The old
    `server_name` field is a 422 pointing at `server_names`.

    Poll GET /workflows/runs/{workflow_id} (one per server) for progress/result.
    """
    names = remove_request.server_names
    if isinstance(names, list):
        results = await _start_each_by_name(
            names,
            lambda name: _start_removal(client, remove_request.run_input(name)),
            remove_server_from_mce_workflow_id,
            ServerRunItem,
        )
        return RemoveServerFromMceBatchResponse(**_count_statuses(results), results=results)
    return await _start_one_by_name(
        lambda: _start_removal(client, remove_request.run_input(names)),
        remove_server_from_mce_workflow_id(names),
        f"A remove-server-from-mce run is already in flight for server {names}",
    )


class UninstallServerFromHcRequest(BaseModel):
    """The uninstall-server-from-hc request body: which machines, on which MCE.

    `server_names` ONLY — no cluster, NodePool or HostedCluster field, and no
    `count`: server-scan and each Agent's own binding say where a server is,
    and a caller-supplied cluster could only contradict them. Its OWN model,
    not an UninstallServerFromHcInput subclass, for add-server-to-mce's reason: one
    request is many runs, each built by `run_input` with ONE `server_name`.
    """

    model_config = ConfigDict(extra="forbid")

    server_names: _ServerName | _ServerNameList = Field(
        description=(
            "The machines to uninstall (server-scan names): one name, or a list of "
            f"up to {_MAX_INSTALLS_PER_REQUEST}, each once. Each is its own run."
        ),
    )
    mce_cluster: str = Field(
        min_length=1,
        description=(
            _MCE_CLUSTER_DESCRIPTION + " Needed because it names the activity queue "
            "of the worker inside that MCE."
        ),
    )
    # Defaulted HERE, at the edge, for the reason AddServerToMceRequest gives.
    namespace: str = Field(
        default=_DEFAULT_NAMESPACE,
        min_length=1,
        description=(
            "Namespace of the server's BareMetalHost and Agent on the MCE (the "
            f"InfraEnv's). Defaults to `{_DEFAULT_NAMESPACE}`."
        ),
    )
    @model_validator(mode="before")
    @classmethod
    def _retired_fields(cls, data: Any) -> Any:
        # `server_name` became `server_names`; `keep_inventory` is gone.
        return _refuse_keep_inventory(_refuse_server_name(data))

    @field_validator("mce_cluster")
    @classmethod
    def _canonical_mce_cluster(cls, value: str) -> str:
        """Canonical before the run starts: it builds the queue only that MCE's
        worker polls, and is compared with the MCE server-scan names."""
        return canonical_mce_cluster(value)

    @field_validator("server_names", mode="before")
    @classmethod
    def _one_name_or_a_list(cls, value: Any) -> Any:
        return _check_server_names(value, empty_hint="")

    @field_validator("server_names")
    @classmethod
    def _each_server_once(cls, names: str | list[str]) -> str | list[str]:
        return _check_each_server_once(names)

    def run_input(self, server_name: str) -> UninstallServerFromHcInput:
        """The input ONE run is started with: one server."""
        return UninstallServerFromHcInput(
            server_name=server_name,
            mce_cluster=self.mce_cluster,
            namespace=self.namespace,
        )


class UninstallServerFromHcBatchResponse(BaseModel):
    """The answer to a `server_names` list: one item per server, in order.

    Always 202 with a per-run report (see AddServerToMceBatchResponse); a name
    already uninstalling is `already_running`, and a refused one does not stop
    the rest.
    """

    started: int
    already_running: int
    failed: int
    results: list[ServerRunItem]


async def _start_uninstall(client: Client, run_input: UninstallServerFromHcInput):
    return await client.start_workflow(
        UninstallServerFromHcWorkflow.run,
        UninstallServerFromHcRunArgs(input=run_input),
        id=uninstall_server_from_hc_workflow_id(run_input.server_name),
        task_queue=UNINSTALL_SERVER_FROM_HC_WORKFLOW_QUEUE,
    )


@router.post(
    _UNINSTALL_SERVER_FROM_HC_PATH,
    response_model=StartWorkflowResponse | UninstallServerFromHcBatchResponse,
    status_code=202,
)
async def start_uninstall_server_from_hc(
    uninstall_request: UninstallServerFromHcRequest,
    client: Client = Depends(get_temporal_client),
) -> StartWorkflowResponse | UninstallServerFromHcBatchResponse:
    """Take servers out of their hosted cluster — returns immediately (202).

    Whatever state each server is in. A hosted cluster's node leaves the
    hosted cluster — its CAPI Machine is deleted, CAPI drains the Node, the
    Agent provider unbinds the Agent — and the run ends once the Agent is
    unbound, back in discovery and verified clean: the server stays in the
    MCE's InfraEnv as a free Agent. A server whose Agent is already free
    completes at once. To take a server out of the MCE as well, call
    remove-server-from-mce afterwards. No server-scan lock is taken.

    **Nothing has to be done first: the run deletes the node's Machine itself.**
    NodePool replicas are never touched, so the NodePool backfills a new
    Machine from another free Agent it matches — the node is REPLACED, the
    cluster keeps its size. If this server is the only free Agent, the
    replacement takes it back and the run stops (AgentRetakenError) without
    writing anything more.

    `keep_inventory` is a 422: removed on 2026-11-02, and every uninstall now
    keeps the server in the inventory anyway.

    The reply follows what was sent: one name is `{workflow_id, run_id}` on
    `uninstall-server-from-hc-<server>` and a 409 while that server is uninstalling;
    a list (1-20, each once) is a per-run report, even for a list of one.

    Poll GET /workflows/runs/{workflow_id} (one per server) for progress and
    result. server-scan disagreeing with the MCE, an Agent bound with no
    AgentMachine, a drain stuck for 20 minutes or an orphaned Node all surface
    there as a FAILED run — not as a 4xx here.
    """
    names = uninstall_request.server_names
    if isinstance(names, list):
        results = await _start_each_by_name(
            names,
            lambda name: _start_uninstall(client, uninstall_request.run_input(name)),
            uninstall_server_from_hc_workflow_id,
            ServerRunItem,
        )
        return UninstallServerFromHcBatchResponse(**_count_statuses(results), results=results)
    return await _start_one_by_name(
        lambda: _start_uninstall(client, uninstall_request.run_input(names)),
        uninstall_server_from_hc_workflow_id(names),
        f"An uninstall-server-from-hc run is already in flight for server {names}",
    )


class PublishInfraEnvToPxeServerRequest(PublishInfraEnvToPxeServerInput):
    """The publish-infraenv-to-pxe-server request body: strict at the edge, namespace defaulted here."""

    model_config = ConfigDict(extra="forbid")

    namespace: str = Field(
        default=_DEFAULT_NAMESPACE,
        min_length=1,
        description=f"Namespace of the InfraEnv on the MCE. Defaults to `{_DEFAULT_NAMESPACE}`.",
    )
    mce_cluster: str = Field(min_length=1, description=_MCE_CLUSTER_DESCRIPTION)

    @field_validator("mce_cluster")
    @classmethod
    def _canonical_mce_cluster(cls, value: str) -> str:
        """Canonical before the run starts: the name finds the site in the
        Segments Manager, builds the MCE's queue, and is the boot entry's
        directory on the PXE VM — so `prod-mce-x` and `ocp4-prod-mce-x` must
        land on the same file."""
        return canonical_mce_cluster(value)


@router.post(_PUBLISH_INFRAENV_TO_PXE_SERVER_PATH, response_model=StartWorkflowResponse, status_code=202)
async def start_publish_infraenv_to_pxe_server(
    publish_input: PublishInfraEnvToPxeServerRequest,
    client: Client = Depends(get_temporal_client),
) -> StartWorkflowResponse:
    """Put an InfraEnv's current iPXE script on its site's PXE VM — returns immediately (202).

    Writes `/var/www/pxe-map/<mce_cluster>/<infra_env>.ipxe` on the PXE VM of
    the MCE's inventory-segment site: the boot entry every IPMI host mapped to
    the InfraEnv chains to. Waits (bounded, 10 min) for the InfraEnv to have a
    ready discovery image; a VM already holding a newer image keeps it, and
    the run completes as `superseded`.

    Poll GET /workflows/runs/{workflow_id} for progress/result. One publish per
    (MCE, InfraEnv) at a time: a second trigger while one runs gets a 409.
    """
    try:
        handle = await client.start_workflow(
            PublishInfraEnvToPxeServerWorkflow.run,
            PublishInfraEnvToPxeServerRunArgs(input=publish_input),
            id=publish_infraenv_to_pxe_server_workflow_id(
                publish_input.mce_cluster, publish_input.infra_env
            ),
            task_queue=PUBLISH_INFRAENV_TO_PXE_SERVER_WORKFLOW_QUEUE,
        )
    except WorkflowAlreadyStartedError:
        raise HTTPException(
            status_code=409,
            detail=(
                "A publish-infraenv-to-pxe-server run is already in flight for "
                f"{publish_input.mce_cluster}/{publish_input.infra_env}"
            ),
        )
    return StartWorkflowResponse(workflow_id=handle.id, run_id=handle.result_run_id or "")


# A day1 cluster file's name, which is also its Argo CD Application's: a DNS
# subdomain, as upgrade-cluster's routes take it. A NodePool's name the same way.
_KUBERNETES_NAME = r"^[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?$"


def _refuse_infra_env_kind(data: Any) -> Any:
    """`infra_env_kind` was removed on 2026-11-18 (the operator: "no need infraenv
    kind"): a run sets ONE NodePool. A caller still sending it is told what to
    send instead, whatever its value. Runs recorded with it still replay."""
    if isinstance(data, dict) and "infra_env_kind" in data:
        raise ValueError(
            "`infra_env_kind` was removed: name the NodePool with `nodepool` — `replicas` is then "
            "that NodePool's own"
        )
    return data


class UpdateNodePoolRequest(UpdateNodePoolInput):
    """The update-nodepool request body: strict at the edge, the MCE canonicalised here.

    ONE NodePool, by name, always. `scale_down_policy` and `server_names` are
    read only if the run scales down, and at most one of them is sent.
    """

    model_config = ConfigDict(extra="forbid")

    mce_cluster: str = Field(min_length=1, description=_MCE_CLUSTER_DESCRIPTION)
    cluster: str = Field(
        pattern=_KUBERNETES_NAME,
        description=(
            "The day1 cluster file's name (also its Argo CD Application), without `.yaml`. Its "
            "folder must be the MCE's: `sites/<site>/mces/<mce_cluster>/hostedClusters/<cluster>.yaml`."
        ),
    )
    replicas: int = Field(
        ge=0,
        description=(
            "That NodePool's replicas, set exactly — the other NodePools are left as they are. 0 allowed."
        ),
    )
    nodepool: str = Field(
        pattern=_KUBERNETES_NAME,
        description="One NodePool of the cluster, by name (`oc get nodepool -n <hc namespace>`).",
    )
    scale_down_policy: ScaleDownPolicy | None = Field(
        default=None,
        description=(
            "Scale-down only: rank the NodePool's servers by this and remove the first — "
            "`fewest-pods`, `least-requested` or `least-utilized`. Ahead of the NodePool's own "
            "`redbull.io/scale-down-policy`; with neither, CAPI picks. Ignored when the NodePool scales "
            "up. Not with `server_names`."
        ),
    )
    server_names: _ServerName | _ServerNameList | None = Field(
        default=None,
        description=(
            "Scale-down only: exactly the servers that leave (server-scan names, one or a list), as many "
            "as the replicas removed, each a Machine of the NodePool. They are marked first, then the "
            "NodePool is scaled down. Ignored when the NodePool scales up. Not with `scale_down_policy`."
        ),
    )
    # Retired on 2026-11-18: a 422 when sent (_refuse_infra_env_kind), out of
    # the schema. Kept on UpdateNodePoolInput for the runs recorded with it.
    infra_env_kind: SkipJsonSchema[None] = None

    @model_validator(mode="before")
    @classmethod
    def _retired_fields(cls, data: Any) -> Any:
        return _refuse_infra_env_kind(data)

    @field_validator("mce_cluster")
    @classmethod
    def _canonical_mce_cluster(cls, value: str) -> str:
        """Canonical before the run starts: it builds the MCE's queues and is
        compared with the MCE folder day1 keeps the cluster in."""
        return canonical_mce_cluster(value)

    @field_validator("scale_down_policy", mode="before")
    @classmethod
    def _empty_policy_is_none(cls, value: Any) -> Any:
        """`""` is not sent: the Swagger example offers the two optional fields
        empty (the operator, 2026-11-26), and leaving them so must not be a 422."""
        return None if value == "" else value

    @field_validator("server_names", mode="before")
    @classmethod
    def _one_name_or_a_list(cls, value: Any) -> Any:
        # `""` is not sent, as for scale_down_policy (the Swagger example).
        if value == "":
            return None
        return _check_server_names(value, empty_hint="; omit it to let a policy or CAPI pick")

    @field_validator("server_names")
    @classmethod
    def _a_list_each_server_once(cls, names: str | list[str] | None) -> list[str] | None:
        """One name is a list of one: the run's input is always a list. Each
        once, case-insensitively — a server's Machine is matched lowercased."""
        if isinstance(names, str):
            return [names]
        return _check_each_server_once(names)

    @model_validator(mode="after")
    def _one_way_to_pick(self) -> UpdateNodePoolRequest:
        if self.scale_down_policy is not None and self.server_names:
            raise ValueError(
                "send `scale_down_policy` OR `server_names`: both say which servers leave a scale-down"
            )
        return self


async def _upgrade_running(client: Client, cluster: str) -> bool:
    """Whether an upgrade-cluster run of this cluster is RUNNING (none ever started: no)."""
    try:
        description = await client.get_workflow_handle(upgrade_cluster_workflow_id(cluster)).describe()
    except RPCError as exc:
        if exc.status == RPCStatusCode.NOT_FOUND:
            return False
        raise
    return description.status == WorkflowExecutionStatus.RUNNING


# Swagger's Example Value and its "Try it out" body (the operator, 2026-11-26):
# placeholders to overwrite, never values that look like a cluster. Swagger
# would otherwise make up a random string matching `cluster`'s and `nodepool`'s
# pattern. `replicas` says what it takes, so sending the example unedited is a
# 422; the two optional fields are offered empty, which the request reads as
# not sent.
_UPDATE_NODEPOOL_EXAMPLE = {
    "mce_cluster": "string",
    "cluster": "string",
    "nodepool": "string",
    "replicas": "integer",
    "scale_down_policy": "",
    "server_names": "",
}


@router.post(
    _UPDATE_NODEPOOL_PATH,
    response_model=StartWorkflowResponse,
    status_code=202,
    # Merged into the generated requestBody: the schema stays the model's.
    openapi_extra={
        "requestBody": {"content": {"application/json": {"example": _UPDATE_NODEPOOL_EXAMPLE}}}
    },
)
async def start_update_nodepool(
    update_request: UpdateNodePoolRequest,
    client: Client = Depends(get_temporal_client),
) -> StartWorkflowResponse:
    """Set how many workers one NodePool of a hosted cluster runs — returns immediately (202).

    Reads the NodePool in day1 and on the MCE (they must agree), commits its
    new `replicas` to day1 `main` and syncs the cluster's Argo CD Application.
    On a scale-down the servers that leave are, in this order: the
    `server_names` sent (exactly as many as the replicas removed), else those
    a policy ranks first — `scale_down_policy`, else the NodePool's own
    `redbull.io/scale-down-policy` label or annotation — marked before the
    push; with neither, CAPI picks. A scale-up ignores both fields.

    Poll GET /workflows/runs/{workflow_id}. One run per cluster at a time (409
    while one runs), and none while an upgrade-cluster run of the cluster is
    running (409): both commit to the same day1 file.
    """
    if await _upgrade_running(client, update_request.cluster):
        raise HTTPException(
            status_code=409,
            detail=(
                f"{upgrade_cluster_workflow_id(update_request.cluster)} is running: a replicas commit "
                "now would change the file under the upgrade, which would stop for a person at its "
                "next commit. Run update-nodepool once the upgrade has finished"
            ),
        )
    try:
        handle = await client.start_workflow(
            UpdateNodePoolWorkflow.run,
            UpdateNodePoolRunArgs(input=update_request),
            id=update_nodepool_workflow_id(update_request.cluster),
            task_queue=UPDATE_NODEPOOL_WORKFLOW_QUEUE,
        )
    except WorkflowAlreadyStartedError:
        raise HTTPException(
            status_code=409,
            detail=f"An update-nodepool run is already in flight for cluster {update_request.cluster}",
        )
    return StartWorkflowResponse(workflow_id=handle.id, run_id=handle.result_run_id or "")


# --- the names before 2026-11-01 ---------------------------------------------------------

# Each old path -> the route it was renamed to (decided with the operator,
# 2026-11-01: the names say what each does to the MCE, the hosted cluster or
# the PXE VM).
_RENAMED_PATHS = {
    "/install-server": _ADD_SERVER_TO_MCE_PATH,
    "/remove-server": _REMOVE_SERVER_FROM_MCE_PATH,
    "/uninstall-server": _UNINSTALL_SERVER_FROM_HC_PATH,
    "/publish-infraenv-boot": _PUBLISH_INFRAENV_TO_PXE_SERVER_PATH,
}


def _refuse_renamed(old: str, new: str) -> Callable[[], Awaitable[None]]:
    async def refuse() -> None:
        """The old name: 410 naming the new route. Starts nothing, whatever the body."""
        raise HTTPException(
            status_code=410,
            detail=(
                f"{old.lstrip('/')} was renamed to {new.lstrip('/')} — POST "
                f"{router.prefix}{new} with the same body"
            ),
        )

    return refuse


for _old, _new in _RENAMED_PATHS.items():
    router.add_api_route(
        _old,
        _refuse_renamed(_old, _new),
        methods=["POST"],
        status_code=410,
        include_in_schema=False,
    )
