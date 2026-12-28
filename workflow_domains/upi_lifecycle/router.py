"""UPI-lifecycle HTTP surface — `POST /workflows/upi-lifecycle/create-upi-cluster` and `/add-server-to-upi`.

ASYNC triggers: 202 with the workflow id at once; the caller polls
GET /workflows/runs/{workflow_id} (workflow_domains/routers/runs.py) for progress
and the result. The request models are STRICT (`extra="forbid"`, every name held
to its shape here) — the history-decoded inputs are not (CLAUDE.md §5).
"""

from __future__ import annotations

import re
from typing import Annotated, Any, Literal

import yaml
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from temporalio.client import Client, WorkflowHandle
from temporalio.exceptions import WorkflowAlreadyStartedError

from shared.cluster_names import name_token, parse_mce_cluster, upi_cluster_name
from shared.consts import ADD_SERVER_TO_UPI_WORKFLOW_QUEUE, CREATE_UPI_CLUSTER_WORKFLOW_QUEUE
from shared.infraenv_names import zone_problem
from shared.models.upi_lifecycle import (
    VM_NETWORK_PATTERN,
    AddServerToUpiInput,
    AddServerToUpiRunArgs,
    CreateUpiClusterInput,
    CreateUpiClusterRunArgs,
    UpiClusterKind,
    refused_install_config,
)
from shared.workflow_ids import (
    add_server_to_upi_slot_workflow_id,
    add_server_to_upi_workflow_id,
    create_upi_cluster_workflow_id,
)
from workflow_domains.routers.deps import get_temporal_client
from workflow_domains.routers.models import StartWorkflowResponse
from workflow_domains.upi_lifecycle.add_server_to_upi import AddServerToUpiWorkflow, pool_name
from workflow_domains.upi_lifecycle.create_upi_cluster import CreateUpiClusterWorkflow

router = APIRouter(prefix="/workflows/upi-lifecycle", tags=["upi-lifecycle"])

# A pool draw's slots, `_1`..`_100`, and the most servers one request joins (add-server-to-mce's limits).
_MAX_SLOTS = 100
_MAX_JOINS_PER_REQUEST = 20
_POOL_WORD = re.compile(r"[a-z0-9]+")
_DNS_LABEL = re.compile(r"^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$")
# The two forms the installer takes in `rootDeviceHints.deviceName`; it refuses any other link.
_ROOT_DEVICE = re.compile(r"/dev/([A-Za-z0-9_-]+|disk/by-path/[A-Za-z0-9._:+-]+)")
MAX_MCE_VALUES_CHARS = 64 * 1024


class CreateUpiClusterRequest(BaseModel):
    """The create-upi-cluster body. Strict: a misspelt field is a 422, not ignored."""

    model_config = ConfigDict(extra="forbid")

    cluster: str = Field(
        min_length=1, description="The cluster's name (≤27 lowercase letters, digits, inner hyphens): its Segments "
        "Manager cluster, Argo CD cluster and — for an MCE — day1 folder. An MCE must be named "
        "`ocp4-<lifecycle>-mce-<site>-<id>`, its site being `site` (≤27 leaves a site 11 characters with `prod`).",
        examples=["ocp4-prod-mce-tlv-a"],
    )
    site: str = Field(min_length=1, description="The site: a Segments Manager site, a bootstrap-installer site "
                      "profile and (for an MCE) a day1 `sites/<site>/` folder.", examples=["tlv"])
    kind: UpiClusterKind = Field(default=UpiClusterKind.MCE, description="`mce` (MCE + INVENTORY segments, the "
                                 "day1 MCE folder) or `standalone` (a UPI segment, no day1 folder).")
    vm_network: str | None = Field(default=None, pattern=VM_NETWORK_PATTERN, description="The vSphere port group; "
                                   "default VM_NETWORK_TEMPLATE of the upi-cluster-worker filled from the "
                                   "allocated segment.")
    install_config: dict[str, Any] = Field(default_factory=dict, description="bootstrap-installer keys on top of "
                                           "its defaults and the site profile: node sizing (`compute_num_cpus`…, "
                                           "`vm_template`), `*_ip_offsets`, `cluster_network_*`, `service_network_cidr`, "
                                           "`dns_servers`, `image_mirrors`. Any other key is refused.")
    mce_values: str | None = Field(default=None, max_length=MAX_MCE_VALUES_CHARS, description="(kind mce) The "
                                   "text of the MCE's day1 `values.yaml`, one YAML mapping; empty = the site's and "
                                   "global layers alone.")
    requested_by: str | None = Field(default=None, max_length=128, description="Who asked: written in the day1 "
                                     "merge request and the result.")

    @field_validator("cluster")
    @classmethod
    def _cluster(cls, value: str) -> str:
        return upi_cluster_name(value.strip())  # UpiClusterNameError is a ValueError: a 422

    @field_validator("site")
    @classmethod
    def _site(cls, value: str) -> str:
        return name_token(value.strip(), "site")  # MceNameError is a ValueError: a 422

    @field_validator("install_config")
    @classmethod
    def _install_config(cls, value: dict[str, Any]) -> dict[str, Any]:
        refused = refused_install_config(value)
        if refused:
            raise ValueError(f"install_config may not set: {', '.join(refused)}")
        return value

    @field_validator("mce_values")
    @classmethod
    def _mce_values(cls, value: str | None) -> str | None:
        """ONE YAML mapping, or nothing (the limb's mce_folder.check_values_text)."""
        try:
            loaded = yaml.safe_load(value or "")
        except yaml.YAMLError as err:
            raise ValueError(f"mce_values is not YAML: {str(err)[:300]}") from None
        if loaded is not None and not isinstance(loaded, dict):
            raise ValueError(f"mce_values must be one YAML mapping, not {type(loaded).__name__}")
        return value

    @model_validator(mode="after")
    def _an_mce_is_named_for_its_site(self) -> CreateUpiClusterRequest:
        """Everything that meets an MCE later reads its site and environment from its name."""
        if self.kind == UpiClusterKind.MCE:
            named = parse_mce_cluster(self.cluster).site  # MceNameError is a ValueError: a 422
            if named != self.site:
                raise ValueError(f"cluster {self.cluster!r} names site {named!r}, not {self.site!r}")
        elif self.mce_values is not None:
            raise ValueError("mce_values is the day1 MCE folder's values.yaml: only for kind `mce`")
        return self

    def run_input(self) -> CreateUpiClusterInput:
        return CreateUpiClusterInput(**self.model_dump())


class AddServerToUpiRequest(BaseModel):
    """The add-server-to-upi parameters: QUERY parameters, no body. Strict.

    Query parameters like provision-cluster's (the operator, 2026-12-27), so
    Swagger shows one input per field with its description; an optional field
    left empty is not sent. Which server, exactly one of (the operator, 2026-12-27):

    - `server_names`: those machines, one run each;
    - `flavor` (and `zone`): the pool picks, add-server-to-mce's way — a free
      server named `ocp-<flavor>-mtl-<site>-…`, the site the cluster's segment's
      (`mtl` is every bare-metal server's size) — `count` of them, one run each.

    `root_device` is optional (the operator, 2026-12-28): without it the
    installer picks the disk. Sent, it holds for every server of the request (a
    pool is one configuration, so one path serves it; servers named together must
    share it too). Node labels are not taken (a query string has no map, and the
    operator does not set them), nor a hostname: the Node is named after its server, so
    two servers can never be asked in under one name and a Ready Node of that
    name IS the server. The history-decoded input keeps both for runs started
    before.
    """

    model_config = ConfigDict(extra="forbid")

    cluster: str = Field(min_length=1, description="The UPI cluster, exactly as create-upi-cluster was given it: "
                         "its upi-server worker polls `upi-server-activity-<cluster>`.", examples=["ocp4-prod-mce-tlv-a"])
    server_names: list[str] = Field(default=[], description="Exactly these machines, by their server-scan "
                                           f"names (`ocp-r760-tlv-abc1234`): one, or up to {_MAX_JOINS_PER_REQUEST} "
                                           "(`server_names=a&server_names=b`), joined IN PARALLEL, one run each. "
                                           "Lowercased, a name is also the Node's. A `root_device` holds for all "
                                           "of them. Or leave it empty and send `flavor`.")
    flavor: str | None = Field(default=None, max_length=32, description="Let the pool pick a free server of this "
                               "configuration, e.g. `c203`: one named `ocp-<flavor>-mtl-<site>-…` in server-scan, "
                               "the site being the cluster's segment's. Not with `server_names`.")
    zone: str | None = Field(default=None, description="With `flavor`, optional: only servers server-scan has in "
                             "this zone (`az1`). Empty = any zone.")
    count: int | None = Field(default=None, ge=1, le=_MAX_JOINS_PER_REQUEST, description="With `flavor`: how many "
                              "servers to pick and join IN PARALLEL, one run each, answered with a per-run "
                              "report. Empty = one.")
    root_device: str | None = Field(default=None, description="Optional: the install disk, a `/dev/` path "
                                    "(nodes-config `rootDeviceHints.deviceName`). Empty = the OpenShift installer "
                                    "picks it and installs at once, with no pause to check. It takes the first disk of "
                                    "at least 100 GB: non-NVMe before NVMe, then FC, HDD, SSD, then the smallest (from "
                                    "4.22, disks with a boot sector first). Send it when that can be the wrong disk: "
                                    "an NVMe boot disk beside SAS or SATA data disks, or a server that sees a SAN LUN. "
                                    "Best `/dev/disk/by-path/<ID_PATH>` (`/dev/disk/by-path/pci-0000:18:00.0-scsi-0:2:0:0`), "
                                    "with the ID_PATH that `udevadm info -q property -n /dev/sda` prints on the "
                                    "server: the installer matches exactly that link, and `/dev/sdX` names can change "
                                    "between boots. When no disk matches it, the install does not start: no other "
                                    "disk is taken. `/dev/disk/by-id/...` is refused, the installer does not take it.")
    bond_mode: Literal["802.3ad", "active-backup"] = Field(default="802.3ad", description="bond0's mode; the "
                                                           "switch ports are configured for 802.3ad.")
    join_timeout_minutes: int = Field(default=90, ge=10, le=480, description="How long a run waits for its "
                                      "Node to be Ready after the boot.")
    requested_by: str | None = Field(default=None, max_length=128, description="Optional: who asked, shown in "
                                     "each run's progress and result.")

    @field_validator("server_names", "flavor", "zone", "root_device", "requested_by", mode="before")
    @classmethod
    def _empty_is_unset(cls, value: object) -> object:
        """`?requested_by=` (an empty query value) means not given; an empty name in the list, neither."""
        if isinstance(value, list):
            return [item for item in value if not isinstance(item, str) or item.strip()]
        return None if isinstance(value, str) and not value.strip() else value

    @field_validator("cluster")
    @classmethod
    def _cluster(cls, value: str) -> str:
        return upi_cluster_name(value.strip())

    @field_validator("flavor")
    @classmethod
    def _flavor(cls, value: str | None) -> str | None:
        """One word of a server name, as the naming convention writes a configuration (`c200`, `c200n`)."""
        if value is not None and not _POOL_WORD.fullmatch(value := value.strip().lower()):
            raise ValueError(f"flavor {value!r} is not one word of letters and digits (`c203`)")
        return value

    @field_validator("zone")
    @classmethod
    def _zone(cls, value: str | None) -> str | None:
        if value is not None and (problem := zone_problem(value := value.strip().lower())):
            raise ValueError(f"zone: {problem}")
        return value

    @field_validator("server_names")
    @classmethod
    def _server_names(cls, names: list[str]) -> list[str]:
        """Each once, case-insensitive: the run id lowercases the name, so `ocp-X` and `ocp-x` are one run."""
        if len(names) > _MAX_JOINS_PER_REQUEST:
            raise ValueError(f"`server_names` lists {len(names)} servers; at most {_MAX_JOINS_PER_REQUEST} per request")
        seen: set[str] = set()
        for name in names:
            if not _DNS_LABEL.fullmatch(name.lower()):
                raise ValueError(f"server name {name!r} must be a DNS label: lowercased, it is the Node's name")
            if name.lower() in seen:
                raise ValueError(f"server {name} is listed more than once")
            seen.add(name.lower())
        return names

    @field_validator("root_device")
    @classmethod
    def _root_device(cls, value: str | None) -> str | None:
        if value is not None and not _ROOT_DEVICE.fullmatch(value):
            raise ValueError(f"root_device {value!r} must be /dev/<name> or /dev/disk/by-path/<ID_PATH>: the "
                             "installer takes no other form")
        return value

    @model_validator(mode="after")
    def _one_way_to_choose_the_server(self) -> AddServerToUpiRequest:
        if bool(self.server_names) == (self.flavor is not None):
            raise ValueError("send exactly one of `server_names` (those machines) or `flavor` (the pool picks)")
        if self.server_names and (self.zone is not None or self.count is not None):
            raise ValueError("`zone` and `count` go with `flavor`, not `server_names`")
        return self

    def run_input(self, server_name: str | None) -> AddServerToUpiInput:
        """One run's input (None: the pool picks). `count` and the list are the request's alone."""
        return AddServerToUpiInput(server_name=server_name, **self.model_dump(exclude={"count", "server_names"}))


class AddServerToUpiItem(BaseModel):
    """One run of a multi-server request: its START only.

    `server_name` for a named server; `slot` for a pool run, whose server is in its progress and result.
    """

    slot: int | None = None
    server_name: str | None = None
    workflow_id: str
    status: Literal["started", "already_running", "failed"]
    run_id: str | None = None
    error: str | None = None


class AddServerToUpiBatchResponse(BaseModel):
    """The answer to `count` or to several `server_names`: always 202 with a per-run report, as add-server-to-mce's.

    For `count`, one item per slot looked at, in order, the busy ones stepped over
    included: `started` < `count` means not enough free slots, or a start Temporal
    refused (`failed`; the walk stops there). A pool with fewer free servers fails
    the runs it cannot serve. For names, one item per name, in order; a refused
    one does not stop the rest.
    """

    started: int
    already_running: int
    failed: int
    results: list[AddServerToUpiItem]


def _each_parameter_once(request: Request) -> None:
    """A repeated query parameter is a 422: the last one would win silently, and one of them picks the disk to wipe.

    `server_names` is a list, which a query string writes as a repeated parameter.
    """
    names = [name for name, _ in request.query_params.multi_items() if name != "server_names"]
    repeated = sorted({name for name in names if names.count(name) > 1})
    if repeated:
        raise HTTPException(status_code=422, detail=f"sent more than once: {', '.join(repeated)}")


def _conflict(workflow: str, workflow_id: str) -> HTTPException:
    return HTTPException(status_code=409, detail=f"{workflow} is already running: {workflow_id}")


@router.post("/create-upi-cluster", status_code=202, response_model=StartWorkflowResponse)
async def start_create_upi_cluster(
    body: CreateUpiClusterRequest, client: Client = Depends(get_temporal_client)
) -> StartWorkflowResponse:
    """Build an OpenShift UPI cluster on vSphere — returns immediately (202).

    The run allocates the segments (allocate-segment children), runs
    bootstrap-installer as two Jobs on the hub (prepare, install), waits until
    the cluster serves, registers it in the hub's Argo CD and — for an MCE —
    opens the merge request adding it to day1's MCEs and WAITS for a person to
    merge it. Every failure is a FAILED run on GET /workflows/runs/{workflow_id};
    a second request for the same cluster while its run goes is a 409. Sent again
    after a failure past the install, it installs nothing and goes on from there.

    This API has no auth of its own (CLAUDE.md §9): this route creates VMs.
    """
    workflow_id = create_upi_cluster_workflow_id(body.cluster)
    try:
        handle = await client.start_workflow(
            CreateUpiClusterWorkflow.run,
            CreateUpiClusterRunArgs(input=body.run_input()),
            id=workflow_id,
            task_queue=CREATE_UPI_CLUSTER_WORKFLOW_QUEUE,
        )
    except WorkflowAlreadyStartedError:
        raise _conflict("create-upi-cluster", workflow_id) from None
    return StartWorkflowResponse(workflow_id=handle.id, run_id=handle.result_run_id or "")


@router.post(
    "/add-server-to-upi", status_code=202, response_model=StartWorkflowResponse | AddServerToUpiBatchResponse,
    dependencies=[Depends(_each_parameter_once)],
)
async def start_add_server_to_upi(
    params: Annotated[AddServerToUpiRequest, Query()], client: Client = Depends(get_temporal_client)
) -> StartWorkflowResponse | AddServerToUpiBatchResponse:
    """Join servers to a UPI cluster as Nodes — returns immediately (202).

    Query parameters, no body. EVERY SERVER IS ITS OWN RUN: the run finds the
    cluster's node VLAN, takes a server from server-scan (locked), picks two
    link-UP NICs for bond0, builds the node-image ISO on the cluster's upi-server
    worker, boots the server from it (Redfish virtual media, or a Cisco's KVM),
    approves its CSRs until its Node is Ready and completes. Which server:

    - **`server_names`**: those machines (`add-server-to-upi-<cluster>_<server>`).
      One is answered with `{workflow_id, run_id}`, a 409 while it is already
      joining; several run in parallel, answered with a per-run report.
    - **`flavor`** (and `zone`): the pool picks a free server of that
      configuration, `ocp-<flavor>-mtl-<site>-…`, in the first free slot
      (`add-server-to-upi-<cluster>_<flavor>-mtl[-<zone>]_<slot>`). Sent again while
      one joins, it picks another. With **`count: N`**, N in parallel, answered
      with a per-run report.

    Two runs never take one server: server-scan locks the one it hands out. No
    free server is a FAILED run (ServerNotAvailableError), not a 4xx here.
    """
    if len(params.server_names) == 1:
        workflow_id = add_server_to_upi_workflow_id(params.cluster, params.server_names[0])
        try:
            handle = await _start_join(client, params, workflow_id, params.server_names[0])
        except WorkflowAlreadyStartedError:
            raise _conflict("add-server-to-upi", workflow_id) from None
        return StartWorkflowResponse(workflow_id=handle.id, run_id=handle.result_run_id or "")
    if params.server_names:
        return _report(await _start_named_joins(client, params, params.server_names))

    results = await _start_pool_joins(client, params, params.count or 1)
    if params.count is not None:
        return _report(results)
    last = results[-1]
    if last.status == "started":
        return StartWorkflowResponse(workflow_id=last.workflow_id, run_id=last.run_id or "")
    if last.status == "failed":
        raise HTTPException(status_code=502, detail=f"Temporal did not start {last.workflow_id}: {last.error}")
    raise HTTPException(status_code=409, detail=f"every slot of the pool (`_1` to `_{_MAX_SLOTS}`) has an "
                                                "add-server-to-upi run in flight")


def _report(results: list[AddServerToUpiItem]) -> AddServerToUpiBatchResponse:
    counts = {status: sum(item.status == status for item in results)
              for status in ("started", "already_running", "failed")}
    return AddServerToUpiBatchResponse(**counts, results=results)


async def _start_join(
    client: Client, params: AddServerToUpiRequest, workflow_id: str, server_name: str | None = None
) -> WorkflowHandle:
    return await client.start_workflow(
        AddServerToUpiWorkflow.run,
        AddServerToUpiRunArgs(input=params.run_input(server_name)),
        id=workflow_id,
        task_queue=ADD_SERVER_TO_UPI_WORKFLOW_QUEUE,
    )


async def _start_named_joins(
    client: Client, params: AddServerToUpiRequest, names: list[str]
) -> list[AddServerToUpiItem]:
    """One run per named server, in order; one that is running or refused does not stop the rest."""
    results: list[AddServerToUpiItem] = []
    for name in names:
        workflow_id = add_server_to_upi_workflow_id(params.cluster, name)
        item = AddServerToUpiItem(server_name=name, workflow_id=workflow_id, status="started")
        try:
            item.run_id = (await _start_join(client, params, workflow_id, name)).result_run_id or ""
        except WorkflowAlreadyStartedError:
            item.status = "already_running"
        except Exception as exc:  # noqa: BLE001 — reported for this server, the others still start
            item.status, item.error = "failed", str(exc)
        results.append(item)
    return results


async def _start_pool_joins(client: Client, params: AddServerToUpiRequest, count: int) -> list[AddServerToUpiItem]:
    """`count` NEW runs of the pool, each in the first free slot, as add-server-to-mce's pool installs.

    A slot whose run ended is free again; two requests at once cannot start one
    slot twice (Temporal allows one running workflow per id), the loser moves on.
    """
    pool = pool_name(params.flavor or "", params.zone)
    results: list[AddServerToUpiItem] = []
    started = 0
    for slot in range(1, _MAX_SLOTS + 1):
        if started == count:
            break
        workflow_id = add_server_to_upi_slot_workflow_id(params.cluster, pool, slot)
        try:
            handle = await _start_join(client, params, workflow_id)
        except WorkflowAlreadyStartedError:
            results.append(AddServerToUpiItem(slot=slot, workflow_id=workflow_id, status="already_running"))
            continue
        except Exception as exc:  # noqa: BLE001 — Temporal refused: every further slot would fail too
            results.append(AddServerToUpiItem(slot=slot, workflow_id=workflow_id, status="failed", error=str(exc)))
            break
        started += 1
        results.append(AddServerToUpiItem(slot=slot, workflow_id=handle.id, status="started",
                                          run_id=handle.result_run_id or ""))
    return results

