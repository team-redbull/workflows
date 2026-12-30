"""create-upi-cluster and add-server-to-upi: the REAL workflows (and the real allocate-segment
child), mock activities on every queue they dispatch to, time-skipping env.

Pinned: what each limb received, the segment types allocated per kind, the MCE-only day1
step, and classification — a permanent error fails the run with its type after one attempt,
a workflow-raised refusal gives the server's lock back first.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import timedelta

import pytest
from temporalio import activity
from temporalio.client import Client, WorkflowFailureError
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.exceptions import ActivityError, ApplicationError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from shared.consts import (
    ADD_SERVER_TO_UPI_WORKFLOW_QUEUE,
    ALLOCATE_SEGMENT_WORKFLOW_QUEUE,
    BOOT_FROM_ISO_WORKFLOW_QUEUE,
    CLUSTER_LIFECYCLE_ACTIVITY_QUEUE,
    CREATE_UPI_CLUSTER_WORKFLOW_QUEUE,
    SEGMENT_LIFECYCLE_ACTIVITY_QUEUE,
    UPI_PROVISIONING_ACTIVITY_QUEUE,
    upi_server_activity_queue,
)
from shared.exceptions import (
    Day1SiteNotFoundError,
    DhcpApiAuthError,
    InstallerJobFailedError,
    IsoNotReadError,
    NodeJoinTimeoutError,
    ServerReservedError,
)
from shared.models.cluster_lifecycle import MergeRequestRef, MergeRequestRequest, MergeRequestState
from shared.models.segment_lifecycle import (
    AllocateSegmentResult,
    ClusterAllocationLookup,
    ClusterAllocationLookupRequest,
    SegmentAllocation,
    SegmentAllocationRequest,
    SegmentEntry,
)
from shared.models.server_lifecycle import AcquiredServer, BmcEndpoint, LinkState, ServerInterface
from shared.models.upi_lifecycle import (
    AddServerToUpiInput,
    AddServerToUpiRunArgs,
    AllocateUpiServerRequest,
    ArgoRegistration,
    ArgoRegistrationRequest,
    ClusterReadyRequest,
    CreateUpiClusterInput,
    CreateUpiClusterRunArgs,
    CreateUpiClusterState,
    FinishedUpiNode,
    FinishUpiNodeRequest,
    InstalledCluster,
    InstalledClusterRequest,
    InstallerStep,
    InstallerStepRequest,
    InstallerStepResult,
    IsoPrepRequest,
    MceFolderCheckRequest,
    MceFolderPublishRequest,
    MceFolderRef,
    NodeIso,
    NodeIsoRequest,
    NodeJoined,
    NodeJoinRequest,
    PreparedIso,
    SegmentAllocations,
    UcsKvmBootOutcome,
    UcsKvmBootRequest,
    UcsKvmTarget,
    UcsServiceProfileRef,
    UpiClusterKind,
    UpiClusterStatus,
    UpiDhcpScope,
    UpiIngressDns,
    UpiNetworkRequest,
    UpiNode,
    UpiNodeInspectRequest,
    UpiNodeState,
    UpiServerLockRequest,
    VirtualMediaBoot,
    VirtualMediaBootRequest,
    VirtualMediaEjectRequest,
)
from workflow_domains.segment_lifecycle.allocate_segment import AllocateSegmentWorkflow
from workflow_domains.upi_lifecycle.add_server_to_upi import AddServerToUpiWorkflow
from workflow_domains.upi_lifecycle.boot_from_iso import BootFromIsoWorkflow
from workflow_domains.upi_lifecycle.create_upi_cluster import CreateUpiClusterWorkflow

CLUSTER = "ocp4-prod-mce-tlv-a"
SITE = "tlv"
MR_URL = "https://gitlab.example/p/-/merge_requests/7"
SEGMENTS = {"MCE": ("10.1.5.0/24", 105), "INVENTORY": ("10.1.6.0/24", 106), "UPI": ("10.1.7.0/24", 107)}


class _Harness:
    def __init__(self, queues: dict[str, list]) -> None:
        self._queues = queues

    async def __aenter__(self) -> Client:
        self._env = await WorkflowEnvironment.start_time_skipping()
        config = self._env.client.config()
        config["data_converter"] = pydantic_data_converter
        client = Client(**config)
        self._workers = [
            Worker(client, task_queue=CREATE_UPI_CLUSTER_WORKFLOW_QUEUE, workflows=[CreateUpiClusterWorkflow]),
            Worker(client, task_queue=ADD_SERVER_TO_UPI_WORKFLOW_QUEUE, workflows=[AddServerToUpiWorkflow]),
            Worker(client, task_queue=ALLOCATE_SEGMENT_WORKFLOW_QUEUE, workflows=[AllocateSegmentWorkflow]),
            Worker(client, task_queue=BOOT_FROM_ISO_WORKFLOW_QUEUE, workflows=[BootFromIsoWorkflow]),
            # A shrunk heartbeat throttle, so a KVM session's cancel reaches it at once.
            *(Worker(client, task_queue=queue, activities=acts,
                     max_heartbeat_throttle_interval=timedelta(milliseconds=50),
                     default_heartbeat_throttle_interval=timedelta(milliseconds=50))
              for queue, acts in self._queues.items()),
        ]
        for worker in self._workers:
            await worker.__aenter__()
        return client

    async def __aexit__(self, *exc_info) -> None:
        for worker in reversed(self._workers):
            await worker.__aexit__(*exc_info)
        await self._env.__aexit__(*exc_info)


def _error(exc: WorkflowFailureError) -> ApplicationError:
    cause = exc.cause
    if isinstance(cause, ActivityError):
        cause = cause.cause
    assert isinstance(cause, ApplicationError)
    return cause


# --- create-upi-cluster --------------------------------------------------------------------


def _segment_mocks(calls: dict):
    @activity.defn
    async def get_valid_sites() -> list[str]:
        return [SITE]

    @activity.defn
    async def allocate_segment(request: SegmentAllocationRequest) -> SegmentAllocation:
        calls.setdefault("allocate", []).append(request.type.value)
        segment, vlan = SEGMENTS[request.type.value]
        return SegmentAllocation(vlan_id=vlan, segment=segment, epg_name=f"EPG_{vlan}")

    @activity.defn
    async def get_segment(segment: str) -> SegmentEntry:
        kind = next(t for t, (s, _) in SEGMENTS.items() if s == segment)
        holder: str | list[str] = [CLUSTER] if kind == "UPI" else CLUSTER
        return SegmentEntry(segment=segment, site=SITE, vlan_id=SEGMENTS[kind][1], status="Allocated", type=kind,
                            cluster_name=holder)

    return [get_valid_sites, allocate_segment, get_segment]


def _create_mocks(calls: dict, *, install_error: Exception | None = None, installed: bool = False,
                  day1_error: Exception | None = None, dhcp_error: Exception | None = None,
                  merge_states: tuple[str, ...] = ("open", "merged")):
    @activity.defn
    async def check_mce_folder(request: MceFolderCheckRequest) -> None:
        calls.setdefault("check", []).append((request.site, request.mce, request.branch, "allocate" in calls))
        if day1_error is not None:
            raise day1_error

    @activity.defn
    async def find_installed_upi_cluster(request: InstalledClusterRequest) -> InstalledCluster:
        calls.setdefault("find", []).append(request.segment)
        return InstalledCluster(installed=installed)

    @activity.defn
    async def run_installer_step(request: InstallerStepRequest) -> InstallerStepResult:
        calls.setdefault("steps", []).append((request.step.value, request.segment, request.vlan_id, request.run_token))
        if install_error is not None and request.step.value == "install":
            raise install_error
        return InstallerStepResult(step=request.step, job_name=f"upi-{request.cluster}-{request.step.value}")

    @activity.defn
    async def ensure_upi_ingress_dns(request: UpiNetworkRequest) -> UpiIngressDns:
        calls.setdefault("steps", []).append(("dns", request.site, request.segment))
        return UpiIngressDns(names=[f"avi.{request.cluster}.example"], addresses=["10.1.5.1"])

    @activity.defn
    async def ensure_upi_dhcp_scope(request: UpiNetworkRequest) -> UpiDhcpScope:
        calls.setdefault("steps", []).append(("dhcp", request.site, request.segment))
        if dhcp_error is not None:
            raise dhcp_error
        return UpiDhcpScope(network=request.segment.partition("/")[0], created=True)

    @activity.defn
    async def await_upi_cluster_ready(request: ClusterReadyRequest) -> UpiClusterStatus:
        calls.setdefault("ready", []).append(request.cluster)
        return UpiClusterStatus(api_url=f"https://api.{request.cluster}.example:6443", version="4.20.8",
                                nodes=[UpiNode(name=f"m{i}", internal_ip=f"10.1.5.{i}", ready=True) for i in range(1, 7)])

    @activity.defn
    async def register_upi_cluster_in_argocd(request: ArgoRegistrationRequest) -> ArgoRegistration:
        calls.setdefault("argo", []).append(request.kind.value)
        return ArgoRegistration(secret_name=f"cluster-{request.cluster}", namespace="openshift-gitops",
                                name=request.cluster, server="https://api", changed=True)

    @activity.defn
    async def publish_mce_folder(request: MceFolderPublishRequest) -> MceFolderRef:
        calls.setdefault("folder", []).append((request.site, request.mce, request.mastertag, request.branch))
        return MceFolderRef(folder=f"sites/{request.site}/mces/{request.mce}", branch=request.branch, changed=True)

    @activity.defn
    async def ensure_merge_request(request: MergeRequestRequest) -> MergeRequestRef:
        calls.setdefault("mr", []).append(request.branch)
        calls["mr_description"] = request.description
        return MergeRequestRef(url=MR_URL, identifier="7", created=True)

    @activity.defn
    async def get_merge_request_state(merge_request: MergeRequestRef) -> MergeRequestState:
        polls = calls.setdefault("polls", [])
        polls.append(1)
        return MergeRequestState(state=merge_states[min(len(polls), len(merge_states)) - 1], merged_sha="abc123")

    return {
        UPI_PROVISIONING_ACTIVITY_QUEUE: [find_installed_upi_cluster, run_installer_step, ensure_upi_ingress_dns,
                                          ensure_upi_dhcp_scope, await_upi_cluster_ready,
                                          register_upi_cluster_in_argocd],
        CLUSTER_LIFECYCLE_ACTIVITY_QUEUE: [check_mce_folder, publish_mce_folder, ensure_merge_request,
                                           get_merge_request_state],
        SEGMENT_LIFECYCLE_ACTIVITY_QUEUE: _segment_mocks(calls),
    }


async def _create(client: Client, kind: UpiClusterKind = UpiClusterKind.MCE, *,
                  state: CreateUpiClusterState | None = None, **fields):
    handle = await client.start_workflow(
        CreateUpiClusterWorkflow.run,
        CreateUpiClusterRunArgs(input=CreateUpiClusterInput(cluster=CLUSTER, site=SITE, kind=kind, **fields), state=state),
        id=f"test-{uuid.uuid4()}",
        task_queue=CREATE_UPI_CLUSTER_WORKFLOW_QUEUE,
    )
    return await asyncio.wait_for(handle.result(), timeout=60)


async def test_an_mce_is_built_registered_and_added_to_day1_after_the_merge():
    calls: dict = {}
    async with _Harness(_create_mocks(calls)) as client:
        result = await _create(client)
    assert calls["check"] == [(SITE, CLUSTER, f"create-upi-cluster/{CLUSTER}", False)], "day1 is asked first"
    assert calls["allocate"] == ["MCE", "INVENTORY"] and calls["find"] == ["10.1.5.0/24"]
    assert [s[:3] for s in calls["steps"]] == [
        ("prepare", "10.1.5.0/24", 105), ("dns", SITE, "10.1.5.0/24"), ("dhcp", SITE, "10.1.5.0/24"),
        ("install", "10.1.5.0/24", 105)], "the network before the VMs"
    assert len({s[3] for s in calls["steps"] if len(s) == 4}) == 1, "both Jobs carry the run's one token"
    assert result.ingress_dns.addresses == ["10.1.5.1"] and result.dhcp_scope.network == "10.1.5.0"
    assert calls["folder"] == [(SITE, CLUSTER, "4.20.8", f"create-upi-cluster/{CLUSTER}")]
    assert len(calls["polls"]) == 2
    assert result.inventory_vlan_id == 106 and result.merge_request_url == MR_URL and result.merged_sha == "abc123"
    assert result.argo_secret == f"cluster-{CLUSTER}" and result.version == "4.20.8" and not result.already_installed


async def test_a_standalone_cluster_takes_a_upi_segment_and_no_day1_step():
    calls: dict = {}
    async with _Harness(_create_mocks(calls)) as client:
        result = await _create(client, UpiClusterKind.STANDALONE)
    assert calls["allocate"] == ["UPI"]
    assert "check" not in calls and "folder" not in calls and "mr" not in calls
    assert result.vlan_id == 107 and result.inventory_segment is None and result.mce_folder is None


async def test_a_failed_installer_job_fails_the_run_after_one_attempt():
    calls: dict = {}
    async with _Harness(_create_mocks(calls, install_error=InstallerJobFailedError("terraform: boom"))) as client:
        with pytest.raises(WorkflowFailureError) as exc_info:
            await _create(client)
    assert _error(exc_info.value).type == "InstallerJobFailedError"
    assert [s[0] for s in calls["steps"]] == ["prepare", "dns", "dhcp", "install"]
    assert "ready" not in calls and "argo" not in calls


async def test_a_refused_dhcp_token_stops_the_run_before_any_vm():
    calls: dict = {}
    async with _Harness(_create_mocks(calls, dhcp_error=DhcpApiAuthError("401"))) as client:
        with pytest.raises(WorkflowFailureError) as exc_info:
            await _create(client)
    assert _error(exc_info.value).type == "DhcpApiAuthError"
    assert [s[0] for s in calls["steps"]] == ["prepare", "dns", "dhcp"]


async def test_a_rerun_of_an_installed_cluster_resumes_at_readiness():
    """Whatever failed after the install: `prepare` would refuse the volume, so neither Job is run.
    Its DNS is made again: a cluster without *.apps is one that never became Available."""
    calls: dict = {}
    async with _Harness(_create_mocks(calls, installed=True)) as client:
        result = await _create(client)
    assert [s[0] for s in calls["steps"]] == ["dns", "dhcp"]
    assert calls["ready"] == [CLUSTER] and calls["argo"] == ["mce"] and calls["mr"] == [f"create-upi-cluster/{CLUSTER}"]
    assert result.already_installed and result.segment == "10.1.5.0/24" and result.merged_sha == "abc123"


async def test_what_day1_would_refuse_fails_the_run_before_anything_is_allocated():
    calls: dict = {}
    async with _Harness(_create_mocks(calls, day1_error=Day1SiteNotFoundError("no sites/tlv/"))) as client:
        with pytest.raises(WorkflowFailureError) as exc_info:
            await _create(client)
    assert _error(exc_info.value).type == "Day1SiteNotFoundError"
    assert len(calls["check"]) == 1 and "allocate" not in calls and "steps" not in calls


async def test_who_asked_is_in_the_merge_request_and_the_result():
    calls: dict = {}
    async with _Harness(_create_mocks(calls, installed=True)) as client:
        result = await _create(client, requested_by="noa\n`@all`")
    assert "- requested by `noa @all`\n" in calls["mr_description"]
    assert result.requested_by == "noa\n`@all`"


async def test_a_closed_merge_request_fails_the_run_and_a_rerun_opens_another():
    calls: dict = {}
    async with _Harness(_create_mocks(calls, installed=True, merge_states=("closed", "merged"))) as client:
        with pytest.raises(WorkflowFailureError) as exc_info:
            await _create(client)
        assert _error(exc_info.value).type == "MergeRequestClosedError"
        assert (await _create(client)).merged_sha == "abc123"
    assert len(calls["mr"]) == 2 and not {"prepare", "install"} & {s[0] for s in calls["steps"]}


async def test_a_state_carried_from_before_the_installed_check_goes_on_from_where_it_was():
    """continue-as-new state without `already_installed`: the Jobs it lists are done, nothing is asked again."""
    def allocation(kind: str) -> AllocateSegmentResult:
        segment, vlan = SEGMENTS[kind]
        return AllocateSegmentResult(cluster=CLUSTER, site=SITE, type=kind, vlan_id=vlan, segment=segment,
                                     epg_name=f"EPG_{vlan}")

    state = CreateUpiClusterState(
        run_token="abcd1234", segments=SegmentAllocations(node=allocation("MCE"), inventory=allocation("INVENTORY")),
        prepared=InstallerStepResult(step=InstallerStep.PREPARE, job_name="p"),
        installed=InstallerStepResult(step=InstallerStep.INSTALL, job_name="i"),
        status=UpiClusterStatus(api_url="https://api"),
    )
    old = CreateUpiClusterState.model_validate(state.model_dump(exclude={"already_installed"}))
    calls: dict = {}
    async with _Harness(_create_mocks(calls)) as client:
        result = await _create(client, state=old)
    assert not {"check", "allocate", "find", "steps", "ready"} & set(calls), "nor the DNS and DHCP of a cluster that serves"
    assert calls["argo"] == ["mce"] and result.merged_sha == "abc123" and result.ingress_dns is None


# --- add-server-to-upi ---------------------------------------------------------------------


def _server(vendor: str = "DELL", name: str = "ocp-r760-tlv-abc") -> AcquiredServer:
    return AcquiredServer(
        id="srv_1", name=name, vendor=vendor.lower(), bmc_vendor=vendor,
        bmc=BmcEndpoint(host="10.9.9.9"), health_overall="HEALTHY",
        interfaces=[
            ServerInterface(name="NIC.1", mac="aa:00:00:00:00:01", location="1/1/1", link_state=LinkState.UP),
            ServerInterface(name="NIC.2", mac="aa:00:00:00:00:02", location="1/2/1", link_state=LinkState.UP),
        ],
    )


def _add_mocks(calls: dict, *, vendor: str = "DELL", server_name: str = "ocp-r760-tlv-abc",
               dhcp: bool | None = True, node_ready: bool = False,
               lock_error: Exception | None = None, join_error: Exception | None = None,
               session_error: Exception | None = None):
    booted = asyncio.Event()  # the join waits for the boot, as a real Node does
    @activity.defn
    async def find_cluster_allocation(request: ClusterAllocationLookupRequest) -> ClusterAllocationLookup:
        calls.setdefault("lookup", []).append(request.type.value)
        if request.type.value != "MCE":
            return ClusterAllocationLookup(found=False)
        return ClusterAllocationLookup(found=True, entry=SegmentEntry(
            segment="10.1.5.0/24", site=SITE, vlan_id=105, status="Allocated", type="MCE", cluster_name=CLUSTER, dhcp=dhcp))

    @activity.defn
    async def allocate_upi_server(request: AllocateUpiServerRequest) -> AcquiredServer:
        calls.setdefault("allocate", []).append(request.server_name)
        calls.setdefault("draw", []).append((request.pattern, request.zone))
        return _server(vendor, server_name)

    @activity.defn
    async def release_upi_server(request: UpiServerLockRequest) -> None:
        calls.setdefault("release", []).append(request.server.id)

    @activity.defn
    async def extend_upi_server_lock(request: UpiServerLockRequest) -> None:
        if lock_error is not None:
            raise lock_error
        calls.setdefault("extend", []).append(request.ttl_seconds)

    @activity.defn
    async def inspect_upi_node(request: UpiNodeInspectRequest) -> UpiNodeState:
        return UpiNodeState(exists=node_ready, ready=node_ready)

    @activity.defn
    async def build_node_iso(request: NodeIsoRequest) -> NodeIso:
        calls.setdefault("iso", []).append((request.hostname, request.vlan_id, [m.mac for m in request.members]))
        return NodeIso(url=f"http://isos/{request.hostname}.iso",
                       config_sha256="x", size_bytes=1, built=True)

    @activity.defn
    async def boot_from_virtual_media(request: VirtualMediaBootRequest) -> VirtualMediaBoot:
        calls.setdefault("boot", []).append(request.iso_url)
        booted.set()
        return VirtualMediaBoot(system_path="/redfish/v1/Systems/1", media_path="/m", reset_type="On")

    @activity.defn
    async def eject_virtual_media(request: VirtualMediaEjectRequest) -> bool:
        calls.setdefault("eject", []).append(request.server.id)
        return True

    @activity.defn
    async def await_node_joined(request: NodeJoinRequest) -> NodeJoined:
        if join_error is not None:
            raise join_error
        while not booted.is_set():
            activity.heartbeat()
            await asyncio.sleep(0.02)
        return NodeJoined(node=UpiNode(name=request.hostname, internal_ip="10.1.5.40", ready=True),
                          csrs_approved=["csr-a", "csr-b"])

    @activity.defn
    async def finish_upi_node(request: FinishUpiNodeRequest) -> FinishedUpiNode:
        calls.setdefault("finish", []).append(request.node_labels)
        # The ISO is out before the finish: the child ejected or unmapped it.
        calls.setdefault("finish_after", []).append(sorted(k for k in calls if k in ("eject", "kvm_unmapped")))
        return FinishedUpiNode(labelled=True, iso_removed=True)

    # The same worker's UCS path, for boot-from-iso.
    @activity.defn
    async def resolve_ucs_kvm_target(ref: UcsServiceProfileRef) -> UcsKvmTarget:
        calls.setdefault("kvm_resolve", []).append(ref.service_profile)
        return UcsKvmTarget(service_profile=ref.service_profile, sp_dn=f"org-root/ls-{ref.service_profile}",
                            server_dn="sys/rack-unit-3", ucsm_host="10.0.0.10", kvm_ip="10.9.0.7",
                            serial="FCH2233ABCD")

    @activity.defn
    async def prepare_ucs_iso(request: IsoPrepRequest) -> PreparedIso:
        calls.setdefault("kvm_iso", []).append(request.iso_url)
        return PreparedIso(path="/data/iso/k.uefi.iso", size=1000, sha256="ab", volume_id="rhcos")

    @activity.defn
    async def boot_ucs_iso_over_kvm(request: UcsKvmBootRequest) -> UcsKvmBootOutcome:
        calls.setdefault("kvm_session", []).append(request.target.server_dn)
        if session_error is not None:
            raise session_error
        booted.set()
        try:
            while True:
                activity.heartbeat({"stage": "holding"})
                await asyncio.sleep(0.02)
        except asyncio.CancelledError:
            calls.setdefault("kvm_unmapped", []).append(True)
            return UcsKvmBootOutcome(ended="ejected", bytes_read=1000, boot_state="complete")

    return {
        SEGMENT_LIFECYCLE_ACTIVITY_QUEUE: [find_cluster_allocation],
        upi_server_activity_queue(CLUSTER): [
            allocate_upi_server, release_upi_server, extend_upi_server_lock, inspect_upi_node, build_node_iso,
            boot_from_virtual_media, eject_virtual_media, await_node_joined, finish_upi_node,
            # boot-from-iso's UCS path: the same worker
            resolve_ucs_kvm_target, prepare_ucs_iso, boot_ucs_iso_over_kvm,
        ],
    }


async def _add(client: Client, run_input: AddServerToUpiInput | None = None):
    handle = await client.start_workflow(
        AddServerToUpiWorkflow.run,
        AddServerToUpiRunArgs(input=run_input or AddServerToUpiInput(
            cluster=CLUSTER, server_name="OCP-R760-TLV-ABC", node_labels={"node-role.kubernetes.io/storage": ""})),
        id=f"test-{uuid.uuid4()}",
        task_queue=ADD_SERVER_TO_UPI_WORKFLOW_QUEUE,
    )
    return await asyncio.wait_for(handle.result(), timeout=60)


async def test_a_server_joins_with_a_bond_on_the_clusters_vlan():
    calls: dict = {}
    async with _Harness(_add_mocks(calls)) as client:
        result = await _add(client)
    assert calls["lookup"] == ["MCE"]
    assert calls["iso"] == [("ocp-r760-tlv-abc", 105, ["aa:00:00:00:00:01", "aa:00:00:00:00:02"])]
    assert calls["boot"] == ["http://isos/ocp-r760-tlv-abc.iso"]
    assert calls["finish"] == [{"node-role.kubernetes.io/storage": ""}]
    # The lock again right before the boot (the join timeout and an hour), then for a day.
    assert calls["extend"] == [(90 + 60) * 60, 86_400]
    assert "release" not in calls
    assert result.node.ready and result.csrs_approved == ["csr-a", "csr-b"] and not result.already_joined
    # The boot is the boot-from-iso child's: Redfish for a Dell, ejected once
    # the Node was Ready and before the finish.
    assert result.boot_media == "redfish" and result.boot_from_iso == "boot-from-iso-ocp-r760-tlv-abc"
    assert result.boot.media == "redfish" and result.boot.ended == "released" and result.boot.ejected
    assert calls["eject"] == ["srv_1"] and calls["finish_after"] == [["eject"]] and "kvm_session" not in calls


_POOL_RUN = AddServerToUpiInput(cluster=CLUSTER, flavor="c203", zone="az1", root_device="/dev/nvme0n1")


async def test_a_pool_run_draws_by_flavor_site_and_zone_and_names_the_node_after_the_server():
    calls: dict = {}
    async with _Harness(_add_mocks(calls, server_name="ocp-c203-mtl-tlv-FCH2145V1AB")) as client:
        result = await _add(client, _POOL_RUN)
    # The site is the cluster's segment's; the trailing `-` keeps `tlv` from drawing `tlv2`.
    assert calls["allocate"] == [None] and calls["draw"] == [("^ocp-c203-mtl-tlv-", "az1")]
    assert calls["iso"][0][0] == "ocp-c203-mtl-tlv-fch2145v1ab"
    assert (result.server_name, result.hostname) == ("ocp-c203-mtl-tlv-FCH2145V1AB", "ocp-c203-mtl-tlv-fch2145v1ab")


async def test_a_drawn_server_whose_name_cannot_be_a_nodes_is_given_back():
    calls: dict = {}
    async with _Harness(_add_mocks(calls, server_name="ocp-c203-mtl-tlv-a_b")) as client:
        with pytest.raises(WorkflowFailureError) as failure:
            await _add(client, _POOL_RUN)
    assert _error(failure.value).type == "InvalidServerNameError"
    assert calls["release"] == ["srv_1"] and "iso" not in calls


async def test_a_drawn_server_that_is_already_a_node_is_not_wiped():
    calls: dict = {}
    async with _Harness(_add_mocks(calls, server_name="ocp-c203-mtl-tlv-a1", node_ready=True)) as client:
        with pytest.raises(WorkflowFailureError) as failure:
            await _add(client, _POOL_RUN)
    assert _error(failure.value).type == "ServerNotAvailableError"
    assert calls["extend"] == [86_400] and not {"release", "iso", "boot"} & set(calls)


async def test_a_ucs_server_boots_over_its_kvm_and_the_iso_is_unmapped_once_its_node_is_ready():
    calls: dict = {}
    async with _Harness(_add_mocks(calls, vendor="CISCO")) as client:
        result = await _add(client)
    # The same boot step, the other path: no Redfish for a UCS-managed server.
    # The service profile is the server's name (server-scan names a UCS server
    # after it), the ISO the cluster's URL. No server-scan check in the child:
    # this run holds the server's lock.
    assert "boot" not in calls and "eject" not in calls
    assert calls["kvm_resolve"] == ["ocp-r760-tlv-abc"]
    assert calls["kvm_iso"] == ["http://isos/ocp-r760-tlv-abc.iso"]
    assert calls["kvm_session"] == ["sys/rack-unit-3"]
    # Released once the Node was Ready: unmapped before the finish.
    assert calls["kvm_unmapped"] == [True] and calls["finish_after"] == [["kvm_unmapped"]]
    assert result.node.ready and result.boot_media == "ucs-kvm"
    assert result.boot_from_iso == "boot-from-iso-ocp-r760-tlv-abc"
    assert result.boot.media == "ucs-kvm" and result.boot.ended == "released" and result.boot.bytes_read == 1000
    assert "release" not in calls and calls["extend"] == [(90 + 60) * 60, 86_400]


async def test_a_rerun_after_the_join_finds_the_node_and_allocates_nothing():
    calls: dict = {}
    async with _Harness(_add_mocks(calls, node_ready=True)) as client:
        result = await _add(client)
    assert result.already_joined and result.node.ready and result.hostname == "ocp-r760-tlv-abc"
    assert "allocate" not in calls and "iso" not in calls and "boot" not in calls
    assert len(calls["finish"]) == 1  # the ISO an interrupted run left


async def test_a_server_another_run_took_meanwhile_is_not_booted():
    calls: dict = {}
    async with _Harness(_add_mocks(calls, lock_error=ServerReservedError("held by run b"))) as client:
        with pytest.raises(WorkflowFailureError) as exc_info:
            await _add(client)
    assert _error(exc_info.value).type == "ServerReservedError"
    assert "iso" in calls and "boot" not in calls


async def test_a_standalone_server_is_given_back_before_an_iso_is_built():
    calls: dict = {}
    async with _Harness(_add_mocks(calls, vendor="STANDALONE")) as client:
        with pytest.raises(WorkflowFailureError) as exc_info:
            await _add(client)
    assert _error(exc_info.value).type == "UnknownBmcVendorError"
    assert calls["release"] == ["srv_1"] and "iso" not in calls


async def test_a_boot_that_fails_before_the_join_fails_the_run():
    calls: dict = {}
    mocks = _add_mocks(calls, vendor="CISCO", session_error=IsoNotReadError("nothing read in the POST window"))
    async with _Harness(mocks) as client:
        with pytest.raises(WorkflowFailureError) as exc_info:
            await _add(client)
    error = _error(exc_info.value)
    assert error.type == "BootFromIsoFailedError" and "IsoNotReadError" in error.message
    assert calls["kvm_session"] == ["sys/rack-unit-3"]  # permanent: one attempt
    assert "finish" not in calls and "release" not in calls  # the lock is left to its TTL


async def test_a_segment_without_dhcp_is_refused_before_anything_is_allocated():
    calls: dict = {}
    async with _Harness(_add_mocks(calls, dhcp=False)) as client:
        with pytest.raises(WorkflowFailureError) as exc_info:
            await _add(client)
    assert _error(exc_info.value).type == "SegmentWithoutDhcpError"
    assert "allocate" not in calls


async def test_a_join_timeout_fails_the_run_and_keeps_the_lock():
    calls: dict = {}
    async with _Harness(_add_mocks(calls, join_error=NodeJoinTimeoutError("no Node"))) as client:
        with pytest.raises(WorkflowFailureError) as exc_info:
            await _add(client)
    assert _error(exc_info.value).type == "NodeJoinTimeoutError"
    assert "release" not in calls and "finish" not in calls
