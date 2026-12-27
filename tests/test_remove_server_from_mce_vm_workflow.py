"""remove-server-from-mce on a VM's host: its VM goes with it, through delete-vm (2026-11-30).

The real RemoveServerFromMceWorkflow, the MCE's limb mocked as in
tests/test_remove_server_from_mce_workflow.py, the KV cluster's identity check
(`inspect_vm_for_deletion`) mocked on that cluster's own queue, and a stand-in
delete-vm child on its own workflow queue (delete-vm itself is proven in
tests/test_delete_vm_workflow.py). What is pinned here is what the removal does
around it, as decided with the operator:

  * the VM's identity is checked on its KV cluster BEFORE anything is written;
  * the host first, then the VM (started the moment metal3 let the host go),
    then the Agent, the PXE map and the final check;
  * nothing after the host's delete may fail in a way that needs the host's
    labels again: no schedule-to-start limit, metal3 waited on past 15 min,
    a cancel that keeps delete-vm running (or starts it on the way out);
  * storage left in the array is listed and the removal completes; any other
    failure of delete-vm lets the MCE half finish and then fails the run.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import timedelta

import pytest
from temporalio import activity, workflow
from temporalio.client import Client, WorkflowExecutionStatus, WorkflowFailureError, WorkflowHandle
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.exceptions import ApplicationError, is_cancelled_exception
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from shared.consts import (
    DELETE_VM_WORKFLOW_QUEUE,
    REMOVE_SERVER_FROM_MCE_WORKFLOW_QUEUE,
    vm_lifecycle_activity_queue,
)
from shared.exceptions import (
    DeleteVmFailedError,
    KvClusterAccessError,
    KvClusterMismatchError,
    VmHostLabelsIncompleteError,
    VmIdentityConflictError,
    VmVolumesLeftInStorageError,
)
from shared.infraenv_names import CREATED_BY_LABEL, KV_CLUSTER_LABEL
from shared.models.server_lifecycle import (
    InventoryHostState,
    RemoveServerFromMceInput,
    RemoveServerFromMceResult,
    RemoveServerFromMceRunArgs,
)
from shared.models.vm_lifecycle import DeleteVmResult, DeleteVmRunArgs, VmDeletionState, VmRemovalRequest
from shared.workflow_ids import delete_vm_workflow_id
from tests.test_remove_server_from_mce_workflow import MCE, NS, UNBOUND, _error, make_mocks
from workflow_domains.server_lifecycle import remove_server_from_mce
from workflow_domains.server_lifecycle.remove_server_from_mce import RemoveServerFromMceWorkflow

VM = "ocp-c200-kv32-five-k7q2m9xd"
KV = "ocp4-prod-kv-five-az1-a"
KV_QUEUE = vm_lifecycle_activity_queue(KV)
RUN = "0196f6a2-1111-7222-8333-444455556666"
MAC = "02:b0:96:22:25:eb"
INPUT = RemoveServerFromMceInput(server_name=VM, mce_cluster=MCE, namespace=NS)
VM_HOST = InventoryHostState(
    bmh_found=True, nmstate_found=True, powered_on=False, agents=[UNBOUND], macs=[MAC],
    vm_kv_cluster=KV, vm_created_by=RUN,
)
CHILD_ID = delete_vm_workflow_id(KV, VM)

# The stand-in delete-vm's behaviour and what it was asked; reset by every harness.
CHILD: dict = {}


@workflow.defn(name="DeleteVmWorkflow", sandboxed=False)
class _FakeDeleteVm:
    """delete-vm as the removal meets it. CHILD["mode"]: "ok" (the default), "storage" (a
    Retain volume left: VmVolumesLeftInStorageError), "fail" (a failure no wait fixes), "hold"
    (runs until signalled `go`)."""

    def __init__(self) -> None:
        self._go = False

    @workflow.signal
    def go(self) -> None:
        self._go = True

    @workflow.run
    async def run(self, run_args: DeleteVmRunArgs) -> DeleteVmResult:
        request = run_args.input
        CHILD.setdefault("inputs", []).append(request)
        CHILD["order"].append("delete-vm")
        mode = CHILD.get("mode", "ok")
        if mode == "hold":
            await workflow.wait_condition(lambda: self._go)
        if mode == "storage":
            raise ApplicationError(
                f"VM {request.namespace}/{request.vm_name} is deleted but its storage is not provably clean: "
                "PersistentVolume pvc-1 (reclaim policy Retain, volume handle vol-1)",
                type=VmVolumesLeftInStorageError.__name__,
            )
        if mode == "fail":
            raise ApplicationError(
                f"VirtualMachine {request.vm_name} is not the one asked for: its redbull.io/mce changed",
                type=VmIdentityConflictError.__name__,
            )
        return DeleteVmResult(
            kv_cluster=request.kv_cluster, namespace=request.namespace, vm_name=request.vm_name,
            found=True, vm_deleted=True,
        )


def make_vm_mocks(*, check: list | None = None, found: bool = True, **knobs):
    """make_mocks for a VM's host, plus the KV cluster's identity check: `check` is what its
    attempts raise, in order, before it answers (`found`)."""
    knobs.setdefault("state", VM_HOST)
    calls, acts = make_mocks(**knobs)
    calls["inspect_vm_for_deletion"] = []
    pending = list(check or [])

    @activity.defn
    async def inspect_vm_for_deletion(request: VmRemovalRequest) -> VmDeletionState:
        calls["inspect_vm_for_deletion"].append(request)
        calls["order"].append("check-vm")
        if pending:
            raise pending.pop(0)
        return VmDeletionState(found=found, vm_found=found, created_by=RUN, mac=MAC)

    acts[KV_QUEUE] = [inspect_vm_for_deletion]
    CHILD.clear()
    CHILD["order"] = calls["order"]
    return calls, acts


class _Harness:
    def __init__(self, activities, *, child: bool = True) -> None:
        self._activities = activities
        self._child = child

    async def __aenter__(self) -> Client:
        self.env = await WorkflowEnvironment.start_time_skipping()
        config = self.env.client.config()
        config["data_converter"] = pydantic_data_converter
        self.client = Client(**config)
        self._workers = [
            Worker(self.client, task_queue=REMOVE_SERVER_FROM_MCE_WORKFLOW_QUEUE, workflows=[RemoveServerFromMceWorkflow]),
            *(Worker(self.client, task_queue=queue, activities=acts) for queue, acts in self._activities.items()),
        ]
        if self._child:
            self._workers.append(Worker(self.client, task_queue=DELETE_VM_WORKFLOW_QUEUE, workflows=[_FakeDeleteVm]))
        for worker in self._workers:
            await worker.__aenter__()
        return self.client

    async def __aexit__(self, *exc_info) -> None:
        for worker in reversed(self._workers):
            await worker.__aexit__(*exc_info)
        await self.env.__aexit__(*exc_info)


async def _start(client: Client, request: RemoveServerFromMceInput = INPUT) -> WorkflowHandle:
    return await client.start_workflow(
        RemoveServerFromMceWorkflow.run, RemoveServerFromMceRunArgs(input=request),
        id=f"test-{uuid.uuid4()}", task_queue=REMOVE_SERVER_FROM_MCE_WORKFLOW_QUEUE,
        result_type=RemoveServerFromMceResult,
    )


async def _execute(client: Client, request: RemoveServerFromMceInput = INPUT) -> RemoveServerFromMceResult:
    return await asyncio.wait_for((await _start(client, request)).result(), timeout=60)


async def _fails(client: Client, request: RemoveServerFromMceInput = INPUT) -> ApplicationError:
    with pytest.raises(WorkflowFailureError) as excinfo:
        await _execute(client, request)
    return _error(excinfo.value)


async def _until(predicate, what: str) -> None:
    for _ in range(400):
        if await predicate():
            return
        await asyncio.sleep(0.05)
    raise AssertionError(f"never: {what}")


async def _phase(handle: WorkflowHandle) -> str:
    return (await handle.query(RemoveServerFromMceWorkflow.progress)).phase


def _scheduled(history, activity_type: str):
    return [
        event.activity_task_scheduled_event_attributes for event in history.events
        if event.HasField("activity_task_scheduled_event_attributes")
        and event.activity_task_scheduled_event_attributes.activity_type.name == activity_type
    ]


class TestTheVmGoesWithItsHost:
    async def test_checked_first_then_the_host_then_the_vm_then_the_agent(self):
        calls, acts = make_vm_mocks()
        async with _Harness(acts) as client:
            result = await _execute(client)

        # The child is started the moment metal3 let the host go, in the same workflow task
        # as the Secret's delete; the Agent waits for the child.
        assert calls["order"][:3] == ["inspect", "check-vm", "delete-host"]
        assert sorted(calls["order"][3:5]) == ["delete-vm", "secret"]
        assert calls["order"][5:] == ["delete-agents", "segment", "pxe", "verify"]
        assert result.vm_removed and "vm_removed" in result.model_fields_set
        assert (result.vm_kv_cluster, result.vm_name, result.delete_vm_workflow_id) == (KV, VM, CHILD_ID)
        assert result.vm_storage_left is None and result.agents_removed == ["agent-1"]

    async def test_the_check_and_the_child_are_asked_for_exactly_the_vm_the_labels_name(self):
        calls, acts = make_vm_mocks()
        async with _Harness(acts) as client:
            await _execute(client)

        [check] = calls["inspect_vm_for_deletion"]
        assert (check.kv_cluster, check.namespace, check.name, check.mce, check.created_by) == (KV, NS, VM, MCE, RUN)
        [child] = CHILD["inputs"]
        assert (child.kv_cluster, child.namespace, child.vm_name, child.mce_cluster, child.created_by) == (
            KV, NS, VM, MCE, RUN,
        )
        assert VM in child.why and MCE in child.why

    async def test_a_vm_already_gone_starts_no_child_and_counts_as_removed(self):
        calls, acts = make_vm_mocks(found=False)
        async with _Harness(acts) as client:
            result = await _execute(client)

        assert "delete-vm" not in calls["order"] and "inputs" not in CHILD
        assert result.vm_removed and result.delete_vm_workflow_id is None

    async def test_storage_left_in_the_array_is_listed_and_the_removal_completes(self):
        """Item 4 (the operator, 2026-11-30): complete and list it."""
        calls, acts = make_vm_mocks()
        CHILD["mode"] = "storage"
        async with _Harness(acts) as client:
            result = await _execute(client)

        assert result.vm_removed and "Retain" in result.vm_storage_left and "vol-1" in result.vm_storage_left
        assert result.agents_removed == ["agent-1"] and calls["order"][-1] == "verify"


class TestNothingIsWrittenUntilTheVmIsKnown:
    async def test_a_vm_that_is_not_the_hosts_fails_the_run_with_nothing_changed(self):
        calls, acts = make_vm_mocks(check=[VmIdentityConflictError("its redbull.io/mce is ocp4-prod-mce-five-b")])
        async with _Harness(acts) as client:
            failed = await _fails(client)

        assert failed.type == VmIdentityConflictError.__name__
        assert calls["order"] == ["inspect", "check-vm"] and calls["delete_host_resources"] == []

    async def test_a_worker_of_another_cluster_fails_the_run_with_nothing_changed(self):
        calls, acts = make_vm_mocks(check=[KvClusterMismatchError("this worker is ocp4-prod-kv-five-az1-b's")])
        async with _Harness(acts) as client:
            failed = await _fails(client)

        assert failed.type == KvClusterMismatchError.__name__ and calls["delete_host_resources"] == []

    async def test_a_403_on_the_check_is_retried_not_a_failure(self):
        refused = KvClusterAccessError("this cluster's API refused its vm-lifecycle worker's ServiceAccount (403)")
        calls, acts = make_vm_mocks(check=[refused, refused])
        async with _Harness(acts) as client:
            result = await _execute(client)

        assert len(calls["inspect_vm_for_deletion"]) == 3 and result.vm_removed

    @pytest.mark.parametrize("missing", ["vm_kv_cluster", "vm_created_by"])
    async def test_a_host_with_one_of_the_two_labels_is_refused_with_nothing_changed(self, missing):
        calls, acts = make_vm_mocks(state=VM_HOST.model_copy(update={missing: None}))
        async with _Harness(acts) as client:
            failed = await _fails(client)

        assert failed.type == VmHostLabelsIncompleteError.__name__
        assert "NOTHING was changed" in failed.message
        assert (KV_CLUSTER_LABEL if missing == "vm_kv_cluster" else CREATED_BY_LABEL) in failed.message
        assert calls["order"] == ["inspect"]

    async def test_the_cluster_is_waited_for_with_no_schedule_to_start_limit(self):
        _, acts = make_vm_mocks()
        async with _Harness(acts) as client:
            handle = await _start(client)
            await handle.result()
            history = await handle.fetch_history()
        [check] = _scheduled(history, "inspect_vm_for_deletion")
        assert check.schedule_to_start_timeout.ToTimedelta() > timedelta(days=1)


class TestNothingAfterTheHostsDeleteNeedsItsLabelsAgain:
    async def test_every_mce_call_after_the_check_waits_for_a_worker(self):
        _, acts = make_vm_mocks()
        async with _Harness(acts) as client:
            handle = await _start(client)
            await handle.result()
            history = await handle.fetch_history()
        [inspected, *verified] = _scheduled(history, "inspect_inventory_host")
        # The first inspection writes nothing: it keeps the domain's five minutes.
        assert inspected.schedule_to_start_timeout.ToTimedelta() == timedelta(minutes=5)
        later = [
            *_scheduled(history, "delete_host_resources"), *_scheduled(history, "get_baremetal_host"),
            *_scheduled(history, "delete_bmc_secret"), *_scheduled(history, "delete_agents"), *verified,
        ]
        assert later and all(event.schedule_to_start_timeout.ToTimedelta() > timedelta(days=1) for event in later)

    async def test_a_host_metal3_holds_past_15_min_is_waited_on_not_failed(self):
        # 60 reads of 15 s, then one every 5 min: let go on the 75th, about 90 min in.
        calls, acts = make_vm_mocks(polls_until_gone=75)
        async with _Harness(acts) as client:
            result = await _execute(client)

        assert result.vm_removed and len(calls["get_baremetal_host"]) == 75
        assert "delete-vm" in calls["order"]

    async def test_a_child_that_fails_for_good_lets_the_mce_half_finish_then_fails_the_run(self):
        calls, acts = make_vm_mocks()
        CHILD["mode"] = "fail"
        async with _Harness(acts) as client:
            failed = await _fails(client)

        assert failed.type == DeleteVmFailedError.__name__
        assert calls["order"][-4:] == ["delete-agents", "segment", "pxe", "verify"]  # the MCE half done
        for said in (CHILD_ID, "VmIdentityConflictError", KV, VM, RUN, "start delete-vm again"):
            assert said in failed.message, said

    async def test_a_cancelled_removal_leaves_its_delete_vm_running_to_the_end(self):
        calls, acts = make_vm_mocks()
        CHILD["mode"] = "hold"
        async with _Harness(acts) as client:
            handle = await _start(client)
            await _until(lambda: _child_started(), "delete-vm started")
            await handle.cancel()
            # Not handle.result(): it would let the test server skip time, and the idle child
            # with it to its run timeout.
            await _until(lambda: _status_is(handle, WorkflowExecutionStatus.CANCELED), "the removal cancelled")
            child = client.get_workflow_handle(CHILD_ID, result_type=DeleteVmResult)
            assert (await child.describe()).status == WorkflowExecutionStatus.RUNNING
            await child.signal(_FakeDeleteVm.go)
            assert (await asyncio.wait_for(child.result(), timeout=60)).vm_deleted
        assert calls["delete_agents"] == []  # the removal stopped where it was

    async def test_a_removal_cancelled_while_metal3_holds_the_host_starts_delete_vm_on_its_way_out(self):
        calls, acts = make_vm_mocks(never_deleted=True)
        async with _Harness(acts) as client:
            handle = await _start(client)
            await _until(lambda: _phase_is(handle, "awaiting-bmh-deletion"), "the host's delete sent")
            await handle.cancel()
            with pytest.raises(WorkflowFailureError) as excinfo:
                await asyncio.wait_for(handle.result(), timeout=60)
            assert is_cancelled_exception(excinfo.value.cause)
            child = client.get_workflow_handle(CHILD_ID, result_type=DeleteVmResult)
            assert (await asyncio.wait_for(child.result(), timeout=60)).vm_deleted
        [child_input] = CHILD["inputs"]
        assert (child_input.kv_cluster, child_input.vm_name, child_input.created_by) == (KV, VM, RUN)

    async def test_an_agent_bound_since_the_inspection_deletes_neither_the_host_nor_the_vm(self):
        """The host's delete is refused (nothing deleted): the VM of a live node is never touched."""
        from shared.exceptions import AgentBoundToClusterError

        calls, acts = make_vm_mocks(delete_error=AgentBoundToClusterError("agent-1 is bound to clusters/hc-01"))
        async with _Harness(acts) as client:
            failed = await _fails(client)
        assert failed.type == AgentBoundToClusterError.__name__ and "inputs" not in CHILD

    async def test_a_cancel_before_the_hosts_delete_starts_nothing(self):
        calls, acts = make_vm_mocks(check=[KvClusterAccessError("403") for _ in range(50)])
        async with _Harness(acts) as client:
            handle = await _start(client)
            await _until(lambda: _phase_is(handle, "checking-vm"), "the check")
            await handle.cancel()
            with pytest.raises(WorkflowFailureError):
                await asyncio.wait_for(handle.result(), timeout=60)
        assert calls["delete_host_resources"] == [] and "inputs" not in CHILD


class TestABareMetalHostIsUntouched:
    async def test_no_vm_step_no_marker_and_vm_removed_still_said(self):
        calls, acts = make_vm_mocks(state=VM_HOST.model_copy(update={"vm_kv_cluster": None, "vm_created_by": None}))
        async with _Harness(acts) as client:
            handle = await _start(client)
            result = await handle.result()
            history = await handle.fetch_history()

        assert "check-vm" not in calls["order"] and "inputs" not in CHILD
        assert result.vm_removed is False and "vm_removed" in result.model_fields_set
        assert remove_server_from_mce._DELETES_VM_PATCH.encode() not in history.to_json().encode()

    async def test_a_limb_from_before_the_labels_is_bare_metal(self):
        calls, acts = make_vm_mocks(legacy_limb=True)  # its payload carries neither key
        async with _Harness(acts) as client:
            result = await _execute(client)
        assert "check-vm" not in calls["order"] and not result.vm_removed


async def _child_started() -> bool:
    return bool(CHILD.get("inputs"))


async def _status_is(handle: WorkflowHandle, status: WorkflowExecutionStatus) -> bool:
    return (await handle.describe()).status == status


async def _phase_is(handle: WorkflowHandle, phase: str) -> bool:
    return await _phase(handle) == phase


def test_the_vms_mce_label_is_the_mce_the_removal_is_asked_for():
    """create-vm labels the VM `redbull.io/mce` with add-server-to-mce's `mce_cluster`; both routes
    canonicalise it, so the removal's identity check compares one spelling with the same."""
    from workflow_domains.server_lifecycle.router import AddServerToMceRequest, RemoveServerFromMceRequest

    added = AddServerToMceRequest(infra_env="c200-kv32-az1", mce_cluster="prod-mce-five-a")
    removed = RemoveServerFromMceRequest(server_names=VM, mce_cluster="prod-mce-five-a")
    assert added.mce_cluster == removed.mce_cluster == "ocp4-prod-mce-five-a"


# --- the real pair: the removal and the REAL delete-vm, on the fake KV fleet ----------------------


class TestWithTheRealDeleteVm:
    """The real RemoveServerFromMceWorkflow with the real DeleteVmWorkflow as its child and the
    real limb code of a KV cluster (tests/kv_fleet.py); only the MCE stays mocked. Proves that
    what the removal sends — the check's request, the child's input — is what the KV cluster's
    worker accepts for a VM create-vm made for that MCE."""

    async def _remove(self, cluster_setup=None) -> tuple[RemoveServerFromMceResult, object]:
        from shared.consts import SEGMENT_LIFECYCLE_ACTIVITY_QUEUE, server_lifecycle_activity_queue
        from tests.test_create_vm_workflow import A
        from tests.test_create_vm_workflow import MCE as KV_MCE
        from tests.test_delete_vm_workflow import DeleteHarness, put_vm
        from tests.test_create_vm_workflow import fleet_of
        from tests.test_remove_server_from_mce_workflow import QUEUE as MOCK_QUEUE

        fleet = fleet_of(A)
        cluster = fleet.clusters[A]
        if cluster_setup is not None:
            cluster_setup(cluster)
        name = await put_vm(cluster)  # labelled created-by RUN, mce KV_MCE, kv-cluster A
        _, acts = make_mocks(state=VM_HOST.model_copy(update={"vm_kv_cluster": A}))
        mce_queue = server_lifecycle_activity_queue(KV_MCE)
        acts[mce_queue] = acts.pop(MOCK_QUEUE)
        async with DeleteHarness(fleet) as h:
            workers = [
                Worker(h.client, task_queue=REMOVE_SERVER_FROM_MCE_WORKFLOW_QUEUE, workflows=[RemoveServerFromMceWorkflow]),
                Worker(h.client, task_queue=mce_queue, activities=acts[mce_queue]),
                Worker(h.client, task_queue=SEGMENT_LIFECYCLE_ACTIVITY_QUEUE, activities=acts[SEGMENT_LIFECYCLE_ACTIVITY_QUEUE]),
            ]
            for worker in workers:
                await worker.__aenter__()
            try:
                handle = await h.client.start_workflow(
                    RemoveServerFromMceWorkflow.run,
                    RemoveServerFromMceRunArgs(
                        input=RemoveServerFromMceInput(server_name=name, mce_cluster=KV_MCE, namespace=NS)
                    ),
                    id=f"test-{uuid.uuid4()}", task_queue=REMOVE_SERVER_FROM_MCE_WORKFLOW_QUEUE,
                    result_type=RemoveServerFromMceResult,
                )
                result = await h.result(handle, step=timedelta(seconds=15))
            finally:
                for worker in reversed(workers):
                    await worker.__aexit__(None, None, None)
        return result, cluster

    async def test_the_vm_and_every_volume_of_it_go_with_the_host(self):
        result, cluster = await self._remove()
        assert result.vm_removed and result.vm_storage_left is None
        assert not (cluster.vms or cluster.datavolumes or cluster.pvcs or cluster.pvs)

    async def test_a_retain_volume_is_listed_and_the_removal_completes(self):
        def retain(cluster):
            cluster.reclaim_policy = "Retain"

        result, cluster = await self._remove(retain)
        assert result.vm_removed and "Retain" in (result.vm_storage_left or "")
        assert cluster.vms == {} and cluster.pvcs == {} and len(cluster.pvs) == 1  # the array keeps it
