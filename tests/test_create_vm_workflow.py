"""create-vm: the REAL CreateVmWorkflow and KvZoneLockWorkflow over a fleet of fake KV clusters.

Every cluster of the fleet has its own worker on its own queue running the REAL limb code
(tests/kv_fleet.py); only the cluster behind the API is fake. The clock moves when the
test says so (tests/manual_time.py). What is pinned is what the design promises
(docs/design/create-vm-placement.md): the oldest cluster that fits gets the VM, later
ones are not read; parallel runs never overbook a cluster; a cluster that cannot answer
is a row, never a failure; the lock is given back on every path; each permanent error
fails the run with its type after one attempt and a transient one is retried; a run
that does not complete leaves no VM behind.
"""

from __future__ import annotations

import asyncio
import gc
import json
import uuid
from datetime import timedelta

import pytest
from temporalio import activity, workflow
from temporalio.client import WorkflowExecutionStatus, WorkflowFailureError, WorkflowHandle
from temporalio.exceptions import ActivityError, ApplicationError, CancelledError, TimeoutError as TemporalTimeoutError, TimeoutType
from temporalio.worker import UnsandboxedWorkflowRunner, Worker

from activities.vm_lifecycle import vm_operations, vm_spec
from activities.vm_lifecycle.kubevirt_api import NameTaken
from shared.consts import CREATE_VM_WORKFLOW_QUEUE, vm_lifecycle_activity_queue
from shared.exceptions import (
    Day1QueryInvalidError,
    KvClusterAccessError,
    KvClusterApiError,
    KvZoneLeaseExpiredError,
    KvZoneLockTimeoutError,
    NoKvClusterError,
    NoKvClusterFitsError,
    ValuesRepoGitError,
    VmDisappearedError,
    VmRequestRejectedError,
    VmRootDiskNotBoundError,
)
from shared.models.vm_lifecycle import (
    DeleteStrayVmResult,
    CreateVmInput,
    CreateVmProgress,
    CreateVmResult,
    CreateVmRunArgs,
    KvClusterFigures,
    KvFiguresRequest,
    KvZoneLockProgress,
    KvZoneLockRequest,
    VmCreated,
    VmCreateRequest,
)
from shared.cluster_names import parse_mce_cluster
from shared.infraenv_names import vm_memory_gib
from shared.workflow_ids import create_vm_slot_workflow_id, delete_stray_vm_workflow_id, kv_zone_lock_workflow_id
from tests.kv_fleet import GIB, FakeKvCluster, KvFleet, node, stopped_vm
from tests.manual_time import ManualTime
from workflow_domains.vm_lifecycle import create_vm, kv_zone_lock
from workflow_domains.vm_lifecycle.create_vm import CreateVmWorkflow
from workflow_domains.vm_lifecycle.kv_zone_lock import KvZoneLockWorkflow
from workflow_domains.vm_lifecycle.placement import KV_CLUSTER_LIFECYCLE

BYSTANDER_QUEUE = "test-create-vm-bystander"


@workflow.defn
class Bystander:
    """Any OTHER run of the brain's process: it makes Python collect its garbage INSIDE its own
    workflow task, which is when a coroutine a stopped worker left behind is thrown away."""

    @workflow.run
    async def run(self) -> int:
        collected = gc.collect()
        await workflow.sleep(1)  # one more task after the collection, so its history is whole
        return collected


@workflow.defn
class CancelledBystander:
    """The same, while this run is itself being CANCELLED: `workflow.cancellation_reason()` is
    then set on the thread — for THIS run, not for the dropped one that wakes up in its task."""

    @workflow.run
    async def run(self) -> None:
        try:
            await workflow.wait_condition(lambda: False)
        except asyncio.CancelledError:
            gc.collect()
            raise


SITE = "five"
MCE = "ocp4-prod-mce-five-a"
A, B, C = "ocp4-prod-kv-five-az1-a", "ocp4-prod-kv-five-az1-b", "ocp4-prod-kv-five-az1-c"


def vm_input(infra_env: str = "c200-kv32-az1", *, mce: str = MCE, namespace: str = "inventory") -> CreateVmInput:
    """What the edge builds: the flavor, size and zone from the InfraEnv, the site from the MCE, and
    the seeds' lifecycle — always prod (placement.KV_CLUSTER_LIFECYCLE)."""
    flavor, size, zone = infra_env.split("-")
    cpu = int(size.removeprefix("kv"))
    parsed_mce = parse_mce_cluster(mce)
    return CreateVmInput(mce_cluster=mce, infra_env=infra_env, namespace=namespace, flavor=flavor, site=parsed_mce.site,
                         zone=zone, cpu=cpu, memory_gib=vm_memory_gib(cpu), lifecycle=KV_CLUSTER_LIFECYCLE)


def big(name: str) -> list[dict]:
    """One node that holds anything: the tests about the BUFFER size the cluster, not the node."""
    return [node(f"{name}-n1", 100, 10_000)]


class Harness(ManualTime):
    def __init__(self, fleet: KvFleet, *, down: set[str] | None = None, lock_worker: bool = True,
                 day1_worker: bool = True, quick: bool = False, real_time: bool = False) -> None:
        # real_time: a real Temporal dev server (tests/manual_time.py says for what); with `quick`.
        self.real_time = real_time
        self.fleet = fleet
        self._down = down
        self._lock_worker = lock_worker
        self._day1_worker = day1_worker
        # With the `quick` fixture's shrunk timeouts the workflows must see the patched module
        # constants, which the sandbox (re-importing the workflow modules) would not.
        self._runner = UnsandboxedWorkflowRunner() if quick else None
        self._slot = 0

    async def __aenter__(self) -> Harness:
        await super().__aenter__()
        self._running = self.fleet.running(
            self.client, down=self._down, lock_worker=self._lock_worker, list_worker=self._day1_worker,
            workflow_runner=self._runner,
        )
        await self._running.__aenter__()
        return self

    async def __aexit__(self, *exc) -> None:
        await self._running.__aexit__(*exc)
        await super().__aexit__(*exc)

    async def advance(self, duration: timedelta) -> None:
        """The server's clock AND the fake clusters': a KV cluster's worker checks the lease's
        end against its own clock, which in production is the same wall clock."""
        await super().advance(duration)
        if not self.real_time:
            self.fleet.skew += duration

    async def start(self, request: CreateVmInput | None = None, *, workflow_id: str | None = None) -> WorkflowHandle:
        request = request or vm_input()
        self._slot += 1
        return await self.client.start_workflow(
            CreateVmWorkflow.run, CreateVmRunArgs(input=request),
            id=workflow_id or create_vm_slot_workflow_id(request.mce_cluster, request.infra_env, self._slot) + f"-{uuid.uuid4().hex[:6]}",
            task_queue=CREATE_VM_WORKFLOW_QUEUE,
        )

    async def create(self, request: CreateVmInput | None = None, **kwargs) -> CreateVmResult:
        return await self.result(await self.start(request), **kwargs)

    async def progress(self, handle: WorkflowHandle) -> CreateVmProgress:
        return await handle.query(CreateVmWorkflow.progress)

    async def lock(self, site: str = SITE, zone: str = "az1") -> KvZoneLockProgress:
        return await self.client.get_workflow_handle(kv_zone_lock_workflow_id(site, zone)).query(KvZoneLockWorkflow.progress)

    async def until_phase(self, handle: WorkflowHandle, *phases: str, tries: int = 400) -> CreateVmProgress:
        seen = None
        for _ in range(tries):
            try:
                seen = await self.progress(handle)
            except Exception:  # noqa: BLE001 — not started yet
                seen = None
            if seen is not None and seen.phase in phases:
                return seen
            await asyncio.sleep(0.02)
        raise AssertionError(f"the run never reached {phases}; last phase: {seen.phase if seen else None}")

    async def until_lock(self, condition, *, site: str = SITE, zone: str = "az1", tries: int = 400) -> KvZoneLockProgress:
        seen = None
        for _ in range(tries):
            try:
                seen = await self.lock(site, zone)
            except Exception:  # noqa: BLE001 — the lock is not started yet
                seen = None
            if seen is not None and condition(seen):
                return seen
            await asyncio.sleep(0.02)
        raise AssertionError(f"the lock never reached the state waited for; last: {seen}")

    async def lock_is_free(self, **kwargs) -> KvZoneLockProgress:
        return await self.until_lock(lambda p: p.holder is None and p.waiting == 0, **kwargs)


REAL_TIME = timedelta(0)  # for results(): no nudging — the shrunk timeouts pass on the wall clock


@pytest.fixture
def quick(monkeypatch):
    """The workflows' waits, shrunk to pass in REAL time (use with `Harness(..., quick=True)`).

    For the one test where MANY runs wait on dead workers at once: the clock
    is jumped past the unserved tasks it finds (tests/manual_time.py), one
    more lock at a time, which is no way to drive two dozen runs. Every other
    test about dead workers and leases runs on the production waits. The lease here is
    generous for a slow machine: no run of that test should come near it.
    """
    monkeypatch.setattr(create_vm, "_FIGURES_SCHEDULE_TO_START_TIMEOUT", timedelta(seconds=0.5))
    monkeypatch.setattr(create_vm, "_FIGURES_SCHEDULE_TO_CLOSE_TIMEOUT", timedelta(seconds=5))
    monkeypatch.setattr(kv_zone_lock, "_LEASE", timedelta(seconds=30))
    monkeypatch.setattr(create_vm, "_LEASE_GUARD", timedelta(seconds=1))
    monkeypatch.setattr(create_vm, "_CREATE_MARGIN", timedelta(seconds=0.5))
    monkeypatch.setattr(create_vm, "_CREATE_ON_ONE_CLUSTER", timedelta(seconds=6))
    monkeypatch.setattr(create_vm, "_CHECK_DEADLINE", timedelta(seconds=4))


def test_the_production_waits_are_the_designs():
    """What `quick` shrinks, pinned at its real value (docs/design/create-vm-placement.md §4, §6.3.2)."""
    assert create_vm._FIGURES_SCHEDULE_TO_START_TIMEOUT == timedelta(seconds=30)
    assert create_vm._CREATE_ON_ONE_CLUSTER == timedelta(seconds=90)
    assert create_vm._CHECK_DEADLINE == timedelta(minutes=1)
    assert create_vm._FIGURES_TIMEOUT == timedelta(seconds=60)
    assert create_vm._FIGURES_SCHEDULE_TO_CLOSE_TIMEOUT == timedelta(seconds=120)
    assert kv_zone_lock._LEASE == timedelta(minutes=5)
    assert create_vm._LEASE_GUARD == timedelta(seconds=45) and create_vm._CREATE_MARGIN == timedelta(seconds=10)
    assert create_vm._LOCK_WAIT == timedelta(minutes=30) and create_vm._LOCK_REASK == timedelta(minutes=2)
    assert create_vm._MAX_LEASES == 3 and create_vm._READY_DEADLINE_MINUTES == 10
    assert create_vm._CANCEL_SETTLE == create_vm._CREATE_TIMEOUT + timedelta(seconds=30)
    assert create_vm._ROLLBACK_DELETE_DEADLINE == timedelta(minutes=10)
    # A lease outlasts the worst single figures read, and the guard outlasts one API call (20 s).
    assert kv_zone_lock._LEASE > create_vm._FIGURES_SCHEDULE_TO_CLOSE_TIMEOUT
    assert create_vm._LEASE_GUARD > timedelta(seconds=25)


def cause(error: WorkflowFailureError) -> ApplicationError:
    """The ApplicationError a failed run ended with: workflow-raised, or behind the activity that raised it."""
    failure = error.cause
    if isinstance(failure, ActivityError):
        failure = failure.cause
    assert isinstance(failure, ApplicationError), f"not an ApplicationError: {failure!r}"
    return failure


def fleet_of(*names: str, zone: str = "az1", buffer_percent: int = 15, replaying: bool = False, **cluster_kwargs) -> KvFleet:
    """`replaying`: the brain keeps no run in memory, so every workflow task replays the run
    from its history, as a restarted brain does — and its workers can be restarted mid-run
    (the test server never lets a cached run go from a worker that is gone)."""
    fleet = KvFleet(buffer_percent=buffer_percent)
    fleet.cache_workflows = not replaying
    for name in names:
        fleet.add(name, zone, nodes=big(name), **cluster_kwargs)
    return fleet


# --- the happy path ---------------------------------------------------------------------------


class TestOneVm:
    @pytest.mark.parametrize("replaying", [False, True], ids=["cached", "every-task-replays"])
    async def test_the_vm_is_created_halted_on_the_zones_cluster_and_the_zone_is_free_again(self, replaying):
        fleet = fleet_of(A, replaying=replaying)
        async with Harness(fleet) as h:
            handle = await h.start()
            result = await h.result(handle)
            cluster = fleet.clusters[A]
            assert result.kv_cluster == A and cluster.vm_names == [result.vm_name]
            assert result.vm_name.startswith("ocp-c200-kv32-five-") and len(result.vm_name.rsplit("-", 1)[1]) == 8
            assert cluster.in_range(result.mac)  # the MAC KubeMacPool gave it
            assert (result.flavor, result.cpu, result.memory_gib, result.namespace) == ("c200", 32, 240, "inventory")
            assert (result.site, result.zone, result.mce_cluster, result.infra_env) == (SITE, "az1", MCE, "c200-kv32-az1")
            assert (result.buffer_percent, result.day1_revision, result.leases, result.draws, result.created) == (15, "0123abc", 1, 1, True)
            assert result.root_disk_phase == "Succeeded" and result.not_read == []
            assert [(row.name, row.fits, row.skip_reason) for row in result.table] == [(A, True, None)]
            assert result.table[0].figures.allocatable_cpu_millicores == 100_000
            assert result.table[0].cpu_fill_after == pytest.approx(0.30)
            # The VM is what the request said, labelled with THIS RUN's id, and Halted.
            vm = cluster.vms[("inventory", result.vm_name)]
            description = await handle.describe()
            assert vm_spec.created_by(vm) == description.run_id
            assert vm["metadata"]["annotations"]["redbull.io/workflow-id"] == handle.id
            assert vm["metadata"]["labels"]["redbull.io/mce"] == MCE and vm["spec"]["runStrategy"] == "Halted"
            # day1 was asked once, for this zone; the lock granted once and is free.
            assert [(asked.site, asked.zone) for asked in fleet.listed] == [(SITE, "az1")]
            lock = await h.lock_is_free()
            assert (lock.grants, lock.expired, lock.skipped) == (1, 0, 0)
            progress = await h.progress(handle)
            assert progress.phase == "completed" and progress.vm_name == result.vm_name and progress.kv_cluster == A
            assert progress.zone_lock == kv_zone_lock_workflow_id(SITE, "az1") and progress.lease_ends_at is None

    async def test_the_request_carries_what_the_vm_is_and_no_mac(self):
        fleet = fleet_of(A)
        seen = []
        cluster = fleet.clusters[A]
        original = cluster.create_vm

        async def spy(namespace, body):
            seen.append((namespace, body))
            return await original(namespace, body)

        cluster.create_vm = spy
        async with Harness(fleet) as h:
            result = await h.create(vm_input("c200n-kv8-az1"))
        namespace, body = seen[0]
        assert namespace == "inventory"
        assert body["metadata"]["labels"] | {"redbull.io/created-by": "x"} == {
            "redfish-enabled": "true", "redbull.io/flavor": "c200n", "redbull.io/size": "kv8", "redbull.io/site": "five",
            "topology.kubernetes.io/zone": "az1", "redbull.io/role": "worker", "redbull.io/mce": MCE,
            "redbull.io/kv-cluster": A, "redbull.io/created-by": "x",
        }
        domain = body["spec"]["template"]["spec"]["domain"]
        assert domain["cpu"] == {"cores": 8} and domain["memory"] == {"guest": "60Gi"}
        assert result.vm_name.startswith("ocp-c200n-kv8-five-") and cluster.in_range(result.mac)
        assert "macAddress" not in body["spec"]["template"]["spec"]["domain"]["devices"]["interfaces"][0]  # KubeMacPool's to give

    async def test_the_oldest_cluster_that_fits_is_chosen_and_the_later_ones_are_not_read(self):
        fleet = fleet_of(C, A, B)  # added out of order: day1's order is by the id letter, not by this
        async with Harness(fleet) as h:
            result = await h.create()
        assert result.kv_cluster == A and result.not_read == [B, C]
        assert [row.name for row in result.table] == [A]
        assert fleet.clusters[B].calls == [] and fleet.clusters[C].calls == []

    async def test_a_full_cluster_is_passed_over_for_the_next(self):
        fleet = fleet_of(A, B, C)
        fleet.clusters[A].add_pod(f"{A}-n1", 60_000, 0)  # 60 + 30 > 85
        async with Harness(fleet) as h:
            result = await h.create()
        assert result.kv_cluster == B and result.not_read == [C]
        assert [(row.name, row.skip_reason) for row in result.table] == [(A, "fit-buffer"), (B, None)]
        assert "90000 m of 100000 m" in result.table[0].skip_detail
        assert fleet.clusters[A].vms == {} and fleet.clusters[C].calls == []

    async def test_the_buffer_is_the_one_day1s_reader_handed_over(self):
        fleet = fleet_of(A, B, buffer_percent=50)
        fleet.clusters[A].add_pod(f"{A}-n1", 30_000, 0)  # 30 + 30 = 60 > 50
        async with Harness(fleet) as h:
            result = await h.create()
        assert (result.kv_cluster, result.buffer_percent) == (B, 50)
        assert "50% buffer allows 50%" in result.table[0].skip_detail

    async def test_vms_of_two_sizes_share_the_zone_and_its_room(self):
        fleet = fleet_of(A)
        async with Harness(fleet) as h:
            big_vm = await h.create(vm_input("c200-kv64-az1"))   # 60 cores
            small = await h.create(vm_input("c200-kv16-az1"))    # + 15 = 75 <= 85
            failed = await h.failure(await h.start(vm_input("c200-kv16-az1")))  # + 15 = 90 > 85
        assert big_vm.kv_cluster == small.kv_cluster == A
        assert cause(failed).type == NoKvClusterFitsError.__name__
        assert len(fleet.clusters[A].vms) == 2 and (await fleet.clusters[A].requested_cpu_millicores()) == 75_000


# --- memory decides too ---------------------------------------------------------------------------


class TestMemoryDecidesToo:
    """A VM is 7.5 GiB per vCPU and its pod requests KubeVirt's overhead on top
    (shared/vm_requests.py), so on a node of 8 GiB per core CPU and memory run out together."""

    @staticmethod
    def r660(name: str) -> list[dict]:
        """One of the operator's KV nodes, 128 CPUs / 1,024 GiB, as it reports itself: 124 cores
        and 992.63 GiB allocatable (design §6.1.1)."""
        return [node(f"{name}-n1", 124, "1016453Mi")]

    @staticmethod
    def with_its_own_pods(fleet: KvFleet, name: str) -> None:
        fleet.clusters[name].add_pod(f"{name}-n1", 0, 6721 * 1024**2)  # OVN, virt-handler, CSI…

    async def test_a_node_of_eight_gib_per_core_takes_two_kv64_and_the_third_goes_on(self):
        fleet = KvFleet(buffer_percent=0)
        for name in (A, B):
            fleet.add(name, "az1", nodes=self.r660(name))
            self.with_its_own_pods(fleet, name)
        async with Harness(fleet) as h:
            placed = [(await h.create(vm_input("c200-kv64-az1"))).kv_cluster for _ in range(3)]
            third = await h.create(vm_input("c200-kv64-az1"))
        assert placed == [A, A, B] and third.kv_cluster == B
        # Two kv64 are 120 of 124 cores and 963.5 of 992.6 GiB: both fit; the third is refused on CPU.
        assert [(row.name, row.skip_reason) for row in third.table] == [(A, "fit-buffer"), (B, None)]
        assert "CPU after placing: 180000 m of 124000 m" in third.table[0].skip_detail
        figures = await fleet.clusters[A].figures()
        assert figures.stopped_vms == 2
        assert figures.stopped_vms_memory_bytes == 2 * (480 * GIB + 1772 * 1024**2)

    async def test_four_kv32_or_eight_kv16_fill_the_same_node(self):
        for infra_env, count in (("c200-kv32-az1", 4), ("c200-kv16-az1", 8)):
            fleet = KvFleet(buffer_percent=0)
            fleet.add(A, "az1", nodes=self.r660(A))
            self.with_its_own_pods(fleet, A)
            async with Harness(fleet) as h:
                for _ in range(count):
                    assert (await h.create(vm_input(infra_env))).kv_cluster == A
                failed = await h.failure(await h.start(vm_input(infra_env)))
            assert cause(failed).type == NoKvClusterFitsError.__name__
            assert len(fleet.clusters[A].vms) == count

    async def test_memory_alone_sends_a_vm_to_the_next_cluster(self):
        fleet = KvFleet()
        fleet.add(A, "az1", nodes=[node(f"{A}-n1", 200, 300)])  # CPUs to spare, 300 GiB
        fleet.add(B, "az1", nodes=big(B))
        async with Harness(fleet) as h:
            first = await h.create()    # 241.02 GiB of the 255 the 15% buffer leaves
            second = await h.create()   # 482.03 GiB: past it
        assert (first.kv_cluster, second.kv_cluster) == (A, B)
        row = second.table[0]
        assert (row.name, row.skip_reason) == (A, "fit-buffer")
        assert "memory after placing: 482.03 GiB of 300.00 GiB allocatable" in row.skip_detail
        assert row.cpu_fill_after == pytest.approx(0.30) and row.memory_fill_after > 1

    async def test_a_node_short_of_the_overhead_alone_does_not_take_the_vm(self):
        """240 GiB free is the guest's memory, not the pod's request: 1,036 MiB short."""
        fleet = KvFleet(buffer_percent=0)
        fleet.add(A, "az1", nodes=[node(f"{A}-n1", 100, 240)])
        fleet.add(B, "az1", nodes=[node(f"{B}-n1", 100, "246796Mi")])  # 240 GiB + 1,036 MiB, to the MiB
        async with Harness(fleet) as h:
            result = await h.create()
        assert result.kv_cluster == B
        assert (result.table[0].name, result.table[0].skip_reason) == (A, "fit-node")
        assert "241.02 GiB together" in result.table[0].skip_detail and "240.00 GiB free" in result.table[0].skip_detail

    async def test_the_node_check_sees_a_vm_only_once_it_runs(self):
        """A stopped VM is on no node, so only the cluster's total counts it; started, its pod
        fills its node — and it is counted once, not as a pod and a stopped VM both."""
        fleet = KvFleet(buffer_percent=0)
        cluster = fleet.add(A, "az1", nodes=[node(f"{A}-n1", 64, 512), node(f"{A}-n2", 64, 512)])
        async with Harness(fleet) as h:
            first = await h.create()
            second = await h.create()
            stopped = await cluster.figures()
            assert (stopped.stopped_vms, stopped.stopped_vms_cpu_millicores, stopped.pods_cpu_millicores) == (2, 60_000, 0)
            assert [n.cpu_millicores for n in stopped.node_headroom] == [64_000, 64_000]
            # kubevirt-redfish starts both, and the scheduler puts them on the same node.
            cluster.start("inventory", first.vm_name, f"{A}-n1")
            cluster.start("inventory", second.vm_name, f"{A}-n1")
            running = await cluster.figures()
            assert (running.stopped_vms, running.pods_cpu_millicores) == (0, 60_000)
            assert sorted(n.cpu_millicores for n in running.node_headroom) == [4_000, 64_000]
            for _ in range(2):  # the other node has the room, for two more
                more = await h.create()
                assert more.kv_cluster == A
                cluster.start("inventory", more.vm_name, f"{A}-n2")
            # 128 cores, 120 running, 4 free on each node: a kv8's 7 cores fit the cluster's total
            # (127 of 128) and no single node.
            failed = await h.failure(await h.start(vm_input("c200-kv8-az1")))
        assert cause(failed).type == NoKvClusterFitsError.__name__ and "no single node" in cause(failed).message
        assert len(cluster.vms) == 4


# --- runs at once -------------------------------------------------------------------------------


class TestParallelRuns:
    @pytest.mark.parametrize("replaying", [False, True], ids=["cached", "every-task-replays"])
    async def test_ten_runs_at_once_fill_a_then_b_then_find_no_capacity(self, replaying):
        """The design's example (§6.5): two 100-core clusters, the 15% buffer, ten 32-vCPU VMs."""
        fleet = fleet_of(A, B, replaying=replaying)
        async with Harness(fleet) as h:
            handles = [await h.start() for _ in range(10)]
            outcomes = await h.results(*handles, return_exceptions=True, limit=120)
            placed = [o.kv_cluster for o in outcomes if isinstance(o, CreateVmResult)]
            failed = [o for o in outcomes if isinstance(o, WorkflowFailureError)]
            assert sorted(placed) == [A, A, B, B]
            assert len(failed) == 6 and {cause(f).type for f in failed} == {NoKvClusterFitsError.__name__}
            for name in (A, B):
                assert len(fleet.clusters[name].vms) == 2
                assert await fleet.clusters[name].requested_cpu_millicores() == 60_000  # never past 85
            lock = await h.lock_is_free()
            assert (lock.grants, lock.expired) == (10, 0)
            # The runs that found nothing say why, for both clusters.
            said = cause(failed[0]).message
            assert f"{A}, {B} would go past the placement buffer" in said and "Nothing was created" in said

    async def test_the_order_of_arrival_is_the_order_of_filling(self):
        fleet = fleet_of(A, B)
        async with Harness(fleet) as h:
            handles = []
            for _ in range(4):
                handles.append(await h.start())
                await asyncio.sleep(0.05)
            outcomes = await h.results(*handles)
        assert [o.kv_cluster for o in outcomes] == [A, A, B, B]

    async def test_a_run_waits_for_the_zone_while_another_holds_it(self):
        fleet = fleet_of(A)
        fleet.clusters[A].delays["create_vm"] = 1.0  # the first run holds the lock for a real second
        async with Harness(fleet) as h:
            first = await h.start()
            await h.until_phase(first, "creating-vm")
            second = await h.start()
            waiting = await h.until_phase(second, "awaiting-zone-lock")
            assert waiting.table == [] and waiting.kv_cluster is None
            lock = await h.until_lock(lambda p: p.waiting == 1)
            assert lock.holder.workflow_id == first.id
            assert fleet.clusters[A].calls.count("list_nodes") == 1  # the waiting run has read nothing
            one, two = await h.results(first, second)
        assert one.vm_name != two.vm_name and len(fleet.clusters[A].vms) == 2
        # The second run's figures already counted the first run's VM, as a stopped VM.
        assert two.table[0].figures.stopped_vms == 1 and one.table[0].figures.stopped_vms == 0

    async def test_the_lock_is_released_before_the_disk_wait_so_the_zone_does_not_wait_ten_minutes(self):
        fleet = fleet_of(A)
        fleet.clusters[A].storage = "wffc"  # the first run's disk never binds: it sits in its ten-minute wait
        fleet.poll_seconds = 0.05
        async with Harness(fleet) as h:
            slow = await h.start()
            await h.until_phase(slow, "awaiting-root-disk")
            assert (await h.lock_is_free()).grants == 1
            fleet.clusters[A].storage = "immediate"
            quick = await h.create()  # served at once, while the first is still waiting for its disk
            assert quick.kv_cluster == A
            assert (await h.progress(slow)).phase == "awaiting-root-disk"
            failed = await h.failure(slow, limit=120)
            assert cause(failed).type == VmRootDiskNotBoundError.__name__
            assert fleet.clusters[A].vm_names == [quick.vm_name]  # the slow run's VM was removed, the quick one's stays


# --- clusters that cannot answer ------------------------------------------------------------------


class TestClustersThatCannotAnswer:
    async def test_a_cluster_with_no_worker_is_skipped_after_thirty_seconds(self):
        fleet = fleet_of(A, B)
        async with Harness(fleet, down={A}) as h:
            handle = await h.start()
            await h.until_phase(handle, "choosing-kv-cluster")
            await h.advance(timedelta(seconds=25))
            assert (await h.progress(handle)).table == []  # still waiting for a worker on A's queue
            await h.advance(timedelta(seconds=6))
            result = await h.result(handle)
        assert result.kv_cluster == B
        assert [(row.name, row.skip_reason) for row in result.table] == [(A, "no-worker"), (B, None)]
        assert vm_lifecycle_activity_queue(A) in result.table[0].skip_detail and "within 30 s" in result.table[0].skip_detail
        assert result.table[0].figures is None and fleet.clusters[A].calls == [] and fleet.clusters[A].vms == {}

    async def test_a_worker_that_comes_back_inside_the_thirty_seconds_is_not_skipped(self):
        fleet = fleet_of(A, B)
        async with Harness(fleet, down={A}) as h:
            handle = await h.start()
            await h.until_phase(handle, "choosing-kv-cluster")
            await h.advance(timedelta(seconds=20))
            await fleet.start_worker(A)  # a restart, inside the pick-up bound
            result = await h.result(handle)
        assert result.kv_cluster == A and fleet.clusters[B].calls == []

    async def test_a_worker_that_cannot_read_its_cluster_is_unreachable_and_not_retried(self):
        fleet = fleet_of(A, B)
        fleet.clusters[A].fail("list_nodes", KvClusterApiError("this cluster's API failed while listing nodes (503): etcd"))
        async with Harness(fleet) as h:
            result = await h.create()
        assert result.kv_cluster == B
        assert (result.table[0].name, result.table[0].skip_reason) == (A, "unreachable")
        assert "503" in result.table[0].skip_detail and result.table[0].figures.readable is False
        assert fleet.clusters[A].calls.count("list_nodes") == 1  # asked once: the lock is not held for retries

    async def test_a_worker_deployed_under_another_name_never_passes_its_numbers_off(self):
        fleet = fleet_of(B)
        # day1 also lists A, and the worker polling A's queue is really B's twin, misnamed.
        fleet.list_in_day1(A, SITE, "az1")
        imposter = FakeKvCluster("ocp4-prod-kv-five-az1-z", nodes=big("z"))
        async with Harness(fleet) as h:
            async with Worker(h.client, task_queue=vm_lifecycle_activity_queue(A), activities=fleet.cluster_activities(imposter)):
                result = await h.create()
        assert result.kv_cluster == B and imposter.vms == {}
        assert result.table[0].skip_reason == "unreachable" and "ocp4-prod-kv-five-az1-z" in result.table[0].skip_detail

    async def test_a_worker_that_only_ever_fails_is_given_up_on_not_waited_for(self):
        """Whatever keeps a figures read from answering, the cluster ends as a row."""
        fleet = fleet_of(B)
        fleet.list_in_day1(A, SITE, "az1")
        attempts = []

        @activity.defn(name="read_kv_cluster_figures")
        async def broken(request: KvFiguresRequest) -> KvClusterFigures:
            attempts.append(request)
            raise RuntimeError("an image that cannot answer")

        async with Harness(fleet) as h:
            async with Worker(h.client, task_queue=vm_lifecycle_activity_queue(A), activities=[broken]):
                # Two minutes of retries (the bound of the whole read), then the next cluster.
                result = await h.result(await h.start(), step=timedelta(seconds=10))
        assert result.kv_cluster == B and len(attempts) >= 2
        assert result.table[0].skip_reason == "unreachable" and "gave no figures" in result.table[0].skip_detail

    async def test_a_cluster_with_no_usable_node_and_one_whose_nodes_are_too_small(self):
        fleet = KvFleet()
        fleet.add(A, "az1", nodes=[node("a1", 100, 1000, cordoned=True), node("a2", 100, 1000, ready=False)])
        fleet.add(B, "az1", nodes=[node(f"b{i}", 16, 128) for i in range(20)])  # 320 cores, none holds 30
        fleet.add(C, "az1", nodes=big(C))
        async with Harness(fleet) as h:
            result = await h.create()
        assert result.kv_cluster == C
        assert [(row.name, row.skip_reason) for row in result.table] == [(A, "no-nodes"), (B, "fit-node"), (C, None)]
        assert "2 nodes, none usable" in result.table[0].skip_detail

    async def test_when_nothing_fits_the_run_fails_listing_every_cluster_and_creates_nothing(self):
        fleet = KvFleet()
        fleet.add(A, "az1", nodes=big(A)).add_pod(f"{A}-n1", 60_000, 0)
        fleet.add(B, "az1", nodes=[node("b1", 16, 128)])
        fleet.add(C, "az1", nodes=big(C))
        fleet.add("ocp4-prod-kv-five-az1-d", "az1", nodes=[node("d1", 64, 512, cordoned=True)])
        async with Harness(fleet, down={C}) as h:
            handle = await h.start()
            failed = await h.failure(handle, step=timedelta(seconds=10))
            error = cause(failed)
            assert error.type == NoKvClusterFitsError.__name__
            for words in (f"{A} would go past the placement buffer", f"{B} have no single node with the room",
                          f"{C} have no vm-lifecycle worker answering", "ocp4-prod-kv-five-az1-d have no usable node",
                          "32 vCPU / 240 GiB", "pod request 30000 m / 241.02 GiB", "15% buffer", "Nothing was created"):
                assert words in error.message, words
            assert all(cluster.vms == {} for cluster in fleet.clusters.values())
            assert (await h.lock_is_free()).grants == 1
            progress = await h.progress(handle)
            assert [row.skip_reason for row in progress.table] == ["fit-buffer", "fit-node", "no-worker", "no-nodes"]


# --- day1 -------------------------------------------------------------------------------------


class TestTheListFromDay1:
    async def test_a_run_without_a_lifecycle_fails_and_creates_nothing(self):
        """A run recorded before the lifecycle filter: the list is refused, never guessed."""
        fleet = fleet_of(A)
        async with Harness(fleet) as h:
            failed = await h.failure(await h.start(vm_input().model_copy(update={"lifecycle": None})))
            assert cause(failed).type == Day1QueryInvalidError.__name__
            assert fleet.clusters[A].calls == []

    async def test_a_prep_mces_vm_goes_on_the_prod_seeds_clusters(self):
        """Seeds and KV clusters are always prod (the operator, 2026-12-19, reversing 2026-11-22's
        lifecycle filter, which looked for `ocp4-prep-seed-*` folders that do not exist)."""
        fleet = fleet_of(A)
        async with Harness(fleet) as h:
            result = await h.result(await h.start(vm_input(mce="ocp4-prep-mce-five-a")))
            assert result.kv_cluster == A
            assert fleet.clusters[A].vm_names == [result.vm_name]

    async def test_a_run_recorded_with_the_mces_lifecycle_still_reads_those_seeds(self):
        """A run started before 2026-12-19 carries its MCE's lifecycle and sends it: the workflow
        did not change, only what the edge puts in the input."""
        fleet = fleet_of(A)
        async with Harness(fleet) as h:
            recorded = vm_input(mce="ocp4-prep-mce-five-a").model_copy(update={"lifecycle": "prep"})
            failed = await h.failure(await h.start(recorded))
            assert cause(failed).type == NoKvClusterError.__name__
            assert "ocp4-prep-seed-five-az1-*" in cause(failed).message
            assert fleet.clusters[A].calls == []

    async def test_a_zone_with_no_cluster_fails_at_once_naming_the_folder(self):
        fleet = fleet_of(A)
        async with Harness(fleet) as h:
            failed = await h.failure(await h.start(vm_input("c200-kv32-az2")))
            error = cause(failed)
            assert error.type == NoKvClusterError.__name__
            assert "sites/five/mces/ocp4-prod-seed-five-az2-*/hostedClusters/" in error.message and "0123abc" in error.message
            assert fleet.clusters[A].calls == []
            # The lock was never asked for: nothing of the zone exists.
            with pytest.raises(Exception):  # noqa: B017, PT011
                await h.lock(SITE, "az2")

    async def test_a_file_day1_lists_with_a_problem_is_never_read_and_is_reported(self):
        fleet = fleet_of(B)
        wrong_zone = fleet.add(A, "az1", nodes=big(A), in_day1=False)
        fleet.list_in_day1(A, SITE, "az1", confirmed_zone=None,
                           problems=["nodepool workers labels its nodes topology.kubernetes.io/zone=az2, not this seed's az1"])
        fleet.list_in_day1("ocp4-test-kubevirt-five", SITE, "az1", problems=["its name is not ocp4-<lifecycle>-kv-<site>-<zone>-<id>"])
        async with Harness(fleet) as h:
            result = await h.create()
        assert result.kv_cluster == B and wrong_zone.calls == []
        rows = {row.name: row for row in result.table}
        assert rows[A].skip_reason == "day1-problem" and "az2" in rows[A].skip_detail
        assert rows["ocp4-test-kubevirt-five"].skip_reason == "day1-problem"

    async def test_only_problem_files_is_no_cluster_and_names_them(self):
        fleet = KvFleet()
        fleet.add(A, "az1", nodes=big(A), in_day1=False)
        fleet.list_in_day1(A, SITE, "az1", confirmed_zone=None, problems=["its NodePools label no zone"])
        async with Harness(fleet) as h:
            failed = await h.failure(await h.start())
        error = cause(failed)
        assert error.type == NoKvClusterError.__name__
        assert "listed with a problem and never used" in error.message and A in error.message

    async def test_an_entry_confirmed_for_another_zone_is_not_this_zones(self):
        """Belt and braces: whatever the list holds, only entries day1 confirmed for THIS zone are read."""
        fleet = fleet_of(B)
        other = fleet.add(A, "az1", nodes=big(A), in_day1=False)
        fleet.list_in_day1(A, SITE, "az1", confirmed_zone="az2")
        async with Harness(fleet) as h:
            result = await h.create()
        assert result.kv_cluster == B and other.calls == []

    async def test_an_unreachable_day1_is_waited_out(self):
        fleet = fleet_of(A)
        fleet.list_failures = [ValuesRepoGitError("git ls-remote failed (exit 128): could not resolve host")] * 2
        async with Harness(fleet) as h:
            result = await h.create()
        assert result.kv_cluster == A and len(fleet.listed) == 3

    async def test_a_zone_the_convention_does_not_know_fails_the_run_instead_of_hanging_it(self):
        """Only a run started around the API can carry one; it must still END."""
        fleet = fleet_of(A)
        async with Harness(fleet) as h:
            request = vm_input().model_copy(update={"zone": "a"})
            failed = await h.failure(await h.start(request))
        assert cause(failed).type == NoKvClusterError.__name__ and "naming convention" in cause(failed).message
        assert fleet.listed == []


# --- the create, on the chosen cluster -------------------------------------------------------------


class TestTheCreate:
    async def test_a_taken_name_is_drawn_again_by_the_worker_without_the_hub(self):
        fleet = fleet_of(A)
        cluster = fleet.clusters[A]
        cluster.add_vm(stopped_vm("ocp-c200-kv32-five-aaaaaaaa", 8, 60, labels={}))
        cluster.draws = [bytes(8), bytes([1] * 8)]  # aaaaaaaa (taken), then bbbbbbbb
        async with Harness(fleet) as h:
            result = await h.create()
        assert (result.vm_name, result.draws) == ("ocp-c200-kv32-five-bbbbbbbb", 2)
        assert cluster.calls.count("create_vm") == 1  # the taken name cost no round trip to the API

    async def test_three_taken_draws_leave_the_cluster_and_with_no_other_the_run_fails_having_created_nothing(self):
        fleet = fleet_of(A)
        cluster = fleet.clusters[A]
        cluster.fail("create_vm", NameTaken("exists"), NameTaken("exists"), NameTaken("exists"))
        async with Harness(fleet) as h:
            handle = await h.start()
            failed = await h.failure(handle, step=timedelta(seconds=5))
            assert cause(failed).type == NoKvClusterFitsError.__name__
            assert f"{A} fitted but failed to create the VM" in cause(failed).message
            assert "Nothing was created" in cause(failed).message
            [row] = (await h.progress(handle)).table
            assert row.skip_reason == "create-failed" and "VmSerialExhaustedError" in row.skip_detail
            assert "after 3 draws" in row.skip_detail and "checked afterwards: no VM of this run is there" in row.skip_detail
            assert cluster.vms == {} and cluster.calls.count("create_vm") == 3  # the check creates nothing
            assert (await h.lock_is_free()).grants == 1

    @pytest.mark.parametrize(
        ("error", "calls"),
        [(VmRequestRejectedError("422: networks[0] is invalid"), 1), (KvClusterAccessError("403: virtualmachines is forbidden"), 1)],
    )
    async def test_a_permanent_refusal_moves_the_run_on_to_the_next_cluster_after_one_attempt(self, error, calls):
        fleet = fleet_of(A, B)
        fleet.clusters[A].fail("create_vm", error)
        async with Harness(fleet) as h:
            result = await h.result(await h.start(), step=timedelta(seconds=5))
            assert result.kv_cluster == B and fleet.clusters[B].vm_names == [result.vm_name]
            assert fleet.clusters[A].calls.count("create_vm") == calls and fleet.clusters[A].vms == {}
            assert [(row.name, row.skip_reason) for row in result.table] == [(A, "create-failed"), (B, None)]
            assert type(error).__name__ in result.table[0].skip_detail
            assert result.stray_cleanups == []  # A was checked: nothing of the run is there
            lock = await h.lock_is_free()
            assert (lock.grants, lock.expired) == (1, 0)  # one lease for both clusters

    async def test_a_cluster_without_kubemacpool_is_left_clean_for_the_next(self):
        """Its VM comes back without a MAC: the worker deletes it and fails the create, the check
        finds nothing of the run there, and the next cluster — with KubeMacPool — gets the VM."""
        fleet = fleet_of(A, B)
        fleet.clusters[A].kubemacpool = False
        async with Harness(fleet) as h:
            result = await h.result(await h.start(), step=timedelta(seconds=5))
            assert result.kv_cluster == B and fleet.clusters[B].vm_names == [result.vm_name]
            assert fleet.clusters[B].in_range(result.mac)
            assert fleet.clusters[A].vms == {} and fleet.clusters[A].datavolumes == {}
            assert len(fleet.clusters[A].deleted) == 1  # the one it made, without a MAC
            assert [(row.name, row.skip_reason) for row in result.table] == [(A, "create-failed"), (B, None)]
            assert "VmMacNotAssignedError" in result.table[0].skip_detail
            assert result.stray_cleanups == []  # A was checked: nothing of the run is there

    async def test_a_cluster_without_the_vm_namespace_is_left_for_the_next(self):
        fleet = fleet_of(A, B)
        fleet.clusters[A].namespaces.clear()
        async with Harness(fleet) as h:
            result = await h.result(await h.start(), step=timedelta(seconds=5))
        assert result.kv_cluster == B and fleet.clusters[A].vms == {}
        assert "VmNamespaceNotFoundError" in result.table[0].skip_detail and "inventory" in result.table[0].skip_detail

    async def test_a_transient_failure_before_the_create_is_retried_on_the_same_cluster(self):
        fleet = fleet_of(A, B)
        # The create's own namespace read fails twice (the figures read does not make that call).
        fleet.clusters[A].fail("namespace_exists", KvClusterApiError("503"), KvClusterApiError("503"))
        async with Harness(fleet) as h:
            result = await h.create()
        assert result.kv_cluster == A and result.created is True and len(fleet.clusters[A].vms) == 1
        assert fleet.clusters[A].calls.count("namespace_exists") == 3 and fleet.clusters[A].calls.count("create_vm") == 1
        assert fleet.clusters[B].calls == []  # out-waited where it was chosen, never moved

    async def test_a_create_that_fails_transiently_is_retried_and_makes_one_vm(self):
        fleet = fleet_of(A, B)
        fleet.clusters[A].fail("create_vm", KvClusterApiError("503 etcd"), KvClusterApiError("500"))
        async with Harness(fleet) as h:
            result = await h.create()
        assert result.kv_cluster == A and len(fleet.clusters[A].vms) == 1 and fleet.clusters[B].calls == []
        assert fleet.clusters[A].calls.count("create_vm") == 3

    async def test_a_create_whose_answer_was_lost_is_not_made_twice(self):
        fleet = fleet_of(A)
        cluster = fleet.clusters[A]
        original = cluster.create_vm
        lost = {"once": True}

        async def created_then_lost(namespace, body):
            created = await original(namespace, body)
            if lost.pop("once", False):
                raise KvClusterApiError("this cluster's API could not be reached while creating: read timed out")
            return created

        cluster.create_vm = created_then_lost
        async with Harness(fleet) as h:
            result = await h.create()
        assert len(cluster.vms) == 1 and result.created is False and result.draws == 0
        assert cluster.vm_names == [result.vm_name]

    async def test_a_create_that_reaches_the_worker_after_its_deadline_makes_nothing(self):
        fleet = fleet_of(A)
        fleet.skew = timedelta(hours=1)  # the cluster's clock is past every deadline
        async with Harness(fleet) as h:
            handle = await h.start()
            failed = await h.failure(handle, step=timedelta(seconds=5))
            assert cause(failed).type == NoKvClusterFitsError.__name__ and "Nothing was created" in cause(failed).message
            [row] = (await h.progress(handle)).table
            assert row.skip_reason == "create-failed" and "VmLeaseExpiredError" in row.skip_detail
            assert fleet.clusters[A].vms == {} and fleet.clusters[A].calls.count("create_vm") == 0
            await h.lock_is_free()

    async def test_the_worker_stops_creating_a_guard_before_the_lock_moves_on(self):
        fleet = fleet_of(A)
        requests = []
        cluster = fleet.clusters[A]
        activities = fleet.cluster_activities(cluster)
        fleet.cluster_activities = lambda _cluster: activities  # keep the same four…

        real_create = activities[1]

        @activity.defn(name="create_vm_on_cluster")
        async def spy(request: VmCreateRequest) -> VmCreated:  # …but see what the create was sent
            requests.append(request)
            return await real_create(request)

        activities[1] = spy
        async with Harness(fleet) as h:
            handle = await h.start()
            await h.result(handle)
            lock = await h.lock()
            description_run = (await handle.describe()).run_id
        sent = requests[0]
        assert sent.request_id == description_run and sent.workflow_id == handle.id
        assert (sent.flavor, sent.cpu, sent.memory_gib, sent.site, sent.zone, sent.mce, sent.namespace) == (
            "c200", 32, 240, "five", "az1", MCE, "inventory")
        assert not hasattr(sent, "mac") and not hasattr(sent, "name")
        assert lock.grants == 1
        # create_before is the lease's end less the guard: the worker stops creating before the lock moves on.
        lease_end = sent.create_before + create_vm._LEASE_GUARD
        assert timedelta(0) < lease_end - (await_now := sent.create_before) and await_now.tzinfo is not None
        assert create_vm._LEASE_GUARD == timedelta(seconds=45) and kv_zone_lock._LEASE == timedelta(minutes=5)


# --- the lease ------------------------------------------------------------------------------------


def dead_and_alive(dead: int, alive: int = 1) -> tuple[KvFleet, list[str], list[str]]:
    """A zone whose first `dead` clusters (the oldest) have no worker, and then `alive` that do."""
    letters = "abcdefghijklmnopqrstuvwxyz"
    fleet = KvFleet()
    names = [f"ocp4-prod-kv-five-az1-{letter}" for letter in letters[: dead + alive]]
    # More than 26 clusters in one zone cannot be named in one lifecycle; the test is about
    # the leases only, so the fake lists the rest, named `prep`, among the prod seeds' (day1
    # itself would list them with a lifecycle problem).
    names += [f"ocp4-prep-kv-five-az1-{letter}" for letter in letters[: max(0, dead + alive - 26)]]
    for name in names:
        fleet.add(name, "az1", nodes=big(name), in_day1=False)
        fleet.list_in_day1(name, SITE, "az1", lifecycle="prod")
    ordered = [entry.name for entry in fleet.entries(SITE, "az1")]
    return fleet, ordered[:dead], ordered[dead:]


class TestAClusterThatFailsTheCreate:
    """The run does not fail when the cluster it chose fails the create: it moves on to the next
    cluster (the operator, 2026-11-24) — after making sure the one it leaves holds no VM of the
    run, or, when that cluster cannot even be asked, leaving a delete-stray-vm child to it."""

    async def test_an_api_that_fails_every_create_costs_the_cluster_its_turn_not_the_run(self):
        fleet = fleet_of(A, B)
        fleet.clusters[A].fail("create_vm", *(KvClusterApiError("this cluster's API failed while creating (503): etcd") for _ in range(40)))
        async with Harness(fleet) as h:
            handle = await h.start()
            result = await h.result(handle, step=timedelta(seconds=10))
            assert result.kv_cluster == B and fleet.clusters[A].vms == {}
            assert [(row.name, row.skip_reason) for row in result.table] == [(A, "create-failed"), (B, None)]
            assert result.table[0].skip_detail.startswith("KvClusterApiError")
            assert "checked afterwards: no VM of this run is there" in result.table[0].skip_detail
            assert result.stray_cleanups == [] and result.leases == 1
            assert (await h.lock_is_free()).expired == 0

    async def test_a_create_that_landed_although_every_attempt_failed_is_kept_not_made_twice(self):
        """The create landed, its answer was lost, and every retry then failed until the deadline:
        the check after it finds the VM — the run keeps it and never asks the next cluster."""
        fleet = fleet_of(A, B)
        cluster = fleet.clusters[A]
        original_create, original_list = cluster.create_vm, cluster.list_vms
        unreachable_until = {}

        async def created_then_lost(namespace, body):
            await original_create(namespace, body)
            unreachable_until.setdefault("at", fleet.now() + timedelta(seconds=100))
            raise KvClusterApiError("this cluster's API could not be reached while creating: read timed out")

        async def list_vms(label_selector=None):
            # The attempts' own lookup fails until past the deadline; the check after it works.
            if label_selector is None and "at" in unreachable_until and fleet.now() < unreachable_until["at"]:
                raise KvClusterApiError("this cluster's API could not be reached while listing virtualmachines")
            return await original_list(label_selector)

        cluster.create_vm, cluster.list_vms = created_then_lost, list_vms
        async with Harness(fleet) as h:
            result = await h.result(await h.start(), step=timedelta(seconds=10))
        assert result.kv_cluster == A and result.created is False
        assert cluster.vm_names == [result.vm_name] and fleet.clusters[B].calls == []
        assert [(row.name, row.skip_reason) for row in result.table] == [(A, None)]
        assert result.stray_cleanups == []

    async def test_a_create_that_landed_on_a_cluster_that_then_went_dark_is_cleaned_up_when_it_answers(self):
        """The worst case: the create landed, and the cluster's API is gone before anyone could
        see it. The run moves on and completes on B; for the length of A's outage A holds the
        run's VM too (Halted, used by nobody); the delete-stray-vm child removes it once A answers."""
        fleet = fleet_of(A, B)
        cluster = fleet.clusters[A]
        original_create = cluster.create_vm

        async def created_then_dark(namespace, body):
            await original_create(namespace, body)
            cluster.down = True
            raise KvClusterApiError("this cluster's API could not be reached while creating: connection reset")

        cluster.create_vm = created_then_dark
        async with Harness(fleet) as h:
            handle = await h.start()
            result = await h.result(handle, step=timedelta(seconds=10), limit=120)
            assert result.kv_cluster == B and len(fleet.clusters[B].vms) == 1
            assert len(cluster.vms) == 1  # the stray, still there while A is dark
            stray = next(iter(cluster.vms.values()))
            assert vm_spec.created_by(stray) == (await handle.describe()).run_id
            [cleanup_id] = result.stray_cleanups
            assert cleanup_id == delete_stray_vm_workflow_id(A, (await handle.describe()).run_id)
            await h.advance(timedelta(minutes=30))  # however long the outage
            cleanup = h.client.get_workflow_handle(cleanup_id, result_type=DeleteStrayVmResult)
            assert (await cleanup.describe()).status == WorkflowExecutionStatus.RUNNING
            cluster.down = False
            done = await h.result(cleanup, step=timedelta(seconds=30))
        assert done.deleted and done.names == [f"inventory/{vm_spec.name_of(stray)}"]
        assert cluster.vms == {} and len(fleet.clusters[B].vms) == 1  # one VM of the run, in the end

    async def test_when_every_cluster_fails_the_create_the_run_fails_and_says_where_a_vm_may_remain(self):
        fleet = fleet_of(A, B)
        fleet.clusters[A].fail("create_vm", VmRequestRejectedError("422: networks[0] is invalid"))
        fleet.clusters[B].namespaces.clear()
        async with Harness(fleet) as h:
            handle = await h.start()
            failed = await h.failure(handle, step=timedelta(seconds=10))
            assert cause(failed).type == NoKvClusterFitsError.__name__
            assert f"{A}, {B} fitted but failed to create the VM" in cause(failed).message
            assert "Nothing was created" in cause(failed).message
            assert [row.skip_reason for row in (await h.progress(handle)).table] == ["create-failed", "create-failed"]
            assert fleet.clusters[A].vms == {} and fleet.clusters[B].vms == {}
            await h.lock_is_free()

    async def test_cancelled_while_checking_a_cluster_it_removes_whatever_it_may_have_left_there(self):
        fleet = fleet_of(A, B)
        fleet.clusters[A].fail("create_vm", VmRequestRejectedError("422: networks[0] is invalid"))
        async with Harness(fleet) as h:
            handle = await h.start()
            await h.until_phase(handle, "checking-kv-cluster")
            await handle.cancel()
            progress = await cancelled(h, handle)
        assert f"on {A}" in progress.cancel_rollback
        assert fleet.clusters[A].vms == {} and fleet.clusters[B].calls == []


class TestTheLease:
    """On the production waits: a lease is five minutes, a cluster without a worker costs thirty seconds."""

    async def test_clusters_without_workers_can_outlast_a_lease_and_the_run_carries_on_under_the_next(self):
        """Eleven dead clusters cost 330 s against a 300 s lease: the scan resumes where it stopped."""
        fleet, dead, alive = dead_and_alive(11)
        async with Harness(fleet, down=set(dead)) as h:
            result = await h.result(await h.start(), step=timedelta(seconds=10))
            assert result.kv_cluster == alive[0] and result.leases == 2
            assert [(row.name, row.skip_reason) for row in result.table] == [(name, "no-worker") for name in dead] + [(alive[0], None)]
            assert len(fleet.clusters[alive[0]].vms) == 1
            assert (await h.lock_is_free()).grants == 2

    async def test_a_run_never_creates_on_figures_read_under_a_lease_that_is_almost_over(self):
        """Nine dead clusters: the one that fits is reached at 270 s of a 300 s lease — inside the
        55 s the create needs before the lease's end. Its figures are not acted on: the run asks
        for the lock again and reads that cluster AGAIN before creating."""
        fleet, dead, alive = dead_and_alive(9)
        target = fleet.clusters[alive[0]]
        async with Harness(fleet, down=set(dead)) as h:
            result = await h.result(await h.start(), step=timedelta(seconds=10))
            assert result.kv_cluster == alive[0] and result.leases == 2
            assert target.calls.count("list_nodes") == 2 and target.calls.count("create_vm") == 1
            assert len(target.vms) == 1 and [row.name for row in result.table].count(alive[0]) == 1
            assert (await h.lock_is_free()).grants == 2

    async def test_with_time_to_spare_the_cluster_that_fits_is_read_once(self):
        """Eight dead clusters: reached at 240 s, a full minute before the lease's end. One lease."""
        fleet, dead, alive = dead_and_alive(8)
        target = fleet.clusters[alive[0]]
        async with Harness(fleet, down=set(dead)) as h:
            result = await h.result(await h.start(), step=timedelta(seconds=10))
            assert result.kv_cluster == alive[0] and result.leases == 1
            assert target.calls.count("list_nodes") == 1
            lock = await h.lock_is_free()
            assert (lock.grants, lock.expired) == (1, 0)

    async def test_a_zone_that_outlasts_every_lease_fails_with_nothing_created(self):
        fleet, dead, alive = dead_and_alive(31)  # 930 s of dead workers against three 300 s leases
        async with Harness(fleet, down=set(dead)) as h:
            failed = await h.failure(await h.start(), step=timedelta(seconds=15), limit=120)
            error = cause(failed)
            assert error.type == KvZoneLeaseExpiredError.__name__
            assert "3 zone leases ran out" in error.message and "have no vm-lifecycle worker answering" in error.message
            assert "Nothing was created" in error.message
            assert all(cluster.vms == {} for cluster in fleet.clusters.values())
            assert fleet.clusters[alive[0]].calls == []  # never reached
            await h.lock_is_free()

    async def test_a_lease_is_asked_for_only_while_there_is_a_cluster_left_to_read(self):
        """All dead, and fewer than a lease's worth: one lease, then NoKvClusterFits — not a second lease."""
        fleet, dead, _ = dead_and_alive(3, 0)
        async with Harness(fleet, down=set(dead)) as h:
            failed = await h.failure(await h.start(), step=timedelta(seconds=10))
            assert cause(failed).type == NoKvClusterFitsError.__name__
            assert (await h.lock_is_free()).grants == 1


# --- the lock, from the run's side --------------------------------------------------------------------


class TestWaitingForTheLock:
    async def test_a_lock_never_granted_fails_the_run_after_thirty_minutes_and_it_leaves_the_line(self):
        fleet = fleet_of(A)
        async with Harness(fleet, lock_worker=False) as h:  # nobody serves the zone's lock
            handle = await h.start()
            await h.until_phase(handle, "awaiting-zone-lock")
            await h.advance(timedelta(minutes=29))  # (the lock's own workflow task is the unserved one)
            assert (await h.progress(handle)).phase == "awaiting-zone-lock"
            await h.advance(timedelta(minutes=2))
            failed = await h.failure(handle)
            error = cause(failed)
            assert error.type == KvZoneLockTimeoutError.__name__
            assert "was not granted within 30 min" in error.message and "left the line" in error.message
            assert "nothing was created" in error.message and kv_zone_lock_workflow_id(SITE, "az1") in error.message
            assert fleet.clusters[A].calls == []
            # When the lock is served at last, the run that gave up is not in its line — however often it
            # had asked — and no grant is wasted on it.
            await fleet.start_lock_worker()
            lock = await h.lock_is_free()
            assert (lock.grants, lock.skipped) == (0, 0)
            assert (await h.create()).kv_cluster == A

    async def test_a_waiting_run_asks_again_so_a_lock_someone_terminated_does_not_strand_it(self):
        fleet = fleet_of(A)
        async with Harness(fleet, lock_worker=False) as h:
            handle = await h.start()
            await h.until_phase(handle, "awaiting-zone-lock")
            lock_id = kv_zone_lock_workflow_id(SITE, "az1")
            await h.client.get_workflow_handle(lock_id).terminate()  # the lock, with this run in its line, is gone
            await fleet.start_lock_worker()
            await asyncio.sleep(0.3)
            assert (await h.progress(handle)).phase == "awaiting-zone-lock"  # nothing tells the run; it waits
            await h.advance(create_vm._LOCK_REASK + timedelta(seconds=5))
            result = await h.result(handle)  # its next ask started the lock afresh
            assert result.kv_cluster == A and result.leases == 1
            assert (await h.lock_is_free()).grants == 1

    async def test_a_grant_the_run_is_not_waiting_for_is_given_straight_back(self):
        fleet = fleet_of(A)
        fleet.clusters[A].storage = "wffc"
        fleet.poll_seconds = 0.05
        async with Harness(fleet) as h:
            handle = await h.start()
            await h.until_phase(handle, "awaiting-root-disk")
            await h.lock_is_free()
            run_id = (await handle.describe()).run_id
            # A request in this run's name reaches the lock although the run already released (a late duplicate).
            await h.client.get_workflow_handle(kv_zone_lock_workflow_id(SITE, "az1")).signal(
                KvZoneLockWorkflow.request_lock, KvZoneLockRequest(workflow_id=handle.id, run_id=run_id))
            lock = await h.until_lock(lambda p: p.grants == 2 and p.holder is None)
            assert lock.expired == 0  # handed back at once, not left to run out
            await h.failure(handle, limit=120)

    async def test_a_run_terminated_while_holding_costs_the_zone_one_lease_at_most(self):
        fleet = fleet_of(A)
        fleet.clusters[A].delays["namespace_exists"] = 4  # the holder is stuck in its create, before it creates
        async with Harness(fleet) as h:
            stuck = await h.start()
            await h.until_phase(stuck, "creating-vm")
            waiting = await h.start()
            await h.until_phase(waiting, "awaiting-zone-lock")
            await stuck.terminate()  # no code runs: nothing releases the lock
            fleet.clusters[A].delays.clear()
            await asyncio.sleep(4.2)  # the dead run's create attempt ends on the worker; nothing is outstanding
            assert fleet.clusters[A].vms == {} or len(fleet.clusters[A].vms) == 1
            await h.advance(kv_zone_lock._LEASE - timedelta(seconds=30))
            assert (await h.progress(waiting)).phase == "awaiting-zone-lock"
            await h.advance(timedelta(seconds=40))
            result = await h.result(waiting)  # served when the dead holder's lease ended
            assert result.kv_cluster == A
            assert (await h.lock_is_free()).expired == 1


# --- a run that does not complete leaves no VM ---------------------------------------------------------


class TestRollback:
    async def test_a_root_disk_that_never_binds_gets_the_vm_removed_then_fails_the_run(self):
        fleet = fleet_of(A, storage="wffc")
        cluster = fleet.clusters[A]
        async with Harness(fleet) as h:
            handle = await h.start()
            failed = await h.failure(handle, limit=120)
            error = cause(failed)
            assert error.type == VmRootDiskNotBoundError.__name__
            for words in ("within 10 min", "The VM was deleted again", "WaitForFirstConsumer", "bound False", "ReadWriteMany"):
                assert words in error.message, words
            assert cluster.vms == {} and cluster.datavolumes == {} and len(cluster.created) == 1
            assert cluster.deleted == cluster.created
            progress = await h.progress(handle)
            assert progress.phase == "removing-vm" and progress.vm_name == cluster.created[0]
            # The removed VM no longer weighs on the cluster: the next run's figures are clean.
            assert (await cluster.figures()).stopped_vms == 0

    async def test_a_vm_someone_deleted_under_the_wait_fails_the_run_and_nothing_is_removed(self):
        fleet = fleet_of(A, storage="wffc")
        fleet.poll_seconds = 0.05
        cluster = fleet.clusters[A]
        async with Harness(fleet) as h:
            handle = await h.start()
            await h.until_phase(handle, "awaiting-root-disk")
            cluster.vms.clear()
            failed = await h.failure(handle)
            assert cause(failed).type == VmDisappearedError.__name__
            assert "delete_vm" not in cluster.calls

    async def test_a_wait_that_fails_for_good_removes_the_vm_it_would_orphan(self):
        fleet = fleet_of(A)
        cluster = fleet.clusters[A]
        cluster.fail("get_vm", KvClusterAccessError("403: virtualmachines.kubevirt.io is forbidden"))
        async with Harness(fleet) as h:
            failed = await h.failure(await h.start())
            assert cause(failed).type == KvClusterAccessError.__name__
            assert cluster.vms == {} and cluster.deleted == cluster.created

    async def test_when_even_the_removal_fails_the_run_still_ends_and_says_where_the_vm_is(self):
        fleet = fleet_of(A)
        cluster = fleet.clusters[A]
        cluster.fail("get_vm", KvClusterAccessError("403 get"))      # the wait is refused for good…
        cluster.fail("delete_vm", KvClusterAccessError("403 delete"))  # …and so is the removal
        async with Harness(fleet) as h:
            handle = await h.start()
            failed = await h.failure(handle)
            # The run fails with what failed the WAIT, not with the removal's error…
            assert cause(failed).type == KvClusterAccessError.__name__ and "403 get" in cause(failed).message
            assert len(cluster.vms) == 1 and cluster.calls.count("delete_vm") == 1  # …and the VM is still there


async def cancelled(h: Harness, handle: WorkflowHandle, **kwargs) -> CreateVmProgress:
    """The run ended CANCELED (not failed, not completed); its last progress."""
    failed = await h.failure(handle, **kwargs)
    assert isinstance(failed.cause, CancelledError), f"not a cancel: {failed.cause!r}"
    assert (await handle.describe()).status == WorkflowExecutionStatus.CANCELED
    return await h.progress(handle)


class TestCancel:
    async def test_cancelled_while_waiting_for_the_lock_it_leaves_the_line(self):
        fleet = fleet_of(A)
        fleet.clusters[A].delays["create_vm"] = 3.0
        async with Harness(fleet) as h:
            holder = await h.start()
            await h.until_phase(holder, "creating-vm")
            waiting = await h.start()
            await h.until_phase(waiting, "awaiting-zone-lock")
            await h.until_lock(lambda p: p.waiting == 1)
            await waiting.cancel()
            progress = await cancelled(h, waiting)
            assert "nothing to undo" in progress.cancel_rollback
            still = await h.until_lock(lambda p: p.waiting == 0)
            assert still.holder is not None and still.holder.workflow_id == holder.id  # the holder is undisturbed
            await h.result(holder)
            lock = await h.lock_is_free()
            assert (lock.grants, lock.skipped, lock.expired) == (1, 0, 0)
            assert len(fleet.clusters[A].vms) == 1

    async def test_cancelled_while_choosing_it_releases_the_zone_and_has_created_nothing(self):
        fleet = fleet_of(A)
        fleet.clusters[A].delays["list_nodes"] = 3.0
        async with Harness(fleet) as h:
            handle = await h.start()
            await h.until_phase(handle, "choosing-kv-cluster")
            await handle.cancel()
            progress = await cancelled(h, handle)
            assert "before anything was sent to a cluster" in progress.cancel_rollback
            lock = await h.lock_is_free()
            assert (lock.grants, lock.expired) == (1, 0)  # given back, not left to run out
            assert fleet.clusters[A].vms == {} and "create_vm" not in fleet.clusters[A].calls

    async def test_cancelled_during_the_create_it_waits_for_the_call_to_settle_then_removes_the_vm(self):
        fleet = fleet_of(A)
        cluster = fleet.clusters[A]
        cluster.delays["create_vm"] = 1.0
        async with Harness(fleet) as h:
            handle = await h.start()
            await h.until_phase(handle, "creating-vm")
            await handle.cancel()
            # The zone is free at once; the VM lands a moment later, although nobody waits for it.
            assert (await h.lock_is_free()).expired == 0
            for _ in range(100):
                if cluster.vms:
                    break
                await asyncio.sleep(0.05)
            assert len(cluster.vms) == 1
            await asyncio.sleep(0.3)  # the create's activity is over: the clock can be jumped again
            await h.advance(create_vm._CANCEL_SETTLE - timedelta(seconds=10))
            assert len(cluster.vms) == 1 and (await handle.describe()).status == WorkflowExecutionStatus.RUNNING
            await h.advance(timedelta(seconds=15))
            progress = await cancelled(h, handle)
            assert cluster.vms == {} and cluster.deleted == cluster.created
            assert "cancelled; removed" in progress.cancel_rollback and cluster.created[0] in progress.cancel_rollback

    async def test_cancelled_during_the_create_when_nothing_landed_there_is_nothing_to_remove(self):
        fleet = fleet_of(A)
        cluster = fleet.clusters[A]
        cluster.delays["list_vms"] = 0  # the figures read passes…
        async with Harness(fleet) as h:
            original = cluster.namespace_exists

            async def stuck(namespace):  # …and the create hangs before it creates anything
                await asyncio.sleep(1.0)
                raise KvClusterApiError("503")

            cluster.namespace_exists = stuck
            handle = await h.start()
            await h.until_phase(handle, "creating-vm")
            await handle.cancel()
            await asyncio.sleep(1.3)  # the attempt in flight ends (failing); a cancelled activity is not retried
            await h.advance(create_vm._CANCEL_SETTLE + timedelta(seconds=5))
            cluster.namespace_exists = original
            progress = await cancelled(h, handle)
            assert cluster.vms == {} and cluster.created == []
            assert "removed nothing" in progress.cancel_rollback

    async def test_cancelled_while_waiting_for_the_disk_it_removes_its_vm_at_once(self):
        fleet = fleet_of(A, storage="wffc")
        fleet.poll_seconds = 0.05
        cluster = fleet.clusters[A]
        async with Harness(fleet) as h:
            handle = await h.start()
            await h.until_phase(handle, "awaiting-root-disk")
            assert len(cluster.vms) == 1
            await handle.cancel()
            progress = await cancelled(h, handle)  # no settle wait: the create had answered
            assert cluster.vms == {} and cluster.datavolumes == {}
            assert "cancelled; removed" in progress.cancel_rollback

    async def test_a_cancel_whose_removal_cannot_run_still_ends_the_run_and_names_the_vm(self):
        fleet = fleet_of(A, storage="wffc")
        fleet.poll_seconds = 0.05
        cluster = fleet.clusters[A]
        async with Harness(fleet) as h:
            handle = await h.start()
            await h.until_phase(handle, "awaiting-root-disk")
            run_id = (await handle.describe()).run_id
            await fleet.stop_worker(A)  # the cluster's worker goes away with the VM on it
            await handle.cancel()
            await h.until_phase(handle, "removing-vm")
            await asyncio.sleep(0.3)
            await h.advance(create_vm._ROLLBACK_DELETE_DEADLINE - timedelta(minutes=1))
            assert (await handle.describe()).status == WorkflowExecutionStatus.RUNNING  # still trying to remove it
            await h.advance(timedelta(minutes=2))
            progress = await cancelled(h, handle)  # ended once the bounded removal gave up
            assert len(cluster.vms) == 1
            assert "could NOT be removed" in progress.cancel_rollback
            assert f"redbull.io/created-by={run_id}" in progress.cancel_rollback

    async def test_cancelled_while_the_deadline_rollback_is_removing_the_vm_the_removal_is_finished(self):
        fleet = fleet_of(A, storage="wffc")
        cluster = fleet.clusters[A]
        cluster.delays["delete_vm"] = 1.0
        async with Harness(fleet) as h:
            handle = await h.start()
            await h.until_phase(handle, "removing-vm")  # the ten-minute disk wait is over; the delete is running
            await handle.cancel()
            progress = await cancelled(h, handle)
            assert cluster.vms == {} and cluster.datavolumes == {}
            assert progress.cancel_rollback.startswith("cancelled")

    async def test_a_completed_run_keeps_its_vm(self):
        fleet = fleet_of(A)
        async with Harness(fleet) as h:
            handle = await h.start()
            first = await h.result(handle)
            await handle.cancel()  # a cancel of a closed run is accepted by Temporal and does nothing
            assert (await handle.describe()).status == WorkflowExecutionStatus.COMPLETED
            assert fleet.clusters[A].vm_names == [first.vm_name]


# --- components falling while a run is going -----------------------------------------------------------


async def until(condition, *, tries: int = 400, what: str = "the state waited for") -> None:
    for _ in range(tries):
        if condition():
            return
        await asyncio.sleep(0.02)
    raise AssertionError(f"never reached {what}")


class TestTheDay1ReaderFalling:
    async def test_with_no_day1_reader_the_run_fails_after_five_minutes_and_has_touched_nothing(self):
        fleet = fleet_of(A)
        async with Harness(fleet, day1_worker=False) as h:
            handle = await h.start()
            await h.until_phase(handle, "listing-kv-clusters")
            await h.advance(timedelta(minutes=4, seconds=50))
            assert (await handle.describe()).status == WorkflowExecutionStatus.RUNNING
            await h.advance(timedelta(seconds=20))
            failed = await h.failure(handle)
            timeout = failed.cause.cause
            assert isinstance(failed.cause, ActivityError) and isinstance(timeout, TemporalTimeoutError)
            assert timeout.type == TimeoutType.SCHEDULE_TO_START
            assert fleet.clusters[A].calls == [] and fleet.listed == []
            with pytest.raises(Exception):  # noqa: B017, PT011 — the zone's lock was never even asked for
                await h.lock()

    async def test_a_day1_reader_that_comes_back_within_the_five_minutes_is_waited_for(self):
        fleet = fleet_of(A)
        async with Harness(fleet, day1_worker=False) as h:
            handle = await h.start()
            await h.until_phase(handle, "listing-kv-clusters")
            await h.advance(timedelta(minutes=3))
            await fleet.start_worker(fleet.DAY1)
            result = await h.result(handle)
        assert result.kv_cluster == A and len(fleet.listed) == 1

    async def test_the_day1_reader_dying_does_not_touch_a_run_that_already_has_its_list(self):
        fleet = fleet_of(A)
        fleet.clusters[A].delays["list_nodes"] = 1.0
        async with Harness(fleet) as h:
            handle = await h.start()
            await h.until_phase(handle, "choosing-kv-cluster")
            await fleet.stop_worker(fleet.DAY1)
            result = await h.result(handle)
        assert result.kv_cluster == A


class TestTheBrainFalling:
    async def test_the_brain_restarting_in_every_phase_of_a_run_changes_nothing(self):
        """A restarted brain replays the run from its history and carries on: one list, one
        grant, one create, one VM."""
        fleet = fleet_of(A, bind_after_polls=6, replaying=True)
        cluster = fleet.clusters[A]
        fleet.poll_seconds = 0.3
        cluster.delays.update({"list_nodes": 1.0, "create_vm": 1.0})
        async with Harness(fleet) as h:
            handle = await h.start()
            for phase in ("choosing-kv-cluster", "creating-vm", "awaiting-root-disk"):
                await h.until_phase(handle, phase)
                await fleet.restart_worker(fleet.CREATE_VM)
                await fleet.restart_worker(fleet.ZONE_LOCK)
            result = await h.result(handle)
            assert result.kv_cluster == A and result.created is True and result.leases == 1
            assert cluster.vm_names == [result.vm_name] and cluster.calls.count("create_vm") == 1
            assert len(fleet.listed) == 1
            lock = await h.lock_is_free()
            assert (lock.grants, lock.expired, lock.skipped) == (1, 0, 0)

    @pytest.mark.parametrize("left_in", ["creating-vm", "awaiting-zone-lock", "awaiting-root-disk"])
    async def test_a_run_the_brain_dropped_at_shutdown_writes_nothing_into_another_runs_history(self, left_in):
        """A worker that shuts down just DROPS the runs it had in memory: their coroutines are
        not cancelled, and Python throws them away later, whenever it collects — inside
        whichever workflow task is on the thread then, of any workflow of the brain. What a
        dropped create-vm run does on the way out (give the lease back, leave the line, roll
        back) must then do NOTHING: a signal or an activity sent from there is recorded in
        THAT run's history, which no replay of it will ever produce again — the run is stuck
        the next time a brain replays it. (Seen 2026-11-24 as a release signal for a lease the
        recorded run never held, in a history that then failed to replay.)"""
        fleet = fleet_of(A, storage="wffc" if left_in == "awaiting-root-disk" else "immediate")
        fleet.clusters[A].delays["create_vm"] = 30.0  # the first run stays in its create, holding the zone
        async with Harness(fleet) as h:
            if left_in == "awaiting-root-disk":
                fleet.clusters[A].delays.clear()
                fleet.poll_seconds = 1.0  # the wait's ten minutes are 75 polls: it is still waiting below
            dropped = await h.start()
            if left_in == "awaiting-zone-lock":
                await h.until_phase(dropped, "creating-vm")
                dropped = await h.start()  # a second run, waiting in the line behind the first
            await h.until_phase(dropped, left_in)
            await fleet.stop_worker(fleet.CREATE_VM)  # the brain's create-vm worker shuts down
            async with Worker(h.client, task_queue=BYSTANDER_QUEUE, workflows=[Bystander],
                              workflow_runner=UnsandboxedWorkflowRunner()):
                bystander = await h.client.start_workflow(Bystander.run, id=f"bystander-{uuid.uuid4()}", task_queue=BYSTANDER_QUEUE)
                await h.result(bystander)
            history = json.loads((await bystander.fetch_history()).to_json())
        kinds = [event["eventType"].removeprefix("EVENT_TYPE_") for event in history["events"]]
        assert kinds == [
            "WORKFLOW_EXECUTION_STARTED", "WORKFLOW_TASK_SCHEDULED", "WORKFLOW_TASK_STARTED", "WORKFLOW_TASK_COMPLETED",
            "TIMER_STARTED", "TIMER_FIRED", "WORKFLOW_TASK_SCHEDULED", "WORKFLOW_TASK_STARTED", "WORKFLOW_TASK_COMPLETED",
            "WORKFLOW_EXECUTION_COMPLETED",
        ], f"a dropped create-vm run wrote into another run's history: {kinds}"

    @pytest.mark.parametrize("left_in", ["creating-vm", "awaiting-zone-lock", "awaiting-root-disk"])
    async def test_nor_into_the_history_of_a_run_that_is_being_cancelled(self, left_in):
        """Another run's cancel is not this run's: a dropped run must not take the cancel of the
        run whose task it wakes up in for its own, and leave the line or roll back from there."""
        fleet = fleet_of(A, storage="wffc" if left_in == "awaiting-root-disk" else "immediate")
        if left_in == "awaiting-root-disk":
            fleet.poll_seconds = 1.0
        else:
            fleet.clusters[A].delays["create_vm"] = 30.0
        async with Harness(fleet) as h:
            dropped = await h.start()
            if left_in == "awaiting-zone-lock":
                await h.until_phase(dropped, "creating-vm")
                dropped = await h.start()
            await h.until_phase(dropped, left_in)
            async with Worker(h.client, task_queue=BYSTANDER_QUEUE, workflows=[CancelledBystander],
                              workflow_runner=UnsandboxedWorkflowRunner()):
                bystander = await h.client.start_workflow(
                    CancelledBystander.run, id=f"bystander-{uuid.uuid4()}", task_queue=BYSTANDER_QUEUE)
                for _ in range(100):  # its first task is done before the brain goes
                    if (await bystander.describe()).history_length >= 4:
                        break
                    await asyncio.sleep(0.02)
                await fleet.stop_worker(fleet.CREATE_VM)
                await bystander.cancel()
                with pytest.raises(WorkflowFailureError):
                    await h.result(bystander)
            history = json.loads((await bystander.fetch_history()).to_json())
        kinds = [event["eventType"].removeprefix("EVENT_TYPE_") for event in history["events"]]
        assert kinds == [
            "WORKFLOW_EXECUTION_STARTED", "WORKFLOW_TASK_SCHEDULED", "WORKFLOW_TASK_STARTED", "WORKFLOW_TASK_COMPLETED",
            "WORKFLOW_EXECUTION_CANCEL_REQUESTED", "WORKFLOW_TASK_SCHEDULED", "WORKFLOW_TASK_STARTED",
            "WORKFLOW_TASK_COMPLETED", "WORKFLOW_EXECUTION_CANCELED",
        ], f"a dropped create-vm run wrote into a cancelled run's history: {kinds}"

    async def test_the_brain_down_while_a_run_waits_in_line_keeps_its_place(self):
        fleet = fleet_of(A, replaying=True)
        fleet.clusters[A].delays["create_vm"] = 1.5
        async with Harness(fleet) as h:
            holder = await h.start()
            await h.until_phase(holder, "creating-vm")
            waiting = await h.start()
            await h.until_phase(waiting, "awaiting-zone-lock")
            await h.until_lock(lambda p: p.waiting == 1)
            await fleet.stop_worker(fleet.CREATE_VM)   # the whole brain goes: both workflows' workers
            await fleet.stop_worker(fleet.ZONE_LOCK)
            await asyncio.sleep(2.0)                   # …while the holder's create finishes on the cluster
            await fleet.start_worker(fleet.ZONE_LOCK)
            await fleet.start_worker(fleet.CREATE_VM)
            first, second = await h.results(holder, waiting)
            assert first.vm_name != second.vm_name and len(fleet.clusters[A].vms) == 2
            assert second.table[0].figures.stopped_vms == 1  # it still saw the first run's VM
            lock = await h.lock_is_free()
            assert (lock.grants, lock.skipped) == (2, 0)

    async def test_a_brain_down_past_a_lease_costs_that_run_its_lease_not_the_zone_its_safety(self):
        """The holder's brain is down while its lease ends: the lock (down too) passes on when it
        is back, and the holder's create — sent before it went down — was bounded by the lease."""
        fleet = fleet_of(A, B, replaying=True)
        fleet.clusters[A].delays["namespace_exists"] = 1.0
        async with Harness(fleet) as h:
            handle = await h.start()
            await h.until_phase(handle, "creating-vm")
            await fleet.stop_worker(fleet.CREATE_VM)
            await fleet.stop_worker(fleet.ZONE_LOCK)
            await until(lambda: len(fleet.clusters[A].vms) == 1, what="the create landing with the brain down")
            await asyncio.sleep(0.3)
            await h.advance(kv_zone_lock._LEASE + timedelta(minutes=1))
            await fleet.start_worker(fleet.ZONE_LOCK)
            await fleet.start_worker(fleet.CREATE_VM)
            result = await h.result(handle)  # the create had answered in time: the run just carries on
            assert result.kv_cluster == A and fleet.clusters[A].vm_names == [result.vm_name]
            await h.lock_is_free()


    async def test_on_a_real_server_a_restarted_brain_takes_its_cached_runs_back(self, quick):
        """With the runs CACHED on the worker that went away (the production setting): Temporal
        hands them to the new worker once the old one's sticky queue goes unanswered."""
        fleet = fleet_of(A)
        fleet.clusters[A].delays["create_vm"] = 1.5
        small = vm_input("c200-kv8-az1")
        async with Harness(fleet, quick=True, real_time=True) as h:
            holder = await h.start(small)
            await h.until_phase(holder, "creating-vm")
            waiters = [await h.start(small) for _ in range(3)]
            await h.until_lock(lambda p: p.waiting == 3)
            fleet.clusters[A].delays.clear()
            await fleet.restart_worker(fleet.ZONE_LOCK)
            await fleet.restart_worker(fleet.CREATE_VM)
            results = await h.results(holder, *waiters, limit=60)
            assert len({r.vm_name for r in results}) == 4 == len(fleet.clusters[A].vms)
            lock = await h.lock_is_free()
            assert (lock.grants, lock.expired, lock.skipped) == (4, 0, 0)


class TestTheLockFalling:
    async def test_the_lock_workers_restart_in_the_middle_of_a_lease_loses_neither_holder_nor_line(self):
        fleet = fleet_of(A, replaying=True)
        fleet.clusters[A].delays["create_vm"] = 1.5
        async with Harness(fleet) as h:
            small = vm_input("c200-kv8-az1")  # four of them fit on the one cluster
            holder = await h.start(small)
            await h.until_phase(holder, "creating-vm")
            waiters = [await h.start(small) for _ in range(3)]
            await h.until_lock(lambda p: p.waiting == 3)
            fleet.clusters[A].delays.clear()
            await fleet.restart_worker(fleet.ZONE_LOCK)
            results = await h.results(holder, *waiters)
            assert len({r.vm_name for r in results}) == 4 == len(fleet.clusters[A].vms)
            lock = await h.lock_is_free()
            assert (lock.grants, lock.expired, lock.skipped) == (4, 0, 0)

    async def test_a_lock_terminated_under_its_holder_does_not_stop_the_holder(self):
        fleet = fleet_of(A)
        fleet.clusters[A].delays["create_vm"] = 1.0
        async with Harness(fleet) as h:
            handle = await h.start()
            await h.until_phase(handle, "creating-vm")
            lock_handle = h.client.get_workflow_handle(kv_zone_lock_workflow_id(SITE, "az1"))
            first_lock = (await lock_handle.describe()).run_id
            await lock_handle.terminate()  # the release will find nobody to tell: best effort, not a failure
            result = await h.result(handle)
            assert result.kv_cluster == A and len(fleet.clusters[A].vms) == 1
            # The next run starts the zone's lock afresh and is served by it.
            again = await h.create()
            assert again.vm_name != result.vm_name
            assert (await lock_handle.describe()).run_id != first_lock
            assert (await h.lock_is_free()).grants == 1

    async def test_a_lock_terminated_under_holder_and_line_strands_nobody(self):
        fleet = fleet_of(A)
        fleet.clusters[A].delays["create_vm"] = 1.0
        async with Harness(fleet) as h:
            holder = await h.start()
            await h.until_phase(holder, "creating-vm")
            waiting = await h.start()
            await h.until_lock(lambda p: p.waiting == 1)
            await h.client.get_workflow_handle(kv_zone_lock_workflow_id(SITE, "az1")).terminate()
            first = await h.result(holder)
            assert (await h.progress(waiting)).phase == "awaiting-zone-lock"
            await h.advance(create_vm._LOCK_REASK + timedelta(seconds=5))  # its next ask starts a new lock
            second = await h.result(waiting)
            assert first.vm_name != second.vm_name and len(fleet.clusters[A].vms) == 2


class TestAClustersWorkerFalling:
    async def test_dying_during_its_figures_read_makes_the_cluster_a_row_and_the_next_is_tried(self, quick, monkeypatch):
        """On a REAL Temporal server: the read was running on a worker that is gone. Its attempt
        times out, the retry finds nobody polling, and the whole read is bounded besides — the
        run holding the zone's lock is never stuck on it."""
        monkeypatch.setattr(create_vm, "_FIGURES_TIMEOUT", timedelta(seconds=2))
        fleet = fleet_of(A, B)
        fleet.clusters[A].delays["list_nodes"] = 30.0
        async with Harness(fleet, quick=True, real_time=True) as h:
            handle = await h.start()
            await until(lambda: "list_nodes" in fleet.clusters[A].calls, what="the figures read starting on A")
            await fleet.stop_worker(A)  # mid-read
            result = await h.result(handle, limit=30)
        assert result.kv_cluster == B and fleet.clusters[A].vms == {} and result.leases == 1
        assert result.table[0].name == A and result.table[0].skip_reason in ("no-worker", "unreachable")

    async def test_a_read_that_hangs_on_a_live_worker_is_given_up_on_too(self, quick, monkeypatch):
        """The worker is there but never answers (its own bound failed it): start-to-close ends
        each attempt and schedule-to-close ends the read."""
        monkeypatch.setattr(create_vm, "_FIGURES_TIMEOUT", timedelta(seconds=1))
        monkeypatch.setattr(create_vm, "_FIGURES_SCHEDULE_TO_CLOSE_TIMEOUT", timedelta(seconds=4))
        monkeypatch.setattr(vm_operations, "FIGURES_TIMEOUT_SECONDS", 60.0)
        fleet = fleet_of(A, B)
        fleet.clusters[A].delays["list_nodes"] = 30.0
        async with Harness(fleet, quick=True, real_time=True) as h:
            result = await h.result(await h.start(), limit=30)
        assert result.kv_cluster == B
        assert result.table[0].skip_reason == "unreachable" and "gave no figures" in result.table[0].skip_detail

    async def test_dying_before_the_create_and_back_inside_its_deadline_the_vm_is_created_once(self):
        fleet = fleet_of(A, B)
        cluster = fleet.clusters[A]
        cluster.delays["namespace_exists"] = 5.0  # the create attempt is cut off before it creates anything
        async with Harness(fleet) as h:
            handle = await h.start()
            await h.until_phase(handle, "creating-vm")
            await until(lambda: "namespace_exists" in cluster.calls, what="the create starting on A")
            await fleet.stop_worker(A)
            cluster.delays.clear()
            assert cluster.vms == {}
            await h.advance(timedelta(seconds=40))  # the pod is away for 40 s of the cluster's 90 s
            assert (await h.progress(handle)).phase == "creating-vm"  # out-waited, inside the deadline
            await fleet.start_worker(A)
            result = await h.result(handle, step=timedelta(seconds=5))
            assert result.kv_cluster == A and cluster.vm_names == [result.vm_name]
            assert fleet.clusters[B].calls == []  # never moved to another cluster
            assert (await h.lock_is_free()).expired == 0

    async def test_dying_before_the_create_and_gone_past_it_the_run_moves_on_and_a_cleanup_waits_for_the_cluster(self, quick):
        """The worker is gone through the create's deadline AND the check: nobody can say whether
        the create landed, so the run creates on the next cluster and leaves a delete-stray-vm
        child for A, which finds nothing once A is back — the create never ran there.

        On a REAL server, with the waits shrunk: the test server never times out an activity
        whose worker died while running it (tests/manual_time.py)."""
        fleet = fleet_of(A, B)
        cluster = fleet.clusters[A]
        cluster.delays["namespace_exists"] = 5.0
        async with Harness(fleet, quick=True, real_time=True) as h:
            handle = await h.start()
            await h.until_phase(handle, "creating-vm")
            await until(lambda: "namespace_exists" in cluster.calls, what="the create starting on A")
            await fleet.stop_worker(A)
            cluster.delays.clear()
            result = await h.result(handle, limit=90)
            assert result.kv_cluster == B and fleet.clusters[B].vm_names == [result.vm_name]
            assert cluster.vms == {} and "create_vm" not in cluster.calls
            assert [(row.name, row.skip_reason) for row in result.table] == [(A, "create-failed"), (B, None)]
            assert "could not be checked" in result.table[0].skip_detail
            [cleanup_id] = result.stray_cleanups
            cleanup = h.client.get_workflow_handle(cleanup_id, result_type=DeleteStrayVmResult)
            assert (await cleanup.describe()).status == WorkflowExecutionStatus.RUNNING  # waits for A
            await fleet.start_worker(A)
            done = await h.result(cleanup, limit=90)
            assert (done.kv_cluster, done.deleted) == (A, False)
            assert cluster.vms == {} and len(fleet.clusters[B].vms) == 1
            await h.lock_is_free()

    async def test_dying_right_after_the_vm_was_created_never_makes_a_second_one(self):
        """The create landed on the cluster; the worker died before it could say so."""
        fleet = fleet_of(A)
        cluster = fleet.clusters[A]
        original = cluster.create_vm
        hold = asyncio.Event()

        async def created_then_the_pod_dies(namespace, body):
            created = await original(namespace, body)
            if not hold.is_set():
                hold.set()
                await asyncio.sleep(30)  # the answer never leaves the pod
            return created

        cluster.create_vm = created_then_the_pod_dies
        async with Harness(fleet) as h:
            handle = await h.start()
            await asyncio.wait_for(hold.wait(), 20)
            await fleet.stop_worker(A)
            assert len(cluster.vms) == 1
            await fleet.start_worker(A)
            result = await h.result(handle, step=timedelta(seconds=5))
            assert cluster.vm_names == [result.vm_name] and result.created is False and result.draws == 0
            run_id = (await handle.describe()).run_id
            assert vm_spec.created_by(cluster.vms[("inventory", result.vm_name)]) == run_id

    async def test_dying_during_the_disk_wait_the_wait_resumes_its_clock_instead_of_starting_again(self):
        fleet = fleet_of(A, storage="wffc")  # the disk never binds: the wait runs to its ten-minute deadline
        cluster = fleet.clusters[A]
        fleet.poll_seconds = 0.05
        async with Harness(fleet) as h:
            handle = await h.start()
            await h.until_phase(handle, "awaiting-root-disk")
            await until(lambda: cluster.calls.count("get_vm") >= 30, what="thirty polls, four minutes of the wait")
            await fleet.stop_worker(A)
            polls_before = cluster.calls.count("get_vm")
            await fleet.start_worker(A)
            failed = await h.failure(handle, step=timedelta(seconds=10), limit=120)
            assert cause(failed).type == VmRootDiskNotBoundError.__name__
            # Ten minutes at one poll per 8 s is about 76 polls IN ALL — not 76 more after the restart.
            total = cluster.calls.count("get_vm")
            assert polls_before <= total <= 85, (polls_before, total)
            assert cluster.vms == {} and cluster.deleted == cluster.created

    async def test_gone_for_an_hour_during_the_disk_wait_it_is_out_waited_and_the_zone_is_not_held(self):
        fleet = fleet_of(A, B)
        cluster = fleet.clusters[A]
        fleet.poll_seconds = 0.3
        cluster.bind_after_polls = 1000  # not yet…
        async with Harness(fleet) as h:
            handle = await h.start()
            await h.until_phase(handle, "awaiting-root-disk")
            await fleet.stop_worker(A)
            await asyncio.sleep(1.3)  # the worker is gone, its cut-off wait with it
            await h.advance(timedelta(hours=1))
            assert (await handle.describe()).status == WorkflowExecutionStatus.RUNNING  # waited out, not failed
            assert (await h.lock_is_free()).grants == 1                                # and the zone is free
            other = await h.result(await h.start(), step=timedelta(seconds=10))        # A has no worker: B
            assert other.kv_cluster == B
            cluster.bind_after_polls = 1  # …and when the cluster is back, its disk is long bound
            await fleet.start_worker(A)
            result = await h.result(handle, step=timedelta(seconds=10))
            assert result.kv_cluster == A and cluster.vm_names == [result.vm_name]

    async def test_dying_before_the_rollbacks_delete_the_removal_is_out_waited_then_done(self):
        fleet = fleet_of(A, storage="wffc")
        cluster = fleet.clusters[A]
        cluster.delays["delete_vm"] = 5.0
        async with Harness(fleet) as h:
            handle = await h.start()
            await h.until_phase(handle, "removing-vm")
            await until(lambda: "delete_vm" in cluster.calls, what="the rollback's delete starting")
            await fleet.stop_worker(A)  # cut off before the VM is gone
            cluster.delays.clear()
            assert len(cluster.vms) == 1
            await h.advance(timedelta(minutes=30))
            assert (await handle.describe()).status == WorkflowExecutionStatus.RUNNING  # it does not give its VM up
            await fleet.start_worker(A)
            failed = await h.failure(handle, step=timedelta(seconds=10))
            assert cause(failed).type == VmRootDiskNotBoundError.__name__
            assert cluster.vms == {} and cluster.datavolumes == {}


class TestAClustersApiFalling:
    async def test_failing_during_the_disk_wait_is_retried_until_the_disk_is_seen(self):
        fleet = fleet_of(A)
        cluster = fleet.clusters[A]
        cluster.fail("get_vm", *[KvClusterApiError("this cluster's API failed while reading (503): etcd leader changed")] * 4)
        async with Harness(fleet) as h:
            result = await h.create()
        assert result.kv_cluster == A and cluster.vm_names == [result.vm_name] and cluster.calls.count("get_vm") >= 5

    async def test_failing_during_the_rollbacks_delete_is_retried_until_the_vm_is_gone(self):
        fleet = fleet_of(A, storage="wffc")
        cluster = fleet.clusters[A]
        cluster.fail("delete_vm", KvClusterApiError("503"), KvClusterApiError("500"), KvClusterApiError("503"))
        async with Harness(fleet) as h:
            failed = await h.failure(await h.start(), limit=120)
            assert cause(failed).type == VmRootDiskNotBoundError.__name__
            assert cluster.vms == {} and cluster.calls.count("delete_vm") == 4

    async def test_down_for_the_whole_figures_read_and_back_for_the_next_run(self):
        fleet = fleet_of(A, B)
        cluster = fleet.clusters[A]
        for method in ("list_nodes", "list_unfinished_pods", "list_vms", "list_vmis"):
            cluster.fail(method, KvClusterApiError("connection refused"))
        async with Harness(fleet) as h:
            first = await h.create()   # A's API is down: unreachable, B takes the VM
            second = await h.create()  # A's API is back: A, the oldest, takes the next
        assert (first.kv_cluster, first.table[0].skip_reason) == (B, "unreachable")
        assert second.kv_cluster == A

    async def test_everything_restarting_at_once_in_the_middle_of_a_create(self):
        fleet = fleet_of(A, replaying=True)
        cluster = fleet.clusters[A]
        cluster.delays["create_vm"] = 1.0
        async with Harness(fleet) as h:
            handle = await h.start()
            await h.until_phase(handle, "creating-vm")
            for name in (fleet.CREATE_VM, fleet.ZONE_LOCK, fleet.DAY1, A):
                await fleet.stop_worker(name)
            cluster.delays.clear()
            for name in (A, fleet.DAY1, fleet.ZONE_LOCK, fleet.CREATE_VM):
                await fleet.start_worker(name)
            result = await h.result(handle, step=timedelta(seconds=5))
            assert cluster.vm_names == [result.vm_name] and len(cluster.created) == 1
            await h.lock_is_free()


# --- slots ------------------------------------------------------------------------------------------


class TestSlotReuse:
    async def test_a_second_run_on_the_same_workflow_id_makes_a_second_vm_never_the_first_again(self):
        fleet = fleet_of(A)
        slot = create_vm_slot_workflow_id(MCE, "c200-kv32-az1", 1)
        async with Harness(fleet) as h:
            first_handle = await h.start(workflow_id=slot)
            first = await h.result(first_handle)
            first_run = (await first_handle.describe()).run_id
            second_handle = await h.start(workflow_id=slot)
            second = await h.result(second_handle)
            second_run = (await second_handle.describe()).run_id
        cluster = fleet.clusters[A]
        assert first.vm_name != second.vm_name and len(cluster.vms) == 2 and second.created is True
        owners = {vm_spec.name_of(vm): vm_spec.created_by(vm) for vm in cluster.vms.values()}
        assert owners == {first.vm_name: first_run, second.vm_name: second_run} and first_run != second_run

    async def test_a_slot_reused_after_its_run_was_terminated_in_the_line_is_served_once(self):
        fleet = fleet_of(A)
        fleet.clusters[A].delays["create_vm"] = 2.0
        slot = create_vm_slot_workflow_id(MCE, "c200-kv32-az1", 7)
        async with Harness(fleet) as h:
            holder = await h.start()
            await h.until_phase(holder, "creating-vm")
            dead = await h.start(workflow_id=slot)
            await h.until_phase(dead, "awaiting-zone-lock")
            await h.until_lock(lambda p: p.waiting == 1)
            await dead.terminate()
            reused = await h.start(workflow_id=slot)
            first, second = await h.results(holder, reused)
            assert first.vm_name != second.vm_name and len(fleet.clusters[A].vms) == 2
            lock = await h.lock_is_free()
            assert (lock.grants, lock.skipped, lock.expired) == (2, 1, 0)


# --- zones, sites, and a fleet of dozens ----------------------------------------------------------------


def a_fleet(sites: tuple[str, ...], zones: tuple[str, ...], per_zone: int, *, cores: int = 100) -> KvFleet:
    """`per_zone` KV clusters in every zone of every site, one roomy node each."""
    fleet = KvFleet()
    for site in sites:
        for zone_index, zone in enumerate(zones):
            for index in range(per_zone):
                # Ids run on through the site's zones (each zone could start again at `a`,
                # since the name carries the zone; running on keeps every name distinct at a glance).
                letter = "abcdefghijklmnopqrstuvwxyz"[zone_index * per_zone + index]
                name = f"ocp4-prod-kv-{site}-{zone}-{letter}"
                fleet.add(name, zone, nodes=[node(f"{name}-n1", cores, 10_000)])
    return fleet


def infra_env(site: str, zone: str, cpu: int = 32) -> CreateVmInput:
    return vm_input(f"c200-kv{cpu}-{zone}", mce=f"ocp4-prod-mce-{site}-a")


class TestZonesAndSites:
    async def test_a_vm_only_ever_lands_on_a_cluster_of_its_own_site_and_zone(self):
        fleet = a_fleet(("five", "bat-yam"), ("az1", "az2"), 2)
        async with Harness(fleet) as h:
            results = {}
            for site in ("five", "bat-yam"):
                for zone in ("az1", "az2"):
                    results[(site, zone)] = await h.create(infra_env(site, zone))
            for (site, zone), result in results.items():
                own = [entry.name for entry in fleet.entries(site, zone)]
                assert result.kv_cluster == own[0] and result.not_read == own[1:]
                vm = fleet.clusters[result.kv_cluster].vms[("inventory", result.vm_name)]
                labels = vm["metadata"]["labels"]
                assert (labels["redbull.io/site"], labels["topology.kubernetes.io/zone"]) == (site, zone)
                assert result.vm_name.startswith(f"ocp-c200-kv32-{site}-")
                assert (await h.lock(site, zone)).grants == 1
            assert sorted((asked.site, asked.zone) for asked in fleet.listed) == sorted(results)
            assert sum(len(cluster.vms) for cluster in fleet.clusters.values()) == 4

    async def test_a_zone_held_up_holds_up_no_other_zone_and_no_other_site(self):
        fleet = a_fleet(("five", "bat-yam"), ("az1", "az2"), 1)
        slow = fleet.entries("five", "az1")[0].name
        fleet.clusters[slow].delays["create_vm"] = 30
        async with Harness(fleet) as h:
            stuck = await h.start(infra_env("five", "az1"))
            await h.until_phase(stuck, "creating-vm")
            behind = await h.start(infra_env("five", "az1"))
            await h.until_phase(behind, "awaiting-zone-lock")
            others = [await h.start(infra_env(site, zone)) for site, zone in (("five", "az2"), ("bat-yam", "az1"), ("bat-yam", "az2"))]
            done = await h.results(*others, step=timedelta(0))  # no time passes: nobody waited for anything
            assert [r.site for r in done] == ["five", "bat-yam", "bat-yam"] and [r.zone for r in done] == ["az2", "az1", "az2"]
            assert (await h.progress(behind)).phase == "awaiting-zone-lock"
            await stuck.terminate()
            await behind.terminate()

    async def test_a_fleet_of_dozens_fills_every_zone_oldest_first_and_never_past_its_buffer(self):
        """Three sites, four zones each, three KV clusters per zone: 36 clusters, 72 runs at once."""
        sites, zones = ("five", "bat-yam", "site2"), ("az1", "az2", "az3", "az4")
        fleet = a_fleet(sites, zones, 3)
        assert len(fleet.clusters) == 36
        async with Harness(fleet) as h:
            handles = {}
            for _ in range(6):  # six per zone: two fit on each of its three clusters
                for site in sites:
                    for zone in zones:
                        handles.setdefault((site, zone), []).append(await h.start(infra_env(site, zone)))
            flat = [handle for group in handles.values() for handle in group]
            results = dict(zip([h_.id for h_ in flat], await h.results(*flat, limit=300), strict=True))
            for (site, zone), group in handles.items():
                own = [entry.name for entry in fleet.entries(site, zone)]
                placed = sorted(results[handle.id].kv_cluster for handle in group)
                assert placed == sorted(own * 2), f"{site}/{zone}: {placed}"
                lock = await h.lock(site, zone)
                assert (lock.grants, lock.expired, lock.skipped, lock.waiting) == (6, 0, 0, 0)
            names, macs = [], []
            for name, cluster in fleet.clusters.items():
                assert len(cluster.vms) == 2
                assert await cluster.requested_cpu_millicores() == 60_000 <= 85_000
                for vm in cluster.vms.values():
                    mac = vm_spec.mac_of(vm)
                    assert cluster.in_range(mac)
                    assert vm["metadata"]["labels"]["redbull.io/site"] == cluster.values.site
                    names.append(vm_spec.name_of(vm))
                    macs.append(mac)
            assert len(set(names)) == len(names) == 72 and len(set(macs)) == 72
            # One more per zone: every zone is full, and says so for its own three clusters only.
            extra = await h.failure(await h.start(infra_env("bat-yam", "az3")))
            assert cause(extra).type == NoKvClusterFitsError.__name__
            for entry in fleet.entries("bat-yam", "az3"):
                assert entry.name in cause(extra).message
            assert fleet.entries("five", "az1")[0].name not in cause(extra).message

    async def test_a_fleet_with_dead_unreadable_and_mislisted_clusters_still_places_every_vm_it_can(self, quick):
        """Per zone: the oldest cluster has no worker, the next cannot read its API, one file is
        mislisted in day1; the last two are healthy. Every run still lands, on a healthy one."""
        sites, zones = ("five", "bat-yam"), ("az1", "az2", "az3")
        fleet = a_fleet(sites, zones, 4)
        down: set[str] = set()
        healthy: dict[tuple[str, str], list[str]] = {}
        for site in sites:
            for zone in zones:
                own = [entry.name for entry in fleet.entries(site, zone)]
                down.add(own[0])
                unreadable = fleet.clusters[own[1]]
                unreadable.fail("list_nodes", *[KvClusterApiError("503: etcd leader changed")] * 50)
                fleet.list_in_day1(f"ocp4-test-kubevirt-{site}", site, zone, problems=["its name is not ocp4-<lifecycle>-kv-<site>-<zone>-<id>"])
                healthy[(site, zone)] = own[2:]
        async with Harness(fleet, down=down, quick=True) as h:
            handles = {key: [await h.start(infra_env(*key)) for _ in range(4)] for key in healthy}
            flat = [handle for group in handles.values() for handle in group]
            outcomes = await h.results(*flat, step=REAL_TIME, limit=300)
            by_id = dict(zip([handle.id for handle in flat], outcomes, strict=True))
            for key, group in handles.items():
                placed = sorted(by_id[handle.id].kv_cluster for handle in group)
                assert placed == sorted(healthy[key] * 2), f"{key}: {placed}"
                for handle in group:
                    reasons = {row.name: row.skip_reason for row in by_id[handle.id].table}
                    own = [entry.name for entry in fleet.entries(*key) if entry.id]
                    assert reasons[own[0]] == "no-worker" and reasons[own[1]] == "unreachable"
                    assert reasons[f"ocp4-test-kubevirt-{key[0]}"] == "day1-problem"
            for name in down:
                assert fleet.clusters[name].vms == {}
