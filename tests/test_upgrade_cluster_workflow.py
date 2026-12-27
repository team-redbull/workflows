"""upgrade-cluster: the real UpgradeClusterWorkflow and its control-plane child, on a fake fleet.

The time-skipping environment makes the week between two NodePools instant
(`env.sleep`), and every human decision is a real Temporal Update sent while
the run waits for it. The fleet behind the mocks (tests/cluster_upgrade_fakes.py)
is consistent: a sync applies the day1 file to the cluster, so a watch only
reports done for a version Argo CD really applied.

The default fleet: control plane and both NodePools at 4.18.56, target
4.20.44, ladder rungs 4.19.53 and 4.20.44 — so the plan is control plane
→ 4.19.53, control plane → 4.20.44, workers → 4.20.44.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from temporalio.client import WorkflowExecutionStatus, WorkflowFailureError, WorkflowUpdateFailedError
from temporalio.exceptions import ApplicationError

from shared.exceptions import (
    AmbiguousClusterFileError,
    ClusterFileNotFoundError,
    Day1ChangeRejectedError,
    UpgradePathRefusedError,
    UpgradePlanningFailedError,
    UpgradeUpdateRefusedError,
)
from shared.interfaces import cluster_upgrade as cluster_interface
from shared.interfaces import upgrade_agent as agent_interface
from shared.interfaces import upgrade_gitops as gitops_interface
from shared.models.cluster_upgrade import (
    UpgradeTargets,
    UpgradeTargetsInput,
    UpgradeTargetsRunArgs,
    ActionDecision,
    ApiUsage,
    CheckFailure,
    CheckResult,
    ClusterUpgradeSettings,
    ContinueNodePool,
    ControlPlaneStepOutcome,
    Day1ChangeKind,
    GateOutcome,
    GateResult,
    HostedHealth,
    HumanDecision,
    NodePoolMode,
    ProposedAction,
    ToolCallRecord,
    UpgradeOutcome,
    UpgradePhase,
    WatchResult,
)
from shared.workflow_ids import upgrade_control_plane_workflow_id
from tests.cluster_upgrade_fakes import (
    ADMIN_GATE,
    AGENT_QUEUE,
    CLUSTER,
    HUB_QUEUE,
    MCE,
    MIRRORS,
    MCE_QUEUE,
    SEVEN_DAYS,
    WORKFLOW_ID,
    Fleet,
    Harness,
    digest,
    request,
    verdict,
)
from shared.consts import UPGRADE_TARGETS_WORKFLOW_QUEUE
from workflow_domains.cluster_upgrade.dispatch import error_type
from workflow_domains.cluster_upgrade.upgrade_cluster import UpgradeClusterWorkflow as Run
from workflow_domains.cluster_upgrade.upgrade_targets import UpgradeTargetsWorkflow
from workflow_domains.cluster_upgrade.upgrade_control_plane import UpgradeControlPlaneWorkflow

ALICE = HumanDecision(by="alice")
DAY2 = HumanDecision(by="day2-team")
KYVERNO = ApiUsage(
    api="validatingwebhookconfigurations.v1beta1.admissionregistration.k8s.io",
    username="system:serviceaccount:kyverno:kyverno-admission-controller", user_agent="kyverno/v1.10.0",
    verbs=["get", "update"], requests=12,
)


async def _approve_through_control_plane(h: Harness, steps: int = 2) -> None:
    """Approve, then confirm day2 after each of the plan's control-plane steps."""
    await h.until(UpgradePhase.AWAITING_APPROVAL)
    await h.decide(Run.approve, ALICE)
    for _ in range(steps):
        await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
        await h.decide(Run.confirm_day2, DAY2)


async def _refused(h: Harness, update, arg) -> str:
    with pytest.raises(WorkflowUpdateFailedError) as excinfo:
        await h.decide(update, arg)
    cause = excinfo.value.cause
    assert isinstance(cause, ApplicationError) and cause.type == UpgradeUpdateRefusedError.__name__
    return cause.message


async def _fails(h: Harness) -> ApplicationError:
    with pytest.raises(WorkflowFailureError) as excinfo:
        await h.result()
    cause = excinfo.value.cause
    assert isinstance(cause, ApplicationError)
    return cause


class TestTheHappyPath:
    async def test_it_climbs_every_rung_then_rolls_the_nodepools_a_week_apart(self):
        fleet = Fleet()
        async with Harness(fleet) as h:
            await h.start(request())
            approval = await h.until(UpgradePhase.AWAITING_APPROVAL)
            # Nothing is committed before a person approves the plan they can read.
            assert fleet.commits == []
            assert [(s.kind.value, s.version) for s in approval.plan.steps] == [
                ("control-plane", "4.19.53"), ("control-plane", "4.20.44"), ("workers", "4.20.44"),
            ]
            assert approval.plan.pinned["4.19.53"] == digest("4.19.53")
            assert "2026-10-31" in approval.waiting_for

            await _approve_through_control_plane(h)
            first = await h.until(UpgradePhase.AWAITING_CONTINUE)
            # The customer runs their own readiness checks; continue is their sign-off (D19).
            assert first.waiting_for.startswith("continue, once the customer's readiness checks after the control plane pass")
            await h.decide(Run.continue_nodepool, ContinueNodePool(by="alice"))
            waiting = await h.until(UpgradePhase.AWAITING_CONTINUE)
            assert waiting.nodepools_done == ["np-a"]
            assert "readiness checks after NodePool np-a pass: rolls the next NodePool to 4.20.44" in waiting.waiting_for
            # The week a person takes between two NodePools costs the run nothing.
            await h.skip_time(SEVEN_DAYS)
            await h.decide(Run.continue_nodepool, ContinueNodePool(by="bob"))
            result = await h.result()

        assert result.outcome is UpgradeOutcome.DONE
        assert result.control_plane_version == "4.20.44"
        assert result.nodepool_versions == {"np-a": "4.20.44", "np-b": "4.20.44"}
        assert fleet.commit_summary() == [
            "control-plane::4.19.53", "control-plane::4.20.44",
            "nodepool:np-a:4.20.44", "nodepool:np-b:4.20.44", "finish",
        ]
        # Every control-plane commit pins the workers where they are, so
        # moving mastertag never moves a NodePool.
        assert fleet.commits[0].nodepool_versions == {"np-a": "4.18.56", "np-b": "4.18.56"}
        assert [s.allowed_out_of_sync for s in fleet.syncs] == [
            [f"HostedCluster/{CLUSTER}"], [f"HostedCluster/{CLUSTER}"], ["NodePool/np-a"], ["NodePool/np-b"],
        ]
        # One run per unit of work: each control-plane step, each NodePool.
        assert len(set(fleet.commit_runs)) == 4
        # The child's commits are in the run's own log, as the NodePools' are.
        assert [(e.event, e.detail) for e in result.log if e.event.startswith("commit-")] == [
            ("commit-control-plane", "rev-2 4.19.53"), ("commit-control-plane", "rev-3 4.20.44"),
            ("commit-nodepool", "rev-4 np-a 4.20.44"), ("commit-nodepool", "rev-5 np-b 4.20.44"),
            ("commit-finish", "rev-5"),  # the file already said so: nothing new to commit
        ]
        continued = [e.at for e in result.log if e.event == "continue"]
        assert continued[1] - continued[0] >= SEVEN_DAYS
        # The happy path is boring: no agent, no incident.
        assert fleet.agent_requests == [] and fleet.incidents == []

    async def test_the_requests_order_and_max_unavailable_ride_on_each_nodepools_commit(self):
        """D28: chosen at start, shown at approval, written with that NodePool's workertag only."""
        fleet = Fleet()
        async with Harness(fleet) as h:
            await h.start(request(nodepool_order=["np-b", "np-a"], max_unavailable={"np-b": "50%"}))
            approval = await h.until(UpgradePhase.AWAITING_APPROVAL)
            assert approval.plan.steps[-1].nodepools == ["np-b", "np-a"]
            assert approval.max_unavailable == {"np-b": "50%"}
            planned = next(e.detail for e in approval.log if e.event == "planned")
            assert planned.endswith("; maxUnavailable np-b 50%")
            await _approve_through_control_plane(h)
            await h.until(UpgradePhase.AWAITING_CONTINUE)
            await h.decide(Run.continue_nodepool, ContinueNodePool(by="alice"))
            await h.until(UpgradePhase.AWAITING_CONTINUE)
            await h.decide(Run.continue_nodepool, ContinueNodePool(by="bob"))
            result = await h.result()
        assert result.outcome is UpgradeOutcome.DONE
        assert [(c.change, c.nodepool, c.max_unavailable) for c in fleet.commits] == [
            (Day1ChangeKind.CONTROL_PLANE, None, None), (Day1ChangeKind.CONTROL_PLANE, None, None),
            (Day1ChangeKind.NODEPOOL, "np-b", "50%"), (Day1ChangeKind.NODEPOOL, "np-a", None),
            (Day1ChangeKind.FINISH, None, None),
        ]

    async def test_day2_must_confirm_after_every_control_plane_step(self):
        fleet = Fleet()
        async with Harness(fleet) as h:
            await h.start(request())
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            first = await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            assert "day2.gitops/cluster=" + CLUSTER in first.waiting_for
            assert "ocp-version 4.19.53" in first.waiting_for
            # The next control-plane step waits for the day2 team, however long.
            await h.env.sleep(timedelta(days=2))
            assert fleet.commit_summary() == ["control-plane::4.19.53"]
            await h.decide(Run.confirm_day2, DAY2)
            second = await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            assert "ocp-version 4.20.44" in second.waiting_for
            await h.decide(Run.abort, HumanDecision(by="alice", reason="end of test"))
            await h.result()
        assert [e.by for e in second.log if e.event == "day2-confirmed"] == ["day2-team"]

    async def test_a_lab_cluster_with_no_day2_application_is_not_held_for_confirm_day2(self):
        # D27: nothing to sync, so nobody to wait for — and a lab run can be hands-off.
        fleet = Fleet(control_plane="4.19.53", upgrade=ClusterUpgradeSettings(wave=0))
        fleet.day2_apps = []
        async with Harness(fleet) as h:
            await h.start(request(target_version="4.20.44", auto_approve=True, workers_to_target=False))
            result = await h.result()
        assert result.outcome is UpgradeOutcome.DONE
        assert not any(e.event == "day2-confirmed" for e in result.log)
        [skipped] = [e.detail for e in result.log if e.event == "day2-skipped"]
        assert f"no Application labelled day2.gitops/cluster={CLUSTER}" in skipped
        assert fleet.calls.count("list_day2_applications") == 1

    async def test_a_lab_cluster_with_a_day2_application_waits_for_its_team(self):
        fleet = Fleet(control_plane="4.19.53", upgrade=ClusterUpgradeSettings(wave=0))
        async with Harness(fleet) as h:
            await h.start(request(target_version="4.20.44", auto_approve=True, workers_to_target=False))
            waiting = await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            assert "day2.gitops/cluster=" + CLUSTER in waiting.waiting_for
            await h.decide(Run.confirm_day2, DAY2)
            result = await h.result()
        assert [e.by for e in result.log if e.event == "day2-confirmed"] == ["day2-team"]
        assert not any(e.event == "day2-skipped" for e in result.log)

    async def test_a_canary_with_no_day2_application_still_waits_and_is_not_even_listed(self):
        fleet = Fleet(control_plane="4.19.53", upgrade=ClusterUpgradeSettings(wave=1))
        fleet.day2_apps = []
        async with Harness(fleet) as h:
            await h.start(request(target_version="4.20.44", auto_approve=True, workers_to_target=False))
            await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            await h.decide(Run.confirm_day2, DAY2)
            await h.result()
        assert "list_day2_applications" not in fleet.calls

    async def test_auto_mode_rolls_by_zone_and_soaks_in_the_gate(self):
        fleet = Fleet(
            control_plane="4.20.44",
            nodepools={"zone-c": "4.19.53", "zone-a": "4.19.53", "zone-b": "4.19.53"},
            zones={"zone-a": "a", "zone-b": "b", "zone-c": "c"},
        )
        async with Harness(fleet) as h:
            await h.start(request(nodepool_mode=NodePoolMode.AUTO))
            approval = await h.until(UpgradePhase.AWAITING_APPROVAL)
            assert approval.profile.value == "zoned"
            await h.decide(Run.approve, ALICE)
            result = await h.result()

        assert result.outcome is UpgradeOutcome.DONE
        assert [g.nodepool for g in fleet.gate_requests] == ["zone-a", "zone-b", "zone-c"]
        # Zoned: workload checks on, and a 30-minute soak inside every gate.
        assert {(g.soak_minutes, g.workload_checks) for g in fleet.gate_requests} == {(30, True)}
        assert fleet.commit_summary()[:3] == [
            "nodepool:zone-a:4.20.44", "nodepool:zone-b:4.20.44", "nodepool:zone-c:4.20.44",
        ]

    async def test_a_cluster_already_at_the_target_completes_with_nothing_done(self):
        fleet = Fleet(control_plane="4.20.44")
        async with Harness(fleet) as h:
            await h.start(request())
            result = await h.result()
        assert result.outcome is UpgradeOutcome.DONE
        assert result.plan.steps == [] and fleet.commits == []

    async def test_a_target_minor_takes_its_newest_mirrored_rung_and_wave_zero_auto_approves(self):
        fleet = Fleet(control_plane="4.19.53", upgrade=ClusterUpgradeSettings(wave=0))
        async with Harness(fleet) as h:
            await h.start(request(target_version=None, target_minor="4.20", auto_approve=True,
                                  workers_to_target=False))
            await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            await h.decide(Run.confirm_day2, DAY2)
            result = await h.result()
        assert result.plan.target == "4.20.44"
        assert [e.by for e in result.log if e.event == "approved"] == ["auto-approve, requested by ops@example"]


class TestPlanningRefusals:
    async def test_the_mce_comes_from_the_day1_folder_and_the_day1_read_comes_first(self):
        fleet = Fleet()
        async with Harness(fleet) as h:
            await h.start(request())
            progress = await h.until(UpgradePhase.AWAITING_APPROVAL)
        # Every MCE activity reached the fake MCE's queue, named by that folder.
        assert progress.mce_cluster == MCE
        assert fleet.calls[:2] == ["read_day1_cluster", "read_upgrade_rules"]

    async def test_a_cluster_file_outside_the_day1_layout_fails_with_nothing_read_on_an_mce(self):
        fleet = Fleet()
        fleet.day1_path = f"clusters/{CLUSTER}.yaml"
        async with Harness(fleet) as h:
            await h.start(request())
            failure = await _fails(h)
        assert failure.type == UpgradePlanningFailedError.__name__
        assert "not under sites/<site>/mces/<mce>/hostedClusters/" in failure.message
        assert fleet.calls == ["read_day1_cluster"]

    async def test_a_release_missing_from_the_mirror_fails_naming_what_to_mirror(self):
        fleet = Fleet(mirror=["4.20.44"])
        async with Harness(fleet) as h:
            await h.start(request())
            failure = await _fails(h)
        assert failure.type == UpgradePlanningFailedError.__name__
        assert "mirror 4.19.53-x86_64 first" in failure.message
        assert "kind: ImageSetConfiguration" in failure.message and "minVersion: 4.19.53" in failure.message
        assert fleet.commits == []

    async def test_auto_mode_on_a_production_cluster_fails_before_anything_is_committed(self):
        # Auto mode would roll every NodePool without the customer's turn to check (D19, D20).
        fleet = Fleet(upgrade=ClusterUpgradeSettings(wave=2))
        async with Harness(fleet) as h:
            await h.start(request(nodepool_mode=NodePoolMode.AUTO))
            failure = await _fails(h)
        assert failure.type == UpgradePlanningFailedError.__name__
        assert "for nodepool_mode auto" in failure.message and "upgrade.wave is 2" in failure.message
        assert fleet.commits == []

    async def test_auto_approve_needs_a_wave_zero_or_one_cluster(self):
        fleet = Fleet(upgrade=ClusterUpgradeSettings(wave=3))
        async with Harness(fleet) as h:
            await h.start(request(auto_approve=True))
            failure = await _fails(h)
        assert "upgrade.wave is 3" in failure.message
        assert fleet.commits == []

    async def test_a_target_minor_with_no_mirrored_rung_fails(self):
        fleet = Fleet(mirror=["4.19.53"])
        async with Harness(fleet) as h:
            await h.start(request(target_version=None, target_minor="4.20"))
            failure = await _fails(h)
        assert "mirror a rung of 4.20 first" in failure.message

    async def test_a_nodepool_order_that_leaves_one_out_fails(self):
        fleet = Fleet()
        async with Harness(fleet) as h:
            await h.start(request(nodepool_order=["np-b"]))
            failure = await _fails(h)
        assert "name each one exactly once" in failure.message

    async def test_max_unavailable_for_a_nodepool_the_plan_does_not_roll_fails(self):
        """Written with the NodePool's own commit (D28): one never rolled would never get it."""
        fleet = Fleet()
        async with Harness(fleet) as h:
            await h.start(request(workers_to_target=False, max_unavailable={"np-a": "2"}))
            failure = await _fails(h)
        assert "max_unavailable names np-a, which this plan does not roll" in failure.message
        assert fleet.commits == []


class TestPreflight:
    async def test_a_pdb_at_zero_waits_for_its_owner_and_retry_checks_again(self):
        fleet = Fleet()
        fleet.health_script = [HostedHealth(
            reachable=True, cluster_version_upgradeable=True, idms_mirrors=MIRRORS,
            blocking_pdbs=["db/pg-pdb"],
        )]
        async with Harness(fleet) as h:
            await h.start(request())
            waiting = await h.until(UpgradePhase.NEEDS_HUMAN)
            assert "its owner must act first" in waiting.waiting_for and "db/pg-pdb" in waiting.waiting_for
            await h.decide(Run.retry, HumanDecision(by="db-owner", reason="pdb relaxed"))
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            # Still before approval: aborting now cancels, with nothing committed.
            await h.decide(Run.abort, HumanDecision(by="alice", reason="end of test"))
            result = await h.result()
        assert result.outcome is UpgradeOutcome.CANCELLED and fleet.commits == []

    async def test_a_control_plane_still_settling_is_waited_for_not_escalated(self):
        fleet = Fleet()
        fleet.settling = 3  # planning's read, then two pre-flight reads
        async with Harness(fleet) as h:
            await h.start(request())
            await h.until(UpgradePhase.PREFLIGHT)
            await h.env.sleep(timedelta(minutes=5))
            waiting = await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.abort, HumanDecision(by="alice", reason="end of test"))
            await h.result()
        assert not any(e.event == "needs-human" for e in waiting.log)


class TestHumanDecisions:
    async def test_a_decision_the_run_is_not_waiting_for_is_refused_with_what_it_waits_for(self):
        fleet = Fleet()
        async with Harness(fleet) as h:
            await h.start(request())
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            message = await _refused(h, Run.continue_nodepool, ContinueNodePool(by="alice"))
            assert "awaiting-approval" in message and "approve:" in message
            await _refused(h, Run.confirm_day2, DAY2)
            await _refused(h, Run.retry, ALICE)
            assert "nothing is committed before approval" in await _refused(h, Run.pause, ALICE)
            assert "not paused" in await _refused(h, Run.resume, ALICE)
            await h.decide(Run.approve, ALICE)
            await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            await _refused(h, Run.approve, ALICE)
            await h.decide(Run.confirm_day2, DAY2)
            await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            await h.decide(Run.confirm_day2, DAY2)
            await h.until(UpgradePhase.AWAITING_CONTINUE)
            message = await _refused(h, Run.continue_nodepool, ContinueNodePool(by="alice", nodepool="np-z"))
            assert "np-z is not waiting to roll" in message
            # Naming the NodePool picks it, out of the default order.
            await h.decide(Run.continue_nodepool, ContinueNodePool(by="alice", nodepool="np-b"))
            await h.until(UpgradePhase.AWAITING_CONTINUE)
            await h.decide(Run.continue_nodepool, ContinueNodePool(by="alice"))
            await h.result()
        assert fleet.commit_summary()[2:4] == ["nodepool:np-b:4.20.44", "nodepool:np-a:4.20.44"]

    async def test_abort_before_approval_cancels_with_nothing_committed(self):
        fleet = Fleet()
        async with Harness(fleet) as h:
            await h.start(request())
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.abort, HumanDecision(by="alice", reason="wrong cluster"))
            result = await h.result()
        assert result.outcome is UpgradeOutcome.CANCELLED
        assert fleet.commits == [] and fleet.syncs == []

    async def test_pause_holds_the_next_commit_and_survives_continue_as_new(self):
        fleet = Fleet()
        async with Harness(fleet) as h:
            await h.start(request())
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            # Paused in the run that is about to continue as new; the next run
            # must still hold before its commit.
            await h.decide(Run.pause, HumanDecision(by="alice", reason="change freeze"))
            await h.decide(Run.confirm_day2, DAY2)
            paused = await h.until(UpgradePhase.PAUSED)
            assert paused.paused and "change freeze" in paused.waiting_for
            await h.env.sleep(timedelta(days=1))
            assert fleet.commit_summary() == ["control-plane::4.19.53"]
            assert len(set(fleet.commit_runs)) == 1
            await h.decide(Run.resume, ALICE)
            await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            assert fleet.commit_summary() == ["control-plane::4.19.53", "control-plane::4.20.44"]
            assert len(set(fleet.commit_runs)) == 2
            await h.decide(Run.abort, HumanDecision(by="alice", reason="end of test"))
            await h.result()

    async def test_abort_mid_roll_commits_paused_until_and_syncs_everything(self):
        fleet = Fleet()
        fleet.block_nodepool_watch = True
        async with Harness(fleet) as h:
            await h.start(request())
            await _approve_through_control_plane(h)
            await h.until(UpgradePhase.AWAITING_CONTINUE)
            await h.decide(Run.continue_nodepool, ContinueNodePool(by="alice"))
            await h.until(UpgradePhase.NODEPOOL_ROLL)
            await h.decide(Run.abort, HumanDecision(by="alice", reason="customer escalation"))
            result = await h.result()

        assert result.outcome is UpgradeOutcome.ABORTED
        assert fleet.commit_summary()[-2:] == ["nodepool:np-a:4.20.44", "pause"]
        assert fleet.commits[-1].expected_blob is None  # an abort lands whatever the file holds
        assert fleet.syncs[-1].allowed_out_of_sync == [
            f"HostedCluster/{CLUSTER}", "NodePool/np-a", "NodePool/np-b",
        ]
        assert fleet.paused_until
        assert [e.by for e in result.log if e.event == "abort-requested"] == ["alice"]


class TestAbortDuringAControlPlaneStep:
    async def test_the_child_is_stopped_its_slot_freed_and_paused_until_committed(self):
        fleet = Fleet(max_concurrent_control_planes=1)
        fleet.block_control_plane_watch = True
        async with Harness(fleet) as h:
            await h.start(request())
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            await h.until(UpgradePhase.CONTROL_PLANE_STEP)
            await h.called("watch-cp:4.19.53")
            await h.decide(Run.abort, HumanDecision(by="alice", reason="api latency"))
            result = await h.result()
            child = h.client.get_workflow_handle_for(
                UpgradeControlPlaneWorkflow.run, upgrade_control_plane_workflow_id(MCE, 1)
            )
            stopped = await child.result()
            phase = (await child.query(UpgradeControlPlaneWorkflow.progress)).phase

        assert result.outcome is UpgradeOutcome.ABORTED
        assert phase == "stopped"
        # The step's own commit stays: nothing is ever reverted, the run pauses instead.
        assert fleet.commit_summary() == ["control-plane::4.19.53", "pause"]
        # Stopped by signal — not cancelled — and closed, so the slot is free.
        assert stopped.outcome is ControlPlaneStepOutcome.STOPPED and stopped.committed

    async def test_an_abort_while_the_child_pins_stops_it_before_its_commit(self):
        """A non-heartbeating call in flight: the child must stop after it, not commit."""
        fleet = Fleet()
        fleet.block_step_pin = True
        async with Harness(fleet) as h:
            await h.start(request())
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            await h.called("pin_release_digests", times=2)  # planning's, then the step's
            await h.decide(Run.abort, HumanDecision(by="alice", reason="wrong window"))
            await asyncio.sleep(0.2)
            fleet.block_step_pin = False
            result = await h.result()
        assert result.outcome is UpgradeOutcome.ABORTED
        assert fleet.commit_summary() == ["pause"]
        assert not any(c.startswith("sync:") and c != f"sync:rev-2" for c in fleet.calls[:-1])

    async def test_a_child_that_fails_is_a_person_s_call_and_retry_starts_it_again(self):
        """A child ending with no result — failed here; terminated by an operator in production.

        (Termination itself is not exercised: the time-skipping test server
        never tells a parent its child was terminated. The parent takes the
        same ChildWorkflowError path for both.)
        """
        fleet = Fleet()
        fleet.commit_errors = [ClusterFileNotFoundError(f"no file for {CLUSTER}")]
        async with Harness(fleet) as h:
            await h.start(request(workers_to_target=False))
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            waiting = await h.until(UpgradePhase.NEEDS_HUMAN)
            assert "ended without a result" in waiting.waiting_for
            assert f"no file for {CLUSTER}" in waiting.waiting_for
            await h.decide(Run.retry, ALICE)
            await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            await h.decide(Run.abort, HumanDecision(by="alice", reason="end of test"))
            await h.result()
        assert fleet.commit_summary() == ["control-plane::4.19.53", "pause"]


class TestPauseAndAbortReachEveryAct:
    async def test_a_pause_while_every_slot_is_taken_holds_the_step_once_one_frees(self):
        fleet = Fleet(max_concurrent_control_planes=1)
        async with Harness(fleet) as h:
            (blocker,) = await h.block_slots(1)
            await h.start(request(workers_to_target=False))
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            await h.until(UpgradePhase.WAITING_FOR_SLOT)
            await h.decide(Run.pause, HumanDecision(by="alice", reason="freeze"))
            await blocker.terminate()
            await h.env.sleep(timedelta(minutes=3))
            await h.until(UpgradePhase.PAUSED)
            assert fleet.commits == []
            await h.decide(Run.resume, ALICE)
            await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            await h.decide(Run.abort, HumanDecision(by="alice", reason="end of test"))
            await h.result()
        assert fleet.commit_summary() == ["control-plane::4.19.53", "pause"]

    async def test_an_abort_during_a_nodepool_s_pin_lands_no_roll(self):
        fleet = Fleet(control_plane="4.20.44", nodepools={"np-a": "4.19.53"})
        async with Harness(fleet) as h:
            await h.start(request(nodepool_mode=NodePoolMode.AUTO))
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            fleet.block_step_pin = True  # planning pinned already; this holds the roll's re-pin
            await h.decide(Run.approve, ALICE)
            await h.called("pin_release_digests", times=2)
            await h.decide(Run.abort, HumanDecision(by="alice", reason="change of plan"))
            await asyncio.sleep(0.2)
            fleet.block_step_pin = False
            result = await h.result()
        assert result.outcome is UpgradeOutcome.ABORTED
        assert fleet.commit_summary() == ["pause"]

    async def test_an_abort_while_evidence_is_collected_never_asks_the_agent(self):
        fleet = Fleet(control_plane="4.20.44", nodepools={"np-a": "4.19.53"})
        fleet.np_watch_script = [WatchResult.STALLED]
        fleet.block_evidence = True
        async with Harness(fleet) as h:
            await h.start(request(nodepool_mode=NodePoolMode.AUTO))
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            await h.called("collect_evidence")
            await h.decide(Run.abort, HumanDecision(by="alice", reason="change of plan"))
            await asyncio.sleep(0.2)
            fleet.block_evidence = False
            result = await h.result()
        assert result.outcome is UpgradeOutcome.ABORTED
        assert fleet.agent_requests == [] and fleet.incidents == []

    async def test_an_abort_whose_sync_argo_refuses_waits_for_a_person_not_a_failure(self):
        fleet = Fleet()
        async with Harness(fleet) as h:
            await h.start(request())
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            fleet.sync_errors = [fleet.sync_refused("Secret/extra is out of sync")]
            await h.decide(Run.abort, HumanDecision(by="alice", reason="escalation"))
            waiting = await h.until(UpgradePhase.NEEDS_HUMAN)
            assert "pausedUntil is committed" in waiting.waiting_for
            assert "Secret/extra" in waiting.waiting_for
            # Inside an abort there is nothing to pause, and nothing more to abort.
            assert "aborting" in await _refused(h, Run.pause, ALICE)
            assert "aborting" in await _refused(h, Run.abort, HumanDecision(by="bob", reason="again"))
            await h.decide(Run.retry, HumanDecision(by="alice", reason="cleared"))
            result = await h.result()
        assert result.outcome is UpgradeOutcome.ABORTED
        # One pause commit; its sync tried twice.
        assert fleet.commit_summary() == ["control-plane::4.19.53", "pause"]
        assert fleet.paused_until and fleet.syncs[-1].revision == f"rev-{fleet.revision}"

    async def test_a_second_refusal_waits_again_however_many_retries_came_before(self):
        fleet = Fleet(control_plane="4.20.44", nodepools={"np-a": "4.19.53"})
        fleet.sync_errors = [fleet.sync_refused(), fleet.sync_refused()]
        async with Harness(fleet) as h:
            await h.start(request(nodepool_mode=NodePoolMode.AUTO))
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            await h.until(UpgradePhase.NEEDS_HUMAN)
            # The sync is held, or its second refusal could reach the run first, and the
            # double click would then be a legitimate retry of that one.
            fleet.block_sync = True
            await h.decide(Run.retry, ALICE)
            # A retry the run is no longer waiting for is refused, never saved up.
            await _refused(h, Run.retry, HumanDecision(by="alice", reason="double click"))
            fleet.block_sync = False
            await h.called("sync:rev-2", times=2)
            second = await h.until(UpgradePhase.NEEDS_HUMAN)
            await h.env.sleep(timedelta(minutes=5))
            still = await h.progress()
            assert still.phase is UpgradePhase.NEEDS_HUMAN
            assert sum(e.event == "needs-human" for e in second.log) == 2
            await h.decide(Run.retry, ALICE)
            result = await h.result()
        assert result.outcome is UpgradeOutcome.DONE
        assert fleet.calls.count("sync:rev-2") == 3


class TestGatesAndTheAgent:
    async def test_a_stall_the_agent_clears_is_watched_once_more_and_passes(self):
        # A production cluster: manual mode, and the agent only proposes.
        fleet = Fleet(control_plane="4.20.44", nodepools={"np-a": "4.19.53"}, upgrade=ClusterUpgradeSettings(wave=2))
        fleet.np_watch_script = [WatchResult.STALLED]
        fleet.verdicts = [verdict("retry_gate")]
        async with Harness(fleet) as h:
            await h.start(request())
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            await h.until(UpgradePhase.AWAITING_CONTINUE)
            await h.decide(Run.continue_nodepool, ContinueNodePool(by="the customer"))
            result = await h.result()

        assert result.outcome is UpgradeOutcome.DONE
        assert [c for c in fleet.calls if c.startswith(("watch-np", "agent"))] == [
            "watch-np:np-a:4.20.44", "agent:watch-nodepool-stalled", "watch-np:np-a:4.20.44",
        ]
        (asked,) = fleet.agent_requests
        assert asked.invocation_id.startswith(f"{WORKFLOW_ID}/")
        assert asked.nodepool == "np-a" and asked.from_version == "4.19.53"
        assert asked.tier1_enabled is False  # everything is a proposal in production (AGENT.md #25)
        assert asked.evidence.sections
        assert len(fleet.incidents) == 1 and fleet.incidents[0].verdict.verdict == "retry_gate"
        # The audit line names the incident and the invocation the agent service keys on.
        (logged,) = [e for e in result.log if e.event == "agent"]
        assert logged.detail == (
            "retry_gate: a pruner pod was stuck (incidents/2026-11-01-hypershift-stall-1.md) "
            f"[invocation {asked.invocation_id}]"
        )

    async def test_a_second_failure_waits_for_a_person_and_retry_re_runs_the_same_gate(self):
        fleet = Fleet(control_plane="4.20.44", nodepools={"np-a": "4.19.53"})
        fleet.np_watch_script = [WatchResult.STALLED, WatchResult.STALLED]
        fleet.verdicts = [verdict("retry_gate")]
        async with Harness(fleet) as h:
            await h.start(request(nodepool_mode=NodePoolMode.AUTO))
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            waiting = await h.until(UpgradePhase.NEEDS_HUMAN)
            assert "np-a did not reach 4.20.44" in waiting.waiting_for
            assert waiting.last_verdict.verdict == "retry_gate"
            await h.decide(Run.retry, ALICE)
            result = await h.result()

        assert result.outcome is UpgradeOutcome.DONE
        # The retry re-ran the watch; it did not commit or pre-flight again.
        assert fleet.commit_summary().count("nodepool:np-a:4.20.44") == 1
        assert len(fleet.agent_requests) == 1

    async def test_an_agent_proposal_runs_only_once_a_person_approves_it(self):
        fleet = Fleet(control_plane="4.20.44", nodepools={"np-a": "4.19.53"})
        failing = CheckResult(name="pdbs-back", passed=False, expected="disruptionsAllowed >= 1",
                              observed="db/pdb at 0", on_failure=CheckFailure.NEEDS_HUMAN)
        fleet.gate_script = [GateOutcome(result=GateResult.DEADLINE, failing_checks=[failing])]
        action = ProposedAction(action_id="act-1", kind="delete_pod", target="openshift-monitoring/prom-0",
                                rationale="stuck terminating")
        fleet.verdicts = [verdict("retry_gate", actions_proposed=[action])]
        async with Harness(fleet) as h:
            await h.start(request(nodepool_mode=NodePoolMode.AUTO))
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            waiting = await h.until(UpgradePhase.NEEDS_HUMAN)
            assert [p.action.action_id for p in waiting.pending_actions] == ["act-1"]
            assert "db/pdb at 0" in waiting.waiting_for
            # A proposal is never executed on the agent's say-so.
            assert fleet.actions == []
            with pytest.raises(WorkflowUpdateFailedError):
                await h.decide(Run.approve_action, ActionDecision(by="alice", action_id="act-404"))
            await h.decide(Run.approve_action, ActionDecision(by="alice", action_id="act-1"))
            with pytest.raises(WorkflowUpdateFailedError):
                await h.decide(Run.reject_action, ActionDecision(by="bob", action_id="act-1"))
            await h.decide(Run.retry, ALICE)
            result = await h.result()

        assert result.outcome is UpgradeOutcome.DONE
        (executed,) = fleet.actions
        assert executed.approved_by == "alice" and executed.action.target == "openshift-monitoring/prom-0"
        # The invocation that proposed it travels with it: a re-run Job's name is this approval's own.
        assert executed.invocation_id is not None
        assert executed.invocation_id == fleet.agent_requests[0].invocation_id
        assert [c for c in fleet.calls if c.startswith("gate:")] == ["gate:np-a", "gate:np-a"]

    async def _until_a_proposal_waits(self, h: Harness, fleet: Fleet) -> None:
        failing = CheckResult(name="pdbs-back", passed=False, expected="disruptionsAllowed >= 1",
                              observed="db/pdb at 0", on_failure=CheckFailure.NEEDS_HUMAN)
        fleet.gate_script = [GateOutcome(result=GateResult.DEADLINE, failing_checks=[failing])]
        fleet.verdicts = [verdict("needs_human", actions_proposed=[ProposedAction(
            action_id="act-1", kind="delete_pod", target="openshift-monitoring/prom-0", rationale="stuck terminating",
        )])]
        await h.start(request(nodepool_mode=NodePoolMode.AUTO))
        await h.until(UpgradePhase.AWAITING_APPROVAL)
        await h.decide(Run.approve, ALICE)
        await h.until(UpgradePhase.NEEDS_HUMAN)
        await h.decide(Run.pause, HumanDecision(by="alice", reason="look first"))
        await h.decide(Run.approve_action, ActionDecision(by="alice", action_id="act-1"))

    async def test_an_action_approved_while_paused_runs_only_after_resume(self):
        fleet = Fleet(control_plane="4.20.44", nodepools={"np-a": "4.19.53"})
        async with Harness(fleet) as h:
            await self._until_a_proposal_waits(h, fleet)
            held = await h.until(UpgradePhase.PAUSED)
            assert "resume: paused by alice" in held.waiting_for
            await h.env.sleep(timedelta(hours=1))
            assert fleet.actions == []  # a pause holds an approved action like a commit
            await h.decide(Run.resume, ALICE)
            await h.called("action:act-1")
            waiting = await h.until(UpgradePhase.NEEDS_HUMAN)
            # Back in the same wait, saying what it waits for.
            assert waiting.waiting_for.startswith("retry or abort: the gate after NodePool np-a did not pass")
            await h.decide(Run.retry, ALICE)
            result = await h.result()
        assert result.outcome is UpgradeOutcome.DONE
        assert [(a.action.action_id, a.approved_by) for a in fleet.actions] == [("act-1", "alice")]

    async def test_an_action_approved_while_paused_never_runs_once_aborted(self):
        fleet = Fleet(control_plane="4.20.44", nodepools={"np-a": "4.19.53"})
        async with Harness(fleet) as h:
            await self._until_a_proposal_waits(h, fleet)
            await h.until(UpgradePhase.PAUSED)
            await h.decide(Run.abort, HumanDecision(by="alice", reason="change of plan"))
            result = await h.result()
        assert result.outcome is UpgradeOutcome.ABORTED
        assert fleet.actions == []
        assert fleet.commit_summary() == ["nodepool:np-a:4.20.44", "pause"]

    async def test_an_abort_while_brain_records_the_incident_does_not_wait_for_brain(self):
        fleet = Fleet(control_plane="4.20.44", nodepools={"np-a": "4.19.53"})
        fleet.np_watch_script = [WatchResult.STALLED]
        fleet.block_incident = True  # Brain unreachable: the hub limb retries for ever
        async with Harness(fleet) as h:
            await h.start(request(nodepool_mode=NodePoolMode.AUTO))
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            await h.called("write_incident")
            await h.decide(Run.abort, HumanDecision(by="alice", reason="change of plan"))
            result = await h.result()  # with the write still blocked
        assert result.outcome is UpgradeOutcome.ABORTED
        assert fleet.commit_summary() == ["nodepool:np-a:4.20.44", "pause"]
        # The verdict is still on record, with no incident to point to.
        (agent,) = [e for e in result.log if e.event == "agent"]
        assert agent.detail.startswith("needs_human: ") and "incidents/" not in agent.detail

    async def test_a_drain_a_pdb_blocks_goes_to_the_agent_early_and_lab_waves_let_it_act(self):
        # Seen live (CONTEXT §8.13): an OpenShift PDB whose pods crash-loop
        # blocks a node's drain for ever. The watch hands it over after
        # _DRAIN_BLOCKED_MINUTES; in a lab wave the agent deletes those pods
        # itself (tier 1, AGENT.md #25) and the run watches once more (D17).
        fleet = Fleet(control_plane="4.20.44", nodepools={"np-a": "4.19.53"},
                      upgrade=ClusterUpgradeSettings(wave=0))
        fleet.np_watch_script = [WatchResult.STALLED]
        fleet.verdicts = [verdict(
            "retry_gate",
            diagnosis="the drain of w-2 waits on PDB openshift-console/downloads: both its pods are in CrashLoopBackOff",
            actions_taken=[ToolCallRecord(tool="delete_pod", tier=1, judged="approved",
                                          args={"namespace": "openshift-console", "name": "downloads-7f9c"},
                                          result="deleted", at="2026-10-31T06:06:16Z")],
        )]
        async with Harness(fleet) as h:
            await h.start(request(nodepool_mode=NodePoolMode.AUTO))
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            result = await h.result()

        assert result.outcome is UpgradeOutcome.DONE
        assert {r.drain_blocked_minutes for r in fleet.np_watch_requests} == {10}
        (asked,) = fleet.agent_requests
        assert asked.tier1_enabled is True
        # What the agent did is in the incident, and nobody was asked.
        assert fleet.incidents[0].verdict.actions_taken[0].tool == "delete_pod"
        assert not any(e.event == "needs-human" for e in result.log)

    async def test_a_control_plane_deadline_is_never_retried_by_the_run_itself(self):
        fleet = Fleet()
        fleet.cp_watch_script = [WatchResult.DEADLINE]
        fleet.verdicts = [verdict("retry_gate")]
        async with Harness(fleet) as h:
            await h.start(request(workers_to_target=False))
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            waiting = await h.until(UpgradePhase.NEEDS_HUMAN)
            assert "did not reach 4.19.53" in waiting.waiting_for
            assert [c for c in fleet.calls if c.startswith("watch-cp")] == ["watch-cp:4.19.53"]
            # The HostedCluster is still upgrading, so its slot stays taken
            # while a person decides: the child waits, it has not returned.
            slot = await h.client.get_workflow_handle(upgrade_control_plane_workflow_id(MCE, 1)).describe()
            assert slot.status is WorkflowExecutionStatus.RUNNING
            await h.decide(Run.retry, ALICE)
            await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            await h.decide(Run.abort, HumanDecision(by="alice", reason="end of test"))
            result = await h.result()
        # The retry re-ran the same child's watch: no second commit, no second agent call.
        assert fleet.commit_summary() == ["control-plane::4.19.53", "pause"]
        assert [c for c in fleet.calls if c.startswith("watch-cp")] == ["watch-cp:4.19.53"] * 2
        assert len(fleet.agent_requests) == 1
        # The child's verdict, its incident and its invocation reach the parent's log; its commit, once.
        [agent_line] = [e.detail for e in result.log if e.event == "agent"]
        assert agent_line.startswith(
            "retry_gate: a pruner pod was stuck (incidents/2026-11-01-hypershift-stall-1.md) [invocation "
        )
        assert [e.detail for e in result.log if e.event == "commit-control-plane"] == ["rev-2 4.19.53"]

    async def test_an_agent_that_cannot_be_reached_is_a_person_s_call_not_a_failure(self):
        fleet = Fleet(control_plane="4.20.44", nodepools={"np-a": "4.19.53"})
        fleet.np_watch_script = [WatchResult.STALLED]
        fleet.agent_down = True
        async with Harness(fleet) as h:
            await h.start(request(nodepool_mode=NodePoolMode.AUTO))
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            await h.until(UpgradePhase.AGENT_INVOCATION)
            await h.env.sleep(timedelta(minutes=1))  # past the one retry's backoff
            waiting = await h.until(UpgradePhase.NEEDS_HUMAN)
            await h.decide(Run.abort, HumanDecision(by="alice", reason="end of test"))
            await h.result()
        # Two attempts, then a person: the run neither fails nor waits forever.
        assert [c for c in fleet.calls if c.startswith("agent:")] == ["agent:watch-nodepool-stalled"] * 2
        assert waiting.last_verdict.verdict == "needs_human"
        assert "could not be reached" in waiting.last_verdict.diagnosis
        assert fleet.incidents == []


class TestAdminAcks:
    """D16: before a control-plane minor step, the admin acks the hosted cluster asks for.

    The default fleet's 4.19 control plane holds ack-4.19-admissionregistration-
    v1beta1-api-removals-in-4.20, which the rules file lists, so every run in
    this file that goes 4.19 -> 4.20 passes through this step.
    """

    async def test_with_no_caller_of_the_removed_apis_the_run_gives_the_ack_itself(self):
        fleet = Fleet()
        async with Harness(fleet) as h:
            await h.start(request(nodepool_mode=NodePoolMode.AUTO))
            approval = await h.until(UpgradePhase.AWAITING_APPROVAL)
            assert f"{ADMIN_GATE} before 4.20.44" in approval.waiting_for
            await _approve_through_control_plane(h)
            result = await h.result()

        assert result.outcome is UpgradeOutcome.DONE
        assert fleet.acks_given == [ADMIN_GATE]
        # Given at 4.19, after the step's pre-flight, before its commit.
        assert fleet.calls.index(f"ack:{ADMIN_GATE}") < fleet.calls.index("commit:control-plane::4.20.44")
        assert fleet.calls.index(f"ack:{ADMIN_GATE}") > fleet.calls.index("commit:control-plane::4.19.53")
        (logged,) = [e for e in result.log if e.event == "admin-ack"]
        assert logged.by == "workflow" and "no client called its APIs" in logged.detail

    async def test_a_gate_gone_by_the_time_of_the_ack_is_read_again_not_written(self):
        fleet = Fleet()
        fleet.ack_gate_vanishes = True
        async with Harness(fleet) as h:
            await h.start(request(nodepool_mode=NodePoolMode.AUTO))
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await _approve_through_control_plane(h)
            result = await h.result()

        assert result.outcome is UpgradeOutcome.DONE
        assert fleet.acks_given == [] and not [e for e in result.log if e.event == "admin-ack"]
        (gone,) = [e for e in result.log if e.event == "admin-ack-gone"]
        assert ADMIN_GATE in gone.detail and "nothing was written" in gone.detail
        # The refusal sends the run back to read the gates, not on to the commit.
        refused_at = fleet.calls.index(f"ack:{ADMIN_GATE}")
        assert fleet.calls.index("read_admin_acks", refused_at) < fleet.calls.index("commit:control-plane::4.20.44")

    async def test_a_client_still_calling_a_removed_api_waits_for_a_person(self):
        fleet = Fleet()
        fleet.api_usage = [KYVERNO]
        async with Harness(fleet) as h:
            await h.start(request(nodepool_mode=NodePoolMode.AUTO))
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            await h.decide(Run.confirm_day2, DAY2)
            waiting = await h.until(UpgradePhase.AWAITING_ADMIN_ACK)
            assert "kyverno-admission-controller (kyverno/v1.10.0), 12 requests (get, update)" in waiting.waiting_for
            assert fleet.acks_given == [] and "control-plane::4.20.44" not in fleet.commit_summary()
            # An approval answers for those callers, so it carries a reason.
            refusal = await _refused(h, Run.approve_admin_ack, HumanDecision(by="carol"))
            assert "needs a reason" in refusal
            await h.decide(Run.approve_admin_ack, HumanDecision(by="carol", reason="kyverno 1.10 is gone next week"))
            await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            await h.decide(Run.confirm_day2, DAY2)
            result = await h.result()

        assert result.outcome is UpgradeOutcome.DONE
        assert fleet.acks_given == [ADMIN_GATE]
        (logged,) = [e for e in result.log if e.event == "admin-ack"]
        assert logged.by == "carol" and "approved with 1 callers" in logged.detail

    async def test_retry_checks_the_callers_again(self):
        fleet = Fleet()
        fleet.api_usage = [KYVERNO]
        async with Harness(fleet) as h:
            await h.start(request(nodepool_mode=NodePoolMode.AUTO))
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            await h.decide(Run.confirm_day2, DAY2)
            await h.until(UpgradePhase.AWAITING_ADMIN_ACK)
            fleet.api_usage = []  # the client moved to admissionregistration.k8s.io/v1
            await h.decide(Run.retry, ALICE)
            await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            await h.decide(Run.confirm_day2, DAY2)
            result = await h.result()
        (logged,) = [e for e in result.log if e.event == "admin-ack"]
        assert logged.by == "workflow"

    async def test_callers_that_walk_every_api_do_not_count(self):
        fleet = Fleet()
        fleet.api_usage = [ApiUsage(api=KYVERNO.api, username="system:kube-controller-manager",
                                    verbs=["list", "watch"], requests=300)]
        async with Harness(fleet) as h:
            await h.start(request(nodepool_mode=NodePoolMode.AUTO))
            await _approve_through_control_plane(h)
            result = await h.result()
        assert result.outcome is UpgradeOutcome.DONE and fleet.acks_given == [ADMIN_GATE]

    async def test_a_gate_the_rules_do_not_list_is_acked_by_a_person_never_by_the_run(self):
        fleet = Fleet()
        fleet.admin_gates["ack-4.19-kube-1.33-api-removals-in-4.20"] = "Kubernetes 1.33 removes an API."
        async with Harness(fleet) as h:
            await h.start(request(nodepool_mode=NodePoolMode.AUTO))
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            await h.decide(Run.confirm_day2, DAY2)
            waiting = await h.until(UpgradePhase.NEEDS_HUMAN)
            assert "ack-4.19-kube-1.33-api-removals-in-4.20: Kubernetes 1.33 removes an API." in waiting.waiting_for
            assert fleet.acks_given == []
            fleet.admin_acks["ack-4.19-kube-1.33-api-removals-in-4.20"] = "true"  # a person, by hand
            await h.decide(Run.retry, ALICE)
            await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            await h.decide(Run.confirm_day2, DAY2)
            result = await h.result()
        assert result.outcome is UpgradeOutcome.DONE
        assert fleet.acks_given == [ADMIN_GATE]

    async def _until_the_cvo_lags(self, h: Harness) -> None:
        await h.until(UpgradePhase.AWAITING_APPROVAL)
        await h.decide(Run.approve, ALICE)
        await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
        await h.decide(Run.confirm_day2, DAY2)
        while not ((await h.progress()).waiting_for or "").startswith("the CVO to take the admin acks"):
            await asyncio.sleep(0.02)

    async def test_the_commit_waits_for_the_cvo_to_take_the_ack(self):
        fleet = Fleet()
        fleet.cvo_ack_lag = 3
        async with Harness(fleet) as h:
            await h.start(request(nodepool_mode=NodePoolMode.AUTO))
            await self._until_the_cvo_lags(h)
            assert "control-plane::4.20.44" not in fleet.commit_summary()
            await h.env.sleep(timedelta(minutes=5))
            await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            await h.decide(Run.confirm_day2, DAY2)
            result = await h.result()
        assert result.outcome is UpgradeOutcome.DONE
        # Before 4.19: one read, nothing pending. Before 4.20: pending, then
        # three reads where the CVO still says AdminAckRequired, then clear.
        assert fleet.calls.count("read_admin_acks") == 1 + 5

    async def test_a_cvo_that_never_takes_the_ack_is_a_person_s_call(self):
        fleet = Fleet()
        fleet.cvo_ack_lag = 100
        async with Harness(fleet) as h:
            await h.start(request(nodepool_mode=NodePoolMode.AUTO))
            await self._until_the_cvo_lags(h)
            await h.env.sleep(timedelta(minutes=15))
            waiting = await h.until(UpgradePhase.NEEDS_HUMAN)
            assert "yet the CVO still says AdminAckRequired" in waiting.waiting_for
            assert "control-plane::4.20.44" not in fleet.commit_summary()
            await h.decide(Run.abort, HumanDecision(by="alice", reason="end of test"))
            await h.result()

    async def test_a_nodepool_roll_is_not_held_by_a_missing_ack(self):
        # Workers two minors behind a 4.19 control plane roll before it may go
        # to 4.20 (D4) — with the gate still un-acked, as HyperShift allows
        # (CONTEXT §8.13). The ack comes after, right before the 4.20 commit.
        fleet = Fleet(control_plane="4.19.53", nodepools={"np-a": "4.17.58"})
        async with Harness(fleet) as h:
            await h.start(request(nodepool_mode=NodePoolMode.AUTO))
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            await h.decide(Run.confirm_day2, DAY2)
            result = await h.result()
        assert result.outcome is UpgradeOutcome.DONE
        assert not any(e.event == "needs-human" for e in result.log)
        roll = next(c for c in fleet.calls if c.startswith("commit:nodepool:np-a:"))
        assert fleet.calls.index(roll) < fleet.calls.index(f"ack:{ADMIN_GATE}")
        assert fleet.calls.index(f"ack:{ADMIN_GATE}") < fleet.calls.index("commit:control-plane::4.20.44")

    async def test_approve_admin_ack_is_refused_unless_the_run_waits_for_it(self):
        fleet = Fleet()
        async with Harness(fleet) as h:
            await h.start(request())
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            refusal = await _refused(h, Run.approve_admin_ack, HumanDecision(by="carol", reason="r"))
            assert "approve-admin-ack is not waited for" in refusal
            await h.decide(Run.abort, HumanDecision(by="alice", reason="end of test"))
            await h.result()


class TestTheMirrorAndGit:
    async def test_a_digest_that_moves_after_approval_stops_the_step_before_any_commit(self):
        fleet = Fleet()
        fleet.pin_script = [{}, {"4.19.53": digest("4.19.53", "-moved")}]
        async with Harness(fleet) as h:
            await h.start(request())
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            waiting = await h.until(UpgradePhase.NEEDS_HUMAN)
            assert "the mirror changed under the run" in waiting.waiting_for
            assert "sha256:release-4.19.53-moved" in waiting.waiting_for
            assert fleet.commits == []
            # The child ended early, freeing its slot: it says so, not "checking-mirror" for ever.
            child = h.client.get_workflow_handle_for(
                UpgradeControlPlaneWorkflow.run, upgrade_control_plane_workflow_id(MCE, 1)
            )
            assert (await child.result()).outcome is ControlPlaneStepOutcome.MIRROR_CHANGED
            assert (await child.query(UpgradeControlPlaneWorkflow.progress)).phase == "done"
            await h.decide(Run.abort, HumanDecision(by="alice", reason="re-plan"))
            result = await h.result()
        assert result.outcome is UpgradeOutcome.ABORTED
        assert fleet.commit_summary() == ["pause"]

    async def test_someone_else_s_edit_waits_for_a_person_and_retry_carries_on_from_their_file(self):
        fleet = Fleet()
        async with Harness(fleet) as h:
            await h.start(request(workers_to_target=False))
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            fleet.edit_by_hand()
            await h.decide(Run.approve, ALICE)
            waiting = await h.until(UpgradePhase.NEEDS_HUMAN)
            assert "someone else changed" in waiting.waiting_for
            assert fleet.commits == []
            await h.decide(Run.retry, ALICE)
            await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            await h.decide(Run.abort, HumanDecision(by="alice", reason="end of test"))
            await h.result()
        # Planning read the file, the retry read it again, and the commit
        # went in on top of the person's edit, never over it.
        assert fleet.calls.count("read_day1_cluster") == 2
        assert fleet.commits[0].expected_blob == "blob-2"
        assert fleet.commit_summary()[0] == "control-plane::4.19.53"

    async def test_a_refused_nodepool_commit_a_person_fixes_takes_one_retry(self):
        # The fix changes the file's blob: the retry must re-read it, not take the fix for someone else's edit.
        fleet = Fleet(control_plane="4.20.44", nodepools={"np-a": "4.19.53"})
        fleet.commit_errors = [Day1ChangeRejectedError("workertag must be pinned")]
        async with Harness(fleet) as h:
            await h.start(request(nodepool_mode=NodePoolMode.AUTO))
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            waiting = await h.until(UpgradePhase.NEEDS_HUMAN)
            assert "the day1 validator refused the change" in waiting.waiting_for
            assert "workertag must be pinned" in waiting.waiting_for and "Fix the file" in waiting.waiting_for
            fleet.edit_by_hand()
            await h.decide(Run.retry, ALICE)
            result = await h.result()
        assert result.outcome is UpgradeOutcome.DONE
        assert sum(e.event == "needs-human" for e in result.log) == 1
        assert fleet.commit_summary() == ["nodepool:np-a:4.20.44", "finish"]
        assert fleet.commits[0].expected_blob == "blob-2"  # the person's fix, read again

    async def test_a_refused_control_plane_commit_a_person_fixes_takes_one_retry(self):
        fleet = Fleet(control_plane="4.19.53", nodepools={"np-a": "4.19.53"})
        fleet.commit_errors = [Day1ChangeRejectedError("mastertag must be quoted")]
        async with Harness(fleet) as h:
            await h.start(request(workers_to_target=False))
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            waiting = await h.until(UpgradePhase.NEEDS_HUMAN)
            assert "the day1 validator refused the change" in waiting.waiting_for
            assert "mastertag must be quoted" in waiting.waiting_for
            fleet.edit_by_hand()
            await h.decide(Run.retry, ALICE)
            await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            await h.decide(Run.confirm_day2, DAY2)
            result = await h.result()
        assert result.outcome is UpgradeOutcome.DONE
        assert sum(e.event == "needs-human" for e in result.log) == 1
        assert fleet.commit_summary() == ["control-plane::4.20.44", "finish"]
        assert fleet.calls.count("read_day1_cluster") == 2  # planning, then the retry

    async def test_a_cluster_file_gone_after_approval_waits_for_a_person_not_a_failure(self):
        fleet = Fleet(control_plane="4.20.44", nodepools={"np-a": "4.19.53"})
        async with Harness(fleet) as h:
            await h.start(request(nodepool_mode=NodePoolMode.AUTO))
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            fleet.commit_errors = [ClusterFileNotFoundError(f"no {CLUSTER}.yaml under the clusters root")]
            await h.decide(Run.approve, ALICE)
            waiting = await h.until(UpgradePhase.NEEDS_HUMAN)
            assert f"no {CLUSTER}.yaml" in waiting.waiting_for and "then retry" in waiting.waiting_for
            await h.decide(Run.retry, ALICE)
            result = await h.result()
        assert result.outcome is UpgradeOutcome.DONE
        assert fleet.commit_summary() == ["nodepool:np-a:4.20.44", "finish"]

    async def test_a_cluster_file_gone_when_the_run_re_reads_it_waits_for_a_person(self):
        fleet = Fleet()
        async with Harness(fleet) as h:
            await h.start(request(workers_to_target=False))
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            fleet.edit_by_hand()
            await h.decide(Run.approve, ALICE)
            await h.until(UpgradePhase.NEEDS_HUMAN)  # someone else's edit
            fleet.day1_read_errors = [AmbiguousClusterFileError(f"two {CLUSTER}.yaml files")]
            await h.decide(Run.retry, ALICE)
            await h.called("read_day1_cluster", times=2)
            waiting = await h.until(UpgradePhase.NEEDS_HUMAN)
            assert f"two {CLUSTER}.yaml files" in waiting.waiting_for
            assert fleet.commits == []
            await h.decide(Run.retry, ALICE)
            await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            await h.decide(Run.abort, HumanDecision(by="alice", reason="end of test"))
            result = await h.result()
        assert result.outcome is UpgradeOutcome.ABORTED
        assert fleet.commit_summary() == ["control-plane::4.19.53", "pause"]

    async def test_an_abort_whose_cluster_file_is_doubled_waits_for_a_person_then_lands(self):
        fleet = Fleet()
        async with Harness(fleet) as h:
            await h.start(request())
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            fleet.commit_errors = [AmbiguousClusterFileError(f"two {CLUSTER}.yaml files")]
            await h.decide(Run.abort, HumanDecision(by="alice", reason="escalation"))
            waiting = await h.until(UpgradePhase.NEEDS_HUMAN)
            assert waiting.waiting_for.startswith("retry or abort: abort: day1 no longer holds exactly one file")
            await h.decide(Run.retry, ALICE)
            result = await h.result()
        assert result.outcome is UpgradeOutcome.ABORTED
        assert fleet.commit_summary() == ["control-plane::4.19.53", "pause"] and fleet.paused_until

    async def test_a_cluster_file_missing_at_planning_still_fails_the_run(self):
        fleet = Fleet()
        fleet.day1_read_errors = [ClusterFileNotFoundError(f"no {CLUSTER}.yaml under the clusters root")]
        async with Harness(fleet) as h:
            await h.start(request())
            with pytest.raises(WorkflowFailureError) as excinfo:
                await h.result()
        # Before approval nothing is committed, so planning fails on it, as it always has.
        assert error_type(excinfo.value.cause) == ClusterFileNotFoundError.__name__
        assert fleet.commits == []

    async def test_a_refused_sync_after_the_commit_retries_only_the_sync(self):
        fleet = Fleet(control_plane="4.20.44", nodepools={"np-a": "4.19.53"})
        fleet.sync_errors = [fleet.sync_refused()]
        async with Harness(fleet) as h:
            await h.start(request(nodepool_mode=NodePoolMode.AUTO))
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            waiting = await h.until(UpgradePhase.NEEDS_HUMAN)
            assert "ConfigMap/extra is out of sync" in waiting.waiting_for
            preflights = fleet.calls.count("read_argo_application")
            await h.decide(Run.retry, ALICE)
            result = await h.result()
        assert result.outcome is UpgradeOutcome.DONE
        assert fleet.commit_summary() == ["nodepool:np-a:4.20.44", "finish"]
        # No second pre-flight: the run's own commit is pending in Argo CD and
        # would fail it; only the sync is repeated.
        assert fleet.calls.count("read_argo_application") == preflights
        assert [c.change for c in fleet.commits].count(Day1ChangeKind.NODEPOOL) == 1


class TestTheControlPlaneSlots:
    async def test_a_run_waits_while_every_slot_of_its_mce_is_taken(self):
        fleet = Fleet(max_concurrent_control_planes=1)
        async with Harness(fleet) as h:
            (blocker,) = await h.block_slots(1)
            await h.start(request(workers_to_target=False))
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            waiting = await h.until(UpgradePhase.WAITING_FOR_SLOT)
            while waiting.waiting_for is None:  # the phase comes first, the reason once every slot was tried
                await asyncio.sleep(0.02)
                waiting = await h.progress()
            assert f"a control-plane slot on {MCE}" in waiting.waiting_for
            assert fleet.commits == []
            await blocker.terminate()
            await h.env.sleep(timedelta(minutes=3))
            started = await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            await h.decide(Run.abort, HumanDecision(by="alice", reason="end of test"))
            await h.result()
        assert any(upgrade_control_plane_workflow_id(MCE, 1) in e.detail for e in started.log)

    async def test_a_free_second_slot_is_taken_at_once(self):
        fleet = Fleet(max_concurrent_control_planes=2)
        async with Harness(fleet) as h:
            await h.block_slots(1)
            await h.start(request(workers_to_target=False))
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            started = await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            await h.decide(Run.abort, HumanDecision(by="alice", reason="end of test"))
            await h.result()
        assert any(upgrade_control_plane_workflow_id(MCE, 2) in e.detail for e in started.log)


def test_every_interface_is_mocked_on_its_own_queue():
    """The harness's premise: each limb's whole interface, and nothing else, on that limb's queue."""
    def names(module) -> set[str]:
        return {
            defn.name
            for value in vars(module).values()
            if (defn := getattr(value, "__temporal_activity_definition", None)) is not None
        }

    mocked = {
        queue: {fn.__temporal_activity_definition.name for fn in fns}
        for queue, fns in Fleet().mocks().items()
    }
    assert mocked == {
        HUB_QUEUE: names(gitops_interface),
        MCE_QUEUE: names(cluster_interface),
        AGENT_QUEUE: names(agent_interface),
    }


# Seen on real clusters (Red Hat KCS 6988893): one failed image-pruner Job leaves image-registry
# Degraded until the next midnight run, and pre-flight refuses every step meanwhile. Reproduced
# live (experiment 3, 2026-10-31): a successful re-run from the CronJob (rerun_cronjob) clears it;
# deleting the failed Job is the KCS's fix (D21).
PRUNER_DEGRADED = HostedHealth(
    reachable=True, cluster_version_upgradeable=True, idms_mirrors=MIRRORS,
    operators_unhealthy=["image-registry (Degraded=True: ImagePrunerJobFailed)"],
)
PRUNER_FIX = ProposedAction(
    action_id="act-pruner", kind="delete_failed_job", target="openshift-image-registry/image-pruner-29365920",
    args={"uid": "5b2c"}, rationale="KCS 6988893: the operator clears ImagePrunerDegraded once no failed Job is left",
)
PRUNER_DIAGNOSIS = ("image-registry is Degraded: ImagePrunerDegraded: Job has reached the specified backoff limit. "
                    "Job openshift-image-registry/image-pruner-29365920 failed (OOMKilled); nothing else is wrong.")


class TestAFailedPreflightGoesToTheAgentFirst:
    """A pre-flight check is a gate: the agent diagnoses a failure before a person is asked (AGENT.md #1)."""

    async def test_an_image_pruner_degraded_cluster_gets_the_fix_proposed_and_a_person_approves_it(self):
        fleet = Fleet(upgrade=ClusterUpgradeSettings(wave=2))
        fleet.health_script = [PRUNER_DEGRADED]
        fleet.verdicts = [verdict("needs_human", diagnosis=PRUNER_DIAGNOSIS, actions_proposed=[PRUNER_FIX])]
        async with Harness(fleet) as h:
            await h.start(request(workers_to_target=False))
            waiting = await h.until(UpgradePhase.NEEDS_HUMAN)
            assert "operators-healthy" in waiting.waiting_for and "ImagePrunerJobFailed" in waiting.waiting_for
            assert [p.action.kind for p in waiting.pending_actions] == ["delete_failed_job"]
            assert fleet.actions == []  # production: a proposal waits for a person
            await h.decide(Run.approve_action, ActionDecision(by="alice", action_id="act-pruner"))
            await h.decide(Run.retry, ALICE)
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            for _ in range(2):
                await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
                await h.decide(Run.confirm_day2, DAY2)
            result = await h.result()

        assert result.outcome is UpgradeOutcome.DONE
        (asked,) = fleet.agent_requests
        assert asked.gate == "preflight" and asked.tier1_enabled is False
        assert [c.name for c in asked.failing_checks] == ["operators-healthy"]
        (executed,) = fleet.actions
        assert (executed.action.kind, executed.approved_by) == ("delete_failed_job", "alice")
        # Diagnosed and fixed before the approval: nothing was committed while it was Degraded.
        assert fleet.calls.index("agent:preflight") < fleet.calls.index("commit:control-plane::4.19.53")

    async def test_in_a_lab_wave_the_agent_deletes_the_job_itself_and_the_checks_run_again_at_once(self):
        fleet = Fleet(upgrade=ClusterUpgradeSettings(wave=1))
        fleet.health_script = [PRUNER_DEGRADED]
        fleet.verdicts = [verdict("retry_gate", diagnosis=PRUNER_DIAGNOSIS, actions_taken=[ToolCallRecord(
            tool="delete_failed_job", args={"namespace": "openshift-image-registry", "name": "image-pruner-29365920"},
            tier=1, judged="approved", result="deleted", at=datetime(2026, 10, 31, tzinfo=UTC),
        )])]
        async with Harness(fleet) as h:
            await h.start(request(workers_to_target=False))
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.abort, HumanDecision(by="alice", reason="end of test"))
            result = await h.result()

        assert result.outcome is UpgradeOutcome.CANCELLED
        (asked,) = fleet.agent_requests
        assert asked.tier1_enabled is True
        assert not [e for e in result.log if e.event == "needs-human"]
        assert fleet.calls.count("read_hosted_health") == 2  # failed, then passed once the Job was gone

    async def test_a_retry_the_agent_asked_for_that_fails_again_goes_to_a_person_not_back_to_the_agent(self):
        fleet = Fleet(upgrade=ClusterUpgradeSettings(wave=1))
        fleet.health_script = [PRUNER_DEGRADED, PRUNER_DEGRADED]
        fleet.verdicts = [verdict("retry_gate", diagnosis="a transient pruner failure; checking again")]
        async with Harness(fleet) as h:
            await h.start(request(workers_to_target=False))
            waiting = await h.until(UpgradePhase.NEEDS_HUMAN)
            assert "ImagePrunerJobFailed" in waiting.waiting_for
            assert waiting.last_verdict is not None and waiting.last_verdict.verdict == "retry_gate"
            await h.decide(Run.abort, HumanDecision(by="alice", reason="end of test"))
            await h.result()
        assert len(fleet.agent_requests) == 1

    async def test_a_customer_pdb_goes_to_its_owner_without_the_agent(self):
        fleet = Fleet(upgrade=ClusterUpgradeSettings(wave=2))
        fleet.health_script = [HostedHealth(reachable=True, cluster_version_upgradeable=True, idms_mirrors=MIRRORS,
                                            blocking_pdbs=["shop/db"])]
        async with Harness(fleet) as h:
            await h.start(request(workers_to_target=False))
            waiting = await h.until(UpgradePhase.NEEDS_HUMAN)
            assert "its owner must act first" in waiting.waiting_for
            await h.decide(Run.abort, HumanDecision(by="alice", reason="end of test"))
            await h.result()
        assert fleet.agent_requests == []

    async def test_a_customer_pdb_never_keeps_a_platform_fault_from_the_agent(self):
        # The PDB check comes before the webhook check, and the two used to rank
        # the same: the run skipped the agent for the platform fault.
        fleet = Fleet(upgrade=ClusterUpgradeSettings(wave=2))
        fleet.health_script = [HostedHealth(reachable=True, cluster_version_upgradeable=True, idms_mirrors=MIRRORS,
                                            blocking_pdbs=["shop/db"], dead_webhooks=["vwc/policy: no endpoints"])]
        async with Harness(fleet) as h:
            await h.start(request(workers_to_target=False))
            waiting = await h.until(UpgradePhase.NEEDS_HUMAN)
            # The person sees both, and is told the PDB is its owner's.
            assert "its owner must act first" in waiting.waiting_for
            assert "shop/db" in waiting.waiting_for and "vwc/policy" in waiting.waiting_for
            await h.decide(Run.abort, HumanDecision(by="alice", reason="end of test"))
            await h.result()
        # The agent got the platform fault only, never the customer's PDB.
        (asked,) = fleet.agent_requests
        assert [c.name for c in asked.failing_checks] == ["webhooks-have-endpoints"]


class TestUpgradeTargets:
    """The "New upgrade" form's choices, read from day1 git on the hub limb (D22)."""

    async def _targets(self, h: Harness) -> UpgradeTargets:
        return await h.client.execute_workflow(
            UpgradeTargetsWorkflow.run, UpgradeTargetsRunArgs(input=UpgradeTargetsInput(cluster=CLUSTER)),
            id=f"upgrade-targets-{CLUSTER}", task_queue=UPGRADE_TARGETS_WORKFLOW_QUEUE,
        )

    async def test_the_rungs_above_mastertag_of_minors_the_mce_supports(self):
        fleet = Fleet()
        async with Harness(fleet) as h:
            targets = await self._targets(h)
        assert (targets.mce_cluster, targets.control_plane_version) == (MCE, "4.18.56")
        assert [t.version for t in targets.targets] == ["4.21.40", "4.20.44", "4.19.53"]
        # The form's order and maxUnavailable fields start from the file (D28).
        assert [(np.name, np.max_unavailable) for np in targets.nodepools] == [("np-a", "1"), ("np-b", "1")]
        assert targets.nodepool_order == ["np-a", "np-b"]
        # Two git reads on the hub; nothing on the MCE or the cluster.
        assert fleet.calls == ["read_day1_cluster", "read_upgrade_rules"]

    async def test_a_cluster_file_outside_the_layout_fails_naming_it(self):
        fleet = Fleet()
        fleet.day1_path = f"clusters/{CLUSTER}.yaml"
        async with Harness(fleet) as h:
            with pytest.raises(WorkflowFailureError) as failure:
                await self._targets(h)
        assert "no MCE" in str(failure.value.cause)

    async def _refused(self, h: Harness) -> ApplicationError:
        # No execution timeout here: a bare exception in the workflow would hang this test.
        with pytest.raises(WorkflowFailureError) as failure:
            await asyncio.wait_for(self._targets(h), timeout=30)
        cause = failure.value.cause
        assert isinstance(cause, ApplicationError)
        return cause

    async def test_a_ladder_listing_a_rung_twice_fails_the_run_not_its_task(self):
        fleet = Fleet()
        fleet.ladder = [*fleet.ladder, fleet.ladder[-1]]
        async with Harness(fleet) as h:
            cause = await self._refused(h)
        assert cause.type == UpgradePathRefusedError.__name__
        assert "the ladder lists 4.21.40 twice" in cause.message

    async def test_a_mastertag_that_is_no_release_fails_the_run_not_its_task(self):
        fleet = Fleet()
        fleet.mastertag = "latest"
        async with Harness(fleet) as h:
            cause = await self._refused(h)
        assert cause.type == UpgradePathRefusedError.__name__
        assert "latest" in cause.message

    async def test_a_file_the_parser_refused_fails_naming_what_it_refused(self):
        fleet = Fleet()
        fleet.day1_problems = ["line 12: duplicate key mastertag"]
        async with Harness(fleet) as h:
            cause = await self._refused(h)
        assert cause.type == UpgradePlanningFailedError.__name__
        assert "line 12: duplicate key mastertag" in cause.message
        assert fleet.calls == ["read_day1_cluster"]


# What the hostedclusters-setup chart renders for the day1 file `<CLUSTER>.yaml`.
OWN_NAME, OWN_NAMESPACE = "openshift-herzi-site1", "hcp-herzi-site1"


class TestTheHostedClusterIsNotNamedAfterItsFile:
    """The chart names the HostedCluster `openshift-<clusterName>` in `hcp-<clusterName>`.

    The day1 file and the Argo CD Application keep the cluster's name; every
    request that reaches the HostedCluster on the MCE carries its own, read
    from day1 at planning (Day1Cluster.hosted_cluster). The fleet finds the
    HostedCluster only by the name it really has.
    """

    async def test_planning_the_control_plane_and_a_nodepool_all_reach_it_by_its_own_name(self):
        fleet = Fleet(control_plane="4.19.53", nodepools={"np-a": "4.19.53"},
                      hosted_cluster=OWN_NAME, hosted_cluster_namespace=OWN_NAMESPACE)
        # A stall in each step, so the agent's evidence is read in both, and a
        # proposal a person approves, so an action runs too.
        fleet.cp_watch_script = [WatchResult.STALLED]
        fleet.np_watch_script = [WatchResult.STALLED]
        action = ProposedAction(action_id="act-1", kind="delete_pod", target="openshift-console/downloads-0")
        fleet.verdicts = [verdict("retry_gate"), verdict("needs_human", actions_proposed=[action])]
        async with Harness(fleet) as h:
            await h.start(request(nodepool_mode=NodePoolMode.AUTO))
            await _approve_through_control_plane(h, steps=1)
            await h.until(UpgradePhase.NEEDS_HUMAN)
            await h.decide(Run.approve_action, ActionDecision(by="alice", action_id="act-1"))
            await h.decide(Run.retry, ALICE)
            result = await h.result()

        assert result.outcome is UpgradeOutcome.DONE
        assert result.nodepool_versions == {"np-a": "4.20.44"}
        # Every request to the MCE named the HostedCluster by its own name and namespace…
        assert {(name, namespace) for _, name, namespace in fleet.hc_requests} == {(OWN_NAME, OWN_NAMESPACE)}
        # …in planning, the pre-flights, the admin ack, both watches, the gate, the evidence and the action.
        assert {activity for activity, _, _ in fleet.hc_requests} == {
            "read_hosted_cluster", "read_hosted_health", "read_admin_acks", "give_admin_ack",
            "watch_control_plane", "watch_nodepool", "watch_nodepool_gate", "collect_evidence",
            "execute_proposed_action",
        }
        # Argo CD lists the HostedCluster by its own name; the Application keeps the file's.
        control_plane_sync = fleet.syncs[0]
        assert control_plane_sync.cluster == CLUSTER
        assert control_plane_sync.allowed_out_of_sync == [f"HostedCluster/{OWN_NAME}"]

    async def test_an_abort_lets_the_hostedcluster_go_out_of_sync_by_its_own_name(self):
        fleet = Fleet(hosted_cluster=OWN_NAME, hosted_cluster_namespace=OWN_NAMESPACE)
        async with Harness(fleet) as h:
            await h.start(request())
            await h.until(UpgradePhase.AWAITING_APPROVAL)
            await h.decide(Run.approve, ALICE)
            await h.until(UpgradePhase.AWAITING_DAY2_CONFIRM)
            await h.decide(Run.abort, HumanDecision(by="alice", reason="end of test"))
            result = await h.result()

        assert result.outcome is UpgradeOutcome.ABORTED
        assert fleet.syncs[-1].allowed_out_of_sync == [f"HostedCluster/{OWN_NAME}", "NodePool/np-a", "NodePool/np-b"]
        assert fleet.hc_misses() == []

    async def test_a_hostedcluster_missing_under_its_own_name_fails_planning_naming_it(self):
        fleet = Fleet(hosted_cluster=OWN_NAME, hosted_cluster_namespace=OWN_NAMESPACE)
        fleet.hc_name = "someone-else"
        async with Harness(fleet) as h:
            await h.start(request())
            failure = await _fails(h)
        assert failure.type == UpgradePlanningFailedError.__name__
        assert f"HostedCluster {OWN_NAMESPACE}/{OWN_NAME} not found on {MCE}" in failure.message
