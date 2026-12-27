"""allocate-pflex-segment's runs in flight are guarded by REPLAY: a workflow-code change that
would make a recorded history non-deterministic fails here, before it ships (CLAUDE.md §5).

A run is short, but it out-waits every outage (the Segments Manager, GitLab), so a
deploy can find one RUNNING. Two sources of histories:

  1. histories recorded HERE, from scenarios on the mock limbs of
     tests/test_allocate_pflex_segment_workflow.py, replayed at once;
  2. GOLDEN histories in tests/histories/allocate_pflex_segment/, recorded by
     earlier versions of the code and replayed on the current one. Those named
     lab-cluster-qcl8n-* are real runs of the 2026-12-06 lab (a real GitLab, a
     real Segments Manager; CLAUDE.md §4), exported from its Temporal.

A golden is written only with UPDATE_REPLAY_HISTORIES=1 and only when its
file does not exist: never re-recorded to make a change pass.
"""

from __future__ import annotations

import asyncio
import json
import os
import pathlib
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

import pytest
from temporalio.client import WorkflowFailureError, WorkflowHistory
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.worker import Replayer

from shared.consts import ALLOCATE_PFLEX_SEGMENT_WORKFLOW_QUEUE
from shared.exceptions import (
    CsiStorageNameError,
    Layer2ArrayFullError,
    NncpClusterFolderMissingError,
    NncpValuesConflictError,
    SegmentsManagerError,
    ValuesBranchNotFoundError,
)
from shared.models.segment_lifecycle import AllocatePflexSegmentInput, AllocatePflexSegmentRunArgs, Layer2Array
from tests.test_allocate_pflex_segment_workflow import (
    HOSTED_INPUT,
    MCE_INPUT,
    NETWORKS,
    STORAGE,
    _allocation,
    _error,
    _Harness,
    make_mocks,
)
from workflow_domains.segment_lifecycle.allocate_pflex_segment import AllocatePflexSegmentWorkflow

GOLDEN = pathlib.Path(__file__).parent / "histories" / "allocate_pflex_segment"
_RECORD = os.environ.get("UPDATE_REPLAY_HISTORIES") == "1"


@dataclass
class Scenario:
    """One run: its input, the mock limbs' behaviour, and how it must end."""

    run_input: AllocatePflexSegmentInput = field(default_factory=lambda: HOSTED_INPUT)
    mocks: dict[str, Any] = field(default_factory=dict)
    # The ApplicationError type the run fails with; None = it completes.
    fails_with: str | None = None


SCENARIOS: dict[str, Callable[[], Scenario]] = {
    # A hosted cluster: read, check, resolve, allocate, verify, publish.
    "hosted": lambda: Scenario(),
    # An MCE's own in-cluster csi folder.
    "in-cluster": lambda: Scenario(run_input=MCE_INPUT),
    # A re-run: the file is there and equal, nothing pushed.
    "rerun-unchanged": lambda: Scenario(mocks={"changed": False}),
    # No deploy config for nncp-pf in the redbull sig: completes with a warning.
    "no-deploy-config": lambda: Scenario(mocks={"deploy_config": None}),
    # The Segments Manager down at the allocation, twice, then up.
    "allocation-outage": lambda: Scenario(
        mocks={"fail_times": {"allocate_layer2_segments": 2},
               "transient": {"allocate_layer2_segments": SegmentsManagerError("503: database unreachable")}},
    ),
    # The caller's branch does not exist: permanent at the csi read.
    "branch-missing": lambda: Scenario(
        mocks={"errors": {"read_csi_folder": ValuesBranchNotFoundError("the block sig has no such branch")}},
        fails_with=ValuesBranchNotFoundError.__name__,
    ),
    # csi.yaml names no storage array.
    "no-storage-name": lambda: Scenario(
        mocks={"errors": {"read_csi_folder": CsiStorageNameError("no `extraValuesFile`")}},
        fails_with=CsiStorageNameError.__name__,
    ),
    # The cluster has no folder in the redbull sig: nothing asked of the Segments Manager.
    "no-cluster-folder": lambda: Scenario(
        mocks={"errors": {"inspect_nncp_target": NncpClusterFolderMissingError("no such folder")}},
        fails_with=NncpClusterFolderMissingError.__name__,
    ),
    # No layer 3 segment under the name with ocp4-.
    "no-layer3-segment": lambda: Scenario(mocks={"layer3": None}, fails_with="ClusterSegmentNotFoundError"),
    # The array is another site's.
    "array-mismatch": lambda: Scenario(
        mocks={"array": Layer2Array(storage_name=STORAGE, vendor="PowerFlex", site="site2", networks=NETWORKS, free=3)},
        fails_with="Layer2ArrayMismatchError",
    ),
    # The array is full.
    "array-full": lambda: Scenario(
        mocks={"errors": {"allocate_layer2_segments": Layer2ArrayFullError("no free cluster slot")}},
        fails_with=Layer2ArrayFullError.__name__,
    ),
    # The read-back finds the cluster on another array: nothing written.
    "not-confirmed": lambda: Scenario(
        mocks={"read_back": [_allocation(storage_name="pflex-site1-b")]}, fails_with="AllocationNotConfirmed",
    ),
    # values.yaml already records other values: the one refusal after the allocation.
    "values-conflict": lambda: Scenario(
        mocks={"errors": {"publish_nncp_values": NncpValuesConflictError("values.yaml records other values")}},
        fails_with=NncpValuesConflictError.__name__,
    ),
}

_SCRUBBED = {"identity": "allocate-pflex-segment-replay", "stackTrace": ""}


def _scrubbed(node: Any) -> Any:
    """The history with every worker `identity` and failure `stackTrace` neutralised."""
    if isinstance(node, dict):
        return {key: (_SCRUBBED[key] if key in _SCRUBBED else _scrubbed(value)) for key, value in node.items()}
    if isinstance(node, list):
        return [_scrubbed(item) for item in node]
    return node


def _replayer() -> Replayer:
    return Replayer(workflows=[AllocatePflexSegmentWorkflow], data_converter=pydantic_data_converter)


async def _record(name: str) -> WorkflowHistory:
    scenario = SCENARIOS[name]()
    _, segment_limb, cluster_limb = make_mocks(**scenario.mocks)
    async with _Harness(segment_limb, cluster_limb) as client:
        handle = await client.start_workflow(
            AllocatePflexSegmentWorkflow.run, AllocatePflexSegmentRunArgs(input=scenario.run_input),
            id=f"allocate-pflex-segment-replay-{name}", task_queue=ALLOCATE_PFLEX_SEGMENT_WORKFLOW_QUEUE,
        )
        if scenario.fails_with is None:
            await asyncio.wait_for(handle.result(), timeout=120)
        else:
            with pytest.raises(WorkflowFailureError) as excinfo:
                await asyncio.wait_for(handle.result(), timeout=120)
            assert _error(excinfo.value).type == scenario.fails_with
        return await handle.fetch_history()


@pytest.mark.parametrize("scenario", sorted(SCENARIOS))
async def test_every_run_a_scenario_records_replays(scenario):
    history = await _record(scenario)
    await _replayer().replay_workflow(history)
    golden = GOLDEN / f"{scenario}.json"
    if _RECORD and not golden.exists():
        GOLDEN.mkdir(parents=True, exist_ok=True)
        golden.write_text(
            json.dumps(
                {"workflow_id": history.workflow_id, "history": _scrubbed(json.loads(history.to_json()))},
                separators=(",", ":"), sort_keys=True,
            )
            + "\n"
        )


def test_there_are_golden_histories():
    """No committed history protects nothing in flight."""
    assert sorted(GOLDEN.glob("*.json"))


@pytest.mark.parametrize("path", sorted(GOLDEN.glob("*.json")), ids=lambda p: p.stem)
async def test_golden_histories_replay_on_the_current_code(path):
    recorded = json.loads(path.read_text())
    history = WorkflowHistory.from_json(recorded["workflow_id"], recorded["history"])
    await _replayer().replay_workflow(history)
