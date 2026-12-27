"""release-pflex-segment's runs in flight are guarded by REPLAY: a workflow-code change that
would make a recorded history non-deterministic fails here, before it ships (CLAUDE.md §5).

A run is short, but it out-waits every outage (the Segments Manager, GitLab), so a
deploy can find one RUNNING. Two sources of histories:

  1. histories recorded HERE, from scenarios on the mock limbs of
     tests/test_release_pflex_segment_workflow.py, replayed at once;
  2. GOLDEN histories in tests/histories/release_pflex_segment/, recorded by
     earlier versions of the code and replayed on the current one (lab-* are
     real runs on cluster-qcl8n, exported from their Temporal).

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

from shared.consts import RELEASE_PFLEX_SEGMENT_WORKFLOW_QUEUE
from shared.exceptions import (
    CsiFolderStillPresentError,
    NncpValuesConflictError,
    SegmentsManagerError,
    ValuesBranchNotFoundError,
)
from shared.models.segment_lifecycle import ReleasePflexSegmentInput, ReleasePflexSegmentRunArgs
from tests.test_release_pflex_segment_workflow import HOSTED_INPUT, MCE_INPUT, _error, _Harness, _held, make_mocks
from workflow_domains.segment_lifecycle.release_pflex_segment import ReleasePflexSegmentWorkflow

GOLDEN = pathlib.Path(__file__).parent / "histories" / "release_pflex_segment"
_RECORD = os.environ.get("UPDATE_REPLAY_HISTORIES") == "1"


@dataclass
class Scenario:
    """One run: its input, the mock limbs' behaviour, and how it must end."""

    run_input: ReleasePflexSegmentInput = field(default_factory=lambda: HOSTED_INPUT)
    mocks: dict[str, Any] = field(default_factory=dict)
    # The ApplicationError type the run fails with; None = it completes.
    fails_with: str | None = None


SCENARIOS: dict[str, Callable[[], Scenario]] = {
    # A hosted cluster: check, locate, remove, release, verify.
    "hosted": lambda: Scenario(),
    # An MCE's own in-cluster folder: nncp-pf only.
    "in-cluster": lambda: Scenario(run_input=MCE_INPUT),
    # Nothing attached and nothing in git: a green no-op.
    "nothing-left": lambda: Scenario(mocks={"before": [], "changed": False, "csi_storage_name": None}),
    # Nothing attached, the folders still there: removed, nothing released.
    "on-no-array": lambda: Scenario(mocks={"before": []}),
    # After the merge: no csi.yaml on main, the Segments Manager's array released.
    "no-csi-on-main": lambda: Scenario(mocks={"csi_storage_name": None}),
    # The Segments Manager down at the release, twice, then up.
    "release-outage": lambda: Scenario(
        mocks={"fail_times": {"release_layer2_segments": 2},
               "transient": {"release_layer2_segments": SegmentsManagerError("503: database unreachable")}},
    ),
    # The caller's branch does not exist: permanent at the block read.
    "branch-missing": lambda: Scenario(
        mocks={"errors": {"inspect_csi_removal": ValuesBranchNotFoundError("the block sig has no such branch")}},
        fails_with=ValuesBranchNotFoundError.__name__,
    ),
    # The branch still has the csi folder.
    "csi-still-there": lambda: Scenario(
        mocks={"errors": {"inspect_csi_removal": CsiFolderStillPresentError("csi/csi.yaml left")}},
        fails_with=CsiFolderStillPresentError.__name__,
    ),
    # csi.yaml on main names another array than the Segments Manager's.
    "array-mismatch": lambda: Scenario(mocks={"csi_storage_name": "pflex-site1-b"}, fails_with="CsiStorageNameMismatchError"),
    # A symbolic link in the redbull sig: nothing removed or released.
    "folders-conflict": lambda: Scenario(
        mocks={"errors": {"remove_nncp_folders": NncpValuesConflictError("a symbolic link")}},
        fails_with=NncpValuesConflictError.__name__,
    ),
    # Still listed after the release.
    "not-confirmed": lambda: Scenario(mocks={"after": [_held()]}, fails_with="Layer2ReleaseNotConfirmedError"),
}

_SCRUBBED = {"identity": "release-pflex-segment-replay", "stackTrace": ""}


def _scrubbed(node: Any) -> Any:
    """The history with every worker `identity` and failure `stackTrace` neutralised."""
    if isinstance(node, dict):
        return {key: (_SCRUBBED[key] if key in _SCRUBBED else _scrubbed(value)) for key, value in node.items()}
    if isinstance(node, list):
        return [_scrubbed(item) for item in node]
    return node


def _replayer() -> Replayer:
    return Replayer(workflows=[ReleasePflexSegmentWorkflow], data_converter=pydantic_data_converter)


async def _record(name: str) -> WorkflowHistory:
    scenario = SCENARIOS[name]()
    _, _, segment_limb, cluster_limb = make_mocks(**scenario.mocks)
    async with _Harness(segment_limb, cluster_limb) as client:
        handle = await client.start_workflow(
            ReleasePflexSegmentWorkflow.run, ReleasePflexSegmentRunArgs(input=scenario.run_input),
            id=f"release-pflex-segment-replay-{name}", task_queue=RELEASE_PFLEX_SEGMENT_WORKFLOW_QUEUE,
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
