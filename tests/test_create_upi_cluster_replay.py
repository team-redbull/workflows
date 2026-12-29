"""Replay tests for create-upi-cluster: what a change to the workflow would do to runs IN FLIGHT.

A run can wait for its merge for days. The GOLDEN histories in
tests/histories/create_upi_cluster/ were recorded by the code of before 2026-12-29
(no DNS or DHCP step); one that fails to replay means the change needs
`workflow.patched()`, never a re-record (CLAUDE.md §5).
"""

from __future__ import annotations

import json
import pathlib

import pytest
from temporalio.client import WorkflowHistory
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.worker import Replayer

from workflow_domains.upi_lifecycle.create_upi_cluster import CreateUpiClusterWorkflow

GOLDEN = pathlib.Path(__file__).parent / "histories" / "create_upi_cluster"


def test_there_are_golden_histories():
    assert {path.stem for path in GOLDEN.glob("*.json")} >= {"merged", "already-installed", "install-failed", "merge-wait"}


@pytest.mark.parametrize("path", sorted(GOLDEN.glob("*.json")), ids=lambda p: p.stem)
async def test_golden_histories_replay_on_the_current_code(path):
    recorded = json.loads(path.read_text())
    history = WorkflowHistory.from_json(recorded["workflow_id"], recorded["history"])
    await Replayer(workflows=[CreateUpiClusterWorkflow], data_converter=pydantic_data_converter).replay_workflow(history)
