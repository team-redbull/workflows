"""One canonical MCE name, with or without the `ocp4-` prefix a caller typed.

The name finds the VLAN in the Segments Manager and builds the queue only that
MCE's worker polls, so the API and the worker must canonicalise it the same way.
"""

from __future__ import annotations

import pytest

from shared.cluster_names import canonical_mce_cluster, runs_remote_workers
from shared.settings.server_lifecycle import ServerLifecycleActivitySettings


@pytest.mark.parametrize(
    ("typed", "canonical"),
    [
        ("prod-mce-bat-yam", "ocp4-prod-mce-bat-yam"),
        ("ocp4-prod-mce-bat-yam", "ocp4-prod-mce-bat-yam"),
        ("  prod-mce-bat-yam  ", "ocp4-prod-mce-bat-yam"),
    ],
)
def test_both_spellings_meet_on_one_name(typed, canonical):
    assert canonical_mce_cluster(typed) == canonical


def test_canonicalising_twice_changes_nothing():
    once = canonical_mce_cluster("prod-mce-bat-yam")
    assert canonical_mce_cluster(once) == once


def test_the_worker_setting_is_canonicalised_too(monkeypatch):
    # A worker configured without the prefix must still poll the queue the
    # API's runs dispatch to.
    monkeypatch.setenv("MCE_CLUSTER", "prod-mce-bat-yam")
    assert ServerLifecycleActivitySettings().mce_cluster == "ocp4-prod-mce-bat-yam"


@pytest.mark.parametrize(
    ("name", "remote"),
    [
        # Any name holding `-kv-`, convention-shaped or not (the operator, 2026-12-23).
        ("ocp4-prod-kv-five-az1-a", True),
        ("ocp-prep-kv-bat-yam", True),
        ("ocp4-prep-kv-bat-yam-az2-b", True),
        # `kv` that is not its own field, and every other flavor, is not.
        ("ocp4-prep-e2e-site2-a", False),
        ("ocp4-prod-kvm-five-a", False),
        ("ocp4-prod-mykv-five-a", False),
        ("ocp4-prod-seed-five-az1-a", False),
        ("kv-ocp4-prod-five-a", False),
    ],
)
def test_a_name_holding_kv_runs_remote_workers(name, remote):
    assert runs_remote_workers(name) is remote
