"""scripts/affected_tests.py: a branch push runs the tests its change can reach, and all when unsure."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from scripts import affected_tests

REPO_ROOT = Path(__file__).resolve().parent.parent
READERS = [test for test in affected_tests.loaded_by_test() if affected_tests.reads_the_repo(REPO_ROOT, test)]


def _tests(*changed: str) -> list[str]:
    return affected_tests.affected_tests(list(changed))[0]


def test_a_worker_s_code_runs_its_own_tests_and_no_other_domain_s():
    tests = _tests("activities/upi_server/node_image.py")
    assert "tests/test_upi_server_activities.py" in tests
    assert not {"tests/test_create_vm_workflow.py", "tests/test_kv_zone_lock_replay.py"} & set(tests)


def test_a_file_every_domain_shares_runs_every_workflow_s_tests():
    assert {"tests/test_create_vm_workflow.py", "tests/test_upi_lifecycle_workflows.py",
            "tests/test_provision_cluster_replay.py"} <= set(_tests("shared/consts.py"))


def test_a_changed_test_file_runs_itself_and_the_tests_built_on_it():
    tests = _tests("tests/test_create_vm_workflow.py")
    assert {"tests/test_create_vm_workflow.py", "tests/test_create_vm_replay.py"} <= set(tests)


@pytest.mark.parametrize("path", [
    "docs/site/index.html", "deploy/charts/upi-server-worker/values.yaml", ".github/workflows/build.yml", "CLAUDE.md",
    "activities/upi_server/Dockerfile", "scripts/sync_platform_charts.sh",
])
def test_what_no_test_imports_runs_the_tests_that_read_the_repo(path):
    assert _tests(path) == READERS
    assert {"tests/test_conventions.py", "tests/test_image_changes.py", "tests/test_worker_registration.py"} <= set(READERS)


@pytest.mark.parametrize("path", [
    "requirements-dev.txt", "activities/upi_server/requirements.txt", "pyproject.toml", "tests/conftest.py",
    "tests/histories/create_vm/any.json", "workflow_domains/server_lifecycle/ui/index.html",
    "shared/deleted_module.py", "a_new_folder/file.txt",
])
def test_when_unsure_every_test_runs(path):
    assert _tests("activities/upi_server/node_image.py", path) == ["tests"]


def test_every_test_file_is_reached_by_its_own_change():
    for test in affected_tests.loaded_by_test():
        assert test in _tests(test), test


def test_no_test_opens_a_repo_file_by_a_relative_path():
    """`_READS_THE_REPO` finds the tests that go up from their own `__file__`. One that opened
    `Path("deploy/…")` instead would be missed, and would not run when that file changes."""
    opens = re.compile(r"""(Path|open)\(["'](deploy|docs|activities|workflow_domains|shared|scripts|\.github)/""")
    missed = [test for test in affected_tests.loaded_by_test()
              if opens.search((REPO_ROOT / test).read_text(encoding="utf-8")) and test not in READERS]
    assert missed == []


def test_a_branch_whose_runs_all_failed_is_measured_from_main():
    """The previous push is a base on the default branch only: on a branch, a second push
    after a red run would test its own diff and be green over what the first one broke."""
    build = (REPO_ROOT / ".github" / "workflows" / "build.yml").read_text(encoding="utf-8")
    assert build.count('base="${BEFORE}"') == 1
    rule = build[:build.index('base="${BEFORE}"')].rpartition("elif ")[2]
    assert '[ "${GITHUB_REF_NAME}" = "${DEFAULT_BRANCH}" ]' in rule


def test_main_runs_the_whole_suite():
    build = (REPO_ROOT / ".github" / "workflows" / "build.yml").read_text(encoding="utf-8")
    assert '[ "${GITHUB_REF_NAME}" != "${DEFAULT_BRANCH}" ]; then\n            if ! tests=' in build
