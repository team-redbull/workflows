"""The block sig's release job (deploy/block-sig-ci/scripts/release_pflex_segment.py).

Like the allocate job it runs in another repo with the stdlib only, so it cannot import this
repo: these tests pin that what it derives — the cluster, the workflow id — is what the
workflow's own code derives; that it acts on the csi.yaml a merge request DELETES (and
refuses a cluster the same merge request adds elsewhere); its skip rule; and its start /
poll / exit code against the allocate tests' fake workflows API and Segments Manager.
"""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from shared import day2_paths
from shared.workflow_ids import release_pflex_segment_workflow_id
from tests.test_block_ci_allocate_pflex import (  # noqa: F401 — `fake` is a fixture
    HOSTED,
    HOSTED_2,
    MCE,
    UPI,
    _env,
    common,
    fake,
    load_script,
)

rel = load_script(
    Path(__file__).resolve().parent.parent / "deploy" / "block-sig-ci" / "scripts" / "release_pflex_segment.py",
    "block_ci_release_pflex",
)


@pytest.fixture(autouse=True)
def _no_waiting(monkeypatch):
    monkeypatch.setattr(common, "START_BACKOFF_CAP_SECONDS", 0.0)
    monkeypatch.setattr(common.time, "sleep", lambda _s: None)


def _released(**result):
    return {"status": "COMPLETED", "progress": {"phase": "completed"}, "result": {
        "released": True, "storage_name": "pflex-s1-01", "changed": True, "commit_sha": "abc",
        "segments": [{"vlan_id": 3001, "segment": "172.16.0.0/24"}],
        "removed_paths": ["x/nncp-pf/values.yaml", "x/nmstate/values.yaml"], "warnings": [], **result}}


def _rel_env(fake, **extra):
    return _env(fake, **{"CI_COMMIT_BRANCH": "remove-csi", **extra})


# --- what it derives, against the workflow's own code ---------------------------------


@pytest.mark.parametrize("path", [HOSTED, HOSTED_2, MCE])
def test_cluster_and_workflow_id_are_the_workflows(path):
    location = day2_paths.parse_csi_path(path)
    target = rel.select([path])[0]
    assert target.workflow_id == release_pflex_segment_workflow_id(location.cluster)
    assert target.sm_cluster == day2_paths.CLUSTER_PREFIX + location.cluster


def test_upi_is_logged_and_dropped(capsys):
    assert [t.path for t in rel.select([UPI, HOSTED])] == [HOSTED]
    assert "release-pflex-segment serves hosted clusters and MCEs only" in capsys.readouterr().out


# --- the pre-check ------------------------------------------------------------------


@pytest.mark.parametrize(
    ("attached_to", "runs", "action"),
    [
        (None, [{"status": "COMPLETED"}], "skip"),  # on no array, released: nothing to do
        (None, None, "start"),  # on no array, never released here: the redbull sig may hold its folders
        (None, [{"status": "FAILED"}], "start"),
        (None, [{"status": "TERMINATED"}], "start"),
        (None, [{"status": "RUNNING"}], "adopt"),
        ("pflex-s1-01", None, "start"),
        ("pflex-s1-01", [{"status": "COMPLETED"}], "start"),  # attached again since: release it
        ("pflex-s1-01", [{"status": "RUNNING"}], "adopt"),
    ],
)
def test_the_skip_rule(fake, attached_to, runs, action):
    target = rel.select([HOSTED])[0]
    if attached_to:
        fake.attach(attached_to, target.sm_cluster)
    if runs:
        fake.runs[target.workflow_id] = runs
    api = common.Api(fake.url, verify_tls=False)
    rel.precheck(target, api, api)
    assert target.action == action, target.reason


def test_the_check_fails_open(fake):
    target = rel.select([HOSTED])[0]
    fake.runs[target.workflow_id] = [{"status": "COMPLETED"}]
    fake.sm_status = 503
    api = common.Api(fake.url, verify_tls=False)
    rel.precheck(target, api, api)
    assert target.action == "start"
    unreachable = common.Api("http://127.0.0.1:9", verify_tls=False)
    rel.precheck(target, unreachable, unreachable)
    assert target.action == "start"


# --- start, poll, exit code -----------------------------------------------------------------


def test_every_deleted_csi_yaml_is_released_together(fake, capsys):
    fake.on_start[HOSTED] = (202, [{"status": "RUNNING", "progress": {"phase": "removing-nncp-folders"}}, _released()])
    fake.on_start[MCE] = (202, [_released(released=False, storage_name=None, segments=[], changed=False,
                                          removed_paths=[], warnings=["on no PowerFlex array"])])
    assert rel.main([HOSTED, MCE], _rel_env(fake)) == 0
    out = capsys.readouterr().out
    assert [(s["workflow"], s["csi_path"], s["branch"]) for s in fake.starts] == [
        ("release-pflex-segment", path, "remove-csi") for path in sorted([HOSTED, MCE])
    ]
    assert "released from storage array pflex-s1-01" in out and "freed vlan 3001: 172.16.0.0/24" in out
    assert "removed from the redbull sig, commit abc:" in out and "x/nmstate/values.yaml" in out
    assert "on no PowerFlex array: nothing released" in out and "nothing left in the redbull sig" in out
    assert "WARNING: on no PowerFlex array" in out
    assert "Every csi.yaml deleted on this branch has its storage networks released." in out


def test_a_failed_release_fails_the_job_and_says_why(fake, capsys):
    fake.on_start[HOSTED] = (202, [{"status": "FAILED", "progress": {"phase": "checking-csi-removal"},
                                    "error": "CsiFolderStillPresentError: …/csi/README.md is left"}])
    assert rel.main([HOSTED], _rel_env(fake)) == 1
    out = capsys.readouterr().out
    assert "FAILED     ocp4-prod-cilab-1-site1 (release-pflex-segment-prod-cilab-1-site1)" in out
    assert "CsiFolderStillPresentError" in out
    assert "1 of 1 csi.yaml did not get their storage networks released: the job fails." in out


def test_a_released_cluster_starts_nothing(fake, capsys):
    target = rel.select([HOSTED])[0]
    fake.runs[target.workflow_id] = [{"status": "COMPLETED"}]
    assert rel.main([HOSTED], _rel_env(fake)) == 0
    assert fake.starts == []
    assert "SKIPPED    ocp4-prod-cilab-1-site1: on no PowerFlex array, its last release COMPLETED" in capsys.readouterr().out


def test_a_running_release_is_waited_for_not_started_again(fake, capsys):
    """Another pipeline's release of the cluster is in flight: the pre-check adopts it by its id."""
    fake.runs[rel.select([HOSTED])[0].workflow_id] = [{"status": "RUNNING"}, _released()]
    fake.attach("pflex-s1-01", "ocp4-prod-cilab-1-site1")
    assert rel.main([HOSTED], _rel_env(fake)) == 0
    assert fake.starts == []
    assert "COMPLETED  ocp4-prod-cilab-1-site1" in capsys.readouterr().out


def test_a_423_while_the_clusters_allocation_runs_is_refused_never_adopted(fake, capsys):
    fake.on_start[HOSTED] = (423, [])
    target = rel.select([HOSTED])[0]
    fake.attach("pflex-s1-01", target.sm_cluster)
    assert rel.main([HOSTED], _rel_env(fake)) == 1
    assert "REFUSED" in capsys.readouterr().out
    assert len(fake.starts) == 1


def test_a_merge_request_deleting_no_csi_yaml_is_green(fake, capsys):
    assert rel.main(["README.md", "sites/site1/prod/mces/m/c/nncp-pf/values.yaml"], _rel_env(fake)) == 0
    assert fake.starts == []
    assert "nothing to release" in capsys.readouterr().out


@pytest.mark.parametrize(("drop", "branch"), [("WORKFLOWS_API_URL", "x"), (None, "main")])
def test_it_refuses_to_run_misconfigured(fake, drop, branch):
    env = _rel_env(fake, CI_COMMIT_BRANCH=branch)
    if drop:
        env.pop(drop)
    assert rel.main([HOSTED], env) == 1
    assert fake.starts == []


# --- which files, and a moved csi folder: a real git repo ------------------------------------


def _git(repo, *args):
    subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, text=True)


@pytest.fixture()
def branch_repo(tmp_path, monkeypatch):
    """A block sig `origin` whose main holds HOSTED, HOSTED_2 and MCE, and a clone on branch `remove-csi`."""
    origin = tmp_path / "origin"
    origin.mkdir()
    _git(origin, "init", "-q", "-b", "main")
    _git(origin, "config", "user.email", "t@t"), _git(origin, "config", "user.name", "t")
    for path in (HOSTED, HOSTED_2, MCE):
        file = origin / path
        file.parent.mkdir(parents=True)
        file.write_text("extraValuesFile: values-pflex-s1-01.yaml\n")
    _git(origin, "add", "-A"), _git(origin, "commit", "-qm", "main")
    clone = tmp_path / "clone"
    subprocess.run(["git", "clone", "-q", str(origin), str(clone)], check=True)
    _git(clone, "config", "user.email", "t@t"), _git(clone, "config", "user.name", "t")
    _git(clone, "switch", "-qc", "remove-csi")
    monkeypatch.chdir(clone)
    return origin, clone


def test_only_csi_yaml_the_branch_deletes_are_released(branch_repo):
    origin, clone = branch_repo
    _git(clone, "rm", "-rq", str(Path(HOSTED).parent))  # the whole csi folder: deleted
    (clone / MCE).write_text("extraValuesFile: values-pflex-s2-01.yaml\n")  # edited: not deleted
    _git(clone, "add", "-A"), _git(clone, "commit", "-qm", "branch")
    (origin / "sites" / "site9").mkdir()  # main moves on after the branch left it
    (origin / "sites" / "site9" / "x").write_text("x")
    _git(origin, "add", "-A"), _git(origin, "commit", "-qm", "later")
    assert [t.path for t in rel.select(rel.deleted_files("main"))] == [HOSTED]

    # A merged-results pipeline: the branch merged onto the target as it is now — the same.
    _git(clone, "fetch", "-q", "origin", "main")
    _git(clone, "switch", "-q", "--detach", "origin/main")
    _git(clone, "merge", "-q", "--no-ff", "-m", "merged result", "remove-csi")
    assert [t.path for t in rel.select(rel.deleted_files("main"))] == [HOSTED]


def test_a_cluster_whose_csi_folder_moves_in_the_merge_request_is_refused(fake, branch_repo, capsys):
    """Deleted here and added there for ONE cluster: a release and an allocation that undo each other."""
    _, clone = branch_repo
    moved = HOSTED.replace("ocp4-prod-mce-site1-a", "ocp4-prod-mce-site1-b")  # same cluster, another MCE
    (clone / moved).parent.mkdir(parents=True)
    _git(clone, "mv", HOSTED, moved)
    _git(clone, "rm", "-rq", str(Path(HOSTED_2).parent))  # an ordinary release beside it
    _git(clone, "add", "-A"), _git(clone, "commit", "-qm", "move one, delete one")
    fake.on_start[HOSTED_2] = (202, [_released()])

    assert rel.main([], {**_rel_env(fake), "CI_DEFAULT_BRANCH": "main"}) == 1
    out = capsys.readouterr().out
    assert [s["csi_path"] for s in fake.starts] == [HOSTED_2]  # the moved one is never started
    assert "REFUSED    ocp4-prod-cilab-1-site1: this merge request deletes" in out and "Move it in two" in out
    assert "COMPLETED  ocp4-prod-cilab-2-site2" in out


def test_a_run_by_hand_outside_git_does_not_look_for_moves(fake, tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)  # not a git repo: the added files cannot be listed
    fake.on_start[HOSTED] = (202, [_released()])
    assert rel.main([HOSTED], _rel_env(fake)) == 0
    assert "a moved csi folder is not looked for" in capsys.readouterr().out
