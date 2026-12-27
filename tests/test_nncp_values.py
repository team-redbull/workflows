"""nncp_values against REAL local bare repos — fully offline.

A bare repo stands in for the redbull sig's GitLab project. Pinned: the file's
exact text, that a cluster not registered in the sig is refused (at the
inspection AND in the clone the push would come from), that a second run pushes
nothing, that an existing file is compared on what it means and never
overwritten, that a raced push is retryable and converges, and that the token
is never in an error.
"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

from activities import git_repo
from activities.cluster_lifecycle import nncp_values
from shared.exceptions import (
    Day2PathInvalidError,
    NncpClusterFolderMissingError,
    NncpValuesConflictError,
    NncpValuesInvalidError,
    ValuesRepoGitError,
)
from shared.models.segment_lifecycle import NncpSegment, NncpTargetRequest, NncpValuesRequest

HOSTED = {"site": "site1", "env": "prod", "kind": "hosted", "mce": "ocp4-prod-mce-site1-a",
          "cluster_folder": "ocp4-prod-herzi-site1"}
MCE = {"site": "site1", "env": "prod", "kind": "mce", "mce": "ocp4-prod-mce-site1-a", "cluster_folder": None}
MCE_FOLDER = "sites/site1/prod/mces/ocp4-prod-mce-site1-a"
CLUSTER_FOLDER = f"{MCE_FOLDER}/ocp4-prod-herzi-site1"
HOSTED_VALUES = f"{CLUSTER_FOLDER}/nncp-pf/values.yaml"
MCE_VALUES = f"{MCE_FOLDER}/in-cluster/nncp-pf/values.yaml"
HOSTED_NMSTATE = f"{CLUSTER_FOLDER}/nmstate/values.yaml"
MCE_NMSTATE = f"{MCE_FOLDER}/in-cluster/nmstate/values.yaml"
SEGMENTS = [NncpSegment(id=347 + index, ip=f"{index + 1}.1.1") for index in range(4)]
TEXT = (
    'cluster_seg: "111.43.2"\n'
    "segments:\n"
    '  - id: 347\n    ip: "1.1.1"\n'
    '  - id: 348\n    ip: "2.1.1"\n'
    '  - id: 349\n    ip: "3.1.1"\n'
    '  - id: 350\n    ip: "4.1.1"\n'
)
TOKEN = "glpat-not-a-real-token"


def _git(*args: str, cwd: Path) -> str:
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout


def _bare(root: Path, files: dict[str, str], *, branch: str = "main", name: str = "redbull.git") -> Path:
    bare = root / name
    _git("init", "-q", "--bare", f"--initial-branch={branch}", str(bare), cwd=root)
    seed = root / f"{name}-seed"
    _git("clone", "-q", str(bare), str(seed), cwd=root)
    for relative, content in files.items():
        (seed / relative).parent.mkdir(parents=True, exist_ok=True)
        (seed / relative).write_text(content)
    _git("add", "-A", cwd=seed)
    _git("-c", "user.name=seed", "-c", "user.email=seed@test", "commit", "-q", "-m", "seed", cwd=seed)
    _git("push", "-q", "origin", f"HEAD:{branch}", cwd=seed)
    return bare


def _registered(root: Path, extra: dict[str, str] | None = None, **kwargs) -> Path:
    """A redbull sig in which the hosted cluster (and so its MCE) has a folder."""
    return _bare(root, {f"{CLUSTER_FOLDER}/.gitkeep": "", **(extra or {})}, **kwargs)


def _show(origin: Path, path: str, branch: str = "main") -> str:
    return _git("show", f"{branch}:{path}", cwd=origin)


def _head(origin: Path, branch: str = "main") -> str:
    return _git("rev-parse", branch, cwd=origin).strip()


def _request(parts: dict = HOSTED, **changes) -> NncpValuesRequest:
    fields = {"cluster": "prod-herzi-site1", "storage_name": "pflex-site1-a", "cluster_seg": "111.43.2",
              "segments": SEGMENTS}
    return NncpValuesRequest(**parts, **{**fields, **changes})


async def _publish(origin: Path, request: NncpValuesRequest | None = None, token: str = ""):
    return await nncp_values.publish(repo_url=str(origin), token=token, request=request or _request())


async def _inspect(origin: Path, parts: dict = HOSTED, token: str = ""):
    return await nncp_values.inspect(repo_url=str(origin), token=token, request=NncpTargetRequest(**parts))


class TestTheText:
    def test_it_is_the_operators_pattern_with_every_string_quoted(self):
        assert nncp_values.render("111.43.2", SEGMENTS) == TEXT

    def test_what_is_rendered_reads_back_as_the_same_values(self):
        assert nncp_values.difference(TEXT, "111.43.2", SEGMENTS, "values.yaml") is None

    @pytest.mark.parametrize(
        ("cluster_seg", "segments"),
        [
            ("111.43.2.0", SEGMENTS), ("111.43", SEGMENTS), ("111.43.256", SEGMENTS), ('1.1.1"\nevil: "x', SEGMENTS),
            ("111.43.2", []),
            ("111.43.2", [NncpSegment(id=0, ip="1.1.1")]), ("111.43.2", [NncpSegment(id=4095, ip="1.1.1")]),
            ("111.43.2", [NncpSegment(id=347, ip="1.1.1.0/24")]), ("111.43.2", [NncpSegment(id=347, ip="1.1.1\n")]),
            ("111.43.2", [NncpSegment(id=347, ip="1.1.1"), NncpSegment(id=347, ip="2.1.1")]),
        ],
    )
    def test_values_that_are_not_three_octets_and_vlans_are_never_written(self, cluster_seg, segments):
        assert nncp_values.values_problem(cluster_seg, segments) is not None

    def test_the_real_values_pass(self):
        assert nncp_values.values_problem("111.43.2", SEGMENTS) is None


class TestComparingAnExistingFile:
    @pytest.mark.parametrize(
        "text",
        [
            TEXT,
            TEXT.replace('"', ""),  # unquoted: the same values
            "# kept by hand\n" + TEXT + "extra:\n  mtu: 9000\n",  # other keys and comments are the file's own
            'segments:\n  - {ip: "1.1.1", id: 347, note: a}\n  - {id: 348, ip: "2.1.1"}\n'
            '  - {id: 349, ip: "3.1.1"}\n  - {id: 350, ip: "4.1.1"}\ncluster_seg: "111.43.2"\n',
        ],
    )
    def test_a_file_recording_these_values_is_the_same(self, text):
        assert nncp_values.difference(text, "111.43.2", SEGMENTS, "values.yaml") is None

    @pytest.mark.parametrize(
        ("text", "why"),
        [
            (TEXT.replace("111.43.2", "111.43.3"), "its cluster_seg is '111.43.3'"),
            (TEXT.replace("id: 348", "id: 999"), "its segments are"),
            (TEXT.replace('ip: "3.1.1"', 'ip: "3.1.9"'), "its segments are"),
            (TEXT.replace('  - id: 350\n    ip: "4.1.1"\n', ""), "its segments are"),  # one missing
            (TEXT + '  - id: 351\n    ip: "5.1.1"\n', "its segments are"),  # one more
            ('cluster_seg: "111.43.2"\nsegments:\n  - id: 348\n    ip: "2.1.1"\n  - id: 347\n    ip: "1.1.1"\n'
             '  - id: 349\n    ip: "3.1.1"\n  - id: 350\n    ip: "4.1.1"\n', "its segments are"),  # another order
            (TEXT.replace("id: 347", 'id: "347"'), "its segments are"),  # a string is not the VLAN
            ('cluster_seg: "111.43.2"\nsegments: none\n', "is not a list"),
            ('cluster_seg: "111.43.2"\nsegments:\n  - 347\n', "not an id/ip pair"),
            ('cluster_seg: "111.43.2"\n', "is not a list"),
            ("segments: []\n", "its cluster_seg is None"),
            ("", "not one YAML mapping"),
            ("- a\n", "not one YAML mapping"),
            ("cluster_seg: [unclosed\n", "not one YAML mapping"),
            (TEXT + 'cluster_seg: "111.43.2"\n', "writes `cluster_seg` twice"),
            (TEXT.replace('    ip: "1.1.1"\n', '    ip: "1.1.1"\n    id: 347\n'), "writes `id` twice"),
        ],
    )
    def test_anything_else_is_a_difference_that_says_which(self, text, why):
        reason = nncp_values.difference(text, "111.43.2", SEGMENTS, "values.yaml")
        assert reason is not None and why in reason

    def test_a_huge_value_is_cut_in_the_reason(self):
        reason = nncp_values.difference('cluster_seg: "' + "9" * 5000 + '"\nsegments: []\n', "111.43.2", SEGMENTS, "values.yaml")
        assert reason is not None and len(reason) < 300


class TestInspecting:
    async def test_a_registered_hosted_cluster(self, tmp_path):
        origin = _registered(tmp_path)
        target = await _inspect(origin)
        assert (target.branch, target.revision) == ("main", _head(origin))
        assert (target.registering_folder, target.values_path) == (CLUSTER_FOLDER, HOSTED_VALUES)
        assert target.values_exists is False and target.deploy_config is None
        assert target.deploy_config_candidates[0] == "operators/nncp-pf/nncp-pf.yaml"

    async def test_an_mce_is_registered_by_its_own_folder_without_in_cluster(self, tmp_path):
        origin = _registered(tmp_path)
        target = await _inspect(origin, MCE)
        assert (target.registering_folder, target.values_path) == (MCE_FOLDER, MCE_VALUES)

    async def test_a_cluster_without_its_folder_is_refused(self, tmp_path):
        origin = _bare(tmp_path, {f"{MCE_FOLDER}/in-cluster/.gitkeep": ""})
        with pytest.raises(NncpClusterFolderMissingError, match=f"has no {CLUSTER_FOLDER} on its default branch 'main'"):
            await _inspect(origin)
        assert (await _inspect(origin, MCE)).registering_folder == MCE_FOLDER

    async def test_an_mce_without_its_folder_is_refused(self, tmp_path):
        origin = _bare(tmp_path, {"sites/site1/prod/mces/ocp4-prod-mce-site1-b/in-cluster/.gitkeep": ""})
        with pytest.raises(NncpClusterFolderMissingError, match="the MCE's own folder"):
            await _inspect(origin, MCE)

    async def test_a_file_where_the_folder_should_be_is_not_a_registration(self, tmp_path):
        origin = _bare(tmp_path, {CLUSTER_FOLDER: "a file\n"})
        with pytest.raises(NncpClusterFolderMissingError):
            await _inspect(origin)

    async def test_the_values_file_and_the_first_deploy_config_are_reported(self, tmp_path):
        origin = _registered(tmp_path, {
            HOSTED_VALUES: TEXT,
            "defaults/hosted-clusters/nncp-pf/nncp-pf.yaml": "repoURL: x\n",
            f"{CLUSTER_FOLDER}/nncp-pf/nncp-pf.yaml": "repoURL: y\n",
        })
        target = await _inspect(origin)
        assert target.values_exists is True
        assert target.deploy_config == "defaults/hosted-clusters/nncp-pf/nncp-pf.yaml"

    async def test_the_default_branch_is_whatever_the_remote_says(self, tmp_path):
        origin = _registered(tmp_path, branch="master")
        assert (await _inspect(origin)).branch == "master"

    async def test_a_moved_branch_is_read_at_its_new_head(self, tmp_path):
        origin = _bare(tmp_path, {"README.md": "x\n"})
        with pytest.raises(NncpClusterFolderMissingError):
            await _inspect(origin)
        seed = tmp_path / "redbull.git-seed"
        (seed / CLUSTER_FOLDER).mkdir(parents=True)
        (seed / CLUSTER_FOLDER / ".gitkeep").write_text("")
        _git("add", "-A", cwd=seed)
        _git("-c", "user.name=s", "-c", "user.email=s@t", "commit", "-q", "-m", "register", cwd=seed)
        _git("push", "-q", "origin", "HEAD:main", cwd=seed)
        assert (await _inspect(origin)).revision == _head(origin)

    async def test_an_unreachable_repo_stays_retryable(self, tmp_path):
        with pytest.raises(ValuesRepoGitError):
            await _inspect(tmp_path / "missing.git")

    async def test_bad_parts_are_refused_before_any_git_call(self, tmp_path):
        with pytest.raises(Day2PathInvalidError):
            await _inspect(tmp_path / "never-asked.git", {**HOSTED, "cluster_folder": "../.."})


class TestPublishing:
    async def test_it_writes_the_file_on_the_default_branch(self, tmp_path):
        origin = _registered(tmp_path)
        publication = await _publish(origin)
        assert (publication.path, publication.branch, publication.changed) == (HOSTED_VALUES, "main", True)
        assert publication.commit_sha == _head(origin)
        assert _show(origin, HOSTED_VALUES) == TEXT
        log = _git("log", "-1", "--format=%s|%an|%ae", "main", cwd=origin).strip()
        assert log == (
            "chore: nncp-pf storage networks of prod-herzi-site1 on pflex-site1-a [allocate-pflex-segment-workflow]"
            "|allocate-pflex-segment-workflow|allocate-pflex-segment-workflow@redbull.local"
        )
        assert _committed(origin) == sorted([HOSTED_VALUES, HOSTED_NMSTATE]), "nncp-pf and nmstate, in one commit"
        assert publication.nmstate_path == HOSTED_NMSTATE

    async def test_an_mces_file_goes_in_its_in_cluster_folder_which_the_write_creates(self, tmp_path):
        origin = _registered(tmp_path)
        publication = await _publish(origin, _request(MCE, cluster="prod-mce-site1-a"))
        assert publication.path == MCE_VALUES and _show(origin, MCE_VALUES) == TEXT

    async def test_a_master_default_branch_is_used_as_found(self, tmp_path):
        origin = _registered(tmp_path, branch="master")
        publication = await _publish(origin)
        assert publication.branch == "master" and _show(origin, HOSTED_VALUES, "master") == TEXT

    async def test_a_second_run_pushes_nothing(self, tmp_path):
        origin = _registered(tmp_path)
        first = await _publish(origin)
        second = await _publish(origin)
        assert (second.changed, second.commit_sha, second.path) == (False, None, HOSTED_VALUES)
        assert _head(origin) == first.commit_sha

    async def test_a_file_a_person_extended_still_counts_and_is_left_alone(self, tmp_path):
        kept = "# tuned by hand\n" + TEXT + "mtu: 9000\n"
        origin = _registered(tmp_path, {HOSTED_VALUES: kept, HOSTED_NMSTATE: ""})
        before = _head(origin)
        publication = await _publish(origin)
        assert publication.changed is False and _head(origin) == before
        assert _show(origin, HOSTED_VALUES) == kept

    @pytest.mark.parametrize(
        "existing",
        [TEXT.replace("111.43.2", "111.43.9"), TEXT.replace("id: 350", "id: 351"), "not: [valid\n", "", "- a\n"],
    )
    async def test_a_file_recording_anything_else_is_a_conflict_and_is_never_overwritten(self, tmp_path, existing):
        origin = _registered(tmp_path, {HOSTED_VALUES: existing})
        before = _head(origin)
        with pytest.raises(NncpValuesConflictError, match="Nothing was pushed"):
            await _publish(origin)
        assert _head(origin) == before and _show(origin, HOSTED_VALUES) == existing

    async def test_a_folder_named_values_yaml_is_a_conflict(self, tmp_path):
        origin = _registered(tmp_path, {f"{HOSTED_VALUES}/x.txt": "x\n"})
        with pytest.raises(NncpValuesConflictError):
            await _publish(origin)

    async def test_a_cluster_no_longer_registered_is_refused_in_the_clone_and_nothing_is_created(self, tmp_path):
        origin = _bare(tmp_path, {"README.md": "x\n"})
        before = _head(origin)
        with pytest.raises(NncpClusterFolderMissingError):
            await _publish(origin)
        assert _head(origin) == before
        assert not [path for path in _git("ls-tree", "-r", "--name-only", "main", cwd=origin).split() if "nncp-pf" in path]

    async def test_nothing_is_written_through_a_symbolic_link(self, tmp_path):
        outside = tmp_path / "outside"
        outside.mkdir()
        origin = _registered(tmp_path)
        seed = tmp_path / "redbull.git-seed"
        os.symlink(outside, seed / CLUSTER_FOLDER / "nncp-pf")
        _git("add", "-A", cwd=seed)
        _git("-c", "user.name=s", "-c", "user.email=s@t", "commit", "-q", "-m", "a link", cwd=seed)
        _git("push", "-q", "origin", "HEAD:main", cwd=seed)
        with pytest.raises(NncpValuesConflictError, match="is a symbolic link"):
            await _publish(origin)
        assert list(outside.iterdir()) == []

    async def test_a_linked_cluster_folder_is_not_a_registration(self, tmp_path):
        origin = _bare(tmp_path, {"elsewhere/.gitkeep": ""})
        seed = tmp_path / "redbull.git-seed"
        (seed / MCE_FOLDER).mkdir(parents=True)
        os.symlink(seed / "elsewhere", seed / CLUSTER_FOLDER)
        _git("add", "-A", cwd=seed)
        _git("-c", "user.name=s", "-c", "user.email=s@t", "commit", "-q", "-m", "a link", cwd=seed)
        _git("push", "-q", "origin", "HEAD:main", cwd=seed)
        with pytest.raises(NncpClusterFolderMissingError):
            await _publish(origin)
        with pytest.raises(NncpClusterFolderMissingError):
            await _inspect(origin)

    async def test_values_of_another_shape_are_refused_before_any_git_call(self, tmp_path):
        with pytest.raises(NncpValuesInvalidError, match="cluster_seg"):
            await _publish(tmp_path / "never-asked.git", _request(cluster_seg="111.43.2.0/24"))
        with pytest.raises(Day2PathInvalidError):
            await _publish(tmp_path / "never-asked.git", _request({**HOSTED, "site": ".."}))

    async def test_a_push_rejected_because_the_branch_moved_is_retryable_and_the_retry_converges(self, tmp_path, monkeypatch):
        origin = _registered(tmp_path)
        real = git_repo.commit_and_push
        raced = []

        async def racing(*args, **kwargs):
            if not raced:
                raced.append(True)
                other = tmp_path / "other"
                _git("clone", "-q", str(origin), str(other), cwd=tmp_path)
                (other / "README.md").write_text("changed by someone else\n")
                _git("add", "-A", cwd=other)
                _git("-c", "user.name=o", "-c", "user.email=o@t", "commit", "-q", "-m", "concurrent", cwd=other)
                _git("push", "-q", "origin", "main", cwd=other)
            return await real(*args, **kwargs)

        monkeypatch.setattr(git_repo, "commit_and_push", racing)
        with pytest.raises(ValuesRepoGitError, match="push"):
            await _publish(origin)
        publication = await _publish(origin)
        assert publication.changed and _show(origin, HOSTED_VALUES) == TEXT and _show(origin, HOSTED_NMSTATE) == ""
        assert _git("log", "--format=%s", "-2", "main", cwd=origin).splitlines()[1] == "concurrent"

    async def test_a_push_that_landed_before_its_answer_was_lost_is_met_as_already_so(self, tmp_path, monkeypatch):
        origin = _registered(tmp_path)
        real = git_repo.commit_and_push

        async def lands_then_fails(*args, **kwargs):
            await real(*args, **kwargs)
            raise ValuesRepoGitError("the connection dropped after the push")

        monkeypatch.setattr(git_repo, "commit_and_push", lands_then_fails)
        with pytest.raises(ValuesRepoGitError):
            await _publish(origin)
        monkeypatch.setattr(git_repo, "commit_and_push", real)
        landed = _head(origin)
        retry = await _publish(origin)
        assert (retry.changed, retry.commit_sha) == (False, None) and _head(origin) == landed

    async def test_an_unreachable_repo_stays_retryable(self, tmp_path):
        with pytest.raises(ValuesRepoGitError):
            await _publish(tmp_path / "missing.git")

    async def test_the_token_is_never_in_an_error(self, tmp_path):
        with pytest.raises(ValuesRepoGitError) as unreachable:
            await _publish(tmp_path / "missing.git", token=TOKEN)
        origin = _registered(tmp_path, {HOSTED_VALUES: "cluster_seg: other\n"})
        with pytest.raises(NncpValuesConflictError) as conflict:
            await _publish(origin, token=TOKEN)
        missing = _bare(tmp_path, {"README.md": "x\n"}, name="empty.git")
        with pytest.raises(NncpClusterFolderMissingError) as folder:
            await _publish(missing, token=TOKEN)
        for excinfo in (unreachable, conflict, folder):
            assert TOKEN not in str(excinfo.value)


def _files(origin: Path) -> list[str]:
    return _git("ls-tree", "-r", "--name-only", "main", cwd=origin).split()


def _committed(origin: Path) -> list[str]:
    return sorted(_git("show", "--name-only", "--format=", "main", cwd=origin).split())


class TestNmstate:
    """A HOSTED cluster gets an empty nmstate/values.yaml beside nncp-pf's whenever it is
    missing, on every run, however the Segments Manager stood. The operator, 2026-12-07."""

    async def test_a_new_hosted_cluster_gets_both_files_in_one_commit(self, tmp_path):
        origin = _registered(tmp_path)
        publication = await _publish(origin, _request())
        assert (publication.changed, publication.nmstate_path) == (True, HOSTED_NMSTATE)
        assert publication.commit_sha == _head(origin)
        assert _committed(origin) == sorted([HOSTED_VALUES, HOSTED_NMSTATE])
        assert _show(origin, HOSTED_NMSTATE) == "" and _show(origin, HOSTED_VALUES) == TEXT

    async def test_nncp_pf_already_recording_it_still_gets_the_missing_nmstate_alone(self, tmp_path):
        # A re-run of a cluster published before nmstate, or whose earlier run stopped half-way.
        origin = _registered(tmp_path, {HOSTED_VALUES: TEXT})
        publication = await _publish(origin, _request())
        assert (publication.changed, publication.nmstate_path) == (True, HOSTED_NMSTATE)
        assert _committed(origin) == [HOSTED_NMSTATE]
        log = _git("log", "-1", "--format=%s", "main", cwd=origin).strip()
        assert log == "chore: nmstate values of prod-herzi-site1 on pflex-site1-a [allocate-pflex-segment-workflow]"

    async def test_both_already_there_pushes_nothing(self, tmp_path):
        origin = _registered(tmp_path, {HOSTED_VALUES: TEXT, HOSTED_NMSTATE: ""})
        before = _head(origin)
        publication = await _publish(origin, _request())
        assert (publication.changed, publication.commit_sha, publication.nmstate_path) == (False, None, None)
        assert _head(origin) == before

    async def test_an_mce_never_gets_one(self, tmp_path):
        # The redbull sig deploys nmstate to every MCE from defaults/mces.
        origin = _registered(tmp_path, {f"{MCE_NMSTATE}/x.txt": "x\n"})
        publication = await _publish(origin, _request(MCE, cluster="prod-mce-site1-a"))
        assert (publication.changed, publication.nmstate_path) == (True, None)
        assert _committed(origin) == [MCE_VALUES]

    async def test_a_file_already_there_is_left_alone_and_not_in_the_commit(self, tmp_path):
        kept = "# someone's\nfoo: bar\n"
        origin = _registered(tmp_path, {HOSTED_NMSTATE: kept})
        publication = await _publish(origin, _request())
        assert (publication.changed, publication.nmstate_path) == (True, None)
        assert _show(origin, HOSTED_NMSTATE) == kept and _committed(origin) == [HOSTED_VALUES]

    async def test_a_folder_there_is_a_conflict_and_nothing_is_pushed(self, tmp_path):
        origin = _registered(tmp_path, {f"{HOSTED_NMSTATE}/x.txt": "x\n"})
        before = _head(origin)
        with pytest.raises(NncpValuesConflictError, match="Nothing was pushed"):
            await _publish(origin, _request())
        assert _head(origin) == before and HOSTED_VALUES not in _files(origin)

    async def test_nothing_is_written_through_a_link_there(self, tmp_path):
        outside = tmp_path / "outside"
        outside.mkdir()
        origin = _registered(tmp_path)
        seed = tmp_path / "redbull.git-seed"
        os.symlink(outside, seed / CLUSTER_FOLDER / "nmstate")
        _git("add", "-A", cwd=seed)
        _git("-c", "user.name=s", "-c", "user.email=s@t", "commit", "-q", "-m", "a link", cwd=seed)
        _git("push", "-q", "origin", "HEAD:main", cwd=seed)
        before = _head(origin)
        with pytest.raises(NncpValuesConflictError, match="is a symbolic link"):
            await _publish(origin, _request())
        assert list(outside.iterdir()) == [] and _head(origin) == before

    async def test_an_nncp_pf_conflict_writes_no_nmstate_either(self, tmp_path):
        origin = _registered(tmp_path, {HOSTED_VALUES: "cluster_seg: other\n"})
        with pytest.raises(NncpValuesConflictError):
            await _publish(origin, _request())
        assert HOSTED_NMSTATE not in _files(origin)

    async def test_a_push_that_landed_before_its_answer_was_lost_is_met_as_already_so(self, tmp_path, monkeypatch):
        origin = _registered(tmp_path)
        real = git_repo.commit_and_push

        async def lands_then_fails(*args, **kwargs):
            await real(*args, **kwargs)
            raise ValuesRepoGitError("the connection dropped after the push")

        monkeypatch.setattr(git_repo, "commit_and_push", lands_then_fails)
        with pytest.raises(ValuesRepoGitError):
            await _publish(origin, _request())
        monkeypatch.setattr(git_repo, "commit_and_push", real)
        landed = _head(origin)
        retry = await _publish(origin, _request())
        assert (retry.changed, retry.commit_sha) == (False, None) and _head(origin) == landed
