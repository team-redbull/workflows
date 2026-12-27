"""release-pflex-segment's git side against REAL local bare repos — fully offline.

Two bare repos stand in for the sigs' GitLab projects.

The block sig (csi_folder.inspect_removal): its `main` still holds the
cluster's csi folder — the merge request is not merged yet — and a feature
branch deletes it. Pinned: the WHOLE folder must be gone from the branch
(csi.yaml deleted alone is refused, naming what is left), a link counts as
"still there", the array csi.yaml on main names is read for the cross-check,
and main without a csi.yaml (after the merge) is a normal answer.

The redbull sig (nncp_values.remove): nncp-pf and a hosted cluster's nmstate
are deleted WHOLE, in one commit, whatever they hold; nothing else of the
cluster's folder is touched; an MCE's nmstate (`defaults/mces/`) never is; a
second run pushes nothing; a link refuses the run before anything is deleted;
a raced push is retryable and converges; the token is in no error.
"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

from activities import git_repo
from activities.cluster_lifecycle import csi_folder, nncp_values
from shared.exceptions import (
    CsiFolderStillPresentError,
    CsiStorageNameError,
    Day2PathInvalidError,
    NncpValuesConflictError,
    ValuesBranchNotFoundError,
    ValuesRepoGitError,
)
from shared.models.segment_lifecycle import CsiRemovalRequest, NncpRemovalRequest

BRANCH = "remove-csi-herzi"
HOSTED = {"site": "site1", "env": "prod", "kind": "hosted", "mce": "ocp4-prod-mce-site1-a",
          "cluster_folder": "ocp4-prod-herzi-site1"}
MCE = {"site": "site1", "env": "prod", "kind": "mce", "mce": "ocp4-prod-mce-site1-a", "cluster_folder": None}
MCE_FOLDER = "sites/site1/prod/mces/ocp4-prod-mce-site1-a"
CLUSTER_FOLDER = f"{MCE_FOLDER}/ocp4-prod-herzi-site1"
IN_CLUSTER = f"{MCE_FOLDER}/in-cluster"
HOSTED_CSI = f"{CLUSTER_FOLDER}/csi/csi.yaml"
MCE_CSI = f"{IN_CLUSTER}/csi/csi.yaml"
CSI_YAML = "# block's csi operator\nextraValuesFile: pflex_cluster_values/values-pflex-site1-a.yaml\n"
VALUES = 'cluster_seg: "111.43.2"\nsegments:\n  - id: 347\n    ip: "10.1.2"\n'
TOKEN = "glpat-not-a-real-token"


def _git(*args: str, cwd: Path) -> str:
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout


def _commit(work: Path, message: str) -> None:
    _git("add", "-A", cwd=work)
    _git("-c", "user.name=seed", "-c", "user.email=seed@test", "commit", "-q", "--allow-empty", "-m", message, cwd=work)


def _write(work: Path, files: dict[str, str]) -> None:
    for relative, content in files.items():
        (work / relative).parent.mkdir(parents=True, exist_ok=True)
        (work / relative).write_text(content)


def _bare(root: Path, name: str, files: dict[str, str]) -> tuple[Path, Path]:
    """A bare repo whose `main` holds `files`, and a work tree of it."""
    bare = root / f"{name}.git"
    _git("init", "-q", "--bare", "--initial-branch=main", str(bare), cwd=root)
    work = root / f"{name}-work"
    _git("clone", "-q", str(bare), str(work), cwd=root)
    _write(work, {"README.md": f"{name} sig\n", **files})
    _commit(work, "seed")
    _git("push", "-q", "origin", "HEAD:main", cwd=work)
    return bare, work


def _branch(work: Path, *, delete: list[str] = (), add: dict[str, str] | None = None, branch: str = BRANCH) -> None:
    """Push `branch` from main with `delete` removed (files or folders) and `add` written."""
    _git("checkout", "-q", "-B", branch, "origin/main", cwd=work)
    for relative in delete:
        _git("rm", "-r", "-q", "--", relative, cwd=work)
    _write(work, add or {})
    _commit(work, "the branch")
    _git("push", "-q", "-f", "origin", f"HEAD:{branch}", cwd=work)
    _git("checkout", "-q", "main", cwd=work)


def _files(bare: Path, branch: str = "main") -> list[str]:
    return sorted(_git("ls-tree", "-r", "--name-only", branch, cwd=bare).split())


def _head(bare: Path, branch: str = "main") -> str:
    return _git("rev-parse", branch, cwd=bare).strip()


async def _inspect(origin: Path, parts: dict = HOSTED, branch: str = BRANCH, token: str = ""):
    return await csi_folder.inspect_removal(
        repo_url=str(origin), token=token, request=CsiRemovalRequest(**parts, branch=branch),
    )


async def _remove(origin: Path, parts: dict = HOSTED, token: str = "", **changes):
    fields = {"cluster": "prod-herzi-site1", "storage_name": "pflex-site1-a", **changes}
    return await nncp_values.remove(repo_url=str(origin), token=token, request=NncpRemovalRequest(**parts, **fields))


# --- the block sig ---------------------------------------------------------------------------


class TestTheCsiFolderMustBeGoneFromTheBranch:
    async def test_a_branch_that_deleted_the_whole_folder_passes_and_main_names_the_array(self, tmp_path):
        bare, work = _bare(tmp_path, "block", {HOSTED_CSI: CSI_YAML})
        _branch(work, delete=[f"{CLUSTER_FOLDER}/csi"])

        removal = await _inspect(bare)

        assert removal.path == f"{CLUSTER_FOLDER}/csi"
        assert (removal.branch, removal.revision) == (BRANCH, _head(bare, BRANCH))
        assert (removal.default_branch, removal.default_revision) == ("main", _head(bare))
        assert removal.csi_file == HOSTED_CSI
        assert removal.storage_name == "pflex-site1-a"
        assert removal.extra_values_file == "pflex_cluster_values/values-pflex-site1-a.yaml"

    async def test_an_mces_in_cluster_folder_is_read_the_same_way(self, tmp_path):
        bare, work = _bare(tmp_path, "block", {MCE_CSI: CSI_YAML})
        _branch(work, delete=[f"{IN_CLUSTER}/csi"])
        removal = await _inspect(bare, MCE)
        assert (removal.path, removal.storage_name) == (f"{IN_CLUSTER}/csi", "pflex-site1-a")

    async def test_csi_yaml_deleted_alone_is_refused_naming_what_is_left(self, tmp_path):
        bare, work = _bare(tmp_path, "block", {HOSTED_CSI: CSI_YAML, f"{CLUSTER_FOLDER}/csi/values.yaml": "a: 1\n"})
        _branch(work, delete=[HOSTED_CSI])

        with pytest.raises(CsiFolderStillPresentError) as caught:
            await _inspect(bare)
        message = str(caught.value)
        assert f"{CLUSTER_FOLDER}/csi/values.yaml" in message and "WHOLE" in message
        assert "Nothing was deleted or released" in message

    async def test_a_branch_that_kept_the_folder_is_refused(self, tmp_path):
        bare, work = _bare(tmp_path, "block", {HOSTED_CSI: CSI_YAML})
        _branch(work, add={"README.md": "unrelated\n"})
        with pytest.raises(CsiFolderStillPresentError, match="csi.yaml"):
            await _inspect(bare)

    async def test_a_symbolic_link_at_the_folder_counts_as_still_there_and_is_never_followed(self, tmp_path):
        bare, work = _bare(tmp_path, "block", {HOSTED_CSI: CSI_YAML})
        _git("checkout", "-q", "-B", BRANCH, "origin/main", cwd=work)
        _git("rm", "-r", "-q", "--", f"{CLUSTER_FOLDER}/csi", cwd=work)
        (work / CLUSTER_FOLDER).mkdir(parents=True, exist_ok=True)  # git rm took the emptied folder too
        os.symlink("/etc", work / CLUSTER_FOLDER / "csi")
        _commit(work, "a link")
        _git("push", "-q", "-f", "origin", f"HEAD:{BRANCH}", cwd=work)

        with pytest.raises(CsiFolderStillPresentError, match="symbolic link") as caught:
            await _inspect(bare)
        assert "passwd" not in str(caught.value)

    async def test_main_without_a_csi_yaml_is_a_normal_answer(self, tmp_path):
        """After the merge (a re-run by hand with branch=main) the file is gone everywhere."""
        bare, _ = _bare(tmp_path, "block", {f"{CLUSTER_FOLDER}/.gitkeep": ""})
        removal = await _inspect(bare, branch="main")
        assert (removal.storage_name, removal.extra_values_file) == (None, None)

    @pytest.mark.parametrize(
        "text",
        ["extraValuesFile: not-a-values-file.txt\n", "- a list\n", "name: no extraValuesFile\n",
         "extraValuesFile: values-a.yaml\nextraValuesFile: values-b.yaml\n"],
        ids=["bad file name", "not a mapping", "no key", "key twice"],
    )
    async def test_a_csi_yaml_on_main_that_names_no_array_fails_rather_than_skip_the_check(self, tmp_path, text):
        bare, work = _bare(tmp_path, "block", {HOSTED_CSI: text})
        _branch(work, delete=[f"{CLUSTER_FOLDER}/csi"])
        with pytest.raises(CsiStorageNameError, match="default branch main"):
            await _inspect(bare)

    async def test_a_link_at_main_s_csi_yaml_fails_and_is_never_followed(self, tmp_path):
        bare, work = _bare(tmp_path, "block", {f"{CLUSTER_FOLDER}/.gitkeep": ""})
        (work / CLUSTER_FOLDER / "csi").mkdir()
        os.symlink("/etc/passwd", work / HOSTED_CSI)
        _commit(work, "a link")
        _git("push", "-q", "origin", "HEAD:main", cwd=work)
        _branch(work, delete=[f"{CLUSTER_FOLDER}/csi"])
        with pytest.raises(CsiStorageNameError, match="symbolic link") as caught:
            await _inspect(bare)
        assert "root:" not in str(caught.value)

    async def test_a_branch_that_does_not_exist_is_the_callers_mistake(self, tmp_path):
        bare, _ = _bare(tmp_path, "block", {HOSTED_CSI: CSI_YAML})
        with pytest.raises(ValuesBranchNotFoundError, match="no-such-branch"):
            await _inspect(bare, branch="no-such-branch")

    async def test_parts_that_name_no_folder_are_refused_before_any_git_call(self, tmp_path):
        with pytest.raises(Day2PathInvalidError):
            await _inspect(tmp_path / "nowhere.git", {**HOSTED, "cluster_folder": "../etc"})
        with pytest.raises(Day2PathInvalidError):
            await _inspect(tmp_path / "nowhere.git", branch="-x")

    async def test_the_token_is_in_no_error(self):
        with pytest.raises(ValuesRepoGitError) as caught:
            await csi_folder.inspect_removal(
                repo_url="https://gitlab.invalid/redbull/block.git", token=TOKEN,
                request=CsiRemovalRequest(**HOSTED, branch=BRANCH),
            )
        assert TOKEN not in str(caught.value)


# --- the redbull sig -------------------------------------------------------------------------

_HOSTED_FILES = {
    f"{CLUSTER_FOLDER}/.gitkeep": "",
    f"{CLUSTER_FOLDER}/nncp-pf/values.yaml": VALUES,
    f"{CLUSTER_FOLDER}/nmstate/values.yaml": "",
    f"{CLUSTER_FOLDER}/other-op/values.yaml": "kept: true\n",
    f"{MCE_FOLDER}/.gitkeep": "",
    "defaults/mces/nmstate/values.yaml": "",
}


class TestTheFoldersAreDeletedWhole:
    async def test_a_hosted_cluster_loses_nncp_pf_and_nmstate_in_one_commit_and_nothing_else(self, tmp_path):
        bare, _ = _bare(tmp_path, "redbull", _HOSTED_FILES)
        before = _head(bare)

        removal = await _remove(bare)

        assert removal.changed and removal.commit_sha == _head(bare)
        assert _git("rev-parse", f"{removal.commit_sha}^", cwd=bare).strip() == before  # ONE commit
        assert removal.folders == [f"{CLUSTER_FOLDER}/nncp-pf", f"{CLUSTER_FOLDER}/nmstate"]
        assert removal.removed == [f"{CLUSTER_FOLDER}/nmstate/values.yaml", f"{CLUSTER_FOLDER}/nncp-pf/values.yaml"]
        assert _files(bare) == sorted([
            "README.md", f"{CLUSTER_FOLDER}/.gitkeep", f"{CLUSTER_FOLDER}/other-op/values.yaml",
            f"{MCE_FOLDER}/.gitkeep", "defaults/mces/nmstate/values.yaml",
        ])
        assert not removal.cluster_folder_emptied
        log = _git("log", "-1", "--format=%an <%ae>%n%s", cwd=bare)
        assert log.splitlines() == [
            "release-pflex-segment-workflow <release-pflex-segment-workflow@redbull.local>",
            "chore: remove nncp-pf and nmstate of prod-herzi-site1 on pflex-site1-a [release-pflex-segment-workflow]",
        ]

    async def test_whatever_the_folders_hold_goes_and_is_listed(self, tmp_path):
        """The operator: delete the folders whatever they hold — hand-written files included."""
        bare, _ = _bare(tmp_path, "redbull", {
            **_HOSTED_FILES,
            f"{CLUSTER_FOLDER}/nncp-pf/nncp-pf.yaml": "# registration marker\n",
            f"{CLUSTER_FOLDER}/nncp-pf/sub/notes.md": "by hand\n",
            f"{CLUSTER_FOLDER}/nmstate/values.yaml": "operatorGroup:\n  name: x\n",
        })
        removal = await _remove(bare)
        assert removal.removed == sorted([
            f"{CLUSTER_FOLDER}/nmstate/values.yaml", f"{CLUSTER_FOLDER}/nncp-pf/nncp-pf.yaml",
            f"{CLUSTER_FOLDER}/nncp-pf/sub/notes.md", f"{CLUSTER_FOLDER}/nncp-pf/values.yaml",
        ])
        assert not [path for path in _files(bare) if "/nncp-pf/" in path or f"{CLUSTER_FOLDER}/nmstate/" in path]

    async def test_an_mce_loses_nncp_pf_only_and_its_nmstate_defaults_stay(self, tmp_path):
        bare, _ = _bare(tmp_path, "redbull", {
            f"{IN_CLUSTER}/nncp-pf/values.yaml": VALUES,
            f"{IN_CLUSTER}/nmstate/values.yaml": "by hand\n",
            "defaults/mces/nmstate/values.yaml": "",
        })
        removal = await _remove(bare, MCE, cluster="prod-mce-site1-a")
        assert removal.folders == [f"{IN_CLUSTER}/nncp-pf"]
        assert removal.removed == [f"{IN_CLUSTER}/nncp-pf/values.yaml"]
        assert f"{IN_CLUSTER}/nmstate/values.yaml" in _files(bare)
        assert "defaults/mces/nmstate/values.yaml" in _files(bare)
        assert not removal.cluster_folder_emptied

    async def test_an_mce_folder_left_empty_is_reported_too(self, tmp_path):
        """An MCE is registered by its MCE folder: with only in-cluster/nncp-pf in it, git drops it."""
        bare, _ = _bare(tmp_path, "redbull", {f"{IN_CLUSTER}/nncp-pf/values.yaml": VALUES})
        removal = await _remove(bare, MCE, cluster="prod-mce-site1-a")
        assert removal.cluster_folder_emptied
        assert not [path for path in _files(bare) if path.startswith(MCE_FOLDER)]

    async def test_a_second_run_pushes_nothing(self, tmp_path):
        bare, _ = _bare(tmp_path, "redbull", _HOSTED_FILES)
        await _remove(bare)
        head = _head(bare)
        again = await _remove(bare)
        assert (again.changed, again.commit_sha, again.removed) == (False, None, [])
        assert _head(bare) == head

    async def test_one_folder_already_gone_removes_the_other_alone(self, tmp_path):
        files = {k: v for k, v in _HOSTED_FILES.items() if "/nncp-pf/" not in k}
        bare, _ = _bare(tmp_path, "redbull", files)
        removal = await _remove(bare, storage_name=None)
        assert removal.removed == [f"{CLUSTER_FOLDER}/nmstate/values.yaml"]
        assert _git("log", "-1", "--format=%s", cwd=bare).strip() == (
            "chore: remove nmstate of prod-herzi-site1 [release-pflex-segment-workflow]"
        )

    async def test_a_cluster_folder_that_is_gone_is_already_released_in_git(self, tmp_path):
        bare, _ = _bare(tmp_path, "redbull", {f"{MCE_FOLDER}/.gitkeep": ""})
        head = _head(bare)
        removal = await _remove(bare)
        assert (removal.changed, removal.removed) == (False, [])
        assert _head(bare) == head

    async def test_a_cluster_folder_left_empty_is_reported(self, tmp_path):
        """git keeps no empty folder: with nothing else there the cluster is no longer registered."""
        bare, _ = _bare(tmp_path, "redbull", {
            f"{CLUSTER_FOLDER}/nncp-pf/values.yaml": VALUES, f"{CLUSTER_FOLDER}/nmstate/values.yaml": "",
        })
        removal = await _remove(bare)
        assert removal.cluster_folder_emptied
        assert not [path for path in _files(bare) if path.startswith(CLUSTER_FOLDER)]

    async def test_a_symbolic_link_on_either_path_refuses_before_anything_is_deleted(self, tmp_path):
        bare, work = _bare(tmp_path, "redbull", {f"{CLUSTER_FOLDER}/nncp-pf/values.yaml": VALUES})
        os.symlink("../../../../../../../defaults", work / CLUSTER_FOLDER / "nmstate")
        _commit(work, "a link")
        _git("push", "-q", "origin", "HEAD:main", cwd=work)
        head = _head(bare)

        with pytest.raises(NncpValuesConflictError, match="symbolic link"):
            await _remove(bare)
        assert _head(bare) == head
        assert f"{CLUSTER_FOLDER}/nncp-pf/values.yaml" in _files(bare)

    async def test_a_raced_push_is_retryable_and_the_retry_converges(self, tmp_path, monkeypatch):
        bare, work = _bare(tmp_path, "redbull", _HOSTED_FILES)
        real = git_repo.commit_and_push

        async def racing(clone_dir, **kwargs):
            # Someone pushes to main between our clone and our push.
            _git("pull", "-q", cwd=work)
            _write(work, {"README.md": "moved\n"})
            _commit(work, "someone else")
            _git("push", "-q", "origin", "HEAD:main", cwd=work)
            monkeypatch.setattr(git_repo, "commit_and_push", real)
            return await real(clone_dir, **kwargs)

        monkeypatch.setattr(git_repo, "commit_and_push", racing)
        with pytest.raises(ValuesRepoGitError):
            await _remove(bare)
        assert f"{CLUSTER_FOLDER}/nncp-pf/values.yaml" in _files(bare)

        retried = await _remove(bare)
        assert retried.changed
        assert not [path for path in _files(bare) if "/nncp-pf/" in path]

    async def test_a_retry_after_a_landed_push_finds_nothing_left(self, tmp_path):
        bare, _ = _bare(tmp_path, "redbull", _HOSTED_FILES)
        await _remove(bare)  # the answer was lost; Temporal retries
        assert (await _remove(bare)).changed is False

    async def test_the_token_is_in_no_error(self):
        with pytest.raises(ValuesRepoGitError) as caught:
            await nncp_values.remove(
                repo_url="https://gitlab.invalid/redbull/redbull.git", token=TOKEN,
                request=NncpRemovalRequest(**HOSTED, cluster="prod-herzi-site1"),
            )
        assert TOKEN not in str(caught.value)
