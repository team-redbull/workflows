"""csi_folder against REAL local bare repos — fully offline.

A bare repo stands in for the block sig's GitLab project. The csi folder is
pushed to a FEATURE branch (block's main cannot be pushed to), and the branch
is the caller's: so a missing branch, a missing file, a symbolic link and a
file that says nothing usable are each pinned to their own permanent error,
nothing of the branch's content is trusted, and nothing is cached.
"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

from activities import git_repo
from activities.cluster_lifecycle import csi_folder
from shared.exceptions import (
    CsiFileNotFoundError,
    CsiStorageNameError,
    Day2PathInvalidError,
    ValuesBranchNotFoundError,
    ValuesRepoGitError,
)
from shared.models.segment_lifecycle import CsiFolderRequest

BRANCH = "feature/add-csi-herzi"
HOSTED = {"site": "site1", "env": "prod", "kind": "hosted", "mce": "ocp4-prod-mce-site1-a",
          "cluster_folder": "ocp4-prod-herzi-site1"}
MCE = {"site": "site1", "env": "prod", "kind": "mce", "mce": "ocp4-prod-mce-site1-a", "cluster_folder": None}
HOSTED_CSI = "sites/site1/prod/mces/ocp4-prod-mce-site1-a/ocp4-prod-herzi-site1/csi/csi.yaml"
MCE_CSI = "sites/site1/prod/mces/ocp4-prod-mce-site1-a/in-cluster/csi/csi.yaml"
CSI_YAML = "repoURL: https://gitlab.example/block/csi.git\nextraValuesFile: pflex_cluster_values/values-pflex-site1-a.yaml\n"
TOKEN = "glpat-not-a-real-token"


def _git(*args: str, cwd: Path) -> str:
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout


def _commit(work: Path, message: str) -> None:
    _git("add", "-A", cwd=work)
    _git("-c", "user.name=seed", "-c", "user.email=seed@test", "commit", "-q", "-m", message, cwd=work)


def _block(root: Path, files: dict[str, str] | None = None, *, branch: str = BRANCH) -> tuple[Path, Path]:
    """A bare block sig with `main`, and `files` pushed to `branch`. Returns (the bare repo, a work tree on the branch)."""
    bare = root / "block.git"
    _git("init", "-q", "--bare", "--initial-branch=main", str(bare), cwd=root)
    work = root / "block-work"
    _git("clone", "-q", str(bare), str(work), cwd=root)
    (work / "README.md").write_text("block sig\n")
    _commit(work, "seed")
    _git("push", "-q", "origin", "HEAD:main", cwd=work)
    _git("checkout", "-q", "-b", branch, cwd=work)
    for relative, content in (files or {}).items():
        (work / relative).parent.mkdir(parents=True, exist_ok=True)
        (work / relative).write_text(content)
    if files:
        _commit(work, "add csi")
    _git("push", "-q", "origin", f"HEAD:{branch}", cwd=work)
    return bare, work


async def _read(origin: Path, parts: dict = HOSTED, branch: str = BRANCH, token: str = ""):
    return await csi_folder.read(repo_url=str(origin), token=token, request=CsiFolderRequest(**parts, branch=branch))


class TestTheStorageName:
    @pytest.mark.parametrize(
        ("value", "name"),
        [
            ("values-pflex-site1-a.yaml", "pflex-site1-a"),
            ("pflex_cluster_values/values-pflex-site1-a.yaml", "pflex-site1-a"),
            ("/envs/a/b/values-PFlex_01.yaml", "PFlex_01"),
            ("values-a.b.yaml", "a.b"),
            ("values-" + "a" * 100 + ".yaml", "a" * 100),
        ],
    )
    def test_it_is_the_file_name_between_values_and_yaml(self, value, name):
        assert csi_folder.storage_name_of(value) == name

    @pytest.mark.parametrize(
        "value",
        [
            "", "values.yaml", "values-.yaml", "values-a.yml", "value-a.yaml", "values-a.yaml/", "values-a b.yaml",
            "values--a.yaml", "values-a.yaml.bak", "Values-a.yaml", "values-" + "a" * 101 + ".yaml",
            "x" * 301, None, 7, ["values-a.yaml"], {"a": 1},
        ],
    )
    def test_anything_else_names_no_array(self, value):
        assert csi_folder.storage_name_of(value) is None

    @pytest.mark.parametrize(
        ("text", "why"),
        [
            ("- a\n- b\n", "not one YAML mapping"),
            ("", "not one YAML mapping"),
            ("a: [unclosed\n", "not one YAML mapping"),
            ("repoURL: x\n", "has no `extraValuesFile`"),
            ("extraValuesFile: values.yaml\n", "not a file named"),
            ("extraValuesFile: [values-a.yaml]\n", "not a file named"),
            ("extraValuesFile: values-a.yaml\nextraValuesFile: values-b.yaml\n", "twice"),
        ],
    )
    def test_a_file_that_names_no_array_says_which_way(self, text, why):
        with pytest.raises(CsiStorageNameError, match=why):
            csi_folder.parse(text, "csi.yaml")

    def test_the_yaml_parsers_own_words_never_enter_the_error(self):
        secret = "AKIA-looks-like-a-credential"
        with pytest.raises(CsiStorageNameError) as excinfo:
            csi_folder.parse(f"key: [{secret}\n  bad: : :\n", "csi.yaml")
        assert secret not in str(excinfo.value)
        assert str(excinfo.value) == "csi.yaml is not one YAML mapping, so it names no storage array"

    def test_a_long_value_is_cut_in_the_error(self):
        with pytest.raises(CsiStorageNameError) as excinfo:
            csi_folder.parse("extraValuesFile: " + "x" * 5000 + "\n", "csi.yaml")
        assert len(str(excinfo.value)) < 600


class TestReadingABranch:
    async def test_a_hosted_clusters_csi_folder_on_the_feature_branch(self, tmp_path):
        origin, _ = _block(tmp_path, {HOSTED_CSI: CSI_YAML})
        folder = await _read(origin)
        assert (folder.path, folder.branch) == (HOSTED_CSI, BRANCH)
        assert folder.extra_values_file == "pflex_cluster_values/values-pflex-site1-a.yaml"
        assert folder.storage_name == "pflex-site1-a"
        assert folder.revision == _git("rev-parse", BRANCH, cwd=origin).strip()

    async def test_an_mces_in_cluster_csi_folder(self, tmp_path):
        origin, _ = _block(tmp_path, {MCE_CSI: "extraValuesFile: values-pflex-mce.yaml\n"})
        folder = await _read(origin, MCE)
        assert (folder.path, folder.storage_name) == (MCE_CSI, "pflex-mce")

    async def test_main_is_not_read_when_the_branch_is_named(self, tmp_path):
        origin, _ = _block(tmp_path, {HOSTED_CSI: CSI_YAML})
        with pytest.raises(CsiFileNotFoundError):
            await _read(origin, branch="main")

    async def test_nothing_is_cached_between_two_reads_of_a_branch(self, tmp_path):
        origin, work = _block(tmp_path, {HOSTED_CSI: CSI_YAML})
        first = await _read(origin)
        (work / HOSTED_CSI).write_text("extraValuesFile: values-pflex-site1-b.yaml\n")
        _commit(work, "another array")
        _git("push", "-q", "origin", f"HEAD:{BRANCH}", cwd=work)
        second = await _read(origin)
        assert (first.storage_name, second.storage_name) == ("pflex-site1-a", "pflex-site1-b")
        assert first.revision != second.revision
        assert not any("block" in key[1] for key in git_repo._snapshots), "a feature branch must not be a snapshot"

    async def test_a_branch_that_does_not_exist_is_its_own_error(self, tmp_path):
        origin, _ = _block(tmp_path, {HOSTED_CSI: CSI_YAML})
        with pytest.raises(ValuesBranchNotFoundError, match="has no branch 'feature/nope'"):
            await _read(origin, branch="feature/nope")

    async def test_a_branch_without_the_file_is_permanent(self, tmp_path):
        origin, _ = _block(tmp_path, {"sites/site1/prod/README.md": "x\n"})
        with pytest.raises(CsiFileNotFoundError, match="push the csi folder to that branch first"):
            await _read(origin)

    async def test_a_directory_named_csi_yaml_is_not_the_file(self, tmp_path):
        origin, _ = _block(tmp_path, {f"{HOSTED_CSI}/inner.txt": "x\n"})
        with pytest.raises(CsiFileNotFoundError):
            await _read(origin)

    async def test_a_symbolic_link_is_refused_never_followed(self, tmp_path):
        secret = tmp_path / "secret.yaml"
        secret.write_text("extraValuesFile: values-stolen.yaml\n")
        origin, work = _block(tmp_path, {"sites/site1/prod/README.md": "x\n"})
        target = work / HOSTED_CSI
        target.parent.mkdir(parents=True)
        os.symlink(secret, target)
        _commit(work, "a link out of the repo")
        _git("push", "-q", "origin", f"HEAD:{BRANCH}", cwd=work)
        with pytest.raises(CsiFileNotFoundError, match="is a symbolic link") as excinfo:
            await _read(origin)
        assert "stolen" not in str(excinfo.value)

    async def test_a_linked_folder_on_the_way_is_refused_too(self, tmp_path):
        origin, work = _block(tmp_path, {"elsewhere/csi/csi.yaml": CSI_YAML})
        cluster = work / "sites/site1/prod/mces/ocp4-prod-mce-site1-a"
        cluster.mkdir(parents=True)
        os.symlink(work / "elsewhere", cluster / "ocp4-prod-herzi-site1")
        _commit(work, "a linked cluster folder")
        _git("push", "-q", "origin", f"HEAD:{BRANCH}", cwd=work)
        with pytest.raises(CsiFileNotFoundError, match="ocp4-prod-herzi-site1` is a symbolic link"):
            await _read(origin)

    async def test_a_file_too_large_to_be_a_deploy_config_is_not_parsed(self, tmp_path):
        origin, _ = _block(tmp_path, {HOSTED_CSI: "extraValuesFile: values-a.yaml\n# " + "x" * (300 * 1024) + "\n"})
        with pytest.raises(CsiFileNotFoundError, match="bytes"):
            await _read(origin)

    async def test_a_file_that_is_not_text_names_no_array(self, tmp_path):
        origin, work = _block(tmp_path, {"sites/site1/prod/README.md": "x\n"})
        (work / HOSTED_CSI).parent.mkdir(parents=True)
        (work / HOSTED_CSI).write_bytes(b"\xff\xfe\x00bad")
        _commit(work, "binary")
        _git("push", "-q", "origin", f"HEAD:{BRANCH}", cwd=work)
        with pytest.raises(CsiStorageNameError, match="not UTF-8"):
            await _read(origin)

    async def test_a_csi_yaml_without_the_key_is_permanent(self, tmp_path):
        origin, _ = _block(tmp_path, {HOSTED_CSI: "repoURL: x\n"})
        with pytest.raises(CsiStorageNameError, match="has no `extraValuesFile`"):
            await _read(origin)

    async def test_an_unreachable_repo_stays_retryable(self, tmp_path):
        with pytest.raises(ValuesRepoGitError):
            await _read(tmp_path / "missing.git")

    async def test_the_token_is_never_in_an_error(self, tmp_path):
        for error, kwargs in (
            (ValuesRepoGitError, {"origin": tmp_path / "missing.git"}),
            (ValuesBranchNotFoundError, {"branch": "nope"}),
            (CsiFileNotFoundError, {"parts": MCE}),
        ):
            origin = kwargs.pop("origin", None)
            if origin is None:
                (tmp_path / error.__name__).mkdir()
                origin, _ = _block(tmp_path / error.__name__, {HOSTED_CSI: CSI_YAML})
            with pytest.raises(error) as excinfo:
                await _read(origin, token=TOKEN, **kwargs)
            assert TOKEN not in str(excinfo.value)


class TestARequestThatCouldNotNameOneFolder:
    @pytest.mark.parametrize(
        "change",
        [{"site": "../../etc"}, {"env": "stage"}, {"mce": "a/b"}, {"kind": "upi"}, {"cluster_folder": ".."},
         {"cluster_folder": "in-cluster"}],
    )
    async def test_bad_parts_are_refused_before_any_git_call(self, tmp_path, change):
        with pytest.raises(Day2PathInvalidError, match="not a day2 cluster folder"):
            await _read(tmp_path / "never-asked.git", {**HOSTED, **change})

    @pytest.mark.parametrize("branch", ["-x", "a..b", "--upload-pack=touch /tmp/x", "a b", "x.lock"])
    async def test_a_branch_that_is_not_a_plain_name_is_refused_before_any_git_call(self, tmp_path, branch):
        with pytest.raises(Day2PathInvalidError, match="branch"):
            await _read(tmp_path / "never-asked.git", branch=branch)
