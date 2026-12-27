"""An MCE's day1 folder (activities/cluster_lifecycle/mce_folder.py) against a REAL local bare repo.

`check` runs before the cluster is built, `publish` after: what publish would refuse for a
reason known from the start, check must refuse too, and what publish left behind (its
branch, its merge) must pass check, or a re-run could not get back to it.
"""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from activities.cluster_lifecycle import mce_folder
from shared.exceptions import Day1SiteNotFoundError, MceFolderConflictError
from shared.models.upi_lifecycle import MceFolderCheckRequest, MceFolderPublishRequest

MCE = "ocp4-prod-mce-tlv-a"
BRANCH = f"create-upi-cluster/{MCE}"
FOLDER = f"sites/tlv/mces/{MCE}"
VALUES = "imagePath: registry/ocp\n"


def _git(*args: str, cwd: Path) -> str:
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout


def _push(origin: Path, files: dict[str, str], message: str) -> None:
    seed = origin.parent / "seed"
    if not seed.exists():
        _git("clone", "-q", str(origin), str(seed), cwd=origin.parent)
    for relative, content in files.items():
        (seed / relative).parent.mkdir(parents=True, exist_ok=True)
        (seed / relative).write_text(content)
    _git("add", "-A", cwd=seed)
    _git("-c", "user.name=seed", "-c", "user.email=seed@test", "commit", "-q", "-m", message, cwd=seed)
    _git("push", "-q", "origin", "HEAD:main", cwd=seed)


@pytest.fixture
def origin(tmp_path: Path) -> Path:
    bare = tmp_path / "day1.git"
    _git("init", "-q", "--bare", "--initial-branch=main", str(bare), cwd=tmp_path)
    _push(bare, {"sites/tlv/values.yaml": "site: tlv\n", "sites/five/mces/ocp4-prod-mce-five-a/values.yaml": "a: 1\n"},
          "seed main")
    return bare


async def _check(origin: Path, *, mce: str = MCE, site: str = "tlv", values: str | None = VALUES) -> None:
    await mce_folder.check(repo_url=str(origin), token="",
                           request=MceFolderCheckRequest(mce=mce, site=site, branch=BRANCH, values=values))


async def _publish(origin: Path, *, values: str | None = VALUES, version: str = "4.20.8"):
    return await mce_folder.publish(repo_url=str(origin), token="", request=MceFolderPublishRequest(
        mce=MCE, site="tlv", branch=BRANCH, values=values, mastertag=version))


async def test_check_passes_a_new_mce_and_writes_nothing(origin):
    await _check(origin)
    assert _git("branch", "--list", cwd=origin).split() == ["*", "main"]


async def test_check_refuses_a_site_day1_does_not_have(origin):
    with pytest.raises(Day1SiteNotFoundError, match="sites: five, tlv"):
        await _check(origin, site="jlm")


async def test_check_refuses_a_name_another_site_holds(origin):
    with pytest.raises(MceFolderConflictError, match="under site.*five"):
        await _check(origin, mce="ocp4-prod-mce-five-a")


@pytest.mark.parametrize("values", ["a: [1", "- a\n- b\n"])
async def test_check_refuses_values_that_are_not_one_mapping(origin, values):
    with pytest.raises(MceFolderConflictError, match="mce_values"):
        await _check(origin, values=values)


async def test_a_rerun_passes_the_check_on_its_own_branch_and_after_the_merge(origin):
    published = await _publish(origin)
    assert published.changed
    await _check(origin)  # its branch is there: the merge request was closed, or never opened
    assert not (await _publish(origin)).changed

    _git("update-ref", "refs/heads/main", f"refs/heads/{BRANCH}", cwd=origin)
    await _check(origin)
    assert (await _publish(origin)).on_main


async def test_check_refuses_other_values_on_the_branch_and_at_main(origin):
    await _publish(origin)
    with pytest.raises(MceFolderConflictError, match=f"branch {BRANCH} already exists.*values.yaml differs"):
        await _check(origin, values="imagePath: another\n")
    _git("update-ref", "refs/heads/main", f"refs/heads/{BRANCH}", cwd=origin)
    with pytest.raises(MceFolderConflictError, match=f"{FOLDER} already exists at day1 main"):
        await _check(origin, values="imagePath: another\n")
    with pytest.raises(MceFolderConflictError, match="version.yaml differs"):
        await _publish(origin, version="4.20.9")
