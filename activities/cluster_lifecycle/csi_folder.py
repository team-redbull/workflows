"""The block sig's csi folder, for allocate- and release-pflex-segment: which storage array a cluster uses.

release-pflex-segment (inspect_removal, at the end) reads the other way round:
the csi folder must be GONE from the caller's branch, and csi.yaml on the sig's
DEFAULT branch — where it stays until the merge — says which array allocate
attached the cluster to.

The `block` tenant deploys its `csi` operator to a cluster by adding
`<cluster folder>/csi/csi.yaml` to its day2 sig (`redbull/gitops-day2-prod/sigs/block`).
That deploy config names the chart's values file for the cluster's storage
array, `extraValuesFile: [<dir>/]values-<storage-name>.yaml`, and the storage
name is taken from there: the file is the one place block already says which
array the cluster is on.

Plain parameters, no settings and no Temporal (CLAUDE.md §1); the git client is
activities/git_repo.py.

The branch is the CALLER's: block's main cannot be pushed to, so its pipeline
runs on a feature branch and names it. Three things follow:
  * the read is `git_repo.read_once`, a throwaway clone, never a cached
    snapshot: a snapshot is kept per (repo, branch) for the life of the pod,
    and feature branches are many and short-lived;
  * a branch that does not exist is ValuesBranchNotFoundError, which THIS
    call's workflow lists as non-retryable: a wrong request, not a repo to fix;
  * the branch's content is not trusted. The file must be a regular file of the
    clone reached through no symbolic link, at most MAX_FILE_BYTES, and nothing
    the YAML parser says about it enters an error (history records errors
    verbatim, and the API that starts the run has no auth).
"""

from __future__ import annotations

import os
import re
from pathlib import Path

from activities import day1_repo, git_repo
from activities.cluster_lifecycle import sig_tree
from shared import day2_paths
from shared.exceptions import (
    CsiFileNotFoundError,
    CsiFolderStillPresentError,
    CsiStorageNameError,
    Day2PathInvalidError,
)
from shared.models.segment_lifecycle import CsiFolder, CsiFolderRequest, CsiRemoval, CsiRemovalRequest

EXTRA_VALUES_KEY = "extraValuesFile"
# `values-<storage-name>.yaml`, the storage name as the Segments Manager accepts
# one (letters, digits, `_`, `-`, `.`; at most 100 characters).
_VALUES_FILE = re.compile(r"^values-(?P<storage_name>[A-Za-z0-9][A-Za-z0-9_.-]{0,99})\.yaml$")
_MAX_VALUE_CHARS = 300


def storage_name_of(extra_values_file: object) -> str | None:
    """`pflex/values-pflex-site1-a.yaml` -> `pflex-site1-a`; None for anything not of that form.

    Only the file NAME is read: directories before it are the chart's layout."""
    if not isinstance(extra_values_file, str) or not extra_values_file or len(extra_values_file) > _MAX_VALUE_CHARS:
        return None
    match = _VALUES_FILE.fullmatch(extra_values_file.rsplit("/", 1)[-1])
    return match.group("storage_name") if match else None


def parse(text: str, where: str) -> tuple[str, str]:
    """(extraValuesFile, storage name) from csi.yaml's text, or CsiStorageNameError.

    The parser's own words are never carried: `where` and a fixed sentence are."""
    document, problems = day1_repo.load_yaml(text, where)
    if not isinstance(document, dict):
        raise CsiStorageNameError(f"{where} is not one YAML mapping, so it names no storage array")
    if any(f"key {EXTRA_VALUES_KEY!r} is written twice" in problem for problem in problems):
        raise CsiStorageNameError(f"{where} writes `{EXTRA_VALUES_KEY}` twice, so the storage array is ambiguous")
    if EXTRA_VALUES_KEY not in document:
        raise CsiStorageNameError(
            f"{where} has no `{EXTRA_VALUES_KEY}` — the storage array is read from it "
            "(`extraValuesFile: values-<storage-name>.yaml`)"
        )
    value = document[EXTRA_VALUES_KEY]
    storage_name = storage_name_of(value)
    if storage_name is None:
        shown = repr(value)
        raise CsiStorageNameError(
            f"{where}: `{EXTRA_VALUES_KEY}` is {shown[:_MAX_VALUE_CHARS]}{'…' if len(shown) > _MAX_VALUE_CHARS else ''}, "
            "not a file named `values-<storage-name>.yaml` — the storage array's name is read from that file name"
        )
    return value, storage_name


async def read(*, repo_url: str, token: str, request: CsiFolderRequest) -> CsiFolder:
    """The cluster's csi.yaml on the request's branch of the block sig, and the storage array it names."""
    parts = sig_tree.location(request)
    problem = day2_paths.branch_problem(request.branch)
    if problem is not None:
        raise Day2PathInvalidError(f"branch {request.branch[:200]!r} of the block sig: {problem}")
    path = day2_paths.csi_file_path(**parts)
    where = f"{path} on branch {request.branch} of the {day2_paths.BLOCK_SIG} sig"
    async with git_repo.read_once(
        repo_url=repo_url, token=token, repo=f"{day2_paths.BLOCK_SIG} sig", prefix="csi-folder-",
        branch=request.branch,
        missing_message=f"the {day2_paths.BLOCK_SIG} sig has no branch {request.branch!r} (the request's `branch`)",
    ) as sig:
        revision = sig.revision
        link = sig_tree.link_in(sig.path, path)
        if link is not None:
            raise CsiFileNotFoundError(f"{where}: `{link}` is a symbolic link — csi.yaml must be a regular file")
        file = sig.path / path
        if not file.is_file():
            raise CsiFileNotFoundError(
                f"no {where} — push the csi folder to that branch first, or the request's csi_path is wrong"
            )
        size = file.stat().st_size
        if size > sig_tree.MAX_FILE_BYTES:
            raise CsiFileNotFoundError(
                f"{where} is {size} bytes — a deploy config is read up to {sig_tree.MAX_FILE_BYTES}"
            )
        try:
            text = file.read_bytes().decode("utf-8")
        except UnicodeDecodeError:
            raise CsiStorageNameError(f"{where} is not UTF-8 text, so it names no storage array") from None
    extra_values_file, storage_name = parse(text, where)
    return CsiFolder(
        path=path, branch=request.branch, revision=revision,
        extra_values_file=extra_values_file, storage_name=storage_name,
    )


# --- release-pflex-segment ------------------------------------------------------------------

# How many of the files left in a csi folder an error names.
_LEFT_SHOWN = 20


def _left_in(root: Path, folder: str) -> list[str]:
    """Every path under `folder` (relative to the clone), sorted; the folder itself when it is a file.
    The caller has refused a link on the way; links inside are listed, never followed."""
    top = root / folder
    if not top.is_dir():
        return [folder]
    left = []
    for directory, subdirectories, files in os.walk(top, followlinks=False):
        relative = Path(directory).relative_to(root).as_posix()
        left += [f"{relative}/{name}" for name in files]
        left += [f"{relative}/{name}" for name in subdirectories if (Path(directory) / name).is_symlink()]
    return sorted(left) or [folder]


def _shown_left(left: list[str]) -> str:
    shown = ", ".join(left[:_LEFT_SHOWN])
    return shown if len(left) <= _LEFT_SHOWN else f"{shown} and {len(left) - _LEFT_SHOWN} more"


def _default_branch_storage_name(root: Path, path: str, where: str) -> tuple[str, str] | None:
    """(extraValuesFile, storage name) of csi.yaml on the default branch, None when there is none.

    The cross-check must not be skipped by content a person can push: a csi.yaml
    there that cannot be read is CsiStorageNameError, never "no csi.yaml"."""
    link = sig_tree.link_in(root, path)
    if link is not None:
        raise CsiStorageNameError(f"{where}: `{link}` is a symbolic link — csi.yaml must be a regular file")
    file = root / path
    if not file.exists():
        return None
    if not file.is_file():
        raise CsiStorageNameError(f"{where} is not a regular file, so it names no storage array")
    size = file.stat().st_size
    if size > sig_tree.MAX_FILE_BYTES:
        raise CsiStorageNameError(f"{where} is {size} bytes — a deploy config is read up to {sig_tree.MAX_FILE_BYTES}")
    try:
        text = file.read_bytes().decode("utf-8")
    except UnicodeDecodeError:
        raise CsiStorageNameError(f"{where} is not UTF-8 text, so it names no storage array") from None
    return parse(text, where)


async def inspect_removal(*, repo_url: str, token: str, request: CsiRemovalRequest) -> CsiRemoval:
    """For release-pflex-segment: the cluster's csi folder is gone from the request's branch,
    and the storage array csi.yaml on the block sig's DEFAULT branch still names (None: no csi.yaml there).

    Raises CsiFolderStillPresentError while anything of the folder is on the branch —
    csi.yaml alone deleted is not enough (the operator, 2026-12-10)."""
    parts = sig_tree.location(request)
    problem = day2_paths.branch_problem(request.branch)
    if problem is not None:
        raise Day2PathInvalidError(f"branch {request.branch[:200]!r} of the block sig: {problem}")
    repo = f"{day2_paths.BLOCK_SIG} sig"
    folder = day2_paths.csi_folder_path(**parts)
    csi_file = day2_paths.csi_file_path(**parts)
    async with git_repo.read_once(
        repo_url=repo_url, token=token, repo=repo, prefix="csi-removal-", branch=request.branch,
        missing_message=f"the {day2_paths.BLOCK_SIG} sig has no branch {request.branch!r} (the request's `branch`)",
    ) as sig:
        revision = sig.revision
        link = sig_tree.link_in(sig.path, folder)
        if link is not None or (sig.path / folder).exists():
            # A link on the way is never followed: it is named, and it counts as "still there".
            left = [f"{link} (a symbolic link)"] if link is not None else _left_in(sig.path, folder)
            raise CsiFolderStillPresentError(
                f"branch {request.branch} of the {repo} still has {folder}: {_shown_left(left)}. "
                "release-pflex-segment releases a cluster only once its WHOLE csi folder is deleted on that "
                "branch — delete the folder there, push, then run again. Nothing was deleted or released"
            )
    default_branch = await git_repo.default_branch(repo_url=repo_url, token=token, repo=repo)
    async with git_repo.snapshot(
        repo_url=repo_url, token=token, repo=repo, branch=default_branch,
        missing_message=f"the {repo}'s default branch {default_branch!r} vanished between ls-remote and the read",
    ) as main:
        named = _default_branch_storage_name(
            main.path, csi_file, f"{csi_file} on the {repo}'s default branch {default_branch}",
        )
        default_revision = main.revision
    return CsiRemoval(
        path=folder, branch=request.branch, revision=revision,
        default_branch=default_branch, default_revision=default_revision, csi_file=csi_file,
        extra_values_file=named[0] if named else None, storage_name=named[1] if named else None,
    )
