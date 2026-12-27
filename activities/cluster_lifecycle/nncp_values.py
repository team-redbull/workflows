"""The redbull sig's nncp-pf values, for allocate-pflex-segment: a cluster's storage networks in git.

The `redbull` tenant deploys operator `nncp-pf` (the NodeNetworkConfigurationPolicy
for a PowerFlex array's storage VLANs) to a cluster from
`<cluster folder>/nncp-pf/values.yaml` in its day2 sig
(`redbull/gitops-day2-prod/sigs/redbull`), the sibling of the csi folder the
block sig added for the same cluster:

    cluster_seg: "111.43.2"      the cluster's layer 3 /24, without its fourth octet
    segments:
      - id: 347                  a storage network's VLAN
        ip: "10.1.2"             the cluster's /24 on it, without its fourth octet

Plain parameters, no settings and no Temporal (CLAUDE.md §1); the git client is
activities/git_repo.py, so the token is injected in memory only and scrubbed
from every error. Pushed to the sig's DEFAULT branch, as provision-cluster
pushes its day2 folders.

What is this module's, not git's:
  * the cluster must already be REGISTERED in the sig: a folder is a
    registration, and registering is not this workflow's. `inspect` refuses
    before anything is allocated; `publish` checks again in the clone it pushes
    from, so a folder removed in between creates nothing.
  * "already done" is judged on what the file MEANS: `cluster_seg` and each
    segment's `id` and `ip` equal the request's. Other keys and comments a
    person added are left alone, and then nothing is pushed. Anything else —
    other values, a key written twice, a file that is not one mapping — is
    NncpValuesConflictError: the file is never overwritten.
  * nmstate: a HOSTED cluster's `<cluster folder>/nmstate/values.yaml` is
    written EMPTY whenever it is missing — on the first run and on every re-run,
    whatever the Segments Manager already held (the operator, 2026-12-07) — in
    the same commit as nncp-pf's file when that one is new too, alone when
    nncp-pf's already records the allocation. One already there, whatever it
    holds, is left alone; a symbolic link or a folder there is
    NncpValuesConflictError, checked before anything is written. Never for an
    MCE: the redbull sig deploys nmstate to every MCE from `defaults/mces/`.
  * ONE clone per attempt holds the checks and the push. A push the remote
    rejects is the retryable ValuesRepoGitError; the retry re-clones and meets
    its own file as "already so" when the push had landed after all.
"""

from __future__ import annotations

import os
import re
import shutil
from pathlib import Path

from activities import day1_repo, git_repo
from activities.cluster_lifecycle import sig_tree
from shared import day2_paths
from shared.exceptions import NncpClusterFolderMissingError, NncpValuesConflictError, NncpValuesInvalidError
from shared.models.segment_lifecycle import (
    NncpRemoval,
    NncpRemovalRequest,
    NncpSegment,
    NncpTarget,
    NncpTargetRequest,
    NncpValuesPublication,
    NncpValuesRequest,
)

# Who the commit is by. Hard-coded, like every writer's identity: it identifies
# the writer, so it must not vary per environment.
NNCP_AUTHOR = git_repo.GitIdentity(
    name="allocate-pflex-segment-workflow", email="allocate-pflex-segment-workflow@redbull.local"
)
# release-pflex-segment's removal commits.
RELEASE_AUTHOR = git_repo.GitIdentity(
    name="release-pflex-segment-workflow", email="release-pflex-segment-workflow@redbull.local"
)

CLUSTER_SEG_KEY = "cluster_seg"
SEGMENTS_KEY = "segments"
# The first three octets of an IPv4 /24, as written: `10.1.2`.
_THREE_OCTETS = re.compile(r"^(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)(?:\.(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)){2}$")
_SHOWN = 120


def _shown(value: object) -> str:
    """A value of the existing file, for a message: its repr, cut."""
    text = repr(value)
    return text if len(text) <= _SHOWN else f"{text[:_SHOWN]}…"


def values_problem(cluster_seg: str, segments: list[NncpSegment]) -> str | None:
    """Why these are not values this module writes, or None. They are written
    into YAML by hand (render), so each is held to its exact shape first."""
    if not _THREE_OCTETS.fullmatch(cluster_seg):
        return f"cluster_seg {_shown(cluster_seg)} is not the first three octets of an IPv4 /24"
    if not segments:
        return "no storage network to write"
    for segment in segments:
        if isinstance(segment.id, bool) or not 1 <= segment.id <= 4094:
            return f"segment id {_shown(segment.id)} is not a VLAN (1-4094)"
        if not _THREE_OCTETS.fullmatch(segment.ip):
            return f"segment ip {_shown(segment.ip)} is not the first three octets of an IPv4 /24"
    if len({segment.id for segment in segments}) != len(segments):
        return "two storage networks carry the same VLAN"
    return None


def render(cluster_seg: str, segments: list[NncpSegment]) -> str:
    """values.yaml's text. Written out by hand so the strings stay QUOTED: a
    YAML dumper would write `ip: 10.1.2` bare, and a reader would have to know
    it is not a number."""
    lines = [f'{CLUSTER_SEG_KEY}: "{cluster_seg}"', f"{SEGMENTS_KEY}:"]
    for segment in segments:
        lines += [f"  - id: {segment.id}", f'    ip: "{segment.ip}"']
    return "\n".join(lines) + "\n"


def difference(text: str, cluster_seg: str, segments: list[NncpSegment], where: str) -> str | None:
    """Why the existing file does not record these values, or None when it does.

    Compared on the keys this workflow owns only: `cluster_seg`, and each
    entry of `segments` by its `id` and `ip`, in order. Any other key is the
    file's own business. The YAML parser's words are not carried."""
    document, problems = day1_repo.load_yaml(text, where)
    if not isinstance(document, dict):
        return "it is not one YAML mapping"
    for key in (CLUSTER_SEG_KEY, SEGMENTS_KEY, "id", "ip"):
        if any(f"key {key!r} is written twice" in problem for problem in problems):
            return f"it writes `{key}` twice"
    if document.get(CLUSTER_SEG_KEY) != cluster_seg:
        return f"its {CLUSTER_SEG_KEY} is {_shown(document.get(CLUSTER_SEG_KEY))}, the cluster's is {cluster_seg!r}"
    found = document.get(SEGMENTS_KEY)
    if not isinstance(found, list):
        return f"its {SEGMENTS_KEY} is not a list"
    wanted = [(segment.id, segment.ip) for segment in segments]
    recorded = []
    for entry in found:
        if not isinstance(entry, dict):
            return f"its {SEGMENTS_KEY} holds an entry that is not an id/ip pair"
        vlan, ip = entry.get("id"), entry.get("ip")
        recorded.append((vlan if isinstance(vlan, int) and not isinstance(vlan, bool) else _shown(vlan), ip))
    if recorded != wanted:
        return (
            f"its {SEGMENTS_KEY} are {_shown(recorded)}, "
            f"the allocation's are {_shown(wanted)}"
        )
    return None


def _missing_folder(folder: str, kind: str, branch: str) -> NncpClusterFolderMissingError:
    what = "the MCE's own folder" if kind == day2_paths.KIND_MCE else "the cluster's folder"
    return NncpClusterFolderMissingError(
        f"the {day2_paths.REDBULL_SIG} sig has no {folder} on its default branch {branch!r} ({what}): the cluster "
        f"is not registered there, and allocate-pflex-segment does not register one — create the folder in the "
        f"{day2_paths.REDBULL_SIG} sig, then run again"
    )


async def inspect(*, repo_url: str, token: str, request: NncpTargetRequest) -> NncpTarget:
    """The redbull sig as it stands for the cluster; NncpClusterFolderMissingError when it is not registered."""
    parts = sig_tree.location(request)
    repo = f"{day2_paths.REDBULL_SIG} sig"
    branch = await git_repo.default_branch(repo_url=repo_url, token=token, repo=repo)
    folder = day2_paths.registering_folder(**parts)
    values_path = day2_paths.nncp_values_path(**parts)
    candidates = day2_paths.nncp_deploy_config_paths(**parts)
    async with git_repo.snapshot(
        repo_url=repo_url, token=token, repo=repo, branch=branch,
        missing_message=f"the {repo}'s default branch {branch!r} vanished between ls-remote and the read",
    ) as sig:
        if not sig_tree.is_dir(sig.path, folder):
            raise _missing_folder(folder, request.kind, branch)
        return NncpTarget(
            branch=branch, revision=sig.revision, registering_folder=folder, values_path=values_path,
            values_exists=sig_tree.is_file(sig.path, values_path),
            deploy_config=next((path for path in candidates if sig_tree.is_file(sig.path, path)), None),
            deploy_config_candidates=candidates,
        )


async def publish(*, repo_url: str, token: str, request: NncpValuesRequest) -> NncpValuesPublication:
    """The cluster's nncp-pf/values.yaml on the redbull sig's default branch: written, or already
    recording this — and, for a hosted cluster, nmstate's empty values.yaml beside it when missing."""
    parts = sig_tree.location(request)
    problem = values_problem(request.cluster_seg, request.segments)
    if problem is not None:
        raise NncpValuesInvalidError(f"nncp-pf values for {request.cluster[:100]!r} cannot be written: {problem}")
    repo = f"{day2_paths.REDBULL_SIG} sig"
    folder = day2_paths.registering_folder(**parts)
    path = day2_paths.nncp_values_path(**parts)
    wants_nmstate = request.kind == day2_paths.KIND_HOSTED
    branch = await git_repo.default_branch(repo_url=repo_url, token=token, repo=repo)
    async with git_repo.fresh_clone(
        repo_url=repo_url, token=token, repo=repo, prefix="nncp-pf-", branch=branch,
        missing_message=f"the {repo}'s default branch {branch!r} vanished between ls-remote and the clone",
    ) as sig:
        if not sig_tree.is_dir(sig.path, folder):
            raise _missing_folder(folder, request.kind, branch)
        # Every check before any write: a refusal leaves the clone, and the sig, untouched.
        nncp_missing = _nncp_missing(sig.path, path, repo, request)
        nmstate = _nmstate_to_write(sig.path, day2_paths.nmstate_values_path(**parts), repo) if wants_nmstate else None
        written = []
        if nncp_missing:
            target = sig.path / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(render(request.cluster_seg, request.segments), encoding="utf-8")
            written.append(path)
        if nmstate is not None:
            (sig.path / nmstate).parent.mkdir(parents=True, exist_ok=True)
            (sig.path / nmstate).write_bytes(b"")
            written.append(nmstate)
        if not written:
            return NncpValuesPublication(path=path, branch=branch, changed=False, commit_sha=None, nmstate_path=None)
        what = "nncp-pf storage networks" if nncp_missing else "nmstate values"
        sha = await sig.commit_and_push(
            paths=written,
            message=f"chore: {what} of {request.cluster} on {request.storage_name} [allocate-pflex-segment-workflow]",
            author=NNCP_AUTHOR,
        )
        return NncpValuesPublication(path=path, branch=branch, changed=True, commit_sha=sha, nmstate_path=nmstate)


def _nncp_missing(root: Path, path: str, repo: str, request: NncpValuesRequest) -> bool:
    """True when nncp-pf's values file is to be written; False when it already
    records the request's values. Anything else is NncpValuesConflictError."""
    where = f"{path} in the {repo}"
    link = sig_tree.link_in(root, path)
    if link is not None:
        raise NncpValuesConflictError(f"{where}: `{link}` is a symbolic link — nothing is written through one")
    target = root / path
    if not target.exists():
        return True
    if not target.is_file() or target.stat().st_size > sig_tree.MAX_FILE_BYTES:
        raise NncpValuesConflictError(f"{where} exists and is not a values file this workflow can compare")
    try:
        existing = target.read_bytes().decode("utf-8")
    except UnicodeDecodeError:
        raise NncpValuesConflictError(f"{where} exists and is not UTF-8 text") from None
    reason = difference(existing, request.cluster_seg, request.segments, path)
    if reason is not None:
        raise NncpValuesConflictError(
            f"{where} already exists and does not record this allocation: {reason}. Nothing was pushed — "
            "the file is never overwritten; correct or remove it there, then run again"
        )
    return False


def _nmstate_to_write(root: Path, path: str, repo: str) -> str | None:
    """`path` when the empty nmstate values file is to be written, None when a
    file is already there (left alone, whatever it holds). A symbolic link on
    the way or anything but a regular file there is NncpValuesConflictError —
    raised before the caller writes anything."""
    where = f"{path} in the {repo}"
    link = sig_tree.link_in(root, path)
    if link is not None:
        raise NncpValuesConflictError(f"{where}: `{link}` is a symbolic link — nothing is written through one")
    target = root / path
    if not target.exists():
        return path
    if not target.is_file():
        raise NncpValuesConflictError(
            f"{where} exists and is not a file. Nothing was pushed — remove it there, then run again"
        )
    return None


# --- release-pflex-segment ------------------------------------------------------------------


def _files_under(root: Path, folder: str) -> list[str]:
    """Every path git tracks under `folder` as the clone holds it: its files, and links (never followed)."""
    top = root / folder
    if not top.is_dir():
        return [folder]
    found = []
    for directory, subdirectories, files in os.walk(top, followlinks=False):
        relative = Path(directory).relative_to(root).as_posix()
        found += [f"{relative}/{name}" for name in files]
        found += [f"{relative}/{name}" for name in subdirectories if (Path(directory) / name).is_symlink()]
    return sorted(found)


def _holds_anything(root: Path, folder: str) -> bool:
    """Whether git would keep `folder` in a commit: it holds at least one file or link."""
    top = root / folder
    if not top.is_dir():
        return False
    for directory, subdirectories, files in os.walk(top, followlinks=False):
        if files or any((Path(directory) / name).is_symlink() for name in subdirectories):
            return True
    return False


async def remove(*, repo_url: str, token: str, request: NncpRemovalRequest) -> NncpRemoval:
    """Delete the cluster's nncp-pf folder — and a hosted cluster's nmstate folder — WHOLE, whatever
    they hold, on the redbull sig's default branch, in one commit.

    Already gone is success (`changed=False`, nothing pushed), the cluster's own
    folder included: a release meets what an earlier run or a person already
    removed. Only these folders are touched — never an MCE's nmstate (the sig's
    `defaults/mces/`), never anything else of the cluster's folder. A symbolic
    link on either path is NncpValuesConflictError, nothing removed: a branch
    is content its author chose, and a link must not make the run delete
    something outside the cluster's folder."""
    parts = sig_tree.location(request)
    repo = f"{day2_paths.REDBULL_SIG} sig"
    folders = day2_paths.release_folder_paths(**parts)
    registering = day2_paths.registering_folder(**parts)
    branch = await git_repo.default_branch(repo_url=repo_url, token=token, repo=repo)
    async with git_repo.fresh_clone(
        repo_url=repo_url, token=token, repo=repo, prefix="nncp-pf-release-", branch=branch,
        missing_message=f"the {repo}'s default branch {branch!r} vanished between ls-remote and the clone",
    ) as sig:
        # Every check before any delete: a refusal leaves the clone, and the sig, untouched.
        for folder in folders:
            link = sig_tree.link_in(sig.path, folder)
            if link is not None:
                raise NncpValuesConflictError(
                    f"{folder} in the {repo}: `{link}` is a symbolic link — nothing is deleted through one. "
                    "Nothing was pushed or released; remove the link there, then run again"
                )
        present = [folder for folder in folders if (sig.path / folder).exists()]
        removed = sorted(path for folder in present for path in _files_under(sig.path, folder))
        for folder in present:
            target = sig.path / folder
            if target.is_dir():
                shutil.rmtree(target)
            else:
                target.unlink()
        # The folder that REGISTERS the cluster (a hosted cluster's own, an MCE's MCE folder):
        # holding nothing more, git drops it with this commit.
        emptied = bool(present) and not _holds_anything(sig.path, registering)
        if not present:
            return NncpRemoval(branch=branch, folders=folders, removed=[], changed=False, commit_sha=None)
        what = " and ".join(Path(folder).name for folder in present)
        on = f" on {request.storage_name}" if request.storage_name else ""
        sha = await sig.commit_and_push(
            paths=present,
            message=f"chore: remove {what} of {request.cluster}{on} [release-pflex-segment-workflow]",
            author=RELEASE_AUTHOR,
        )
        return NncpRemoval(
            branch=branch, folders=folders, removed=removed, changed=True, commit_sha=sha,
            cluster_folder_emptied=emptied,
        )
