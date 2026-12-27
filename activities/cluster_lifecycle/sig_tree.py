"""A day2 sig's tree, for allocate-pflex-segment: the request's parts checked, and a path
followed without leaving the clone.

Shared by csi_folder.py (the block sig, on a branch the CALLER named) and
nncp_values.py (the redbull sig). Plain functions, no settings, no Temporal,
no git: the clone or snapshot is the caller's.

Two guards live here because both modules need them:
  * the typed parts of a request are checked AGAIN before any path is built
    from them. The API edge parses them (shared/day2_paths.py), but a run can
    be started straight through Temporal, and a value must never reach a path
    as `..` or `a/b`. Refused with the permanent Day2PathInvalidError, before
    any git call (day2_sigs.py raises the retryable git error for the same
    thing; that classification is provision-cluster's, kept there on purpose,
    and not copied).
  * a path is followed component by component and refused at the first
    symbolic link. A branch is content its author chose: a `csi.yaml` that is a
    link to `/var/run/secrets/…` must be neither read nor reported, and a
    cluster folder that is a link out of the clone must not be written through.
"""

from __future__ import annotations

from pathlib import Path

from shared import day2_paths
from shared.exceptions import Day2PathInvalidError
from shared.models.segment_lifecycle import Day2ClusterLocation

# A deploy config or a values file is a few hundred bytes; nothing this limb
# reads for the workflow is parsed past this.
MAX_FILE_BYTES = 256 * 1024


def location(request: Day2ClusterLocation) -> dict[str, str | None]:
    """The request's parts as shared/day2_paths.py's helpers take them, checked."""
    parts = {
        "site": request.site, "env": request.env, "kind": request.kind,
        "mce": request.mce, "cluster_folder": request.cluster_folder,
    }
    problem = day2_paths.parts_problem(**parts)
    if problem is not None:
        raise Day2PathInvalidError(f"not a day2 cluster folder: {problem[:300]}")
    return parts


def link_in(root: Path, relative: str) -> str | None:
    """The first component of `relative` under `root` that is a symbolic link, or None.

    Components that do not exist are not links: the caller decides what a
    missing path means."""
    current = root
    walked: list[str] = []
    for part in relative.split("/"):
        current = current / part
        walked.append(part)
        if current.is_symlink():
            return "/".join(walked)
    return None


def is_dir(root: Path, relative: str) -> bool:
    """A real directory of the tree: there, and reached through no link."""
    return link_in(root, relative) is None and (root / relative).is_dir()


def is_file(root: Path, relative: str) -> bool:
    """A regular file of the tree: there, and reached through no link."""
    return link_in(root, relative) is None and (root / relative).is_file()
