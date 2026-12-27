"""day2's cluster folders, for allocate- and release-pflex-segment: the ONE place their paths are spelled.

release-pflex-segment is allocate's undo: it requires the cluster's whole
`csi/` folder gone from the caller's block branch, and deletes the cluster's
`nncp-pf/` (and a hosted cluster's `nmstate/`) folders in the redbull sig.

day2 (gitops-day2-prod) keeps one GitLab project per sig, each with the same
tree at its root: a hosted cluster is `sites/<site>/<env>/mces/<mce>/<cluster>/`
and an MCE's own operators sit in `sites/<site>/<env>/mces/<mce>/in-cluster/`;
an operator a sig deploys to a cluster is a folder there (`csi/`, `nncp-pf/`).

allocate-pflex-segment is given the csi folder the `block` sig added and
writes its sibling, `nncp-pf/values.yaml`, in the `redbull` sig — and, for a
hosted cluster, an empty `nmstate/values.yaml` beside it when missing (an MCE
gets nmstate from the sig's `defaults/mces/`). Both sides of
the boundary need the same rule, so it lives here (the upgrade_layout.py
precedent): the API edge parses the path ONCE into typed parts carried in the
run's input, and the cluster-lifecycle limb builds every path it reads or
writes from those parts with the helpers below. Pure: stdlib only, no I/O.

The sigs, the operators and the vendor are CONSTANTS, never inputs: the API
has no auth and the run ends in a push, so a caller chooses a cluster, never a
repo or a folder.

Not day1's layout: day1 has no env folder and keeps cluster FILES under
`hostedClusters/`; that tree is activities/day1_repo.py's alone.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

# The sig the csi folder is read from, and the one nncp-pf is written to.
BLOCK_SIG = "block"
REDBULL_SIG = "redbull"
# The operator folders: block's, and the one this workflow writes beside it.
CSI_OPERATOR = "csi"
CSI_FILE = "csi.yaml"
NNCP_PF_OPERATOR = "nncp-pf"
NNCP_VALUES_FILE = "values.yaml"
# Written EMPTY beside a HOSTED cluster's nncp-pf whenever it is missing: its
# presence deploys the nmstate operator there. Never for an MCE — the redbull
# sig deploys nmstate to every MCE from `defaults/mces/`.
NMSTATE_OPERATOR = "nmstate"
NMSTATE_VALUES_FILE = "values.yaml"
# The only layer 2 vendor the Segments Manager knows; csi here is PowerFlex's.
POWERFLEX_VENDOR = "PowerFlex"

KIND_HOSTED = "hosted"
KIND_MCE = "mce"
KINDS = (KIND_HOSTED, KIND_MCE)
# The environment folders day2 has (its render check refuses any other); the same list as
# provision-cluster's DAY2_ENVIRONMENTS (activities/cluster_lifecycle/cluster_values.py).
ENVS = ("prod", "prep", "test", "dev")
IN_CLUSTER = "in-cluster"
CLUSTER_PREFIX = "ocp4-"

# What Swagger shows and the docs quote.
EXAMPLE_CSI_PATH = "sites/site1/prod/mces/ocp4-prod-mce-site1-a/ocp4-prod-herzi-site1/csi/csi.yaml"
EXAMPLE_BRANCH = "add-csi-prod-herzi-site1"

_SEGMENT_PATTERN = r"[a-z0-9][a-z0-9-]*"
_SEGMENT = re.compile(rf"^{_SEGMENT_PATTERN}$")
# A plain branch name: no leading dash (an option to git), no `..`, `//`, `@{`,
# no trailing slash, dot or `.lock` — the parts of git's own ref rules a
# caller could use to name something other than one branch.
_BRANCH = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/-]*$")
_MAX_BRANCH = 200
_MAX_PATH = 400


class Day2PathError(ValueError):
    """A csi path that is not one this workflow serves. A ValueError: a 422 at the edge."""


@dataclass(frozen=True)
class CsiLocation:
    """Where a csi folder sits, as typed parts.

    `mce` and `cluster_folder` are day2 FOLDER names, verbatim (they are the
    paths read and written). `cluster` is the name the Segments Manager knows
    the cluster by: its folder name without `ocp4-`. For an MCE's in-cluster
    folder `cluster_folder` is None and the cluster is the MCE itself.
    """

    site: str
    env: str
    kind: str
    mce: str
    cluster_folder: str | None
    cluster: str


def segments_manager_name(folder: str) -> str:
    """`ocp4-prod-herzi-site1` -> `prod-herzi-site1`; a folder without the prefix is used as it is."""
    return folder[len(CLUSTER_PREFIX):] if folder.startswith(CLUSTER_PREFIX) and len(folder) > len(CLUSTER_PREFIX) else folder


def branch_problem(branch: str) -> str | None:
    """Why `branch` is not a plain git branch name, or None."""
    if not branch or len(branch) > _MAX_BRANCH:
        return f"a branch name is 1 to {_MAX_BRANCH} characters"
    if not _BRANCH.fullmatch(branch):
        return "a branch name starts with a letter or a digit and holds only letters, digits, `.`, `_`, `-` and `/`"
    if ".." in branch or "//" in branch or branch.endswith(("/", ".", ".lock")):
        return "a branch name holds no `..` or `//` and does not end with `/`, `.` or `.lock`"
    if any(part.startswith(".") or part.endswith(".lock") for part in branch.split("/")):
        return "no part of a branch name starts with `.` or ends with `.lock`"
    return None


def parts_problem(*, site: str, env: str, kind: str, mce: str, cluster_folder: str | None) -> str | None:
    """Why these parts name no cluster folder, or None.

    The edge has already parsed them; the limb asks again before it builds a
    path, because a run can also be started straight through Temporal and a
    value must never reach a path as `..` or `a/b`.
    """
    for what, value in (("site", site), ("env", env), ("MCE", mce)):
        if not isinstance(value, str) or not _SEGMENT.fullmatch(value):
            return f"{what} {value!r} is not a day2 path segment ({_SEGMENT.pattern})"
    if env not in ENVS:
        return f"env {env!r} is not one of {', '.join(ENVS)}"
    if kind == KIND_MCE:
        if cluster_folder is not None:
            return f"an MCE's own folder is `{IN_CLUSTER}`: it has no cluster folder (got {cluster_folder!r})"
        return None
    if kind != KIND_HOSTED:
        return f"kind {kind!r} is not one of {', '.join(KINDS)}"
    if not isinstance(cluster_folder, str) or not _SEGMENT.fullmatch(cluster_folder):
        return f"cluster {cluster_folder!r} is not a day2 path segment ({_SEGMENT.pattern})"
    if cluster_folder == IN_CLUSTER:
        return f"`{IN_CLUSTER}` is the MCE's own folder, not a hosted cluster's"
    return None


def parse_csi_path(path: str) -> CsiLocation:
    """The csi folder's location from its path in the sig, or Day2PathError.

    Accepted, the folder or its `csi.yaml`:
      sites/<site>/<env>/mces/<mce>/<cluster>/csi[/csi.yaml]   a hosted cluster
      sites/<site>/<env>/mces/<mce>/in-cluster/csi[/csi.yaml]  the MCE itself
    A UPI cluster's path (`sites/<site>/<env>/upi/<cluster>/csi`) is refused by name.
    """
    if not isinstance(path, str) or not path or len(path) > _MAX_PATH:
        raise Day2PathError(f"csi_path is 1 to {_MAX_PATH} characters, like {EXAMPLE_CSI_PATH}")
    parts = path.split("/")
    if parts and parts[-1] == CSI_FILE:
        parts = parts[:-1]
    shape = (
        f"csi_path must be sites/<site>/<env>/mces/<mce>/<cluster>/{CSI_OPERATOR}[/{CSI_FILE}] or "
        f"sites/<site>/<env>/mces/<mce>/{IN_CLUSTER}/{CSI_OPERATOR}[/{CSI_FILE}], from the sig's root"
    )
    if len(parts) == 6 and parts[0] == "sites" and parts[3] == "upi" and parts[5] == CSI_OPERATOR:
        raise Day2PathError(
            "a UPI cluster's csi folder is not supported: allocate- and release-pflex-segment serve hosted clusters "
            f"and MCEs only ({shape})"
        )
    if len(parts) != 7 or parts[0] != "sites" or parts[3] != "mces" or parts[6] != CSI_OPERATOR:
        raise Day2PathError(shape)
    site, env, mce, folder = parts[1], parts[2], parts[4], parts[5]
    kind = KIND_MCE if folder == IN_CLUSTER else KIND_HOSTED
    cluster_folder = None if kind == KIND_MCE else folder
    problem = parts_problem(site=site, env=env, kind=kind, mce=mce, cluster_folder=cluster_folder)
    if problem is not None:
        raise Day2PathError(f"{problem}; {shape}")
    return CsiLocation(
        site=site, env=env, kind=kind, mce=mce, cluster_folder=cluster_folder,
        cluster=segments_manager_name(mce if kind == KIND_MCE else folder),
    )


def registering_folder(*, site: str, env: str, kind: str, mce: str, cluster_folder: str | None) -> str:
    """The folder whose presence REGISTERS the cluster in a sig, as day2's generators find it.

    A hosted cluster is its own folder under the MCE's. An MCE is the MCE's
    folder: its in-cluster application is rendered for every MCE folder, and
    git keeps no empty `in-cluster/`, so that subfolder need not exist yet.
    """
    mce_folder = "/".join(["sites", site, env, "mces", mce])
    return mce_folder if kind == KIND_MCE else f"{mce_folder}/{cluster_folder}"


def cluster_folder_path(*, site: str, env: str, kind: str, mce: str, cluster_folder: str | None) -> str:
    """The folder a cluster's operator folders sit in: the hosted cluster's, or the MCE's `in-cluster`."""
    return "/".join(["sites", site, env, "mces", mce, IN_CLUSTER if kind == KIND_MCE else str(cluster_folder)])


def csi_folder_path(*, site: str, env: str, kind: str, mce: str, cluster_folder: str | None) -> str:
    """`<cluster folder>/csi`, in the block sig: what release-pflex-segment requires GONE from the branch."""
    folder = cluster_folder_path(site=site, env=env, kind=kind, mce=mce, cluster_folder=cluster_folder)
    return f"{folder}/{CSI_OPERATOR}"


def csi_file_path(*, site: str, env: str, kind: str, mce: str, cluster_folder: str | None) -> str:
    """`<cluster folder>/csi/csi.yaml`, in the block sig."""
    folder = csi_folder_path(site=site, env=env, kind=kind, mce=mce, cluster_folder=cluster_folder)
    return f"{folder}/{CSI_FILE}"


def nncp_folder_path(*, site: str, env: str, kind: str, mce: str, cluster_folder: str | None) -> str:
    """`<cluster folder>/nncp-pf`, in the redbull sig: release-pflex-segment deletes it whole."""
    folder = cluster_folder_path(site=site, env=env, kind=kind, mce=mce, cluster_folder=cluster_folder)
    return f"{folder}/{NNCP_PF_OPERATOR}"


def nmstate_folder_path(*, site: str, env: str, kind: str, mce: str, cluster_folder: str | None) -> str:
    """`<cluster folder>/nmstate`, in the redbull sig: release-pflex-segment deletes it whole for a
    HOSTED cluster only (an MCE's nmstate is the sig's `defaults/mces/`, never touched)."""
    folder = cluster_folder_path(site=site, env=env, kind=kind, mce=mce, cluster_folder=cluster_folder)
    return f"{folder}/{NMSTATE_OPERATOR}"


def release_folder_paths(*, site: str, env: str, kind: str, mce: str, cluster_folder: str | None) -> list[str]:
    """The redbull sig folders release-pflex-segment deletes for the cluster, in this order:
    nncp-pf's, then (a hosted cluster only) nmstate's."""
    parts = {"site": site, "env": env, "kind": kind, "mce": mce, "cluster_folder": cluster_folder}
    folders = [nncp_folder_path(**parts)]
    if kind == KIND_HOSTED:
        folders.append(nmstate_folder_path(**parts))
    return folders


def nncp_values_path(*, site: str, env: str, kind: str, mce: str, cluster_folder: str | None) -> str:
    """`<cluster folder>/nncp-pf/values.yaml`, in the redbull sig."""
    folder = nncp_folder_path(site=site, env=env, kind=kind, mce=mce, cluster_folder=cluster_folder)
    return f"{folder}/{NNCP_VALUES_FILE}"


def nmstate_values_path(*, site: str, env: str, kind: str, mce: str, cluster_folder: str | None) -> str:
    """`<cluster folder>/nmstate/values.yaml`, in the redbull sig, beside nncp-pf's.
    Written for a hosted cluster only; the path is built for either kind."""
    folder = nmstate_folder_path(site=site, env=env, kind=kind, mce=mce, cluster_folder=cluster_folder)
    return f"{folder}/{NMSTATE_VALUES_FILE}"


def nncp_deploy_config_paths(*, site: str, env: str, kind: str, mce: str, cluster_folder: str | None) -> list[str]:
    """Where day2 looks for nncp-pf's deploy config (the chart to render) for this cluster.

    day2's operators template stacks `<operator>/<operator>.yaml` from the
    catalogue, the defaults and the cluster's own folder; with none of them the
    cluster's nncp-pf Application has no chart to render, whatever values.yaml says.
    """
    name = f"{NNCP_PF_OPERATOR}/{NNCP_PF_OPERATOR}.yaml"
    scope = "mces" if kind == KIND_MCE else "hosted-clusters"
    folder = cluster_folder_path(site=site, env=env, kind=kind, mce=mce, cluster_folder=cluster_folder)
    return [f"operators/{name}", f"defaults/all/{name}", f"defaults/{scope}/{name}", f"{folder}/{name}"]
