#!/usr/bin/env python3
"""Start release-pflex-segment for every csi.yaml a merge request DELETES, and wait for the runs.

The `block` sig's CI step, allocate_pflex_segment.py's mirror. block takes its csi operator
away from a cluster by deleting the cluster's csi folder —
`sites/<site>/<env>/mces/<mce>/<cluster>/csi/` (a hosted cluster) or
`sites/<site>/<env>/mces/<mce>/in-cluster/csi/` (the MCE itself) — on a feature branch, through
a merge request. For each csi.yaml the branch deletes compared with the merge request's target:

  1. REFUSE a cluster this merge request also ADDS a csi.yaml for (its csi folder moved): a
     release and an allocation of one cluster in one merge request undo each other. Move it in
     two merge requests — delete the folder and merge, then add it.
  2. PRE-CHECK in the Segments Manager (public GET, no token): if the cluster is on no
     PowerFlex array AND the workflow's last run for it COMPLETED, there is nothing to do —
     no run is started.
  3. Otherwise START the workflow:
       POST /workflows/segment-lifecycle/release-pflex-segment
            {"csi_path": "<the file>", "branch": "<this branch>"}
     The workflow refuses while anything of the csi folder is left on the branch, and while
     csi.yaml on the target branch names another array than the cluster is on. A run already
     going for that cluster (409) is adopted: its id is deterministic.
  4. POLL every run at once (GET /workflows/runs/{id}) until each closes or the deadline.

The job FAILS when any run fails, is refused (a moved cluster; 422; 423 while the cluster's
allocate-pflex-segment runs), or is still running at the deadline — after every run's outcome
is printed. A UPI cluster's csi.yaml is logged and ignored.

The pre-check is an optimisation, never a judge: whenever it cannot PROVE the cluster is
done (the Segments Manager or the runs API unreadable, the cluster still on an array, no
completed run on record) the workflow is started and gives the real answer — a run with
nothing left to do completes green.

The mechanics are pflex_ci.py's, beside this file. Stdlib only, Python 3.10+, the same
configuration as allocate_pflex_segment.py (WORKFLOWS_API_URL, SEGMENTS_MANAGER_URL, the merge
request's branches, PFLEX_TIMEOUT_SECONDS, PFLEX_POLL_SECONDS, PFLEX_CI_TLS_VERIFY). Files may
also be given as arguments, to run it by hand on chosen csi.yaml paths.
"""

from __future__ import annotations

import os
import sys

import pflex_ci
from pflex_ci import TERMINAL_FAILURES, VENDOR, Api, Target, log

WORKFLOW = "release-pflex-segment"
_ADDED: dict[str, set[str] | None] = {}


def deleted_files(default_branch: str) -> list[str]:
    """Files this branch DELETES compared with the default branch (pflex_ci.changed_files)."""
    return pflex_ci.changed_files(default_branch, "D")


def select(paths: list[str]) -> list[Target]:
    """The csi.yaml files to act on, in order; UPI ones are logged and dropped."""
    return pflex_ci.select(paths, WORKFLOW)


def added_clusters(default_branch: str) -> set[str] | None:
    """The clusters this branch ADDS a csi.yaml for; None when git cannot say (a run by hand)."""
    if default_branch not in _ADDED:
        try:
            _ADDED[default_branch] = {
                target.cluster for target in pflex_ci.select(pflex_ci.changed_files(default_branch, "A"), WORKFLOW)
            }
        except RuntimeError as exc:
            log(f"  could not list what this branch adds ({exc}); a moved csi folder is not looked for")
            _ADDED[default_branch] = None
    return _ADDED[default_branch]


def prepare(target: Target, default_branch: str) -> None:
    """Refuse a cluster whose csi folder this merge request also ADDS somewhere else."""
    added = added_clusters(default_branch)
    if added and target.cluster in added:
        target.action = "refuse"
        target.reason = (
            f"this merge request deletes {target.sm_cluster}'s csi folder AND adds one for it elsewhere — "
            "a release and an allocation of one cluster in one merge request undo each other. Move it in two: "
            "delete the folder and merge, then add it in a new merge request"
        )


def precheck(target: Target, segments_manager: Api, workflows: Api) -> None:
    """Decide start / adopt / skip for one target; skip ONLY on proof (fail open)."""
    holding = pflex_ci.arrays_holding(segments_manager, target.sm_cluster)
    if holding is None:
        target.action, target.reason = "start", "the Segments Manager could not be read; the workflow decides"
        return
    run = pflex_ci.last_run_status(workflows, target.workflow_id)
    if run == "RUNNING":
        target.action, target.reason = "adopt", "a release is in flight — waiting for it"
        return
    if holding:
        target.action, target.reason = "start", f"{target.sm_cluster} is attached to {', '.join(holding)}"
        return
    off = f"on no {VENDOR} array"
    if run == "COMPLETED":
        target.action, target.reason = "skip", f"{off}, its last release COMPLETED"
    elif run == "NONE":
        target.action, target.reason = "start", f"{off}, no release on record — the workflow clears the redbull sig"
    elif run in TERMINAL_FAILURES:
        target.action, target.reason = "start", f"{off}, but its last release {run} — starting it again"
    else:
        target.action, target.reason = "start", f"{off}, its last release's status unreadable ({run}) — starting it"


def describe_result(result: dict) -> list[str]:
    if result.get("released"):
        lines = [f"released from storage array {result.get('storage_name')}"]
        for segment in result.get("segments") or []:
            if isinstance(segment, dict):
                lines.append(f"  freed vlan {segment.get('vlan_id')}: {segment.get('segment')}")
    else:
        lines = [f"on no {VENDOR} array: nothing released"]
    if result.get("changed"):
        lines.append(f"removed from the redbull sig, commit {result.get('commit_sha')}:")
        lines.extend(f"  {path}" for path in result.get("removed_paths") or [])
    else:
        lines.append("nothing left in the redbull sig: nothing pushed")
    lines.extend(f"WARNING: {warning}" for warning in result.get("warnings") or [])
    return lines


JOB = pflex_ci.Job(
    workflow=WORKFLOW,
    diff_filter="D",
    changed="deleted",
    prepare=prepare,
    precheck=precheck,
    describe=describe_result,
    nothing="nothing to release",
    done="Every csi.yaml deleted on this branch has its storage networks released.",
    not_done="did not get their storage networks released",
)


def main(argv: list[str] | None = None, env: dict[str, str] | None = None) -> int:
    _ADDED.clear()
    return pflex_ci.run(JOB, list(sys.argv[1:] if argv is None else argv), dict(os.environ) if env is None else env)


if __name__ == "__main__":
    sys.exit(main())
