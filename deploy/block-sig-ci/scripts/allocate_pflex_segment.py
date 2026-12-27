#!/usr/bin/env python3
"""Start allocate-pflex-segment for every csi.yaml a merge request ADDS, and wait for the runs.

The `block` sig's CI step. block deploys its csi operator to a cluster by adding
`sites/<site>/<env>/mces/<mce>/<cluster>/csi/csi.yaml` (a hosted cluster) or
`sites/<site>/<env>/mces/<mce>/in-cluster/csi/csi.yaml` (the MCE itself), always on a
feature branch, through a merge request. For each such file the branch adds compared with the
merge request's target branch:

  1. PRE-CHECK in the Segments Manager (public GET, no token): if the cluster is already
     attached to the array csi.yaml names AND the workflow's last run for it did not fail,
     there is nothing to do — no run is started.
  2. Otherwise START the workflow:
       POST /workflows/segment-lifecycle/allocate-pflex-segment
            {"csi_path": "<the file>", "branch": "<this branch>"}
     A run already going for that cluster (409) is adopted: its id is deterministic.
  3. POLL every run at once (GET /workflows/runs/{id}) until each closes or the deadline.

The job FAILS when any run fails, is refused (422; 423 while the cluster's
release-pflex-segment runs), or is still running at the deadline —
after every run's outcome is printed. A UPI cluster's csi.yaml is logged and ignored
(allocate-pflex-segment serves hosted clusters and MCEs only).

The pre-check is an optimisation, never a judge: whenever it cannot PROVE the cluster is
done (the Segments Manager or the runs API unreadable, csi.yaml not understood, the
cluster on no array or on another one) the workflow is started and gives the real answer.

The mechanics both PowerFlex jobs share — which files, the two APIs, start, poll, the exit
code — are pflex_ci.py's, beside this file; release_pflex_segment.py is the other job.

Stdlib only (no pip in the air-gap), Python 3.10+. Configuration, from the environment:
  WORKFLOWS_API_URL       workflows-orchestrator-api base URL               (required)
  SEGMENTS_MANAGER_URL    Segments Manager base URL, for the pre-check      (required)
  CI_MERGE_REQUEST_SOURCE_BRANCH_NAME   the branch the workflow reads csi.yaml on (set by
                          GitLab in a merge-request pipeline and its children; else
                          CI_COMMIT_BRANCH, for a branch pipeline or a run by hand)
  CI_MERGE_REQUEST_TARGET_BRANCH_NAME   what "added" is measured against (else
                          CI_DEFAULT_BRANCH, else `main`)
  PFLEX_TIMEOUT_SECONDS   how long to wait for the runs, default 1800
  PFLEX_POLL_SECONDS      seconds between status reads, default 10
  PFLEX_CI_TLS_VERIFY     `true` to verify TLS (off by default, as the air-gap's Routes)
Files may also be given as arguments, to run it by hand on chosen csi.yaml paths.
"""

from __future__ import annotations

import os
import re
import sys
import time  # noqa: F401 — the tests pause the job's waits through it (the one `time` module)
from pathlib import Path

import pflex_ci
from pflex_ci import LAYER2_PATH, RUNS_PATH, TERMINAL_FAILURES, VENDOR, Api, Target, log  # noqa: F401

WORKFLOW = "allocate-pflex-segment"
# The top-level key, at column 0, as the workflow reads it (its YAML parse is the judge).
EXTRA_VALUES_RE = re.compile(r"^extraValuesFile[ \t]*:(?P<value>.*)$", re.MULTILINE)
# `values-<storage-name>.yaml`: the workflow's own rule (activities/cluster_lifecycle/csi_folder.py).
VALUES_FILE_RE = re.compile(r"^values-(?P<storage_name>[A-Za-z0-9][A-Za-z0-9_.-]{0,99})\.yaml$")


def added_files(default_branch: str) -> list[str]:
    """Files this branch ADDS compared with the default branch (pflex_ci.changed_files)."""
    return pflex_ci.changed_files(default_branch, "A")


def select(paths: list[str]) -> list[Target]:
    """The csi.yaml files to act on, in order; UPI ones are logged and dropped."""
    return pflex_ci.select(paths, WORKFLOW)


def storage_name_from(text: str) -> str | None:
    """The array csi.yaml names (`extraValuesFile: …/values-<storage-name>.yaml`), or None when unsure.

    A line read, not a YAML parse: anything but ONE plain top-level value is "unsure",
    and unsure only means the workflow is started and reads it properly.
    """
    matches = EXTRA_VALUES_RE.findall(text)
    if len(matches) != 1:
        return None
    value = matches[0].strip()
    if value[:1] in ("'", '"'):
        quote = value[0]
        end = value.find(quote, 1)
        if end < 0 or value[end + 1:].strip()[:1] not in ("", "#"):
            return None
        value = value[1:end]
    else:
        value = re.split(r"\s+#", value, maxsplit=1)[0].strip()
    if not value or any(ch in value for ch in "{}[]&*!|>"):
        return None
    match = VALUES_FILE_RE.fullmatch(value.rsplit("/", 1)[-1])
    return match.group("storage_name") if match else None


def prepare(target: Target, _default_branch: str) -> None:
    """The array the added csi.yaml names, read from this checkout (the branch's own tree)."""
    try:
        target.storage_name = storage_name_from(Path(target.path).read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError) as exc:
        log(f"  could not read it here ({exc}); the workflow reads it on the branch")


def precheck(target: Target, segments_manager: Api, workflows: Api) -> None:
    """Decide start / adopt / skip for one target; skip ONLY on proof (fail open)."""
    if target.storage_name is None:
        target.action, target.reason = "start", "csi.yaml names no array this check can read; the workflow judges it"
        return
    holding = pflex_ci.arrays_holding(segments_manager, target.sm_cluster)
    if holding is None:
        target.action, target.reason = "start", "the Segments Manager could not be read; the workflow decides"
        return
    if target.storage_name not in holding:
        if holding:
            target.reason = (
                f"{target.sm_cluster} is attached to {', '.join(holding)}, not {target.storage_name}; "
                "the workflow reports it"
            )
        else:
            target.reason = f"{target.sm_cluster} is on no {VENDOR} array yet"
        target.action = "start"
        return
    run = pflex_ci.last_run_status(workflows, target.workflow_id)
    on = f"already on {target.storage_name}"
    if run in ("NONE", "COMPLETED"):
        target.action = "skip"
        target.reason = f"{on}, " + ("no run on record" if run == "NONE" else "its last run COMPLETED")
    elif run == "RUNNING":
        target.action, target.reason = "adopt", f"{on}, a run is in flight — waiting for it"
    elif run in TERMINAL_FAILURES:
        target.action, target.reason = "start", f"{on}, but its last run {run} — starting it again"
    else:
        target.action, target.reason = "start", f"{on}, its last run's status unreadable ({run}) — starting it"


def describe_result(result: dict) -> list[str]:
    lines = [f"storage array {result.get('storage_name')}, cluster_seg {result.get('cluster_seg')}"]
    for segment in result.get("segments") or []:
        if isinstance(segment, dict):
            lines.append(f"  vlan {segment.get('vlan_id')}: {segment.get('segment')}")
    if result.get("changed"):
        lines.append(f"{result.get('values_path')} written, commit {result.get('commit_sha')}")
    else:
        lines.append(f"{result.get('values_path')} already held these values: nothing pushed")
    lines.extend(f"WARNING: {warning}" for warning in result.get("warnings") or [])
    return lines


JOB = pflex_ci.Job(
    workflow=WORKFLOW,
    diff_filter="A",
    changed="added",
    prepare=prepare,
    precheck=precheck,
    describe=describe_result,
    nothing="nothing to allocate",
    done="Every csi.yaml added on this branch has its storage networks.",
    not_done="did not get their storage networks",
)


def main(argv: list[str] | None = None, env: dict[str, str] | None = None) -> int:
    return pflex_ci.run(JOB, list(sys.argv[1:] if argv is None else argv), dict(os.environ) if env is None else env)


if __name__ == "__main__":
    sys.exit(main())
