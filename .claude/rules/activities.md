---
paths:
  - "activities/**"
---
# Activities: `activities/<limb>/`

One deployment, image, dependency set and credential set per limb. Rationale:
CLAUDE.md §1, §2, §5, §6, §7. Checker ids in brackets.

- **Three declarations by one name**: the stub in `shared/interfaces/<limb>.py`, the
  implementation in `activities/<limb>/activities.py`, the entry in that limb's
  `worker_init.py`. `test_contract.py` and `test_worker_registration.py` pin them. [AC006, IF005, EP003]
- **`activities.py` is thin**: settings, `activity.logger`, a call into a technology
  module. Each `<technology>.py` takes PLAIN parameters and holds no settings and no Temporal.
- **`async def` only**; blocking work through asyncio. [AC004, AC005]
- **`activity.logger` only**. [AC003]
- **Idempotent, always**: server-side key, check-before-create on IDENTITY, re-read and
  compare the meaning, compare-and-set for shared records. "Already done" is success.
- **Classify every failure**: deterministic answers raise a class from
  `shared/exceptions.py` that the workflow lists as non-retryable; everything else is
  transient. "Not there yet" from something polled is a typed result, not an exception.
- **Bounded error text**: an HTTP body or a dependency's message enters an exception as a
  slice or through a bounding helper, never whole — history records it verbatim, and
  Temporal fails an activity error over 2 MiB as non-retryable "Failure exceeds size
  limit.". [AC007]
- **Long machine waits** are one heartbeating activity that resumes from its heartbeat details.
  Decide which clock its deadline runs on: a wall clock since the first attempt also runs through
  an outage; "the cluster had this long to finish" counts only the time between two polls that
  both answered (`await_vm_gone`). What it watches comes in its request, from the run's history.
- **HTTP**: an `httpx.AsyncClient` per call, inside it, `timeout=` below the activity's
  `start_to_close_timeout`. [AC001, AC002]
- **GitLab is the only git provider** (CLAUDE.md §4): no GitHub client, no setting choosing
  a provider, no layout only another provider needs. A project is its clone URL's whole
  path (subgroups included), URL-encoded as one segment; tested against the dev cluster's GitLab.
- **Subprocesses and secrets**: `asyncio.create_subprocess_exec` under a timeout, a fresh
  `TemporaryDirectory` per attempt, every token scrubbed from error text BEFORE the
  exception is built.
- **Git only through `activities/git_repo.py`**: a WRITER opens one `fresh_clone` (day1
  `main`: `day1_repo.fresh_main`) per attempt, worked through its `Clone`, and its block
  reaches `commit_and_push`; a READER takes `git_repo.snapshot` (day1 `main`:
  `day1_repo.main_snapshot`), which asks the remote for its head every time and clones only
  when it moved, and returns the `revision` it read. The limb's module keeps only its file
  and its "already done" rule. No generic git activities (CLAUDE.md §5). [AC008]
  A read of a SHORT-LIVED branch (a caller's feature branch, a branch per cluster) takes
  `git_repo.read_once`: a throwaway clone whose `BranchTree` cannot push, where a
  snapshot would keep one clone per branch for the pod's life. Never a marked
  read-only `fresh_clone` (retired 2026-12-06).
- **The day2 sig tree is spelled in `shared/day2_paths.py`** (a cluster's folder, its csi
  file, its nncp-pf values): a limb module builds a sig path with its helpers and
  re-validates the typed parts it is handed (`sig_tree.location`,
  `Day2PathInvalidError`), never from a literal. [AC009]
- **day1 is read only through `Day1`** (`activities/day1_repo.py`): no day1 path literal
  (`sites/`, `mces/`, `hostedClusters`) in any other module of `activities/` or
  `workflow_domains/`; a write builds its path with `day1_repo.mce_dir` /
  `cluster_file_path`; a workflow whose limb has no day1 token calls `list_day1_clusters`.
  Procedure: the skill's references/day1-reads.md. [AC009]
- **Settings**: `<Limb>ActivitySettings()` at module level (fail-fast). A new key goes in
  the limb's OWN module `shared/settings/<limb>.py` (imported from that module, never from
  the package), `.env.example`, `tests/conftest.py` and the chart, which ships first.
- **RBAC** (per-MCE and per-KV-cluster limbs): a new verb or resource is a row in the chart
  README's table and a rule in the chart's `rbac.yaml`, each from a call in the code.
- **Dependencies** go in this limb's `requirements.txt` and Dockerfile, never in `shared/`.
- **Docs in the same change**: the page of every workflow that calls the activity
  (dependencies and failures sections), the chart README, CLAUDE.md §4 for a new dependency.
