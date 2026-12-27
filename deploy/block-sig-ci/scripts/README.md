# PowerFlex storage networks from block's tenant CI

Adding a cluster's `csi/csi.yaml` to this repo deploys the PowerFlex csi operator to that
cluster. The cluster also needs the storage array's four networks: the Segments Manager has
to allocate them, and the `redbull` sig needs `nncp-pf/values.yaml` for the cluster. The
**allocate-pflex-segment** workflow does both. Deleting the cluster's csi folder takes the
operator away, and **release-pflex-segment** undoes it: it deletes the cluster's `nncp-pf/`
(and a hosted cluster's `nmstate/`) in the `redbull` sig and releases the cluster from its
array. This repo's tenant CI starts the release for every csi.yaml a merge request deletes and
the allocation for every one it adds, and the jobs fail if a workflow fails.

The source of truth for `.gitlab-ci-tenant.yml` and `scripts/` (`allocate_pflex_segment.py`,
`release_pflex_segment.py`, and `pflex_ci.py`, which both import) is the workflows repo,
`deploy/block-sig-ci/`, where they are tested. Copy them from there, from git (`git archive`,
or the files as committed, never a working tree's `__pycache__/`); do not edit them here.

## Where it runs

The platform's `.gitlab-ci.yml` (owned by the platform, CODEOWNERS) runs pipelines for merge
requests only. A plain push, including the merge to `main`, creates no pipeline. Its last job,
`tenant-ci` (stage `.post`, `strategy: depend`), runs this repo's `.gitlab-ci-tenant.yml` as a
child pipeline. That child runs only after the platform's checks (`default`: path-lint,
operator-refs-lint) passed: a merge request the platform's checks refuse starts nothing. Its
result is the merge request pipeline's result, so a red job here makes that pipeline red, and
with "Pipelines must succeed" on, that blocks the merge.

The tenant file has two jobs, in two stages, in this order:

1. `release-pflex-segment` (`scripts/release_pflex_segment.py`), then
2. `allocate-pflex-segment` (`scripts/allocate_pflex_segment.py`).

Release first, so a cluster's /24s are free before another cluster in the same merge request
takes from that array. If the release job fails, the allocate job does not run: the merge
request is red either way, and nothing is allocated behind a release the job refused.

Every job in that file needs the child-pipeline rule
(`$CI_PIPELINE_SOURCE =~ /^(pipeline|child_pipeline|parent_pipeline)$/`); both get it from the
hidden `.pflex-job` template. A job without it is dropped in the child, and an empty child fails
`tenant-ci`. For the same reason neither job has `rules:changes`: both run for every merge
request, and a job with nothing to do ends green in seconds. To add another tenant check, add
its stage to `stages:` and give the job the same rule.

## What a merge request pipeline does

Both jobs look at `csi.yaml` files the merge request's branch changes compared with its target
branch (`main`), measured from where the branch left it. Only two shapes count:

- `sites/<site>/<env>/mces/<mce>/<cluster>/csi/csi.yaml` (a hosted cluster)
- `sites/<site>/<env>/mces/<mce>/in-cluster/csi/csi.yaml` (the MCE itself)

A UPI cluster's csi.yaml is logged and ignored. An edit to a csi.yaml already on `main` starts
neither job.

### The release job: every csi.yaml the branch DELETES

1. It **refuses** a cluster the same merge request also adds a csi.yaml for (its csi folder
   moved, say to another MCE's folder). A release and an allocation of one cluster in one merge
   request would undo each other on every push. Move it in two merge requests: delete the folder
   and merge, then add it.
2. It **checks first**, in the Segments Manager (a public read, no token). If the cluster
   (`ocp4-<cluster>`) is on no PowerFlex array and the workflow's last release of it
   completed, nothing is started (`SKIPPED`). In every other case the workflow is started.
3. It **starts** `POST /workflows/segment-lifecycle/release-pflex-segment`
   `{"csi_path", "branch": "<the merge request's source branch>"}` for each file. The workflow
   refuses while anything of the cluster's csi folder is left on the branch — delete the WHOLE
   folder, not only csi.yaml — and while csi.yaml on `main` names another array than the
   cluster is on.
4. It **waits** for every run and prints each outcome: the array the cluster was released
   from, the freed /24s, and the files removed from the `redbull` sig.

### The allocate job: every csi.yaml the branch ADDS

1. It **checks first**. If the cluster is already attached to the array its csi.yaml names,
   and the workflow's last run for that cluster did not fail, nothing is started (`SKIPPED`).
2. It **starts** `POST /workflows/segment-lifecycle/allocate-pflex-segment`
   `{"csi_path", "branch"}` for each file. The workflow reads csi.yaml on that branch.
3. It **waits** for every run and prints each outcome: the array, the four /24s, and the
   commit in the `redbull` sig.

### Both jobs

- Each check is an optimisation, never a judge: whenever it cannot prove the cluster is done,
  including when it cannot read something, the workflow is started and gives the real answer.
- Every run of a job is started at once, then all are waited for together, at most
  `PFLEX_TIMEOUT_SECONDS`. The job fails if any run failed, was refused, or is still running at
  the deadline. A run still running carries on by itself, and the next pipeline waits for it.
- A run already going for the cluster (a 409) is waited for instead. A 423 — the cluster's OTHER
  pflex workflow is running (an allocation while a release runs, or the reverse) — is a refused
  start: the job fails, and a push after that run ended starts it again.
- A merge request from a fork is refused: the workflows read the branch in this repo, so push
  the branch here.

Every push to the merge request's branch runs the pipeline again. A cluster whose run failed is
started again by the next push once the cause is fixed. A cluster whose run completed is skipped.

**Do not merge a merge request whose pipeline is red.** Once a csi.yaml is on `main` it is
never "added" again, and once its deletion is merged it is never "deleted" again: a merge
request merged with its run failed needs the workflow started by hand. GitLab's "Pipelines must
succeed" setting enforces this. Every merge request in this repo gets a pipeline, so turning
that setting on blocks nothing else.

**A merge request that deletes a csi folder is meant to be merged.** Its release runs before
the merge, so closing it instead leaves csi.yaml on `main` with the cluster's networks already
released, and nothing allocates them again (the file is never "added" again): start
allocate-pflex-segment for that cluster by hand.

## Settings

| CI/CD variable | Required | Value |
|---|---|---|
| `WORKFLOWS_API_URL` | yes, **not Protected** | workflows-orchestrator-api, e.g. `https://workflows-orchestrator-api-redbull-workflows.apps.<hub>` |
| `SEGMENTS_MANAGER_URL` | yes, **not Protected** | the Segments Manager, e.g. `https://segments-manager-segments-manager.apps.<hub>` |
| `PFLEX_CI_IMAGE` | no | the jobs' image: Python 3.10+ **and git**. The default, `xxx/redbull-docker/quay.io/python-git-yq:3.10-slim`, is day1's image with its registry written as `xxx/`: **replace `xxx/` with the real registry** in `.gitlab-ci-tenant.yml`, or set this variable. An image without git (`python:3.11-alpine`, say) cannot work: the scripts diff the branch |
| `PFLEX_TIMEOUT_SECONDS` | no | how long a job waits for its runs, default `1800` |
| `PFLEX_POLL_SECONDS` | no | seconds between status reads, default `10` |
| `PFLEX_CI_TLS_VERIFY` | no | `true` to verify TLS. It is off by default, like the rest of the air-gap's clients |

A Protected variable reaches only pipelines of protected branches, and a merge request's
branch is a feature branch: the jobs would stop at "not set" on every merge request.

The jobs' runner tag is `824-shared-runners`, the platform's jobs' tag as the export shows it.
If this repo's `.gitlab-ci.yml` names another tag, use that one. The runner must be able to
reach both URLs. Neither service needs a token from these jobs: the workflows API has no auth,
and the Segments Manager's reads are public.

## Files

- `.gitlab-ci-tenant.yml` replaces the placeholder (`tenant-noop`) with the two stages and jobs.
- `scripts/release_pflex_segment.py` and `scripts/allocate_pflex_segment.py` are what the jobs
  run, and `scripts/pflex_ci.py` is what both import: the standard library only. They sit in
  `scripts/` like the ocp sig's tenant scripts. Nothing day2 reads looks there: the
  ApplicationSets read `sites/` and `defaults/`, and path-lint and operator-refs-lint read
  `sites/`, `defaults/` and `operators/`. Run one by hand on chosen files with
  `WORKFLOWS_API_URL=… SEGMENTS_MANAGER_URL=… CI_COMMIT_BRANCH=<branch> python3 scripts/<script>.py <csi.yaml>…`
  (by hand, the release job does not look for a moved csi folder).
