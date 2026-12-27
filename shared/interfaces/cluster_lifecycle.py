"""Cluster-lifecycle activity signatures — the typed contract, no implementations.

The real implementations live in activities/cluster_lifecycle/activities.py and
are registered against these names on the cluster-lifecycle activity queue, on
the hub. Workflows import THESE for type-checked activity references.
"""

from __future__ import annotations

from temporalio import activity

from shared.models.cluster_lifecycle import (
    ClusterFilePublishRequest,
    ClusterFileRef,
    ClusterShortcut,
    ClusterShortcutRequest,
    ClusterTarget,
    ClusterTargetRequest,
    Day1ClusterList,
    Day1ClusterQuery,
    Day2SigRegistration,
    Day2SigRegistrationRequest,
    MergeRequestRef,
    MergeRequestRequest,
    MergeRequestState,
)
from shared.models.segment_lifecycle import (
    CsiFolder,
    CsiFolderRequest,
    CsiRemoval,
    CsiRemovalRequest,
    NncpRemoval,
    NncpRemovalRequest,
    NncpTarget,
    NncpTargetRequest,
    NncpValuesPublication,
    NncpValuesRequest,
)
from shared.models.vm_lifecycle import KvClusterList, KvClusterListRequest
from shared.models.upi_lifecycle import MceFolderCheckRequest, MceFolderPublishRequest, MceFolderRef


@activity.defn
async def inspect_cluster_target(request: ClusterTargetRequest) -> ClusterTarget:
    """Read day1 `main` for where the cluster goes, and refuse what the chart would.

    Reads `main` at its head (cloned only when it moved since this worker last
    read it), finds the ONE `sites/<site>/mces/<mce>` folder named exactly
    `request.mce` (iterated, never globbed with input), refuses a cluster whose
    `hostedClusters/<cluster>.yaml` already exists there, and validates the
    YAML text against the merged value layers the way the hostedclusters-setup
    chart renders them: `mastertag`, a non-empty `nodepool`, the three `owner`
    fields, no `vlanId`/`dhcp_values`/`mcConfigMap`/`tuningConfigmap`/`AutomateAllocation`, a
    `clusterName` only if it equals the derived one, config names that are
    DNS-1123 labels, no duplicate keys, no `day2.copy_to_sigs`. Derives the
    config names, and returns the day2 sigs — this worker's DAY2_SIGS, the
    chart's `config.day2Sigs`, never a key of the file — with the environment
    folder they get.

    Observe-only, so trivially idempotent. Raises MceFolderNotFoundError,
    AmbiguousMceFolderError, ClusterAlreadyProvisionedError and
    ClusterValuesRejectedError (the message lists EVERY reason) — all
    deterministic, non-retryable; a clone failure is the retryable
    ValuesRepoGitError.
    """
    ...


@activity.defn
async def publish_cluster_file(request: ClusterFilePublishRequest) -> ClusterFileRef:
    """Put the cluster file — the text plus the allocation block — on its own branch.

    Branch `provision-cluster/<cluster>`. Absent on the remote: cloned from
    `main`, the file written, committed WITHOUT `[skip ci]` (the day1 chain must
    run on the branch and render the MachineConfigs onto it) and pushed, which
    creates the branch. Present: cloned, and the file compared SEMANTICALLY —
    its YAML mapping, with the `mcConfigMap` and `tuningConfigmap` keys the
    day1 chain appends dropped, must equal the assembled text's — then `changed=False` and nothing
    pushed; anything else is ClusterFileConflictError (deterministic): a
    different spec on the branch, a branch without the file, a file that does
    not parse. A rejected push (the branch moved) is the retryable
    ValuesRepoGitError and the retry re-clones.
    """
    ...


@activity.defn
async def ensure_merge_request(request: MergeRequestRequest) -> MergeRequestRef:
    """The open GitLab merge request from the branch to `main`: found by source
    branch when one is open, else created with `remove_source_branch`.

    Idempotent by find-before-create. Raises GitProviderAuthError (401/403) and
    GitProviderRequestRejectedError (400/404/422: the provider refused the
    request as sent — a missing target branch, a project the token cannot see),
    both deterministic; a 409 (a merge request born between the find and the
    create), a 5xx or an unreachable provider is the retryable GitProviderError,
    and the retry finds what was created.
    """
    ...


@activity.defn
async def get_merge_request_state(merge_request: MergeRequestRef) -> MergeRequestState:
    """Read the merge request back: open, merged (with the merge commit) or closed.

    Read-only, so trivially idempotent. Raises GitProviderAuthError and
    GitProviderRequestRejectedError (404: the merge request is gone), both
    deterministic; anything else is the retryable GitProviderError.
    """
    ...


@activity.defn
async def register_cluster_in_day2_sig(request: Day2SigRegistrationRequest) -> Day2SigRegistration:
    """Create `sites/<site>/<env>/mces/<mce>/<cluster>/.gitkeep` in the sig's GitLab
    project, on its default branch — how day2 learns a cluster exists (there is
    no registration file, only the folder; APPLY-DAY2-COPY).

    The repo is DAY2_SIG_REPO_URL_TEMPLATE with `{sig}` filled in (one project per
    sig, the tree at its root); the default branch is read from the remote
    (`ls-remote --symref HEAD`). Idempotent: a folder already there is success
    with `created=False` and nothing pushed. The push goes straight to the
    default branch, bypassing the sig's merge-request lint by design. A rejected
    push — the branch moved, or a token whose role may not push the protected
    branch — is the retryable ValuesRepoGitError and the retry re-clones.
    """
    ...


@activity.defn
async def ensure_cluster_shortcut(request: ClusterShortcutRequest) -> ClusterShortcut:
    """The cluster's console shortcut (go-link) in the shortcuts service: `request.shortcut`
    pointing at CLUSTER_CONSOLE_URL_TEMPLATE with `{cluster}` = `request.cluster`,
    created with `username` SHORTCUT_OWNER.

    Find-before-create (`GET /check/<name>`), then the create (`POST /create`) and
    a read-back check: success only once the service reports the name taken by
    SHORTCUT_OWNER. Already taken by SHORTCUT_OWNER is success, `created=False`,
    nothing posted. Raises ShortcutTakenError (another owner holds the name —
    deterministic, non-retryable); EVERY other failure, refusals included, is the
    retryable ShortcutsApiError (the run is past its merge and cannot be re-run).
    """
    ...


# --- shared with the upi-lifecycle domain -------------------------------------------------
#
# create-upi-cluster (workflow_domains/upi_lifecycle/create_upi_cluster.py) adds a new
# MCE to day1's list of MCEs through THIS limb: it holds the day1 token and the GitLab
# merge-request client (an activity lives where its credential is, CLAUDE.md §2). The
# merge request itself is ensure_merge_request / get_merge_request_state above.


@activity.defn
async def check_mce_folder(request: MceFolderCheckRequest) -> None:
    """Refuse, before the cluster is built, the day1 folder publish_mce_folder would refuse after.

    Same rules and errors as below, for all that is known before the install (the
    version is not): `values` must be one YAML mapping, the site folder must exist
    at `main`, no other site may hold an MCE of that name, and a folder already at
    `main` or on the branch must carry these values. Read-only.
    """
    ...


@activity.defn
async def publish_mce_folder(request: MceFolderPublishRequest) -> MceFolderRef:
    """Put a new MCE's day1 folder — `sites/<site>/mces/<mce>/values.yaml` and
    `version.yaml` (`mastertag: <version>`) — on its own branch.

    At day1 `main`: the site folder must exist (Day1SiteNotFoundError); an MCE
    folder of that name under ANOTHER site is MceFolderConflictError; the folder
    already at this site with the same content (YAML-equal) is a re-run past the
    merge: `on_main=True`, nothing pushed; with other content,
    MceFolderConflictError. Otherwise the branch (`create-upi-cluster/<mce>`):
    absent, cloned from `main`, both files written, committed and pushed, which
    creates it; present, its files compared the same way — equal is
    `changed=False`, anything else MceFolderConflictError. No `hostedClusters/`
    folder is written: an empty file there breaks the MCE's ApplicationSet, and a
    missing folder is an MCE with no hosted clusters. A rejected push is the
    retryable ValuesRepoGitError and the retry re-clones.
    """
    ...


# --- shared with other domains ----------------------------------------------------------


@activity.defn
async def list_day1_clusters(query: Day1ClusterQuery) -> Day1ClusterList:
    """The hosted clusters day1 `main` describes, filtered by site, env, kind and zone.

    Lives in THIS limb because it reads the day1 repo — whose URL and token
    already sit on the cluster-lifecycle limb. A workflow of another domain
    calls it with task_queue=CLUSTER_LIFECYCLE_ACTIVITY_QUEUE rather than a
    second deployment holding a copy of that credential. A new question about
    day1 is a new filter on the query (and a method of activities/day1_repo.py's
    `Day1`), never a new activity. Not a generic git activity: no clone crosses
    it and it writes nothing; it answers typed facts about one commit, and the
    answer carries that commit (`revision`).

    `kind` `kv` is a cluster under a SEED folder (`ocp4-<lifecycle>-seed-<site>-<zone>-<id>`, zone
    `az<N>`), never one named kubevirt; `hc` is one under any other folder. A
    kv entry whose NodePools do not all label their nodes with the seed's zone,
    or whose name is off the convention or disagrees with its seed's site, zone
    or lifecycle, is listed WITH its `problems`.

    Observe-only, so trivially idempotent. The remote is asked for `main`'s
    head on every call and cloned only when it moved (git_repo.snapshot), so
    calls arriving together cause one clone. A filter that matches nothing is
    an empty list. Raises a NON-RETRYABLE ApplicationError of type
    Day1QueryInvalidError for a filter that is not a token of the naming
    convention (refused before any git call); a clone failure is the
    retryable ValuesRepoGitError, a day1 without `main` ValuesBranchNotFoundError.
    """
    ...


# --- shared with the vm-lifecycle domain ------------------------------------------------
#
# create-vm (workflow_domains/vm_lifecycle/create_vm.py) asks THIS limb which KV
# clusters a zone has: the limb holds the day1 token, and the worker inside a
# KV cluster holds none (the get_inventory_segment precedent — an activity lives
# where its credential is, CLAUDE.md §2).


@activity.defn
async def list_kv_clusters(request: KvClusterListRequest) -> KvClusterList:
    """The KV clusters of (lifecycle, site, zone) as day1 `main` lists them, OLDEST FIRST, with
    the placement buffer every run of the zone must use.

    The zone's clusters are the files of its seeds' folders of that lifecycle (create-vm
    always asks for `prod` since 2026-12-19: seeds and KV clusters are prod whatever the
    MCE's lifecycle; a zone may have several seeds, `-a`, `-b`, whose clusters are
    ordered together):
    `sites/<site>/mces/ocp4-<lifecycle>-seed-<site>-<zone>-<id>/hostedClusters/`
    (`Day1.kv_clusters`, activities/day1_repo.py), read on the commit-keyed
    snapshot of `main`: the remote is asked for its head every time, and a
    clone happens only when the head moved. Each file is one entry, sorted by
    the sequence letter its name ends with. An entry's `zone` is set only when
    its name — `ocp4-<lifecycle>-kv-<site>-<zone>-<id>`, which also gives its
    `id` — has the seed's site, zone and lifecycle (its NodePools' zone
    nodeLabels are not read); otherwise `problems` says why and the run never
    uses it. A zone with no such seed is an EMPTY list, never an error.
    `folder` names the seed folders as a pattern. `buffer_percent` is this
    worker's HEADROOM_BUFFER_PERCENT. Observe-only. Raises a NON-RETRYABLE
    ApplicationError of type Day1QueryInvalidError for a request without a
    lifecycle (a run recorded before the field: refused, never guessed), before
    any git call; the retryable ValuesRepoGitError / ValuesBranchNotFoundError
    (unreachable, or no `main`: waited out).
    """
    ...


# --- shared with the segment-lifecycle domain -------------------------------------------
#
# allocate-pflex-segment (workflow_domains/segment_lifecycle/allocate_pflex_segment.py)
# reads the `block` sig and writes the `redbull` sig through THIS limb: it holds
# the day2 token (DAY2_GIT_TOKEN, else the group token), and the
# segment-lifecycle limb runs no git at all (CLAUDE.md §2: an activity lives
# where its credential is). The sigs and the operator folders are constants of
# shared/day2_paths.py, never part of a request: a caller chooses a cluster,
# not a repo or a path.


@activity.defn
async def read_csi_folder(request: CsiFolderRequest) -> CsiFolder:
    """Read the cluster's `csi/csi.yaml` on `request.branch` of the block sig
    and return the storage array it points at.

    The storage name is the file name of csi.yaml's `extraValuesFile`,
    `values-<storage-name>.yaml` (directories before it are allowed); it is
    taken from that one file only. The branch is the CALLER's (block's
    pipeline runs on a feature branch), so nothing of the read is cached: one
    throwaway clone per attempt, and the result carries the commit it read.

    Because that branch is caller-named on an API with no auth, the file must
    be a regular file inside the clone (a symlink is refused, never followed)
    of at most 256 KiB, and the YAML parser's own text never enters an error.

    Observe-only, so trivially idempotent. Raises, all deterministic:
    Day2PathInvalidError (parts or a branch that could not name one folder or
    one branch; before any git call), CsiFileNotFoundError (no such regular
    file on the branch), CsiStorageNameError (not one mapping, no
    `extraValuesFile`, or not of that form), and ValuesBranchNotFoundError (no
    such branch) — which THIS call's workflow lists as non-retryable, since
    the caller named the branch. An unreachable repo or a refused token is the
    retryable ValuesRepoGitError.
    """
    ...


@activity.defn
async def inspect_nncp_target(request: NncpTargetRequest) -> NncpTarget:
    """Read the redbull sig's default branch for where the cluster's nncp-pf
    goes, and refuse a cluster that is not registered there.

    The folder that REGISTERS the cluster must exist: a hosted cluster's own
    `…/mces/<mce>/<cluster>`, and for an MCE the MCE's `…/mces/<mce>` (its
    `in-cluster` subfolder may be created by the write: git keeps no empty
    folder). Also reports whether `nncp-pf/values.yaml` is already there and
    the first deploy config for nncp-pf day2 would find for the cluster
    (None: nothing renders the operator yet).

    Observe-only: the remote is asked for the branch's head every call and
    cloned only when it moved (git_repo.snapshot); the answer carries that
    commit. Raises Day2PathInvalidError and NncpClusterFolderMissingError
    (deterministic, non-retryable). An unreachable repo is the retryable
    ValuesRepoGitError; a sig without its default branch
    ValuesBranchNotFoundError, retried (a repo to fix).
    """
    ...


@activity.defn
async def publish_nncp_values(request: NncpValuesRequest) -> NncpValuesPublication:
    """Write the cluster's `nncp-pf/values.yaml` on the redbull sig's default
    branch: `cluster_seg` and one `id`/`ip` pair per storage network, in the
    order given. For a HOSTED cluster, also an EMPTY `nmstate/values.yaml`
    beside it whenever it is missing — in the same commit, or a commit of it
    alone when nncp-pf's already records these values. Never for an MCE (the
    sig's `defaults/mces/` deploys nmstate to every MCE). `nmstate_path` on the
    answer names it when this push wrote it.

    ONE fresh clone per attempt holds every check and the push. The
    registering folder is checked again THERE: gone since inspect_nncp_target,
    nothing is created. Idempotent by comparing what the file MEANS: an
    existing file whose `cluster_seg` and `segments` (each `id` and `ip`)
    equal the request's is left as it is — other keys and comments a person
    added too; with nothing else to write, `changed=False`, nothing pushed.
    Any other content is NncpValuesConflictError; the file is never
    overwritten. So is a symbolic link or a folder at a hosted cluster's
    nmstate values.yaml — all before anything is written.

    A push the remote rejects (the branch moved) is the retryable
    ValuesRepoGitError: the retry re-clones and meets its own files as
    "already so" if the push had landed. Raises Day2PathInvalidError,
    NncpClusterFolderMissingError and NncpValuesConflictError (deterministic,
    non-retryable); ValuesBranchNotFoundError is retried.
    """
    ...


# release-pflex-segment (workflow_domains/segment_lifecycle/release_pflex_segment.py),
# allocate-pflex-segment's undo, through the same limb and the same token.


@activity.defn
async def inspect_csi_removal(request: CsiRemovalRequest) -> CsiRemoval:
    """Check the cluster's whole `csi/` folder is GONE from `request.branch` of
    the block sig, and read what csi.yaml on the sig's DEFAULT branch says.

    The branch is the caller's (read once, never cached); the default branch is
    read through a snapshot. The csi folder still on the branch — csi.yaml, any
    other file, or a symbolic link at its path — is CsiFolderStillPresentError,
    naming what is left. On the default branch, a csi.yaml whose storage array
    cannot be read is CsiStorageNameError (a symbolic link, a non-file, an
    oversize or non-UTF-8 file included); no csi.yaml there is `storage_name`
    None, a normal answer (the merge request was already merged).

    Observe-only, so trivially idempotent. Raises, all deterministic:
    Day2PathInvalidError (before any git call), CsiFolderStillPresentError,
    CsiStorageNameError, and ValuesBranchNotFoundError (no such branch) — which
    THIS call's workflow lists as non-retryable, since the caller named the
    branch. An unreachable repo is the retryable ValuesRepoGitError.
    """
    ...


@activity.defn
async def remove_nncp_folders(request: NncpRemovalRequest) -> NncpRemoval:
    """Delete the cluster's `nncp-pf/` folder — and a HOSTED cluster's
    `nmstate/` — WHOLE, whatever they hold, on the redbull sig's default branch,
    in ONE commit. Never an MCE's nmstate (the sig's `defaults/mces/`), never
    anything else of the cluster's folder.

    ONE fresh clone per attempt holds the check and the push. A folder that is
    not there is already removed: nothing of it is pushed, and with none there
    `changed=False`, nothing pushed — a cluster folder that is gone included.
    A symbolic link on either path is NncpValuesConflictError, nothing removed.
    A push the remote rejects (the branch moved) is the retryable
    ValuesRepoGitError: the retry re-clones and finds the folders gone if the
    push had landed. Raises Day2PathInvalidError and NncpValuesConflictError
    (deterministic, non-retryable); ValuesBranchNotFoundError is retried.
    """
    ...
