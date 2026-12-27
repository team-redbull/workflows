"""Deterministic workflow-id builders — ONE definition per id scheme.

Workflow ids are the dedup key for the whole system (a duplicate trigger while
running is rejected as already-started), so the scheme for each workflow must
exist in exactly one place.

The routers are the only callers today. They stay HERE, as pure string helpers,
rather than in a router module, because an id scheme must be importable from
BOTH sides of the sandbox boundary: a workflow file can never import a router
(FastAPI is not sandbox-safe), so the moment any workflow needs to build a
sibling's id — as the since-removed convert-segment once did, starting an
initialize-segment run per converted segment — a scheme defined router-side
would have to be duplicated. One definition, reachable from either side, costs
nothing to keep.
"""

from __future__ import annotations

from shared.models.segment_lifecycle import SegmentType


def initialize_segment_workflow_id(segment: str) -> str:
    """`initialize-segment-<network>`: natural dedup per segment.

    Prefixed with the WORKFLOW name, not the domain: another workflow in this
    domain acting on the same segment (release-segment, say) must get a
    distinct id, or it would collide with this one and be rejected as
    already-started.

    No type: a segment is created without one (it is stamped on at
    allocation), and the network is globally unique on its own. (The id used
    to be initialize-segment-<TYPE>-<network>, from when the type was part of
    the definition.)

    The CIDR mask is dropped from the id (e.g. 130.154.20.0/24 -> the id ends
    ...-130.154.20.0), so two requests for the same network address dedup
    regardless of how the mask was written.
    """
    network = segment.split("/", 1)[0]
    return f"initialize-segment-{network}"


def allocate_segment_workflow_id(segment_type: SegmentType, cluster: str) -> str:
    """`allocate-segment-<TYPE>-<cluster>`: natural dedup per (type, cluster).

    The id MUST carry the type: allocation is scoped by (cluster, site, type)
    in the Segments Manager — one cluster can hold one segment per type at a
    site — so a type-less id would make two legitimate allocations collide.
    """
    return f"allocate-segment-{segment_type.value}-{cluster}"


# The install run's ids carry the workflow name, then the MCE, then `_` before
# every further part: `add-server-to-mce-<mce>_<...>`. The MCE ends at the first
# `_` because a Kubernetes name cannot contain one, so a hub's runs all sit under
# `add-server-to-mce-<mce>_` and never under another hub's, even when one MCE's name
# extends another's (`ocp4-a`, `ocp4-a-b`). An id is not part of a run's replayed
# history, so neither adding the MCE nor renaming the workflow can break a run in
# flight. Runs started before either keep the ids they were started with — before
# the MCE, `install-server-name-<server>` and `install-server-<infraEnv>_<slot>`;
# before the rename to add-server-to-mce (2026-11-01), `install-server-<mce>_<...>`
# — and anything that counts runs by id has to look for those too until they have
# closed.
_ADD_SERVER_TO_MCE = "add-server-to-mce"


def add_server_to_mce_name_workflow_id(mce_cluster: str, server_name: str) -> str:
    """`add-server-to-mce-<mce>_<server>`: an install of ONE NAMED machine on one MCE.

    add-server-to-mce builds it for every name in `server_names`, one or a list,
    so one machine is one run however it is asked for: a second request for it
    while it installs on that MCE is a dedup hit, never a second run.

    The MCE is in the id so every run on a hub is found under one prefix,
    `add-server-to-mce-<mce>_`, and a hub never sees another's runs. Two hubs
    installing the SAME machine at once are no longer stopped by this id: the
    server-scan install lock stops the second.

    The MCE is followed by `_` because a Kubernetes name cannot contain it, so
    where the MCE ends is unambiguous. With `-` after it, the prefix
    `add-server-to-mce-ocp4-a-` would also match the runs of an MCE `ocp4-a-b`. A
    server name with an underscore is not a valid Kubernetes name, so a named id
    can not equal a pool id (`..._<infraEnv>_<slot>`) either.

    That name is LOWERCASED, which is not cosmetic: server-scan names carry an
    uppercase vendor serial, the run lowercases it to build the resource names,
    and an id that kept the original case would give ONE machine TWO ids
    depending on how a caller typed it. Both runs would then be accepted and
    both would race onto the same BareMetalHost — the exact collision this id
    exists to prevent. Two different servers cannot collide by lowercasing:
    server-scan names differ by more than case.
    """
    return f"{_ADD_SERVER_TO_MCE}-{mce_cluster}_{server_name.lower()}"


def add_server_to_mce_slot_workflow_id(mce_cluster: str, infra_env: str, slot: int) -> str:
    """`add-server-to-mce-<mce>_<infraEnv>_<slot>`: one of the PARALLEL draws from a pool.

    Every add-server-to-mce run that lets the pool pick is on a slot: `count: N`
    fills N free ones, and a request without `count` fills one. Keyed on the
    HUB, the CANDIDATE POOL and a slot number, and on none of the obvious
    other things:

    Not the machine, because it is not known when the run starts: which server
    gets installed is decided inside the workflow, by asking server-scan.
    Building the id from it would mean acquiring the server in the router
    first — putting the decision the run's outcome depends on outside the run,
    which is exactly the shape initialize-segment was changed to avoid. (It
    also would lose the walk to the next candidate when one is unusable.)

    The MCE IS in the id, since 2026-10-25. It was not before, and two MCEs
    filling an InfraEnv of the same name then shared ONE set of slots: a caller
    counting the open runs of its own pool counted the other hub's as well, and
    ordered too few. The slots are still a fixed, enumerable set (`_1`..`_100`),
    so a controller can ask Temporal about each id directly rather than search
    for them, and a search lags behind a start.

    The id does not stop two runs taking one machine; the install lock does,
    for any number of runs: server-scan takes it by compare-and-set on the
    document revision, refuses a live lock to any OTHER workflow id, and the
    run writes nothing until it holds it — a run that loses the race skips the
    machine (`reserved`) and tries its next candidate. So any number of slots
    may draw from one pool at once and still land on different machines.

    Pool draws used to be serialized on ONE id per pool, so a repeated request
    was a 409: first as the only defence against two runs drawing one machine
    (before the lock), then only to stop a double-click or a retried POST
    installing two. Dropped on 2026-10-24: its callers are people asking for one
    more server, and the 409 refused exactly that.

    `_` follows the MCE and joins the parts after it, for the reason
    add_server_to_mce_name_workflow_id gives.
    """
    return f"{_ADD_SERVER_TO_MCE}-{mce_cluster}_{infra_env}_{slot}"


def remove_server_from_mce_workflow_id(server_name: str) -> str:
    """`remove-server-from-mce-<server>`: one removal of a machine at a time.

    Keyed on the MACHINE, unlike add-server-to-mce: the server is named up front,
    and it is what two removals would race on. The distinct prefix keeps a
    removal from colliding with an install of the same server. Lowercased for
    the reason add_server_to_mce_name_workflow_id gives — one machine, one id, however
    a caller typed its uppercase serial.
    """
    return f"remove-server-from-mce-{server_name.lower()}"


def legacy_remove_server_workflow_id(server_name: str) -> str:
    """`remove-server-<server>`: remove-server-from-mce's id before 2026-11-01.

    Built for ONE caller: an uninstall started before the rename (type
    `UninstallServerWorkflow`) starts its remove-server child under the id,
    type and queue its history recorded, or its replay fails. Goes when that
    legacy type does.
    """
    return f"remove-server-{server_name.lower()}"


def uninstall_server_from_hc_workflow_id(server_name: str) -> str:
    """`uninstall-server-from-hc-<server>`: one uninstall of a machine at a time.

    Keyed on the MACHINE, like remove-server-from-mce: the server is named up front and
    it is what two uninstalls would race on — two runs deleting one Machine and
    waiting on one Agent. The `uninstall-` prefix is what keeps it apart from
    the other two ids of the same machine, and both distinctions matter:

      * `add-server-to-mce-<mce>_<server>` — an install and an uninstall of one
        machine are different operations, and refusing one because the other
        once ran (or is running) would be wrong in both directions;
      * `remove-server-from-mce-<server>` — uninstall-server-from-hc STARTS that id as its
        last step, an awaited child, so sharing it would make every uninstall
        collide with itself.

    Lowercased for the reason add_server_to_mce_name_workflow_id gives — one
    machine, one id, however a caller typed its uppercase serial.
    """
    return f"uninstall-server-from-hc-{server_name.lower()}"


def publish_infraenv_to_pxe_server_workflow_id(mce_cluster: str, infra_env: str) -> str:
    """`publish-infraenv-to-pxe-server-<mce>-<infraEnv>`: one publish of a boot entry at a time.

    Keyed on what it writes — ONE file per (MCE, InfraEnv) on the PXE VM — so
    two triggers for the same entry dedup, while the same InfraEnv name on two
    MCEs (two different files) does not serialize. Two runs racing would be
    harmless anyway (the PXE VM keeps the newer image), so this is dedup, not
    a safety lock.
    """
    return f"publish-infraenv-to-pxe-server-{mce_cluster}-{infra_env}"


def update_nodepool_workflow_id(cluster: str) -> str:
    """`update-nodepool-<cluster>`: one replicas change per hosted cluster at a time.

    Keyed on the CLUSTER, not on (cluster, InfraEnv kind): every kind's
    NodePools are in the one day1 file and the one Argo CD Application, so two
    kinds scaled at once would race on the file's compare-and-set and the
    sync would refuse the other's pending NodePools. A second request for the
    cluster while one runs is a 409. No MCE in it, for the reason
    upgrade_cluster_workflow_id gives: day1 names a cluster once.
    """
    return f"update-nodepool-{cluster}"


def scale_up_nodepool_workflow_id(cluster: str) -> str:
    """`scale-up-nodepool-<cluster>`: update-nodepool's child when the total goes up."""
    return f"scale-up-nodepool-{cluster}"


def scale_down_nodepool_workflow_id(cluster: str) -> str:
    """`scale-down-nodepool-<cluster>`: update-nodepool's child when the total goes down.

    Also the value of the `cluster.x-k8s.io/delete-machine` mark the run puts
    on the Machines it chose, so a re-run of the same cluster recognises its
    own marks and resumes, and any other value is someone else's.
    """
    return f"scale-down-nodepool-{cluster}"


def provision_dell_server_workflow_id(idrac_ip: str) -> str:
    """`provision-dell-server-<idrac ip>`: natural dedup per machine at the rack.

    The iDRAC address is the only identity the run has when it starts — the
    service tag is read FROM that iDRAC — and a technician double-submitting a
    row of a bulk list must land on the running run, not start a second one
    that races it through the same reboots.
    """
    return f"provision-dell-server-{idrac_ip}"


def release_segment_workflow_id(segment_type: SegmentType, cluster: str) -> str:
    """`release-segment-<TYPE>-<cluster>`: natural dedup per (type, cluster).

    The mirror of allocate_segment_workflow_id, scoped the same way: a cluster
    holds at most one segment per type, so (type, cluster) names exactly the
    allocation a run gives back, and a duplicate trigger while it runs is a
    409. The distinct prefix keeps an allocate and a release of one cluster
    from colliding on one id.
    """
    return f"release-segment-{segment_type.value}-{cluster}"


def allocate_pflex_segment_workflow_id(cluster: str) -> str:
    """`allocate-pflex-segment-<cluster>`: one run per cluster.

    `cluster` is the name the Segments Manager knows the cluster by (the day2
    folder name without `ocp4-`: `allocate-pflex-segment-prod-herzi-site1`).
    No storage array and no vendor in the id: the Segments Manager allows a
    cluster ONE PowerFlex array, the workflow's name carries the vendor, and
    two requests naming two arrays for one cluster must meet on one id (the
    second is a 409 while the first runs) rather than race to attach it.
    """
    return f"allocate-pflex-segment-{cluster}"


def release_pflex_segment_workflow_id(cluster: str) -> str:
    """`release-pflex-segment-<cluster>`: one run per cluster, allocate's mirror.

    The same `cluster` as allocate_pflex_segment_workflow_id (the day2 folder
    name without `ocp4-`). The two ids differ on purpose, so the routes can
    see the sibling: each refuses while the other runs for the cluster.
    """
    return f"release-pflex-segment-{cluster}"


def upgrade_cluster_workflow_id(cluster: str) -> str:
    """`upgrade-cluster-<cluster>`: one upgrade per HostedCluster at a time.

    Keyed on the cluster, so a second request while one runs is a 409 — two
    runs committing mastertag and workertag to one file would undo each other.
    No MCE in it: cluster names are unique across day1 (its file lookup refuses
    a name found twice), and the run finds the MCE there, after the id exists.
    """
    return f"upgrade-cluster-{cluster}"


def upgrade_targets_workflow_id(cluster: str) -> str:
    """`upgrade-targets-<cluster>`: one read at a time per cluster; a second ask joins it (USE_EXISTING)."""
    return f"upgrade-targets-{cluster}"


def upgrade_control_plane_workflow_id(mce_cluster: str, slot: int) -> str:
    """`upgrade-control-plane-<mce>_<slot>`: one of an MCE's control-plane upgrade SLOTS.

    The id IS the concurrency cap. An MCE allows `maxConcurrentControlPlanes`
    hosted control planes upgrading at once (day1 `upgrade/mces/<mce>.yaml`);
    a run takes slot 1, 2, … in turn, and Temporal's one-running-workflow-per-id
    makes a busy slot a WorkflowAlreadyStartedError, so the run moves on, or
    waits when every slot is taken. Temporal's own limits cap activities per
    worker or per second, not "N control planes in flight per MCE", so they
    do not fit. A finished slot is free again (closed ids are reusable), the
    add-server-to-mce slot precedent.
    """
    return f"upgrade-control-plane-{mce_cluster}_{slot}"


def provision_cluster_workflow_id(cluster: str) -> str:
    """`provision-cluster-<cluster>`: one provisioning of a hosted cluster at a time.

    Keyed on the day1 file STEM (`ocp4-<clusterName>`, canonical at the edge): it
    is the Argo CD Application's name and the Segments Manager's `cluster_name`,
    so two runs on it would race for one file, one branch and one segment. No
    MCE in it: cluster names are unique across day1 (the chart keys the
    HostedCluster and its namespace on the name alone), so the MCE is where the
    file goes, not what makes the run unique. A second request while a run
    waits for its merge is a 409; a run that COMPLETED frees the id, and the
    next run on it fails at once as ClusterAlreadyProvisionedError.
    """
    return f"provision-cluster-{cluster}"


def create_vm_slot_workflow_id(mce_cluster: str, infra_env: str, slot: int) -> str:
    """`create-vm-<mce>_<infraEnv>_<slot>`: one of the PARALLEL creates for an InfraEnv.

    The mirror of add_server_to_mce_slot_workflow_id, for the same reason: the
    VM's name is drawn INSIDE the run (by the worker in the chosen KV cluster,
    from the MAC it draws), so nothing known at the API edge identifies the
    VM. A run is a slot of the InfraEnv on its MCE instead: `count: N` fills N
    free ones, a request without `count` fills one, a finished slot is free
    again, and two requests at once cannot start one slot twice (Temporal
    allows one running workflow per id). `_` follows the MCE for the reason
    add_server_to_mce_name_workflow_id gives: a Kubernetes name cannot contain
    it, so where the MCE ends is unambiguous.

    A SLOT ID IS REUSED by later runs, so it never identifies a VM: what a run
    labels its VM with, and what the zone lock knows a waiter by, is the RUN id
    (workflow_domains/vm_lifecycle/create_vm.py). A re-run of a slot is a NEW
    execution that never resumes a VM an earlier run left behind, which is why
    a run that does not complete removes its own VM first (CLAUDE.md §4).
    """
    return f"create-vm-{mce_cluster}_{infra_env}_{slot}"


def create_vm_child_workflow_id(parent_workflow_id: str) -> str:
    """`create-vm-for-<parent workflow id>`: the create-vm an add-server-to-mce run starts as its child.

    Derived from the parent, not a slot of its own: the parent IS already one
    slot of the InfraEnv on its MCE (`add-server-to-mce-<mce>_<infraEnv>_<slot>`),
    and a second walk for a free create-vm slot would compete with the runs
    create-vm's own route starts. It can never equal one of those
    (`create-vm-<mce>_…`: a canonical MCE starts `ocp4-`, never `for-`).

    Reused when the parent's id is: one already RUNNING there is the child of an
    earlier run that was terminated (CreateVmAlreadyRunningError). Like every
    create-vm id it never identifies a VM — the VM carries the child's RUN id.
    """
    return f"create-vm-for-{parent_workflow_id}"


def delete_stray_vm_workflow_id(kv_cluster: str, run_id: str) -> str:
    """`delete-stray-vm-<kv cluster>-<create-vm run id>`: the cleanup of ONE run on ONE cluster.

    Started by a create-vm run that moved on from a KV cluster which failed its
    create and could not then say whether the VM had landed there. Keyed on the
    RUN id, like the VM's own label (a slot's workflow id is reused by later
    runs), and on the cluster: a run moves on from each cluster at most once.
    """
    return f"delete-stray-vm-{kv_cluster}-{run_id}"


def delete_vm_workflow_id(kv_cluster: str, vm_name: str) -> str:
    """`delete-vm-<kv cluster>_<vm name>`: the removal of ONE VM, by name, from ONE KV cluster.

    Keyed on the VM itself — unlike every create-vm id, a delete knows its VM's
    name — and on the cluster, because a name is unique on its cluster by a
    check and across clusters only by chance. `_` joins the two: it cannot
    occur in a Kubernetes name, so where the cluster ends is unambiguous. A
    second start while one runs is refused (WorkflowAlreadyStartedError), and
    a re-run of a closed id RESUMES: it inspects again and removes whatever is
    still there.
    """
    return f"delete-vm-{kv_cluster}_{vm_name}"


def kv_zone_lock_workflow_id(site: str, zone: str) -> str:
    """`kv-zone-lock-<site>-<zone>`: THE lock of one zone of one site.

    One long-lived KvZoneLockWorkflow per (site, zone): every create-vm run of
    that zone starts it or, when it already runs, signals it, so the id is the
    meeting point and must be derivable by every run from its own input. A
    zone is `az<N>` (no dash), so where the site ends is unambiguous even for
    a site of several fields (`kv-zone-lock-bat-yam-az1`).
    """
    return f"kv-zone-lock-{site}-{zone}"


def create_upi_cluster_workflow_id(cluster: str) -> str:
    """`create-upi-cluster-<cluster>`: one build of a UPI cluster at a time.

    Keyed on the cluster's name alone: it is the Segments Manager's
    `cluster_name`, the bootstrap-installer work volume, the Argo CD cluster name
    and — for an MCE — the day1 folder, all unique across the estate. A second
    request while a run waits (for its Jobs, or its merge request) is a 409.
    """
    return f"create-upi-cluster-{cluster}"


def add_server_to_upi_workflow_id(cluster: str, server_name: str) -> str:
    """`add-server-to-upi-<cluster>_<server>`: one join of one server at a time.

    The server name is lowercased (server-scan's names are case-insensitive), the
    cluster kept as given (it is a queue suffix). Two runs for one server into
    two clusters do not collide here — server-scan's install lock refuses the
    second.
    """
    return f"add-server-to-upi-{cluster}_{server_name.lower()}"


def add_server_to_upi_slot_workflow_id(cluster: str, pool: str, slot: int) -> str:
    """`add-server-to-upi-<cluster>_<pool>_<slot>`: one of the PARALLEL draws from a pool.

    add-server-to-mce's slots (add_server_to_mce_slot_workflow_id says why): the
    server is not known when the run starts, so the id is the cluster, the pool
    (`<flavor>-mtl[-<zone>]`, the InfraEnv-style name of what is drawn) and a slot
    `_1`..`_100`; `count: N` fills N free slots, a finished run's slot is free
    again. server-scan's install lock, not the id, keeps two draws off one server.
    """
    return f"add-server-to-upi-{cluster}_{pool}_{slot}"


def boot_from_iso_workflow_id(server_name: str) -> str:
    """`boot-from-iso-<server>`: one boot from an ISO per server at a time, whatever the media.

    A BMC has one CD/DVD slot and a CIMC serves one virtual-media session, so a
    second run on the same server would take the first's media mid-boot. The
    name VERBATIM: a UCS server's is its service profile's, case-sensitive.
    """
    return f"boot-from-iso-{server_name}"
