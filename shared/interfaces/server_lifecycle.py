"""Server-lifecycle activity signatures — the typed contract, no implementations.

The real implementations live in activities/server_lifecycle/activities.py and
are registered against these names on the server-lifecycle activity queue.
Workflows import THESE for type-checked activity references.

Note what is NOT here: resolving the inventory VLAN. That reads the Segments
Manager, whose credential already lives on the segment-lifecycle limb, so
add-server-to-mce calls `get_inventory_segment` on the SEGMENT-LIFECYCLE queue
instead of this domain duplicating the token (see shared/interfaces/
segment_lifecycle.py).
"""

from __future__ import annotations

from temporalio import activity

from shared.models.cluster_upgrade import Day1ChangeRequest, Day1Cluster, Day1ClusterRequest, Day1Commit
from shared.models.server_lifecycle import (
    AcquireServerRequest,
    AcquiredServer,
    AgentBindingState,
    AgentDeleteRequest,
    AgentDeletion,
    AgentMachineCleanup,
    AgentMachineCleanupRequest,
    AgentMachineRef,
    AgentMachineState,
    AgentMarkRequest,
    AgentMarks,
    AgentNameRef,
    AgentRef,
    AgentRelease,
    AgentReleaseRequest,
    AgentState,
    AllocateServerRequest,
    AssistedServiceCheckRequest,
    AssistedServiceState,
    BmcCredentialsCheck,
    BmcSecretRef,
    BmhRef,
    BmhResourceRequest,
    BmhState,
    BoundHostState,
    CreatedResource,
    HostDeleteRequest,
    HostDeletion,
    HostedNodeAction,
    HostedNodeDeletion,
    HostedNodeDrain,
    HostedNodeQuery,
    HostedNodeRef,
    HostedNodes,
    HostedNodeState,
    HostPowerRequest,
    InfraEnvBootRequest,
    InfraEnvBootState,
    InfraEnvRef,
    InfraEnvState,
    KubevirtBmcConfig,
    KubevirtBmcConfigRequest,
    InstallCandidateRecord,
    InventoryHostState,
    MachineDeletion,
    MachineHookRelease,
    MachineMarkRequest,
    MachineMarks,
    MachineRef,
    MachineState,
    MarkedMachinesWatch,
    MarkedMachinesWatchRequest,
    NmStateConfigReplacement,
    NmStateConfigReplaceRequest,
    PxeBootRegistration,
    PxeBootRequest,
    PxeHostEntriesRef,
    PowerOnRequest,
    PowerOnResult,
    PxeHostEntriesRemoval,
    PxeMapRef,
    PxeUnregistration,
    ReleaseServerRequest,
    ReserveServerRequest,
    ScaleDownCandidates,
    ScaleDownCandidatesRequest,
    ServerMaintenance,
    ServerMaintenanceRequest,
    ServerMembership,
    ServerMembershipRequest,
    ServerReservation,
    TeardownResult,
)


@activity.defn
async def acquire_servers(request: AcquireServerRequest) -> list[AcquiredServer]:
    """Ask server-scan for assignable candidates (GET /servers/available) — runs recorded before allocation.

    Returns up to `request.count` servers that server-scan considers
    installable: unclaimed by any cluster, not in maintenance, reachable, and
    at the requested health. It returns a LIST even in `name` mode (one item),
    because such a run's bond selection may reject a candidate and move to
    the next. Read from server-scan's stored data, unlocked: since its
    ADR-0063 the GET rechecks nothing and takes `max_health` (`request.health`
    is sent as that), and a run started since allocates with allocate_server.

    Raises ServerNotAvailableError (404, nothing assignable matched),
    AmbiguousServerNameError (409, the name spans several documents),
    ServerScanRequestInvalidError (400/422) or ServerScanAuthError (401/403) —
    all deterministic and marked non-retryable by the workflow; anything else
    is transient ServerScanError.
    """
    ...


@activity.defn
async def allocate_server(request: AllocateServerRequest) -> AcquiredServer:
    """Take ONE server for this run (POST /servers/available, server-scan ADR-0063).

    server-scan draws a candidate matching the pattern (or the one named),
    LOCKS it as `request.holder` + `request.workflow_id` for
    `request.ttl_seconds`, live-rechecks it against its vendor manager while
    locked, and returns it; a candidate failing the check is released and the
    next tried, up to its own cap. So the server returned is already held.

    NOT idempotent: server-scan matches a lock to its request by a per-request
    token, so a retry after a lost answer takes ANOTHER server, the first one
    freeing itself at the TTL; a named retry is refused (`RESERVED`) and the
    workflow recognises its own lock (lookup_install_candidate). Several
    minutes at worst (each candidate's live check): heartbeats while it waits.

    Raises ServerNotAvailableError (503 NO_AVAILABLE_SERVER — nothing could be
    reserved, `details.reasons` named), AmbiguousServerNameError (409),
    ServerScanRequestInvalidError (400/422) or ServerScanAuthError (401/403 —
    the POST needs the ADMIN role); anything else is transient ServerScanError.
    """
    ...


@activity.defn
async def reserve_server(request: ReserveServerRequest) -> ServerReservation:
    """Take server-scan's install lock on one chosen candidate (ADR-0035).

    The guard `/servers/available` cannot give: it hands candidates out
    unlocked, and a machine stays AVAILABLE there until a cluster reports it.
    Without the lock a server installed into MCE-A is drawn again by a run
    for MCE-B, whose BareMetalHost probe only sees MCE-B — two clusters then
    drive one BMC and nothing reports a conflict.

    Re-taking a lock this run already holds EXTENDS it (same holder and
    workflow id), so a retry is never a lost race and the same call renews the
    lock before the Agent wait and after a success.

    Raises ServerReservedError (409, a live lock held by another run — the
    workflow skips the candidate), ServerNotAvailableError (404, the server left
    the inventory), ServerScanAuthError (401/403 — the token lacks the ADMIN
    role) or ServerScanRequestInvalidError (400/422); all non-retryable. A 409
    for a lost revision race, and anything else, is transient ServerScanError.
    """
    ...


@activity.defn
async def lookup_install_candidate(request: ServerMembershipRequest) -> InstallCandidateRecord:
    """add-server-to-mce: why `/servers/available` refused a NAMED server — server-scan's stored record.

    `GET /servers?search=<name>` + `GET /servers/{id}` with an exact,
    case-insensitive name match (uninstall-server-from-hc's read), never
    `/servers/available` — that is what refused it, and its 404 detail names
    neither the network category nor the install lock. Returns the membership
    (lifecycle state, contest, maintenance), the server projected exactly as
    `/servers/available` would hand it out (no live recheck), every health
    category, BMC reachability and the install lock, judged live or not at read
    time. found=False for a name server-scan does not know.

    Decides nothing: the workflow refuses on a claim, maintenance, a contest or
    another run's lock, judges the server's tier against the run's `max_health`,
    and waives the rest of its own health only for a run recorded with the
    retired `allow_unhealthy`. Raises AmbiguousServerNameError (two documents
    carry the name) and ServerScanAuthError, both non-retryable; server-scan
    unreachable is transient ServerScanError.
    """
    ...


@activity.defn
async def release_server(request: ReleaseServerRequest) -> ServerReservation:
    """Give an install lock back, so the machine is drawable at once.

    add-server-to-mce's after a rolled-back candidate; uninstall-server-from-hc's own once
    its remove-server-from-mce child took the host off the MCE; and remove-server-from-mce's
    release of add-server-to-mce's lock for ITS MCE once the host is gone from it
    and its PXE cleanup did not fail (the holder + workflow id it read). Not needed for correctness — the lock
    expires on its own — but without it the machine stays undrawable for the
    rest of its TTL, a day after an install. Never a failure when there is
    nothing to release: an expired lock, a server gone from the inventory
    (404) or a lock another run has since taken (409) all answer held=False
    with `detail` saying which. server-scan compares holder + workflow id and
    deletes only on a match, so another run's lock is never cleared by accident.

    Raises ServerScanAuthError / ServerScanRequestInvalidError (non-retryable);
    anything else is transient ServerScanError.
    """
    ...


@activity.defn
async def put_server_in_maintenance(request: ServerMaintenanceRequest) -> ServerMaintenance:
    """Put one server in maintenance in server-scan, so no draw hands it out.

    add-server-to-mce's, for a server that produced no Agent within the hour,
    BEFORE it gives the install lock back: server-scan's allocation skips a
    server in maintenance until a person ends it there. Idempotent — a second
    PUT only updates the reason — and read back: the answer must show
    maintenance enabled. A server server-scan no longer knows (404) answers
    enabled=False with `detail`, never a failure.

    Raises ServerScanAuthError (401/403 — the token lacks the ADMIN role) or
    ServerScanRequestInvalidError (400/422); both non-retryable. A 409 (a lost
    revision race with another write on the document) and anything else is
    transient ServerScanError.
    """
    ...


@activity.defn
async def inspect_inventory_host(ref: BmhRef) -> InventoryHostState:
    """remove-server-from-mce: what one server has on this MCE — BMH, NMStateConfig, Agents.

    Reads only. The BMH and the NMStateConfig are both `<server>` (lowercased);
    the NMStateConfig is also looked for as `nmstate-config-<server>`, its name
    until 2026-11-25, which a host installed then still has. Agents are matched by BMAC's
    `agent-install.openshift.io/bmh` label or by ANY MAC of the machine — from
    either resource, and every MAC server-scan holds for the server's name
    (`GET /servers?search=`, confirmed by exact name). server-scan's MACs are
    what find an Agent whose BMH and NMStateConfig are gone. Each Agent comes
    back with the cluster it is bound to, if any. Absent resources and a server
    server-scan does not know are not errors. A VM's BareMetalHost also says
    where its VM lives — its `redbull.io/kv-cluster` and `redbull.io/created-by`
    labels, reported as `vm_kv_cluster` / `vm_created_by` (None when absent).

    Raises ServerScanAuthError (non-retryable) on a rejected token; server-scan
    unreachable is transient ServerScanError.
    """
    ...


@activity.defn
async def power_on_server(request: PowerOnRequest) -> PowerOnResult:
    """remove-server-from-mce: power a removed DELL server's host on through its iDRAC.

    metal3 powers the host off when it lets the BareMetalHost go; an iDRAC whose
    host stays off does not learn its hardware and the switch port reads down.
    The target is the BareMetalHost's `spec.bmc.address` (`request.bmc_address`,
    read by `inspect_inventory_host` before the host was deleted): an
    `idrac-virtualmedia://` address is a DELL's and names its host, port and system.
    A host with no address falls back to server-scan's vendor and BMC by exact name.
    Any other driver or vendor, or a server server-scan does not know, is a `skipped`
    result, never an error. Reads `PowerState`, POSTs
    `ComputerSystem.Reset` `On` only when it is Off, and reads it back: already On
    is success (`changed` False), so a retry converges. Returns once the iDRAC
    reports On — the inventory collection that follows is the iDRAC's.

    Raises RedfishAuthError (non-retryable: iDRAC9 locks an address out after
    repeated failures) and BmcCredentialsMissingError (no DELL_BMC_* pair on this
    worker); an unreachable iDRAC or server-scan is transient (RedfishError,
    ServerScanError), and ServerScanAuthError is not.
    """
    ...


@activity.defn
async def remove_host_pxe_entries(ref: PxeHostEntriesRef) -> PxeHostEntriesRemoval:
    """remove-server-from-mce: clear the host's MACs from the site PXE VMs.

    On the PXE VM of `ref.site` (see below), for every MAC in `ref.macs`:
    `DELETE /pxe-map/<mac>?mce_cluster=<ref.mce_cluster>`. The PXE VM refuses
    (409) a MAC that chains to ANOTHER MCE's boot entry — the machine was
    mapped by that MCE since, and its boot is not this removal's to take — and
    removes anything else: this MCE's entry, a direct-URL entry from before
    boot entries, a corrupt file. 409 is reported in `kept`, not raised.
    Absent is success (204), so a retry converges.

    With `ref.site` (every run since `remove-server-pxe-own-site`) ONLY that
    site's VM — the MCE's inventory-segment site, the one add-server-to-mce
    mapped the host on. Without it, every VM in PXE_MAP_URLS, which is what
    runs recorded before did — and why they failed: the worker holds ONE
    PXE_MAP_TOKEN, each site's VM its own token, so every other site answered
    401 (or could not be reached from this MCE at all). A site with no VM
    configured, or none configured at all, is reported in `detail`.

    Requires the PXE VMs' pxe-map-api to know `?mce_cluster`: an older one
    IGNORES the parameter and deletes unconditionally. Raises PxeMapAuthError /
    PxeMapRequestRejectedError (non-retryable); PxeMapError is transient.
    """
    ...


@activity.defn
async def set_host_online(request: HostPowerRequest) -> bool:
    """Set a BareMetalHost's `spec.online`; False when the BMH does not exist.

    First re-reads every Agent in `agents_must_be_unbound` and raises
    AgentBoundToClusterError (non-retryable) if any is now bound — the guard
    against a NodePool or an operator binding the host between the
    inspection and this power-off. Does not wait: the workflow polls
    `status.poweredOn` on a durable timer.
    """
    ...


@activity.defn
async def delete_agents(request: AgentDeleteRequest) -> AgentDeletion:
    """Delete Agents, each re-checked as still unbound right before its delete.

    An Agent already gone is `absent` (success). A bound one raises
    AgentBoundToClusterError (non-retryable) and is left alone. Needs the
    `delete` verb on agents.agent-install.openshift.io in this worker's RBAC.
    """
    ...


@activity.defn
async def delete_host_resources(request: HostDeleteRequest) -> HostDeletion:
    """remove-server-from-mce: delete the NMStateConfig and the BareMetalHost, and stop there.

    First re-reads every Agent in `agents_must_be_unbound` and raises
    AgentBoundToClusterError (non-retryable) if any is now bound, before
    anything is deleted. Then deletes the NMStateConfig (no finalizer: it goes
    at once) and the BareMetalHost — with NO `detached` annotation and NO
    finalizer touched. metal3 deprovisions a deleted host, powering it off
    through its BMC and deleting its ironic node, and only then releases
    `baremetalhost.metal3.io`. Dropping that finalizer early orphans the ironic
    node, whose power sync then forces the machine to a stale power state every
    minute (2026-11-23). Does not wait: the workflow polls `get_baremetal_host`
    on a durable timer until the host is gone.

    Leaves the BMC Secret, which metal3 needs for that power-off, and returns
    its name for `delete_bmc_secret` once the host is gone. Idempotent: a
    resource already absent is success, and deleting a host that is already
    being deleted changes nothing.
    """
    ...


@activity.defn
async def delete_bmc_secret(ref: BmcSecretRef) -> bool:
    """Delete one BMC credentials Secret; False when it was already gone.

    Called only once the BareMetalHost that used it is gone. Usually already
    gone itself: metal3 hands it to the garbage collector with the host. It is
    deleted explicitly when it outlives the host, so no BMC credential is left
    behind.
    """
    ...


@activity.defn
async def check_assisted_service(request: AssistedServiceCheckRequest) -> AssistedServiceState:
    """Whether the Assisted Installer on THIS MCE can take a host — observe-only, before any draw.

    Reads the cluster-scoped AgentServiceConfig `agent` (absent, or its CRD
    absent = `agent_service_config` False) and the pods of assisted-service and
    assisted-image-service (by their `app` label, in ASSISTED_SERVICE_NAMESPACE),
    reporting each component with no Ready pod in `not_ready`. Never raises on
    what it finds — the workflow fails a missing config at once and waits,
    bounded, for a component that is down. Raises only the cluster read's
    BmhPrerequisiteMissingError (403: no `get` on agentserviceconfigs or `list`
    on pods in that namespace — a chart older than the check).
    """
    ...


@activity.defn
async def check_infra_env(ref: InfraEnvRef) -> InfraEnvState:
    """Confirm the InfraEnv the run fills exists on THIS MCE, before any server is drawn.

    Without it every candidate would be locked, booted and waited on for an
    hour only to fail — the BareMetalHost and NMStateConfig carry its label,
    and nothing registers into an InfraEnv that is not there.

    Reports its `spec.agentLabels` (`{}` when it has none), which name the
    servers of a pool draw; judging them is the workflow's, so a caller that
    needs none of them (publish-infraenv-to-pxe-server) is not refused.

    Raises InfraEnvNotFoundError (non-retryable) when it is absent, and the
    cluster read's BmhPrerequisiteMissingError (403: no `get` on infraenvs;
    404 of the type: the Assisted Installer is not installed on this MCE).
    """
    ...


@activity.defn
async def read_kubevirt_bmc_config(request: KubevirtBmcConfigRequest) -> KubevirtBmcConfig:
    """How THIS MCE's worker reaches a VM's BMC — asked before add-server-to-mce has a VM made.

    A VM is driven through its KV cluster's kubevirt-redfish. Returns the host
    pattern (KUBEVIRT_BMC_HOST_TEMPLATE, naming `{kv_cluster}`), which the
    workflow fills with the KV cluster create-vm chose; confirms the Redfish
    user and password are set (create_bmc_secret reads them later) without
    returning either. Reads settings only: nothing is called, nothing written.

    Asked FIRST on purpose: a worker not configured for VMs, and a worker from
    before this activity existed (which Temporal retries until the new one
    polls), both stop the run while there is still no VM to remove.

    Raises KubevirtBmcNotConfiguredError (non-retryable), naming each missing key.
    """
    ...


@activity.defn
async def unregister_pxe_boot(ref: PxeMapRef) -> PxeUnregistration:
    """Remove a rolled-back IPMI candidate's MACs from its site's PXE VM.

    `DELETE /pxe-map/<mac>` per MAC the registration mapped (the boot MAC; both
    bond MACs for a run recorded before `pxe-map-boot-mac-only`). A MAC with no
    entry (404) is success:
    it is the state the rollback wants, and what a retry finds. Only called
    while this run still holds the server's lock — after that another run may
    have mapped the same MACs to its own InfraEnv.

    A site no longer configured on this worker is reported in `detail`, not
    raised: the rollback cannot reach that VM, and the next registration of the
    machine overwrites the entry anyway. Raises PxeMapAuthError /
    PxeMapRequestRejectedError (non-retryable); PxeMapError is transient.
    """
    ...


@activity.defn
async def register_pxe_boot(request: PxeBootRequest) -> PxeBootRegistration:
    """Map an IPMI server's MACs to the InfraEnv's iPXE script on the site's PXE VM.

    Only for a network-booted host: an IPMI BMC has no virtual media, so Ironic
    can only power it on and set it to PXE-boot, and the site's PXE VM decides
    what it boots by MAC. Called BEFORE the BareMetalHost is created — the
    moment Ironic registers the host it may power it on, and a host that PXE
    boots before its MACs are mapped boots nothing.

    With `request.mce_cluster` set (every run since `pxe-map-infraenv-boot`),
    each MAC is pointed at the InfraEnv's boot entry: `PUT /pxe-map/<mac>`
    (lower-case hex, no separators) with `{"infra_env": {"mce_cluster",
    "name"}}`, which the PXE VM writes as a relative `chain
    <mce_cluster>/<infra_env>.ipxe`. The entry itself is published later, by
    publish_infra_env_boot, once the host's NMStateConfig is in the image — the
    MACs go first so that a site with no PXE VM is still a skip that has cost
    nothing on the cluster. Nothing boots the host in between: its BareMetalHost
    does not exist yet.

    Without it (a run recorded before the boot entry), reads
    `status.bootArtifacts.ipxeScript` from the InfraEnv on THIS MCE and PUTs
    `{"ipxe_url"}` instead. Either way a PUT is an upsert, so a retry or a
    re-run converges.

    Raises PxeSiteNotConfiguredError (no PXE VM for the site — the workflow
    skips the candidate), InfraEnvNotFoundError, PxeMapAuthError,
    PxeMapRequestRejectedError (all non-retryable — including a PXE VM whose
    pxe-map-api predates the boot entry, which refuses the `infra_env` body
    with 422) and the cluster read's own BmhPrerequisiteMissingError (403: no
    `get` on infraenvs). InfraEnvNotReadyError (no iPXE URL published yet) and
    PxeMapError are transient.
    """
    ...


@activity.defn
async def publish_infra_env_boot(request: InfraEnvBootRequest) -> InfraEnvBootState:
    """Publish the InfraEnv's iPXE script as its boot entry — once it includes this host.

    Every NMStateConfig added to an InfraEnv makes assisted-service regenerate
    the discovery image, and the image carries the static network config of
    every NMStateConfig it was generated from. So the entry is written only
    once the InfraEnv shows an image generated after THIS host's
    NMStateConfig: its `ImageCreated` condition True, an
    `status.bootArtifacts.ipxeScript` published, and `status.createdTime` no
    older than the NMStateConfig's `metadata.creationTimestamp`. Until then it
    answers published=False with `detail` naming what is awaited — an
    observation, not an error; the workflow polls on a bounded timer.

    With `request.server_name` None (publish-infraenv-to-pxe-server) no NMStateConfig is
    read: the InfraEnv's CURRENT image is published as soon as it is ready
    (the same three conditions minus the comparison).

    Then `PUT /pxe-map/<mce_cluster>/<infra_env>` `{"ipxe_url",
    "image_created_at"}` to the site's PXE VM, which keeps one file per
    (MCE, InfraEnv) and compares on `image_created_at`: a 409 means it already
    holds a NEWER image — another install of the same InfraEnv published after
    a later NMStateConfig — and is success here (superseded=True), since that
    image includes this host's config as well. An equal time overwrites, so a
    retry converges.

    Both timestamps are whole seconds, so an image generated in the same second
    as the NMStateConfig — but just before it — would pass. That window is not
    a wrong boot: assisted-service builds the PXE initrd per download from the
    InfraEnv's CURRENT static network config, and the host fetches it minutes
    later, after Ironic powers it on and it POSTs.

    Raises PxeSiteNotConfiguredError, InfraEnvNotFoundError, PxeMapAuthError,
    PxeMapRequestRejectedError (all non-retryable — a 404 on this path most
    likely means the PXE VM's pxe-map-api predates boot entries) and the
    cluster read's BmhPrerequisiteMissingError. PxeMapError is transient.
    """
    ...


@activity.defn
async def check_bmc_credentials(request: BmhResourceRequest) -> BmcCredentialsCheck:
    """Whether create_bmc_secret will find a login for this server's BMC.

    Observe-only: the same lookup create_bmc_secret makes — the vendor's pair
    (`<VENDOR>_BMC_USERNAME` / `_PASSWORD`), or for a STANDALONE server its OWN
    entry, `<server>.username` / `<server>.password` in the Secret mounted at
    STANDALONE_BMC_CREDENTIALS_DIR — read at call time, so an entry added to
    the Secret counts once the kubelet has synced it, with no rollout. Missing
    is `configured=False`, never an exception: add-server-to-mce asks right
    after the server's lock and before anything is written for it, and gives
    the lock back. Nothing of the credential leaves the worker.
    """
    ...


@activity.defn
async def create_bmc_secret(request: BmhResourceRequest) -> CreatedResource:
    """Create the BMC credentials Secret (`{vendor}-cred-{server}`).

    The credentials come from this worker's own configuration, per vendor —
    or, for a STANDALONE server, per SERVER (check_bmc_credentials) —
    server-scan never holds them. Idempotent: an existing Secret is success
    (changed=False), NOT an overwrite, so a re-run never rotates a credential
    an operator has since corrected by hand. It is the one resource whose
    contents are NOT compared, deliberately: the only way to compare a Secret is
    to read a credential back out of the cluster, and since nothing here would
    rewrite it there is nothing a comparison could act on.

    Raises BmcCredentialsMissingError when no username/password is configured
    for the server's vendor (or, STANDALONE, for the server) — deterministic,
    non-retryable.
    """
    ...


@activity.defn
async def create_baremetal_host(request: BmhResourceRequest) -> CreatedResource:
    """Create the BareMetalHost (metal3.io/v1alpha1).

    `bootMACAddress` is the first bond member. The `bmc.address` is rebuilt
    from what server-scan parsed (scheme, host, port, path) mapped onto the
    matching Ironic driver — never from a fixed per-vendor template, so a BMC
    behind a Route with a DNS host and its own path works unchanged.

    Idempotent, but not blindly: an existing BareMetalHost of the same name is
    success (changed=False) only once its BMC address, credentials Secret, boot
    MAC and InfraEnv label MATCH what this request would have created. A
    disagreement is BmhConflictError — reporting success would describe an
    installation that is not the one on the cluster — and nothing is overwritten
    either way, so an operator's hand-correction survives.

    Permanent (all non-retryable): BmhPrerequisiteMissingError when the cluster
    has no such resource type, no such namespace, or this worker's
    ServiceAccount lacks RBAC (404/403); BmhRequestInvalidError when the API
    server rejects the body (400/422); InvalidServerNameError when the
    server-scan name cannot be a Kubernetes resource name even lowercased.
    Anything else is transient BmhResourceError — including 401, since a
    projected ServiceAccount token is rotated under the pod.
    """
    ...


@activity.defn
async def create_nmstate_config(request: BmhResourceRequest) -> CreatedResource:
    """Create the NMStateConfig, named after the server (`{server}`, lowercased).

    Until 2026-11-25 the name was `nmstate-config-{server}`, and nothing renames
    the object of a host installed then. So one still under that name which
    MATCHES is success, nothing written (the result names it); one that differs
    is BmhConflictError. A server never ends with two.

    Builds an 802.3ad bond over the selected members with the DHCP VLAN riding
    it. Interface names are logical placeholders (`nic1`, `nic2`): the config
    binds MAC -> name in `spec.interfaces` and the agent renames the NIC to
    match before applying `spec.config`, so no per-server-type NIC-name profile
    is needed.

    Idempotent and error-classified exactly as create_baremetal_host; the
    identity compared on an existing resource is its MAC set (unordered — the
    bond is the same wiring whichever member became nic1), its VLAN id and its
    InfraEnv label.
    """
    ...


@activity.defn
async def replace_conflicting_nmstate_config(
    request: NmStateConfigReplaceRequest,
) -> NmStateConfigReplacement:
    """Replace the server's NMStateConfig when it differs from this install.

    Called once per candidate, right after its lock and BEFORE the run writes
    anything else for it (the PXE map, the NMStateConfig, the Secret, the
    BareMetalHost), in BOTH create orders.

    The server's NMStateConfig is `<server>`, or `nmstate-config-<server>` when
    it was created before 2026-11-25; both names are read. One under the old
    name follows the rules below, a replacement is always created under the
    server's own name, and of two the old-named one is deleted — a server never
    ends with two.

    Absent: found=False, nothing written —
    create_nmstate_config makes it as always. Present and matching (MAC set,
    VLAN id, InfraEnv label, as create_nmstate_config compares): found=True,
    nothing written. Present and DIFFERING: delete exactly the object compared
    (UID + resourceVersion preconditions), create it from `resource`, read it
    back, and log `nmstateconfig-replaced` with what differed.

    No check for a BareMetalHost or Agent first (the operator, 2026-10-31).
    server-scan offering the machine is the proof it is not in use: it reports
    a server claimed once a cluster or InfraEnv holds it, and the install lock
    covers the gap until it does (held a day after a success). A BareMetalHost
    left without an Agent is a failed install, and its NMStateConfig is the
    thing to fix. Before that decision this activity refused with
    ServerLooksInstalledError on any such sign; only a limb from then still does.

    Delete-and-create, not an update: the limb's Role has no update verb on
    nmstateconfigs, and the NEW creationTimestamp is what an IPMI blade's
    boot-entry publish waits for the discovery image to postdate.

    Idempotent on retries: after the delete the retry finds it absent (and the
    create step makes it); after the create, matching. An object changed
    between read and delete is transient BmhResourceError — read and decided
    again.
    """
    ...


@activity.defn
async def get_baremetal_host(ref: BmhRef) -> BmhState:
    """Read one BareMetalHost's status back, by name and namespace.

    Serves two callers. The registration poll uses it as its observation: a
    BareMetalHost that does not exist yet is NOT an error, it reports
    found=False, which is the normal answer while the API server has stored the
    object but Ironic has not reached the BMC, and the workflow's bounded timer
    loop owns the waiting. Candidate selection uses the same read to skip a
    server that is ALREADY installed — server-scan cannot report that, because
    nothing changes its lifecycle state until a cluster reports the node.
    """
    ...


@activity.defn
async def find_agent_for_host(ref: AgentRef) -> AgentState:
    """Whether an Agent has registered for this host yet, matched by MAC.

    THE SUCCESS SIGNAL of an install. An Agent exists because the host booted
    the discovery ISO and reached assisted-service, which proves in one
    observation what nothing earlier can: that the BMC accepted virtual media,
    that the bond formed, that the VLAN was the right one and that DHCP
    answered. A BareMetalHost Ironic has registered proves only that the BMC
    answered — a host whose bond or VLAN is wrong registers perfectly well and
    is then never heard from again.

    Lists Agents in the namespace and matches
    `status.inventory.interfaces[].macAddress` against the bond MACs, because
    BMAC names an Agent after the host's inventory UUID and `agent.spec` holds
    no back-reference to the BareMetalHost. Name-based matching would break.

    Absent is NOT an error: found=False is the normal answer for most of the
    wait, and the workflow's bounded timer owns the deadline. Errors are
    classified as for every other cluster read — notably 403, so a missing
    `list` verb on agents fails the run instead of looking like a host that
    never booted.
    """
    ...


@activity.defn
async def teardown_bmh_resources(ref: BmhRef) -> TeardownResult:
    """Remove one candidate's resources so the machine returns to the inventory.

    ONLY for runs recorded before `add-server-rollback-keeps-finalizer` /
    `remove-server-delete-without-power-off` (2026-11-24). Every run since
    deletes through `delete_host_resources` and waits for metal3 instead: step 4
    below cut healthy deprovisions off at 30 s and orphaned their ironic nodes
    (2026-11-23). Kept registered until no such run can replay.

    Called when a host never produced an Agent, to roll that candidate back
    before the next one is tried. Ordering is NOT arbitrary and was established
    against a live cluster:

      1. Annotate the BareMetalHost `baremetalhost.metal3.io/detached`. This has
         to happen BEFORE the delete — metal3 honours the annotation during
         normal reconcile, but once `deletionTimestamp` is set the host is on
         the delete path and applying it then changes nothing (measured: no
         effect after four minutes).
      2. Delete the NMStateConfig. It has no finalizer and no ownerReference, so
         nothing removes it implicitly and it goes immediately.
      3. Delete the BareMetalHost, then wait, bounded.
      4. If it still stands, drop the `baremetalhost.metal3.io` finalizer. Metal3
         holds it while trying to deprovision through the BMC — and a rollback
         happens exactly when that BMC never answered, so this is the expected
         path here rather than an exceptional one. BMAC's own
         `bmac.agent-install.openshift.io/deprovision` finalizer releases on its
         own within a second and is left alone.
      5. Confirm the Secret is gone. It carries an ownerReference to the
         BareMetalHost, so the garbage collector takes it once the host really
         goes — which is only after the finalizer clears. It is deleted
         explicitly if it somehow outlives the host, because the alternative is
         a credential left behind on every rollback.

    Idempotent throughout: a resource already absent is success, which is what
    lets Temporal retry this. Raises BmhTeardownError (retryable) only when
    something is STILL there afterwards — the server must not be reported back
    to the inventory while a BareMetalHost still points at it.
    """
    ...


# --- uninstall-server-from-hc ---------------------------------------------------------


@activity.defn
async def lookup_server_membership(request: ServerMembershipRequest) -> ServerMembership:
    """uninstall-server-from-hc and remove-server-from-mce: server-scan's record of where this server is.

    `GET /servers?search=<name>`, then `GET /servers/{id}` for every hit whose
    name matches EXACTLY (case-insensitive) — the same two-step read
    remove-server-from-mce's MAC lookup makes, and never `/servers/available`, which
    hides claimed and reserved machines. Returns the `srv_…` id (the install
    lock's key), `openshift.{lifecycle_state, cluster_name, mce_name,
    contested_with}`, `maintenance` and the install lock (holder, workflow id,
    MCE, expiry; judged live at read time — remove-server-from-mce releases
    add-server-to-mce's lock for its MCE by it). found=False for a name
    server-scan does not know — the workflow decides what that means.

    Raises AmbiguousServerNameError when two documents carry the name and
    ServerScanAuthError on a rejected token (both non-retryable);
    ServerScanError (unreachable, 5xx) is transient.
    """
    ...


@activity.defn
async def inspect_bound_host(ref: BmhRef) -> BoundHostState:
    """uninstall-server-from-hc: the host on this MCE, and the hosted-cluster node it is, if any.

    Reads only. The BMH `<server>` (its operational status and InfraEnv
    label); the Agents matched to it by BMAC's bmh label or any MAC (the BMH's,
    the NMStateConfig's and server-scan's), each with its binding, its
    `status.debugInfo.state`, its hostname and the AgentMachine behind it — by
    the `agentMachineRef` label + `agentMachineRefNamespace` annotation, or by
    an AgentMachine whose `status.agentRef` still names it (a Machine already
    on its way out). For the one Agent linked to a hosted cluster: its Machine
    by ANY link — the AgentMachine's owner (read by the owner reference's own
    apiVersion), a Machine whose infrastructureRef names the AgentMachine, or
    one whose providerID is `agent://<agent>` (the only link left once the
    AgentMachine is gone) — with its deletionTimestamp, nodeRef, pending
    delete hooks, deletion conditions and whether its AgentMachine still
    exists; every Machine matched (`machines_matched`, refused when several);
    and the HostedCluster whose control-plane namespace its links point into —
    the AgentMachine's, the Machine's, or the binding's when a HostedCluster
    has it. So a binding with BOTH AgentMachine and Machine gone is still
    recognised as a hosted node.

    Needs, beyond the InfraEnv namespace's Role: list on AgentMachines,
    Machines and HostedClusters cluster-wide, get on Machines. A 403 is
    BmhPrerequisiteMissingError (non-retryable); an absent CAPI or HyperShift
    API is no AgentMachine / no HostedCluster, not an error.
    """
    ...


@activity.defn
async def ensure_machine_deleting(ref: MachineRef) -> MachineDeletion:
    """uninstall-server-from-hc's ONE write on the MCE: make sure the Machine is being deleted.

    A Machine already carrying a deletionTimestamp — a NodePool scale-down, an
    operator, or an earlier run of this same id — is left exactly as it is
    (already_deleting=True). A Machine already gone is found=False. Otherwise
    one DELETE; a 404 in between is the same as gone. The NodePool's replicas
    are NOT touched: standalone, the MachineSet backfills a replacement from
    the InfraEnv (REPLACE); driven by a scale-down that lowered replicas
    first, the Machine is already deleting and this is a no-op (SHRINK).

    Needs delete on machines.cluster.x-k8s.io. 403 is
    BmhPrerequisiteMissingError (non-retryable).
    """
    ...


@activity.defn
async def get_machine_state(ref: MachineRef) -> MachineState:
    """uninstall-server-from-hc: one Machine as it is now — the deletion wait's observation.

    found=False once it is gone. While it is going: its deletionTimestamp, its
    nodeRef, the pre-drain / pre-terminate hook annotations still on it and its
    deletion conditions not yet True (v1beta1's DrainingSucceeded,
    PreDrainDeleteHookSucceeded, VolumeDetachSucceeded,
    PreTerminateDeleteHookSucceeded and v1beta2's Deleting, whichever the
    installed CAPI writes). Also whether it holds the Agent provider's own
    hook, whether it has reached its pre-terminate hooks (past the drain), and
    whether the AgentMachine its infrastructureRef names still exists — the
    three facts that say the provider can no longer release it.
    """
    ...


@activity.defn
async def get_agent_machine_state(ref: AgentMachineRef) -> AgentMachineState:
    """uninstall-server-from-hc: whether one AgentMachine is still on the MCE."""
    ...


@activity.defn
async def get_agent_binding(ref: AgentNameRef) -> AgentBindingState:
    """uninstall-server-from-hc: one Agent's binding and state as they are now.

    `spec.clusterDeploymentName`, the provider's `agentMachineRef` label,
    `status.debugInfo.state` and `spec.approved`. found=False when the Agent
    is gone.
    """
    ...


@activity.defn
async def check_hosted_node(ref: HostedNodeRef) -> HostedNodeState:
    """uninstall-server-from-hc: whether the hosted cluster still has this Node. Reads only.

    Reaches the hosted cluster through its admin kubeconfig: the Secret the
    HostedCluster names in `status.kubeconfig`, in the HostedCluster's
    namespace, with the server REPLACED by the control plane's in-cluster
    Service, `https://kube-apiserver.<hcp-namespace>.svc:6443` — the external
    route may not be reachable from the pod network, the Service always is
    from the MCE. TLS is verified against the kubeconfig's own CA. Nothing
    from the kubeconfig enters an error, a log line or workflow history.

    Raises HostedClusterUnreachableError (connection failures, 5xx, 401 —
    retried without bound) and HostedClusterAccessError (no kubeconfig
    published, a Secret without a usable one, a 403 — non-retryable).
    """
    ...


# --- uninstall-server-from-hc: what a broken HyperShift deletion left behind -----------


@activity.defn
async def find_hosted_nodes(query: HostedNodeQuery) -> HostedNodes:
    """uninstall-server-from-hc: every Node of the hosted cluster that IS this server. Reads only.

    The cluster is `query.hosted_cluster`, else the one HostedCluster on the
    MCE named `query.cluster_name` (server-scan's INSTALLED reading) —
    several or none is `hosted_cluster=None` with a `reason`, as is a
    HostedCluster that is gone. Lists the Nodes through the admin kubeconfig
    (as check_hosted_node reaches it) and keeps those whose providerID is
    `agent://<agent>`, or whose name is the Machine's nodeRef, the Agent's
    hostname or the server's own name while carrying no OTHER providerID.
    Each with Ready and unschedulable.

    Raises HostedClusterUnreachableError (retried) and HostedClusterAccessError
    (non-retryable), as check_hosted_node.
    """
    ...


@activity.defn
async def drain_hosted_node(action: HostedNodeAction) -> HostedNodeDrain:
    """uninstall-server-from-hc: one drain pass over a Node HyperShift lost track of.

    Only for a Node with no Machine behind it — CAPI drains a Node only
    through its Machine. Cordons it (`spec.unschedulable`), then evicts, through
    the Eviction API so PodDisruptionBudgets hold, every Pod CAPI's drain would
    move: everything but DaemonSet and mirror Pods. Pods already terminating
    are waited for, not evicted again. A refused eviction (429, 5xx) is
    reported in `blocked` and retried on the next pass — the workflow owns the
    deadline. A Node now carrying another providerID is left alone
    (`matches=False`). Errors as find_hosted_nodes.
    """
    ...


@activity.defn
async def delete_hosted_node(action: HostedNodeAction) -> HostedNodeDeletion:
    """uninstall-server-from-hc: delete a Node nothing runs as any more.

    Only when it is NOT Ready — a running kubelet would register it again at
    once — and carries no other providerID. A Ready one is `ready=True`,
    untouched. Absent is found=False. Errors as find_hosted_nodes.
    """
    ...


@activity.defn
async def release_agent(request: AgentReleaseRequest) -> AgentRelease:
    """uninstall-server-from-hc: unbind the Agent the way the Agent provider would.

    For an Agent the provider can no longer release: it unbinds only from a
    Machine's pre-terminate hook, so with the Machine (or the AgentMachine)
    gone nothing else ever will. The exact write `handleDeletionHook` makes —
    `agentMachineRef` label and namespace annotation removed,
    `machineConfigPool` emptied, ignition token reference and headers dropped,
    `clusterDeploymentName` cleared — as a merge patch carrying the
    resourceVersion it was read at (a concurrent change is a 409, retried after
    a re-read). An Agent already released is a no-op; one bound to another
    ClusterDeployment than `request.cluster_deployment` raises
    AgentBindingChangedError (non-retryable). Needs patch on agents.
    """
    ...


@activity.defn
async def mark_agents_uninstalling(request: AgentMarkRequest) -> AgentMarks:
    """uninstall-server-from-hc: label each Agent `redbull.io/uninstalling: "true"`, read back.

    Right after the lock, before anything else is written: a NodePool whose
    agentLabelSelector excludes the label never takes the server again — the
    Agent provider applies the selector only when it picks a free Agent, so a
    node still bound keeps running until its Machine goes. A merge patch of the
    labels alone; an Agent already carrying it is `unchanged`, one gone is
    `missing` — both success, so a retry or a re-run is a no-op. A label that
    does not read back raises the retryable BmhResourceError. Never removed:
    the Agent and the label go together with remove-server-from-mce. Needs get
    and patch on agents.
    """
    ...


@activity.defn
async def release_machine_hook(ref: MachineRef) -> MachineHookRelease:
    """uninstall-server-from-hc: remove the Agent provider's hook from a Machine it can no longer release.

    `pre-terminate.delete.hook.machine.cluster.x-k8s.io/agentmachine`, and only
    while the Machine is deleting and the AgentMachine its infrastructureRef
    names is GONE — with it there, the hook is the provider's to remove. The
    workflow calls it once the Agent is released and in one of the provider's
    own release states, as the provider would. Needs patch on machines.
    """
    ...


@activity.defn
async def clean_up_agent_machines(request: AgentMachineCleanupRequest) -> AgentMachineCleanup:
    """uninstall-server-from-hc: every AgentMachine still naming the Agent, gone — and what is left.

    Re-derived fresh on every call, never from the inspection: AgentMachines
    whose `status.agentRef` names the Agent, the one its label names, and
    `request.known`. One that a Machine still owns or names is never touched
    (`held_by_machine` — that is CAPI's deletion). Any other is deleted; one
    already deleting has the provider's own finalizer dropped when
    `clear_finalizers` is set, the Agent is released, and it has NO owner
    Machine at all — the one case the provider keeps it for ever. One whose
    owner Machine is merely gone is left to the provider, which drops it itself
    (the operator, 2026-11-24); `remaining` says so. Also
    reports every Machine still linked to the Agent (`machines`). Needs list,
    delete and patch on agentmachines, list on machines.
    """
    ...


# --- update-nodepool: the cluster's day1 file ---------------------------------------------
#
# The day1 half of a replicas change. The NodePool half — read_hosted_cluster and
# sync_argo_application — is cluster-upgrade's own activities, registered on this
# limb's queue too (CLAUDE.md §2), so update-nodepool runs on this worker alone.


@activity.defn
async def read_day1_nodepools(request: Day1ClusterRequest) -> Day1Cluster:
    """update-nodepool: the cluster's day1 file at `main` — its path, blob, HostedCluster and NodePools.

    The cluster-upgrade hub limb's read_day1_cluster, done here with this
    limb's DAY1_* settings: the file found under any `sites/*/mces/*/`, its
    value layers merged as the hostedclusters-setup chart does, each NodePool's
    name, replicas and InfraEnv, and every reason the chart would refuse it in
    `problems`. Reads only. Raises Day1NotConfiguredError (non-retryable) when
    this worker has no DAY1_REPO_URL / DAY1_GIT_TOKEN, ClusterFileNotFoundError
    and AmbiguousClusterFileError (non-retryable), ValuesRepoGitError (retried).
    """
    ...


@activity.defn
async def commit_day1_replicas(request: Day1ChangeRequest) -> Day1Commit:
    """update-nodepool: `nodepool[].replicas` of the named NodePools, in ONE commit pushed to day1 `main`.

    The cluster-upgrade hub limb's commit_day1_change, done here and for a
    REPLICAS change only — any other kind raises Day1ChangeRejectedError
    (non-retryable): this limb's day1 token changes replicas and nothing else.
    Compare-and-set on `expected_blob`; the file already saying so is
    `changed` False, checked before the compare-and-set. Raises
    Day1NotConfiguredError, Day1FileChangedError and Day1ChangeRejectedError
    (non-retryable), ValuesRepoGitError (retried; a push main moved past is
    one, and the retry re-clones).
    """
    ...


# --- scale-down-nodepool: the servers that leave ---------------------------------------


@activity.defn
async def read_scale_down_candidates(request: ScaleDownCandidatesRequest) -> ScaleDownCandidates:
    """scale-down-nodepool: every Machine of these NodePools, with what their policies rank by. Reads only.

    A NodePool's Machines are those in the HostedCluster's control-plane
    namespace whose `hypershift.openshift.io/nodePool` annotation is
    `<hc namespace>/<nodepool>` — HyperShift's own link. For each: created,
    deleting, its `cluster.x-k8s.io/delete-machine` mark, its nodeRef. Through
    the admin kubeconfig (as check_hosted_node reaches it): each Node's Ready,
    unschedulable and allocatable, the Pods on it — the workload ones a drain
    would move, and every running Pod's requests — and, only for a
    `least-utilized` NodePool, the Node's live use from `metrics.k8s.io`.
    The hosted cluster is read only when some NodePool has a policy: a
    scale-down that names its servers ranks nothing.

    `with_servers`: also the server each Machine is (`server`, lowercased) —
    its infrastructureRef's AgentMachine, that one's `status.agentRef` Agent,
    and the Agent's `agent-install.openshift.io/bmh` label, else its hostname,
    else the Machine's Node; None when none can be read.

    Returns data, never a decision. Raises HostedClusterUnreachableError
    (retried) and HostedClusterAccessError (non-retryable) as
    check_hosted_node; NodeMetricsUnavailableError (non-retryable) when a
    `least-utilized` NodePool's cluster serves no metrics API, and
    NodeMetricsPendingError (retried) for a Node with no metrics yet. Needs
    list on machines.cluster.x-k8s.io; `with_servers` get on agentmachines
    and on agents in the Agent's namespace (an InfraEnv namespace).
    """
    ...


@activity.defn
async def mark_machines_for_deletion(request: MachineMarkRequest) -> MachineMarks:
    """scale-down-nodepool: put `cluster.x-k8s.io/delete-machine: <mark>` on each Machine, and read it back.

    CAPI's MachineSet deletes a Machine carrying that annotation before any
    other, whatever its delete policy, so the replicas commit that follows
    removes exactly these. A merge patch carrying the resourceVersion read (a
    concurrent change is a 409, retried after a re-read). Already carrying
    THIS mark is unchanged — a retry, or a re-run of the same cluster. Gone,
    deleting, or carrying another mark raises MachineMarkConflictError
    (non-retryable): it is no longer the server the policy chose. Needs get
    and patch on machines.
    """
    ...


@activity.defn
async def unmark_machines(request: MachineMarkRequest) -> MachineMarks:
    """scale-down-nodepool: take THIS run's delete mark off each Machine — the rollback before the commit.

    Only where the annotation's value is `request.mark`: another value is
    someone else's and is left alone. A Machine gone, or with no mark, is
    unchanged. Read back after the patch. Needs get and patch on machines.
    """
    ...


@activity.defn
async def watch_marked_machines(request: MarkedMachinesWatchRequest) -> MarkedMachinesWatch:
    """scale-down-nodepool: until every marked Machine is deleting or gone — one heartbeating watch.

    Polls the NodePools' Machines every 15 s, heartbeating each time, its
    clock in the heartbeat details so a retry keeps it. `done` when every
    marked Machine has a deletionTimestamp or is gone; `wrong-machine` as soon
    as an UNMARKED Machine of these NodePools is deleting; `deadline` when
    `deadline_minutes` pass first. Needs list on machines.
    """
    ...
