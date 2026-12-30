"""Shared custom errors for the cluster orchestrator.

These live in the contract layer so both workflows and activities can reference
them by type (e.g. to mark certain failures non-retryable in a RetryPolicy —
the Temporal SDK converts activity-raised exceptions to ApplicationError with
`type` set to the class name).

TWO KINDS live here, and the difference is which side may RAISE them:

  * ACTIVITY-raised — raised as ordinary exceptions from activities/<domain>/.
    The SDK converts them, and the permanent ones are listed in a workflow's
    `non_retryable_error_types` BY `__name__` rather than as a string literal:
    that list is matched against the type name, so a typo in it means "retry
    forever" with nothing to notice, while a wrong attribute is an ImportError
    at worker startup.
  * WORKFLOW-raised — NEVER raised as an exception. A non-FailureError raised
    in workflow code fails the workflow TASK, which retries forever and leaves
    the run hanging RUNNING, so workflow code raises
    `ApplicationError(..., type=ThatError.__name__)`. The class exists to own
    the type name and to document the failure in one place; listing it in
    `non_retryable_error_types` would be inert, because workflow failures are
    never retried. Each is marked WORKFLOW-RAISED below.

Three workflow-raised types predate the `Error` suffix and keep their names:
`UnsupportedSegmentType`, `UnknownSite` and `AllocationNotConfirmed`. The type name is what a failed run reports on the
status endpoint, what the day1 pipeline and the docs show, and what tests pin,
so the class takes the existing name rather than renaming the failure.
"""


class OrchestratorError(Exception):
    """Base class for all orchestrator domain errors."""


class SegmentsManagerError(OrchestratorError):
    """The team's Segments Manager API returned an unexpected error."""


class SegmentsManagerAuthError(OrchestratorError):
    """The Segments Manager rejected our credentials (401/403).

    Deterministic — a bad SEGMENTS_MANAGER_API_TOKEN never fixes itself, so
    workflows list this type in non_retryable_error_types (with unbounded
    retries elsewhere, an unclassified auth error would retry forever).
    """


class SegmentNotFoundError(OrchestratorError):
    """The requested segment does not exist in the Segments Manager.

    Deterministic — retrying cannot fix a missing segment, so workflows list
    this type in non_retryable_error_types.
    """


class SegmentValidationError(OrchestratorError):
    """The Segments Manager rejected the segment definition we asked it to
    create (unknown site, CIDR outside the site prefix, overlap with an
    existing segment, VLAN already taken at that site, ...).

    Deterministic — the same definition will be rejected on every retry, so
    workflows list this type in non_retryable_error_types. The Segments
    Manager's own message is carried through verbatim: it is the validator of
    record, so its wording is what the operator needs to fix the input.
    """


class SegmentConflictError(OrchestratorError):
    """The segment's CIDR already exists in the Segments Manager, but with
    different attributes than the ones we were asked to create it with.

    Distinct from a retried-but-already-applied create (identical attributes,
    which create_segment treats as success): here the caller's definition and
    the stored one genuinely disagree, and only a human can decide which is
    right. Deterministic — non-retryable.
    """


class ClusterFileNotFoundError(OrchestratorError):
    """No `<cluster>.yaml` exists anywhere under the values repo's clusters
    root — the cluster the caller named has no day1 file (the cluster-upgrade
    hub limb reads it; allocate-segment used to, before provision-cluster owned
    the file).

    Deterministic — the file has to be created by whoever defines the cluster,
    so workflows list this type in non_retryable_error_types.
    """


class AmbiguousClusterFileError(OrchestratorError):
    """More than one `<cluster>.yaml` exists under the values repo's clusters
    root. Cluster file names are the identity the whole day1 stack keys on
    (Argo Application names, DHCP scope names), so a duplicate is a repo
    mistake a human must resolve — never something to guess about.

    Deterministic — non-retryable.
    """


class SegmentPoolExhaustedError(OrchestratorError):
    """The Segments Manager has no Available segment at the site (its allocate
    endpoint answered 503) — the pool is shared by every type.

    Deterministic in practice: a drained pool is refilled by an operator
    creating segments, not by retrying every minute forever — so this fails
    the run loudly instead of sitting RUNNING until someone notices.
    """


class ValuesRepoGitError(OrchestratorError):
    """A git operation failed (ls-remote, clone, commit, push — including a
    rejected non-fast-forward push), on any repo activities/git_repo.py
    clones (day1, a day2 sig, day2, Brain; the name predates them).

    Transient by classification: the retry re-clones from a temporary
    directory and re-applies the change, so a concurrent push simply converges
    on the next attempt. Deliberately NOT in non_retryable_error_types. A
    branch that does not exist is NOT this error — see ValuesBranchNotFoundError.
    """


class ValuesBranchNotFoundError(OrchestratorError):
    """The branch a limb asked a repo for does not exist on the remote:
    `git ls-remote --exit-code --heads` found no `refs/heads/<branch>`.

    The CALLER classifies it. The workflows RETRY it where the branch is
    `main`, a sig's default branch or one the run itself just checked: a
    missing one is a repo to fix, not a run to fail
    (tests/test_error_classification.py); upgrade-gitops's write_incident
    turns it into a note (Brain holds no gate). It is NON-RETRYABLE for ONE
    call, allocate-pflex-segment's read of the csi folder: there the CALLER
    named the branch, and one that does not exist is a wrong request (that
    workflow keeps two retry policies, and retries a missing default branch
    of the redbull sig like everyone else). allocate-segment's caller-named
    branch, the earlier non-retryable case, went on 2026-11-11. Any OTHER
    ls-remote failure (auth, DNS, a timeout) is ValuesRepoGitError.
    """


# --- segment-lifecycle: release-segment ------------------------------------


class AmbiguousAllocationError(OrchestratorError):
    """The Segments Manager holds MORE THAN ONE Allocated segment of one type
    for one cluster. Its own invariant is one allocation per (cluster, site,
    type), so this is a data error in the system of record — releasing
    either segment would be a guess about which one the cluster really uses.

    Deterministic — only a human can decide, so workflows list this type in
    non_retryable_error_types (precedent: AmbiguousClusterFileError).
    """


class DhcpApiError(OrchestratorError):
    """The DHCP scope API (dhcp_scope_manager) failed or returned a malformed
    payload: a network error, a 5xx, a 503 "no DHCP backend configured", a 504
    from its PowerShell layer.

    Transient — retried. Deliberately NOT in non_retryable_error_types: an
    outage of the API or of the Windows DHCP server behind it is out-waited.
    A scope that does not exist is NOT this error — it is a normal
    DhcpScopeState(found=False).
    """


class DhcpApiAuthError(OrchestratorError):
    """The DHCP scope API rejected our bearer token (401/403) on a write.

    Deterministic — a wrong or rotated DHCP_API_TOKEN never fixes itself (the
    worker's copy has to be updated with the API's own token), so workflows
    list this type in non_retryable_error_types.
    """


class DhcpScopeInvalidError(OrchestratorError):
    """The DHCP scope API answered 400 INVALID_SCOPE: the network address we
    derived from the Segments Manager's CIDR is not an IPv4 address it
    accepts.

    Deterministic — the same address is rejected on every retry, and the
    cause is bad data or a bug, not an outage. Non-retryable.
    """


class UnsupportedSegmentType(OrchestratorError):
    """WORKFLOW-RAISED. The run was asked for a segment type it does not handle.

    allocate-segment and release-segment both take HC only (allocate-segment
    allocates nothing else, so no other allocation was made by this system).
    Named without the Error suffix because it owns a type name that predates
    the class, and both workflows must fail under the SAME name for the same
    condition.
    """


class SiteMissingError(OrchestratorError):
    """WORKFLOW-RAISED. An allocate-segment run carries no `site`.

    The site is the run's input since provision-cluster owns the cluster file
    (it reads the site from the file's folder and passes it on); the API
    requires it, so only a run started some other way can lack it, and there
    is no fallback to guess one from.
    """


class UnknownSite(OrchestratorError):
    """WORKFLOW-RAISED. The site the run was given is one the Segments
    Manager does not know.

    allocate-segment takes the site as input (provision-cluster reads it from
    the day1 folder the cluster file goes in) and cross-checks it against
    `GET /api/sites` before anything is allocated, so a folder or spelling
    mismatch between day1 and the Segments Manager fails loudly here.
    """


class AllocationNotConfirmed(OrchestratorError):
    """WORKFLOW-RAISED. allocate-segment's read-back of the segment it was just
    allocated does not match the allocation (status, cluster, vlan or type).

    Raised BEFORE the git write, so the values repo never records a vlan the
    Segments Manager does not confirm. The message lists every mismatch.

    allocate-pflex-segment raises it too, for its own read-back: the cluster
    must be listed on exactly ONE PowerFlex array, the one asked for, with the
    /24s the allocation returned, one per network of the array — again before
    its git write (nncp-pf's values.yaml).
    """


class DhcpScopeStillPresentError(OrchestratorError):
    """WORKFLOW-RAISED. release-segment deleted a cluster's DHCP scope and read
    it straight back as present.

    Something re-created it — almost certainly a Crossplane Request for the
    cluster that still exists, i.e. its Argo CD Application is not gone yet and
    the run was triggered too early. The segment is NOT released, so it can
    never be handed out while a scope still serves leases on it.
    """


class AllocationOwnerMismatchError(OrchestratorError):
    """WORKFLOW-RAISED. The segment release-segment located for a cluster is
    held by ANOTHER cluster by the time the run re-reads it before releasing.

    It was released and re-allocated in between. The Segments Manager's
    release checks no owner, so this re-read is the only guard; nothing is
    released.
    """


class ReleaseNotConfirmedError(OrchestratorError):
    """WORKFLOW-RAISED. After the release, the segment did not read back as
    Available with no cluster and no type."""


# --- server-lifecycle -------------------------------------------------------


class ServerScanError(OrchestratorError):
    """server-scan's inventory API failed or returned a malformed payload.

    Transient by classification — retried by the activity RetryPolicy. "No
    server matched" is NOT this error: that is ServerNotAvailableError below.
    """


class ServerScanAuthError(OrchestratorError):
    """server-scan rejected our credentials (401/403).

    Deterministic — a bad SERVER_SCAN_API_TOKEN never fixes itself, so the
    workflow lists this in non_retryable_error_types. add-server-to-mce's token
    needs server-scan's ADMIN role: the install lock is taken and released
    through two of its mutation endpoints. provision-dell-server only reads, so
    a viewer token is enough there.
    """


class ServerReservedError(OrchestratorError):
    """server-scan refused the install lock: another run holds it (409).

    Deterministic for this candidate and non-retryable — the holder's lock lasts
    until it is released or expires, and waiting it out would stall the run on a
    machine some other MCE is installing. add-server-to-mce treats it as a SKIP:
    the next candidate is tried. The message names the holder, its MCE and the
    expiry, because that is the run an operator goes and looks at.
    """


class ServerScanRequestInvalidError(OrchestratorError):
    """server-scan rejected a request body as invalid (400/422).

    Built from validated models, so this is a contract drift between the two
    repos — a field renamed or a bound tightened on server-scan's side. No retry
    can fix it.
    """


class ServerNotAvailableError(OrchestratorError):
    """server-scan has no assignable server matching the request (404).

    Deterministic for this run: the pool is refilled by hardware being freed or
    by a collector run, not by retrying every minute forever. Its message
    carries server-scan's own `detail`, which distinguishes "nothing matched
    the pattern" from "everything matching is CRITICAL/claimed/unreachable".
    """


class AmbiguousServerNameError(OrchestratorError):
    """More than one server-scan document carries the requested name (409).

    Server names are not unique — correlation is on (vendor, serial), so one
    hostname can legitimately span several documents. Only a human can say
    which machine was meant. Deterministic — non-retryable.
    """


class NoBondableInterfacesError(OrchestratorError):
    """WORKFLOW-RAISED. No candidate offered two usable NICs on distinct ports.

    Deterministic for the candidates drawn: the interfaces a server reports do
    not change between retries of the same run. The message names each
    candidate's provider and the link states observed, because the most common
    cause is structural rather than a fault — HPE OneView reports no link state
    at all and Intersight vNICs usually report none, so servers from those
    collectors cannot satisfy a strict link-up rule.
    """


class AllowUnhealthyNeedsServerNameError(OrchestratorError):
    """WORKFLOW-RAISED. add-server-to-mce was asked to waive health checks on a pool draw.

    `allow_unhealthy` (hidden, CLAUDE.md §4) waives health refusals for the ONE
    machine a request names — a person's decision about that server. On a pool
    draw it would hand out whichever unhealthy machine came first. The API
    refuses the combination (422); this is the same refusal for a run started
    some other way, before anything is read or written.
    """


class UnknownBmcVendorError(OrchestratorError):
    """WORKFLOW-RAISED. server-scan reported no BMC driver vocabulary for this server.

    `bmc_vendor` is null for a STANDALONE machine — server-scan leaves the
    driver choice to the caller by design — and add-server-to-mce declines to
    guess, because an IPMI fallback would be silently wrong for a Redfish-only
    BMC. Deterministic — non-retryable.
    """


class BmcEndpointMissingError(OrchestratorError):
    """WORKFLOW-RAISED. server-scan reported no BMC host for this server.

    Distinct from UnknownBmcVendorError: the driver is known, the ADDRESS is
    not. Checked before anything is written, because an empty host still builds
    a syntactically valid address (`redfish-virtualmedia:///redfish/v1/Systems/1`)
    that the API server happily stores — so without this the run creates all
    three resources, spends the whole 10-minute registration deadline, and then
    blames the BMC credentials for a BMC address that was never collected.
    Deterministic: a collector run fills this in, not a retry.
    """


class BmcCredentialsMissingError(OrchestratorError):
    """No BMC username/password is configured for this server's vendor.

    server-scan never holds BMC credentials; they come from this worker's own
    Secret (the server-lifecycle and upi-server workers' `<VENDOR>_BMC_USERNAME`
    / `_PASSWORD`). A missing pair is a deployment gap, not a transient fault —
    non-retryable.
    """


class BmhResourceError(OrchestratorError):
    """A Kubernetes create/read against the target cluster failed.

    Transient by classification — API-server blips, throttling and rollouts all
    recover. An ALREADY EXISTS (409) is never this error: creates are
    idempotent and treat it as success.
    """


class BmhConflictError(OrchestratorError):
    """A resource of this name already exists and does NOT match what we would create.

    An existing resource is normally success — the creates are idempotent, so a
    re-run converges rather than failing. This is the case that convergence
    cannot cover: the BareMetalHost or NMStateConfig already on the cluster
    names a different BMC, boot MAC, InfraEnv or VLAN, so returning success
    would report an installation that does not match what is actually there.
    A human decides whether the existing resource or the request is right.
    Deterministic — non-retryable.
    """


class ServerLooksInstalledError(OrchestratorError):
    """An older limb's refusal to replace a differing NMStateConfig.

    Until the operator's decision of 2026-10-31, replace_conflicting_nmstate_config
    refused when a BareMetalHost named after the server, one booting from its
    MACs, or an Agent linked to it existed. It no longer looks: server-scan
    offering the machine is the proof it is free. Kept because a limb deployed
    before that change can still raise it, and recorded runs failed with it;
    add-server-to-mce still handles it (lock given back; a named run fails, a pool
    candidate is skipped). Deterministic — non-retryable.
    """


class BmhPrerequisiteMissingError(OrchestratorError):
    """The target cluster cannot accept the write at all (404 or 403).

    404 on a namespaced create means the resource TYPE or the NAMESPACE is
    absent — Metal3 / the Assisted Installer is not installed, or the InfraEnv's
    namespace does not exist. 403 means this worker's ServiceAccount lacks RBAC
    for the resource. Both are deployment gaps that no retry closes, and are
    classified exactly as SegmentsManagerAuthError already is.
    """


class BmhRequestInvalidError(OrchestratorError):
    """The API server rejected the resource body as invalid (422).

    Reached through a caller-supplied label that is not a valid label value, or
    a field the installed CRD version does not accept. The body is built the
    same way on every attempt, so retrying reproduces it exactly.
    """


class InvalidHostNetworkError(OrchestratorError):
    """An NMStateConfig was asked for a number of NICs nothing selects. Deterministic.

    The limb writes one of two layouts: ONE NIC with the VLAN on it (a
    VirtualMachine) or a bond of TWO (a bare-metal server). The workflow sends
    one or two members; any other count would be a bond nobody decided on, so
    it is refused before anything is written. Non-retryable.
    """


class InvalidMacError(OrchestratorError):
    """A MAC selected for the bond is not a MAC.

    server-scan normalizes MACs before persisting them, so this guards against
    a malformed payload rather than an expected condition — but it is checked
    in the workflow BEFORE the first resource is written, so a bad payload
    costs nothing rather than leaving a Secret behind.
    """


class AgentNeverAppearedError(OrchestratorError):
    """WORKFLOW-RAISED. No candidate the run drew ever registered an Agent.

    The Agent CR is the success signal add-server-to-mce waits on, and it is the
    only one that proves the whole chain at once: an Agent exists because the
    host booted the discovery ISO and reached assisted-service, which means the
    BMC accepted virtual media, the bond came up, the VLAN was right and DHCP
    answered. Nothing earlier proves any of that — a BareMetalHost Ironic has
    "registered" only means the BMC answered, and a host whose bond or VLAN is
    wrong registers perfectly and is never heard from again.

    This replaced BmhNotRegisteredError, which deadlined on Ironic registration
    instead. That signal was too weak in both directions: it passed hosts that
    would never boot, and on an unreachable BMC Metal3 sits in `registering`
    with operationalStatus OK and no errorType at all — observed for 14 hours
    straight on a mock BMC — so there was nothing to distinguish a slow host
    from a dead one except the deadline itself.

    ONE candidate timing out is a skip, not this: its resources are torn down
    and the next candidate is tried. This is what a run gets when EVERY
    candidate was torn down again for want of an Agent.
    """


class BmhTeardownError(OrchestratorError):
    """A rolled-back candidate's resources are still on the cluster.

    Raised only by `teardown_bmh_resources`, which only runs recorded before
    2026-11-24 still call; since then a still-deleting host is waited on in the
    workflow and fails as BmhDeletionTimeoutError, its finalizer untouched.

    RETRYABLE, and deliberately not classified permanent. The usual cause is
    Metal3 still holding `baremetalhost.metal3.io` while it tries to deprovision
    through a BMC that never answered, which is exactly the state a rollback
    happens in — measured stuck past four minutes on a live cluster, with
    BMAC's own finalizer released inside one second.

    Raised only when the resources remain AFTER the teardown activity has done
    everything it can, finalizer removal included. That distinction matters: the
    server must not be reported back to the inventory while a BareMetalHost
    still points at it, or another MCE will draw the same machine.
    """


class InventorySegmentNotFoundError(OrchestratorError):
    """The MCE cluster has no INVENTORY segment allocated in the Segments Manager.

    The VLAN a server's inventory network uses belongs to the MCE and to nothing
    else — there is ONE inventory scope per cluster, found by cluster name — so
    without that allocation there is no VLAN to tag and no candidate the run
    could draw would help. Raised by the LOOKUP, therefore, and raised before a
    single candidate is considered.

    (While INVENTORY was briefly split per BMC protocol class this was
    workflow-raised instead: a missing class meant "this MCE takes no servers
    driven that way", which had to be a per-candidate skip rather than a failure.
    With one scope there is nothing to skip to.)

    Deterministic — an operator allocates the segment, retrying does not.
    """


class AmbiguousInventorySegmentError(OrchestratorError):
    """More than one INVENTORY segment is allocated to the same MCE cluster.

    Distinct from InventorySegmentNotFoundError: the data is wrong rather than
    missing, and picking one of the two would tag hosts onto a VLAN chosen by
    document order. A human resolves the duplicate allocation — non-retryable.
    """


class InventorySegmentMismatchError(OrchestratorError):
    """WORKFLOW-RAISED. The segment read back is allocated to another cluster.

    get_inventory_segment matches the cluster client-side, because the Segments
    Manager's list endpoint has no `cluster_name` filter. The workflow re-checks
    it anyway: this is the one value that decides which VLAN a host is tagged
    onto, and accepting another cluster's segment would bring the host up on a
    network the target MCE cannot reach. Deterministic — the answer is the same
    on every attempt.
    """


class InvalidServerNameError(OrchestratorError):
    """A server-scan name cannot be a Kubernetes resource name.

    Lowercasing is applied first, since vendor serials are upper case; what
    remains is a name carrying characters Kubernetes forbids. Deterministic —
    the name is renamed in the inventory, not waited out.
    """


class PxeSiteNotConfiguredError(OrchestratorError):
    """No PXE map host is configured for the site an IPMI server boots at.

    An IPMI BMC cannot mount virtual media, so a UCS blade boots from the
    network and the site's PXE VM must be told which iPXE script to hand its
    MACs. PXE_MAP_URLS on this MCE's worker has no entry for that site, so
    there is nobody to tell. Deterministic — an operator adds the entry.
    add-server-to-mce treats it as a SKIP: a Redfish candidate in the same draw
    needs no PXE map and may still be installable. publish-infraenv-to-pxe-server
    has nothing else to do, so there it FAILS the run (non-retryable).
    """


class InfraEnvNotFoundError(OrchestratorError):
    """The InfraEnv the run fills does not exist in the target namespace.

    Its iPXE script URL is what an IPMI server is pointed at, so without it
    there is nothing to boot. Deterministic — the InfraEnv is created by
    whoever defines it, not by a retry.
    """


class InfraEnvAgentLabelsError(OrchestratorError):
    """WORKFLOW-RAISED. The InfraEnv a pool draw fills cannot name its servers.

    Its servers are `ocp-<flavor>-<size>-<site>-…`, the three words taken from
    its `spec.agentLabels` (`redbull.io/flavor`, `redbull.io/size`,
    `redbull.io/site`) — the zone in its name is in no server's name, and the
    site in its labels is in no InfraEnv's. A label missing, or not one
    lowercase word of letters and digits, fails the run before anything is
    allocated; the message names each. A named install needs none of them.
    Its `topology.kubernetes.io/zone`, when present, must be `az<N>` too
    (it narrows the draw to that zone in server-scan).
    """


class AgentServiceConfigMissingError(OrchestratorError):
    """WORKFLOW-RAISED. The MCE has no AgentServiceConfig `agent`.

    The infrastructure operator deploys assisted-service and the image service
    only from it, so no host could boot a discovery image or register an Agent
    there. add-server-to-mce fails at once, before anything is allocated or made;
    nothing to wait for — a person creates it.
    """


class AssistedServiceNotRunningError(OrchestratorError):
    """WORKFLOW-RAISED. assisted-service or assisted-image-service had no Ready pod for 10 minutes.

    add-server-to-mce waits for both, bounded, before anything is allocated or
    made (a rollout restarts them in about a minute); past the deadline the run
    fails naming each component and its pods' states. Nothing was held.
    """


class NamedServerOnKubevirtInfraEnvError(OrchestratorError):
    """WORKFLOW-RAISED. add-server-to-mce was asked for a NAMED server on a KubeVirt InfraEnv.

    An InfraEnv whose agentLabels say `redbull.io/size: kv<cpu>` is filled with
    VirtualMachines the run makes itself (create-vm, as its child): there is no
    server to name. Refused before anything is read from server-scan or made on a
    KV cluster. Ask without `server_names` (a pool draw) to get a new VM; a VM
    that already exists has no install path yet.
    """


class MceNameNotConventionalError(OrchestratorError):
    """WORKFLOW-RAISED. The MCE's name does not say its site and lifecycle, which a VM needs.

    add-server-to-mce makes a KubeVirt InfraEnv's VM on a KV cluster of the
    MCE's own site and lifecycle, and both are read from the MCE's name,
    `ocp4-<lifecycle>-mce-<site>-<id>` (the naming convention; create-vm's route
    requires the same). An MCE named otherwise fails the run before any VM is
    made. Bare-metal installs need no such name.
    """


class KubevirtBmcNotConfiguredError(OrchestratorError):
    """This MCE's server-lifecycle-worker cannot reach a VM's BMC: it is not configured. Deterministic.

    A VM is driven through its KV cluster's kubevirt-redfish, so the worker
    needs that host's pattern (KUBEVIRT_BMC_HOST_TEMPLATE) and the Redfish
    user (KUBEVIRT_BMC_USERNAME / KUBEVIRT_BMC_PASSWORD). All three are
    optional, so a worker without them still serves every bare-metal
    workflow; add-server-to-mce asks for them BEFORE it has a VM made, so
    this fails the run with nothing created. Non-retryable: set them in the
    chart, then run again. The message names each missing key.
    """


class CreateVmAlreadyRunningError(OrchestratorError):
    """WORKFLOW-RAISED. add-server-to-mce's create-vm child is already running under its id.

    The child's id is derived from the parent's (`create-vm-for-<parent id>`),
    so one already running there belongs to an EARLIER run of the same id that
    was terminated while its child went on. The message names the id: let it
    finish (it is cancelled when its parent closes, and removes its own VM),
    then run again. Nothing was made by this run.
    """


class CreateVmFailedError(OrchestratorError):
    """WORKFLOW-RAISED. add-server-to-mce's create-vm child did not produce a VM.

    The message carries the child's own failure type and message — no KV cluster
    of the zone had room (NoKvClusterFitsError), the zone's lock was not had in
    time, the root disk never bound — and its id; the child's history has the
    table of clusters it judged. create-vm leaves no VM behind when it does not
    complete, so there is nothing to undo, and nothing was written on the MCE.
    """


class VmNameClashError(OrchestratorError):
    """WORKFLOW-RAISED. A BareMetalHost of the new VM's name is already on the MCE.

    A VM's name is unique on its KV cluster by a check, and across a site's KV
    clusters only by chance (8 random characters): this is that chance — or a
    host left under the name by hand. The existing host is another machine's
    and is left alone; the VM just made is deleted. Run again: the next VM
    draws another name.
    """


class InfraEnvNotReadyError(OrchestratorError):
    """The InfraEnv exists but publishes no iPXE script URL yet.

    assisted-service fills `status.bootArtifacts.ipxeScript` once it has
    generated the discovery image, which follows the InfraEnv's creation by
    seconds to minutes. Transient by classification — retried.
    """


class InfraEnvImageNotUpdatedError(OrchestratorError):
    """WORKFLOW-RAISED. The InfraEnv never published a discovery image created
    after this host's NMStateConfig — or, for publish-infraenv-to-pxe-server, never
    showed a ready image at all (ImageCreated True, an ipxeScript, a
    createdTime) within its deadline.

    add-server-to-mce publishes an IPMI host's iPXE boot entry only once
    `status.createdTime` is no older than the NMStateConfig, so the host never
    boots an image that lacks its own static network config. assisted-service
    regenerates within seconds of an NMStateConfig change, so a deadline here
    means it is not regenerating at all — an invalid NMStateConfig, or an
    assisted-service fault (the InfraEnv's ImageCreated condition, quoted in
    the message, says which). That is the InfraEnv's problem, not the
    candidate's, so it fails the run; the candidate is rolled back first.
    """


class AgentBoundToClusterError(OrchestratorError):
    """The server's Agent is bound to a cluster, so it is not just inventory.

    remove-server-from-mce only takes a host out of an MCE's inventory: one whose Agent
    is unbound (`spec.clusterDeploymentName` empty). A bound Agent belongs to a
    cluster — installing or running as a node — and powering it off or
    deleting it would take a node away from that cluster. Nothing is changed.

    Raised by the activities that re-check right before they act (power-off,
    Agent delete), so a binding made after the first inspection is still
    caught; the workflow raises the same type when the inspection finds one.
    Deterministic — non-retryable.
    """


class ServerStillPresentError(OrchestratorError):
    """WORKFLOW-RAISED. After the deletes, the server is still on the MCE.

    remove-server-from-mce ends by reading the cluster again and requires its Agent,
    BMH and NMStateConfig all gone; an Agent's own finalizer makes that take
    seconds, so it waits a bounded time first. Still there means something
    re-created it — most often a host that could not be powered off (no BMH to
    do it through) and is still running the discovery image, re-registering
    its Agent. The message names what is left.
    """


class HostPowerOffTimeoutError(OrchestratorError):
    """WORKFLOW-RAISED. The BareMetalHost never reported the host powered off.

    Only a remove-server-from-mce run recorded before
    `remove-server-delete-without-power-off` (2026-11-24) powers the host off
    itself, BEFORE deleting anything: a host left running the discovery image
    re-registers its Agent within a minute of the Agent being deleted. The BMH
    is left with `online: false` and nothing is deleted; the usual cause is an
    unreachable BMC. Re-run once it answers.
    """


class BmhDeletionTimeoutError(OrchestratorError):
    """WORKFLOW-RAISED. A deleted BareMetalHost was still on the MCE 15 min later.

    remove-server-from-mce and add-server-to-mce's rollbacks delete the
    BareMetalHost and leave metal3's `baremetalhost.metal3.io` finalizer to
    metal3, which releases it only once it has deprovisioned the host — powered
    it off through its BMC and deleted its ironic node. A host still there is
    one metal3 cannot finish, usually because its BMC does not answer. The
    finalizer is never dropped: dropping it orphans the ironic node, whose power
    sync then forces the machine to a stale power state every minute
    (2026-11-23). The NMStateConfig is deleted; nothing after the delete is
    done (the Agent, the PXE map, maintenance, the lock release). Fix the BMC;
    metal3 finishes on its own.
    """


class PxeMapError(OrchestratorError):
    """The site's PXE map service failed or was unreachable. Retried."""


class PxeMapAuthError(OrchestratorError):
    """The PXE map service rejected PXE_MAP_TOKEN (401/403). Deterministic."""


class PxeMapRequestRejectedError(OrchestratorError):
    """The PXE map service refused the request (400/404/422).

    The body is the same on every attempt, so a retry reproduces it. A 404 on
    the PUT path usually means the configured URL points at the wrong service.
    Deterministic — non-retryable.
    """


# --- server-lifecycle: uninstall-server-from-hc -------------------------------------


class HostedClusterUnreachableError(OrchestratorError):
    """A hosted cluster's API server could not be reached. Retried without bound.

    uninstall-server-from-hc reads one Node from the hosted cluster, through its
    control plane's in-cluster Service (`kube-apiserver.<hcp-ns>.svc:6443`).
    A control plane that is restarting, a Service with no ready endpoints or a
    5xx all clear on their own, so the run waits them out (CLAUDE.md §5) rather
    than fail an uninstall whose Machine is already gone. 401 is here too: the
    admin kubeconfig is re-read on every attempt, so a rotated certificate is
    picked up by the next one.
    """


class HostedClusterAccessError(OrchestratorError):
    """The hosted cluster's admin kubeconfig cannot be used. Deterministic.

    The HostedCluster publishes no `status.kubeconfig`, its Secret lacks the
    `kubeconfig` key or does not parse, TLS fails verification against its
    CA, or the hosted API server answers 403. None of those changes on a
    retry. The message names which, and never any of the kubeconfig's
    contents. cluster-upgrade's reads turn it into `reachable: False`, which
    a person sees in the pre-flight, rather than a read retried for ever.
    """


class ServerNotInServerScanError(OrchestratorError):
    """WORKFLOW-RAISED. server-scan has no server of this exact name.

    uninstall-server-from-hc takes server-scan's install lock on the machine before it
    changes anything, and the lock is keyed on server-scan's `srv_…` id, so a
    machine server-scan does not know cannot be held. Nothing is changed. A
    host that is only on the MCE, unknown to server-scan, is remove-server-from-mce's.
    """


class ClusterMembershipMismatchError(OrchestratorError):
    """WORKFLOW-RAISED. server-scan's record of the server contradicts the MCE.

    server-scan is the authority on WHERE a server is. uninstall-server-from-hc refuses,
    changing nothing, when that record contradicts the request or the MCE: it
    names another MCE, it names another cluster than the one the Agent is
    bound to, it says INSTALLED_TO_INVENTORY while the Agent is bound, or two
    claims are contesting the server (`contested_with`). AVAILABLE contradicts
    nothing — it is what an unbound host often reads as between membership
    runs. The message names both sides.
    """


class MultipleBoundAgentsError(OrchestratorError):
    """WORKFLOW-RAISED. More than one of the host's Agents is bound to a cluster.

    One machine is one node; two bound Agents matched to it mean the inventory
    is broken in a way no single Machine deletion can fix. Nothing is changed.
    """


class NotHostedClusterNodeError(OrchestratorError):
    """WORKFLOW-RAISED. The Agent is bound, but not as a hosted cluster's node.

    uninstall-server-from-hc takes a node out of a HyperShift HostedCluster. An Agent
    bound to a ClusterDeployment that is no HostedCluster's control plane, with
    no AgentMachine or Machine behind it — an early-bound ACM/ZTP cluster — is
    not one; nor is an AgentMachine whose namespace belongs to no HostedCluster
    (no cluster to verify the Node against). A binding into a HostedCluster's
    control plane with its AgentMachine and Machine gone IS one: that is a
    leftover the run clears. Nothing is changed.
    """


class ConflictingHostedObjectsError(OrchestratorError):
    """WORKFLOW-RAISED. Two hosted-cluster objects claim the one server.

    Two Machines linked to its Agent, two Nodes that are it, or its links
    pointing into two control planes. A server is one node of one cluster; the
    run cannot pick which object is the real one, so it changes nothing (or
    nothing further) and names them all.
    """


class NodeDrainTimeoutError(OrchestratorError):
    """WORKFLOW-RAISED. A Node with no Machine behind it did not drain within 20 minutes.

    CAPI drains a Node only through its Machine, so for a Node HyperShift lost
    track of, uninstall-server-from-hc cordons it and evicts its Pods itself — CAPI's
    drain rules: everything but DaemonSet and mirror Pods. The message names
    the Pods left and why their evictions were refused (a PodDisruptionBudget,
    typically). The Node stays cordoned (`oc adm uncordon` undoes it); a re-run
    resumes the drain.
    """


class MachineDrainTimeoutError(OrchestratorError):
    """WORKFLOW-RAISED. The Machine did not get past its drain within 20 minutes.

    The clock starts when the run first sees the Machine deleting. Usually a
    PodDisruptionBudget, or a pre-drain hook nobody releases; the message names
    the Machine's deletion conditions and every pending
    `pre-drain.delete.hook.*` / `pre-terminate.delete.hook.*` annotation.
    Nothing further is deleted and nothing is undone — a Machine delete cannot
    be — and a re-run of the same id RESUMES: it finds the Machine deleting and
    skips the delete.
    """


class AgentUnbindTimeoutError(OrchestratorError):
    """WORKFLOW-RAISED. The released Agent did not reach `known-unbound` within an hour.

    Once the Machine is past its drain, the Agent provider clears the Agent's
    binding and the host reboots into the discovery image, which on bare
    metal is the same POST-and-boot add-server-to-mce allows an hour for. The
    message names the Agent's last state. A re-run resumes the wait.
    """


class MachineDeletionTimeoutError(OrchestratorError):
    """WORKFLOW-RAISED. The Agent is released, but the Machine never went away.

    After the provider releases the Agent, CAPI deletes the AgentMachine and
    the Node and drops its finalizer in seconds; a Machine still there an hour
    later is held by something else (another pre-terminate hook, or a Node
    deletion CAPI cannot complete). The message names what holds it.
    """


class HostedNodeStillPresentError(OrchestratorError):
    """WORKFLOW-RAISED. The hosted cluster still has the server's Node, and it cannot go.

    CAPI deletes a Machine's Node as the Machine goes; a Node left behind with
    nothing running as it, uninstall-server-from-hc deletes itself. It raises this
    instead when the Node is still Ready — a kubelet still runs as it — once
    the host should no longer be (back in discovery), or before any write when
    a Ready Node has nothing left on the MCE to release the host through. The
    message names the Node; the inventory half is not started.
    """


class AgentBindingChangedError(OrchestratorError):
    """The Agent is now held by something this run must not release it from. Deterministic.

    release_agent makes the Agent provider's unbind only where the provider
    cannot. It refuses an Agent bound to another cluster than the one the run
    inspected, and one whose `agentMachineRef` label names an AgentMachine a
    live Machine still holds — the provider releases that one itself, and it
    is typically the NodePool's replacement Machine having taken the same
    server again. Non-retryable: neither changes back by itself.
    """


class AgentRetakenError(OrchestratorError):
    """WORKFLOW-RAISED. Another AgentMachine took the Agent while the run was taking it out.

    A NodePool's new AgentMachine takes ANY free Agent its selector matches
    (cluster-api-provider-agent `findAgent`). Two ways that meets this run:
    NodePool replicas are not uninstall-server-from-hc's, so the NodePool replaces the
    Machine the run deleted — with this server's own Agent once released, when
    the InfraEnv has no other; and an inventory host's Agent is free from the
    start, so any NodePool may take it between the inspection and the removal.
    The run sees the Agent bound, or its `agentMachineRef` label naming an
    AgentMachine it did not start from, changes nothing further and stops:
    fighting the NodePool for the host would unbind a node being installed.
    """


class AgentStillBoundError(OrchestratorError):
    """WORKFLOW-RAISED. After the Machine went, the Agent is not a clean inventory host.

    Required before remove-server-from-mce may take it: the Agent exists, carries no
    `clusterDeploymentName` and no `agentMachineRef` label, is `known-unbound`
    and approved, and its BareMetalHost is present and not in error (remove-
    server powers the host off through it). Polled for a bounded five minutes;
    the message names every condition still unmet.
    """


class RemoveServerFromMceAlreadyRunningError(OrchestratorError):
    """WORKFLOW-RAISED. remove-server-from-mce is already running for this server.

    uninstall-server-from-hc ends by running remove-server-from-mce as its child on the shared
    id `remove-server-from-mce-<server>`. One already running there — started on its
    own route — would be a second removal of the same host, so the uninstall
    stops instead. The message names the id: let that run finish, then re-run.
    """


class RemoveServerFromMceFailedError(OrchestratorError):
    """WORKFLOW-RAISED. The remove-server-from-mce child failed.

    The hosted-cluster half had completed; the inventory half did not. The
    message carries the child's own failure type and message, and its id — the
    child's history has the detail. Re-running the uninstall skips the
    hosted-cluster half (the Agent is no longer bound) and runs the removal
    again.
    """


# -- Server-lifecycle: update-nodepool, scale-up-nodepool, scale-down-nodepool --


class ClusterNotOnMceError(OrchestratorError):
    """WORKFLOW-RAISED. The cluster's day1 file is not under the MCE the request named.

    Day1 keeps a hosted cluster at `sites/<site>/mces/<mce>/hostedClusters/
    <cluster>.yaml`, and that folder is the MCE the cluster runs on. A request
    naming another MCE would read NodePools on the wrong MCE and sync the wrong
    Application, so the run stops before reading anything there. The message
    names the file.
    """


class Day1ClusterProblemsError(OrchestratorError):
    """WORKFLOW-RAISED. The cluster's day1 file holds something the chart would refuse.

    A key written twice, a NodePool named twice, an entry the chart cannot
    name: every line `read_day1_cluster` reports in `problems`. Editing such a
    file could not be verified, so nothing is written; a person fixes the file.
    """


class NodePoolKindNotFoundError(OrchestratorError):
    """WORKFLOW-RAISED. No NodePool of this cluster belongs to the requested InfraEnv kind.

    A NodePool belongs to kind K when its agentLabelSelector's
    `infraenvs.agent-install.openshift.io` matchLabel is `K` or starts with
    `K-`. None does — or the cluster-upgrade worker on the MCE is too old to
    report that label at all, which the message says instead. Nothing was
    written.
    """


class NodePoolNotFoundError(OrchestratorError):
    """WORKFLOW-RAISED. The NodePool the request names is not the cluster's, on the MCE or in day1.

    Neither the HostedCluster's NodePools on the MCE nor the cluster's day1
    file have it; the message lists the NodePools they do have. (On one side
    only is NodePoolReplicasDriftError.) Nothing was written.
    """


class NodePoolTargetInvalidError(OrchestratorError):
    """WORKFLOW-RAISED. The run names neither a NodePool nor an InfraEnv kind, or both.

    update-nodepool sets ONE NodePool to a number; the API takes `nodepool`
    only since 2026-11-18, and a run recorded before may still carry an
    `infra_env_kind` instead (a kind's NodePools to a total). Anything else
    guards a run started some other way. Nothing was read or written.
    """


class NodePoolReplicasDriftError(OrchestratorError):
    """WORKFLOW-RAISED. The NodePools on the MCE and the day1 file disagree.

    Every live NodePool of the kind must be in day1 under its name with the
    same replicas and InfraEnv, and every day1 NodePool of the kind must be
    live. Anything else — a NodePool made by hand, one Argo CD has not created
    yet, replicas someone changed on the cluster, a scale-down already in
    flight — is refused before anything is written; the message names each
    NodePool. Also a HostedCluster that is not on the MCE at all.
    """


class NodePoolsUnbalancedError(OrchestratorError):
    """WORKFLOW-RAISED. The kind's NodePools already differ by more than one replica.

    Scaling keeps every NodePool of a kind within one replica of every other,
    and a start that already breaks that rule is a person's to fix (decided
    with the operator, 2026-11-03): nothing was written. The message lists the
    replicas.
    """


class NodePoolsNotReconciledError(OrchestratorError):
    """WORKFLOW-RAISED. After the commit and the sync, the MCE does not show the new replicas.

    Read back once the Argo CD sync of the commit succeeded: a NodePool whose
    `spec.replicas` is not the planned number, or — on a scale-down that
    marked servers — a marked Machine that did not start deleting within the
    watch's deadline. The commit is in day1 `main` and stays there; the
    message names each NodePool or Machine.
    """


class ScaleNodePoolAlreadyRunningError(OrchestratorError):
    """WORKFLOW-RAISED. A scale-up-nodepool or scale-down-nodepool run of this cluster is already running.

    update-nodepool starts its child on the cluster's own id; one already
    running there was started by an earlier run that did not wait for it. The
    message names the id: let it finish, then run update-nodepool again.
    """


class ScaleNodePoolFailedError(OrchestratorError):
    """WORKFLOW-RAISED. The scale-up-nodepool or scale-down-nodepool child failed.

    The message carries the child's own failure type and message, and its id;
    the child's history has the detail. A re-run of update-nodepool re-reads
    day1 and the MCE and carries on from what the child left.
    """


class ScaleDownPolicyInvalidError(OrchestratorError):
    """WORKFLOW-RAISED. A NodePool names a scale-down policy that does not exist.

    The NodePool's `redbull.io/scale-down-policy` label or annotation — read
    when the request names no policy — must be `fewest-pods`,
    `least-requested` or `least-utilized`, or absent, when CAPI picks the
    servers at random. Any other value is refused before anything is marked
    or written; the message names the NodePool and value.
    """


class ScaleDownServersInvalidError(OrchestratorError):
    """WORKFLOW-RAISED. The servers update-nodepool's `server_names` names cannot be the ones that leave.

    A scale-down that names its servers removes EXACTLY those (the operator,
    2026-11-18), so it is refused, with nothing marked or written, when the
    list is not as long as the replicas removed, names a server none of the
    NodePool's Machines is (or two are), comes with a `scale_down_policy` as
    well, or leaves a CAPI-unhealthy Machine that 4.18's CAPI would take in
    place of a named one. Also when the MCE's worker predates the field and
    cannot say which server a Machine is. The message says which.
    """


class ScaleDownMarkConflictError(OrchestratorError):
    """WORKFLOW-RAISED. A Machine of a NodePool to shrink already carries someone else's delete mark.

    CAPI deletes a Machine annotated `cluster.x-k8s.io/delete-machine` before
    any other, so a mark this run did not write would remove THAT server
    instead of the one the policy chose. Nothing was marked or written; the
    message names the Machine and the mark — a person removes it, or it is a
    leftover of a run that failed.
    """


class ScaleDownRolloutInProgressError(OrchestratorError):
    """WORKFLOW-RAISED. A NodePool to shrink by its policy is mid-rollout: its Machines span two MachineSets.

    HyperShift backs a Replace NodePool with a MachineDeployment, and during a
    rollout that has an old and a new MachineSet. The delete mark only orders
    Machines WITHIN the MachineSet being scaled down, and the MachineDeployment
    may pick the other one, so the marked servers could be passed by. Nothing
    was marked or written; run again once the rollout has finished.
    """


class ScaleDownWrongMachineError(OrchestratorError):
    """WORKFLOW-RAISED. CAPI is deleting a Machine the run did not mark.

    The run marked the servers its policy chose, then lowered replicas; an
    UNMARKED Machine of the same NodePool started deleting instead. It cannot
    be undone — the drain has begun — so the run says so and names it. Seen
    when something else removed a Machine at the same time.
    """


class MachineMarkConflictError(OrchestratorError):
    """A Machine to mark for deletion is no longer as the run chose it. Deterministic.

    mark_machines_for_deletion found the Machine gone, already deleting, or
    carrying another run's (or a person's) `cluster.x-k8s.io/delete-machine`
    mark between the selection and the write. Non-retryable: marking it anyway
    would remove a server the policy did not choose. Nothing past the marks
    already written is done, and the run removes those before it fails.
    """


class NodeMetricsUnavailableError(OrchestratorError):
    """The hosted cluster serves no `metrics.k8s.io` API. Deterministic.

    A NodePool whose scale-down policy is `least-utilized` is ranked by its
    Nodes' live CPU and memory use, which only the metrics API reports. A 404
    for it means none is installed there: non-retryable, since no retry
    installs one. Change the NodePool's policy, or install metrics. Nothing
    was marked or written.
    """


class Day1NotConfiguredError(OrchestratorError):
    """This MCE's server-lifecycle-worker has no day1 repo configured. Deterministic.

    update-nodepool reads and commits the cluster's day1 file through the
    server-lifecycle limb, which needs DAY1_REPO_URL and DAY1_GIT_TOKEN for
    it. Both are optional, so a worker without them still serves every other
    workflow; this is the one call that needs them. Non-retryable: set them in
    the chart, then run again. Nothing was read or written.
    """


class NodeMetricsPendingError(OrchestratorError):
    """A candidate Node has no metrics yet, though the metrics API answers. Transient.

    A Node that just joined is missing from `metrics.k8s.io` for its first
    scrape. RETRYABLE, so not in the workflow's non-retryable list: the next
    attempt reads again, and a Node that never appears shows on the pending
    activity, named.
    """


# -- Server-provisioning domain (provision-dell-server) -----------------------


class IdracError(OrchestratorError):
    """An iDRAC answered unexpectedly or could not be reached mid-call.

    Transient by classification — an iDRAC restarting to apply a job answers
    nothing for minutes — so it is retried.
    """


class IdracAuthError(OrchestratorError):
    """An iDRAC rejected a credential the run had already established works.

    Deterministic: after the probe (or after the template enforced the target
    password) a 401 means someone changed the password underneath the run.
    Retrying would only feed the iDRAC's failed-login counter until it blocks
    this worker's address.
    """


class IdracRequestRejectedError(OrchestratorError):
    """An iDRAC refused a configuration request (400/405/409/422).

    Deterministic — the same body is refused on every attempt. The iDRAC's own
    message is in the error: a controller that does not support the requested
    RAID level, a drive in the wrong state, a pending job on the controller.
    """


class IdracCredentialsMissingError(OrchestratorError):
    """The limb has no root password configured at the position the run named.

    Only possible when IDRAC_FACTORY_PASSWORDS shrinks while a run is in
    flight. Deterministic — the run is restarted against the new config.
    """


class OmeError(OrchestratorError):
    """OpenManage Enterprise answered unexpectedly or was unreachable. Retried."""


class OmeAuthError(OrchestratorError):
    """OME rejected OME_USERNAME/OME_PASSWORD (401/403). Deterministic."""


class OmeRequestRejectedError(OrchestratorError):
    """OME refused a request body (400/404/409/422). Deterministic."""


class TemplateNotConfiguredError(OrchestratorError):
    """DELL_TEMPLATES has no template for this (model, iDRAC firmware).

    Deterministic, and deliberately not defaulted: the template sets the root
    password and the BIOS, and one captured on other firmware can carry
    attributes this iDRAC does not have. An operator adds the entry.
    """


class TemplateNotFoundError(OrchestratorError):
    """DELL_TEMPLATES names a template OME does not hold. Deterministic."""


class ProfileConflictError(OrchestratorError):
    """The device already carries a profile from a DIFFERENT template.

    Deterministic, and never overwritten: a machine someone templated by hand is
    an operator's call to redo, not the workflow's.
    """


class ServerNamerError(OrchestratorError):
    """The naming service answered unexpectedly or was unreachable. Retried."""


class ServerNamerRejectedError(OrchestratorError):
    """The naming service refused the request (4xx). Deterministic."""


class RegionMissingError(OrchestratorError):
    """WORKFLOW-RAISED. A run carries no region.

    The router resolves one from the iDRAC prefix on every run it starts, so
    only a run started around it gets here. The region is part of the name
    server-scan reads the site from, so it is never guessed.
    """


class IdracUnreachableError(OrchestratorError):
    """WORKFLOW-RAISED. The iDRAC never answered within the reachability deadline.

    The usual cause is a mistyped IP or an iDRAC not yet cabled — the run
    waits a while for the second, and then says so rather than run forever.
    """


class IdracCredentialsRejectedError(OrchestratorError):
    """WORKFLOW-RAISED. Every configured root password was rejected, round after round.

    Each round waits out the iDRAC's IP-blocking penalty first, so this is not
    a lockout — the machine has a root password nobody configured.
    """


class NotADellServerError(OrchestratorError):
    """WORKFLOW-RAISED. The address answers Redfish but is not a Dell PowerEdge."""


class ServerAlreadyInstalledError(OrchestratorError):
    """WORKFLOW-RAISED. server-scan says this service tag is in use by a cluster.

    Checked before anything touches the machine: provisioning reboots it and
    re-templates its BIOS, so an iDRAC IP typed one digit wrong must not take
    down a production node.
    """


class OmeDiscoveryFailedError(OrchestratorError):
    """WORKFLOW-RAISED. OME's discovery job failed, or finished without the device."""


class ConfigurationDriftError(OrchestratorError):
    """WORKFLOW-RAISED. The template deployed, the reboot ran, and BIOS
    attributes it set still do not match it.

    The deployment reporting success is not evidence: SCP Import is a "continue
    on error" operation, so an attribute the target's firmware does not know
    fails while everything else applies. The run stages the drift over Redfish
    and lets the storage reboot apply it; this is what remains after that, which
    means the machine will not take the setting at all.
    """


class TemplateUnsafeError(OrchestratorError):
    """WORKFLOW-RAISED. The configured template carries attributes this workflow
    refuses to deploy — iDRAC network settings, storage, or user accounts.

    Checked BEFORE anything touches the machine, because the worst of the three
    is unrecoverable remotely: a template carrying the reference server's iDRAC
    address moves every target onto it, or resets it to DHCP, and the machine is
    then reachable only at the rack. See template_policy.py for all three groups
    and docs/design/dell-scp-template-r660.md for why each is fatal.
    """


class TemplateDeployFailedError(OrchestratorError):
    """WORKFLOW-RAISED. The template deployment job failed or did not finish in time."""


class RootPasswordNotSetError(OrchestratorError):
    """WORKFLOW-RAISED. The iDRAC accepted the password change but root still
    does not accept the target password.

    Raised BEFORE OME discovers the machine, which is the point: OME must only
    ever be handed the password root will keep, so a change that did not take
    has to stop the run rather than strand OME on a stale credential later.
    """


class IdracForcePasswordChangeError(OrchestratorError):
    """WORKFLOW-RAISED. The iDRAC has Force Change of Password pending, so root's
    password is correct but the account may do nothing until it is changed.

    A refusal, not a retry: the condition is cleared by a human at the iDRAC (or
    by the factory order that set it), and no amount of waiting moves it.

    Deliberately NOT worked around, though Dell's own reference client can —
    `ChangeIdracUserPasswordREDFISH.py --force-change-enabled` writes
    `Users.2.Password` to the DellAttributes resource, which FCP does not block.
    That route cannot first READ the account, and this workflow's one hard rule
    about accounts is that it touches root and never the slot OME uses
    (CLAUDE.md §4). Writing a password into slot 2 unread, on the assumption
    that the convention holds, is the single change that loses a server for
    good. So the run stops and names the fix instead. If these turn out to be
    common in a real batch, the trade is worth revisiting WITH that evidence.
    """


class TemplatePasswordNotAppliedError(OrchestratorError):
    """WORKFLOW-RAISED. After the template deployed, root no longer accepts the
    target password.

    This used to mean the template failed to SET the password. Since 2026-09-30
    the run sets it over Redfish before OME discovery and the template is
    audited to carry no `Users.*` component at all, so it now means the
    opposite: something in the deployment MOVED root's password away from the
    target. Kept as a guard because the cost is one login and the failure mode
    it catches — a machine OME can no longer reach — is expensive.
    """


class StorageLayoutUnsupportedError(OrchestratorError):
    """WORKFLOW-RAISED. The machine's storage cannot be taken to the required
    layout WITHOUT DESTROYING SOMETHING: no BOSS controller, a BOSS without
    exactly two drives, a BOSS volume that is not the RAID 1, or a PERC drive
    already in a volume. The workflow never deletes a volume."""


class StorageJobFailedError(OrchestratorError):
    """WORKFLOW-RAISED. A staged RAID / non-RAID job failed or did not finish in time."""


class StorageNotConvergedError(OrchestratorError):
    """WORKFLOW-RAISED. Every storage job completed, yet reading the storage back
    does not show the RAID 1 on the BOSS and every PERC drive Non-RAID."""


class ServerNameNotAppliedError(OrchestratorError):
    """WORKFLOW-RAISED. The OME profile never carried a name matching the
    convention for this machine (region and service tag included) in time."""


# -- upi-lifecycle: boot-from-iso's UCS path, on the upi-server limb (ucs_kvm/) ---


class UcsError(OrchestratorError):
    """UCS Central or a domain's UCS Manager answered unexpectedly or was unreachable.

    Transient: a fabric interconnect failing over or Central restarting answers
    nothing for minutes. Retried.
    """


class UcsAuthError(OrchestratorError):
    """UCS Central or UCS Manager refused the worker's account. Deterministic:
    UCSC_USERNAME / UCSM_USERNAME and their passwords are wrong or locked."""


class UcsServiceProfileError(OrchestratorError):
    """The service profile cannot be booted from the KVM. Deterministic.

    No service profile of that name or more than one, a profile bound to no
    server, a server that is not a rack unit (the fleet has no blades), no
    out-of-band KVM address (none pooled for the profile, none on the rack
    unit's CIMC), or a server with no serial to check in server-scan. The
    message names which.
    """


class UcsRequestRejectedError(OrchestratorError):
    """UCS Manager refused a request with an error code (a power change, a token
    request). Deterministic: the same request is refused on every attempt."""


class IsoDownloadError(OrchestratorError):
    """The ISO could not be fetched: unreachable, a 5xx, a short read. Retried."""


class IsoRejectedError(OrchestratorError):
    """The ISO cannot be used as given. Deterministic.

    The URL answered 4xx, or the file is not a bootable ISO this flow can
    prepare: no ISO 9660 volume, no El Torito catalogue, or an EFI image too
    small to be rebuilt as FAT16 in place.
    """


class IsoCacheFullError(OrchestratorError):
    """The ISO volume has no room for this ISO even after evicting every ISO no
    session used for an hour. Transient: a session ending frees its ISO."""


class KvmBrowserError(OrchestratorError):
    """The headless browser or the KVM page did not do what the flow needs.

    The browser's debugging endpoint unreachable, the page not loading, the
    primary KVM login or the virtual-media activation not completing, the ISO
    not mapping. Transient — retried — because nothing was powered yet: a
    failure after the power cycle is KvmSessionLostError instead.
    """


class KvmSessionLostError(OrchestratorError):
    """The KVM session that streamed the ISO ended while the server was booting from it.

    Deterministic: a worker or browser restart cut the ISO off mid-boot, and
    mapping it again cannot resume what the server was doing. Start the
    workflow again to boot the server from the start.
    """


class IsoNotReadError(OrchestratorError):
    """After the power cycle the server read NOTHING from the virtual DVD within
    the POST window. Deterministic: its boot order does not put the KVM-mapped
    vDVD first, or its UEFI does not list it. The session was closed."""


# --- cluster-upgrade --------------------------------------------------------


class UpgradePathRefusedError(OrchestratorError):
    """WORKFLOW-RAISED. No upgrade path exists that the ladder rules allow.

    Raised by the path resolver before anything is committed, so nothing was
    changed. The message says which rule refused it: a downgrade, a minor with
    no ladder rung, a NodePool already newer than its control plane or further
    behind it than maxWorkerSkew, or a release spelled in a form the chart does
    not render. Fix the ladder (day1 `upgrade/ladder.yaml`) or the request,
    then start a new run.
    """


class UpgradePlanningFailedError(OrchestratorError):
    """WORKFLOW-RAISED. A planning check failed before approval; nothing was committed.

    The message lists every failed check at once — rules and MCE disagree, a
    release missing from the mirror (with the ImageSetConfiguration to mirror
    it), the cluster file not upgradeable as written, a day2 layer missing —
    so one fix-and-rerun covers them all.
    """


class UpgradeUpdateRefusedError(OrchestratorError):
    """WORKFLOW-RAISED, by an Update validator: the decision does not fit the run's state.

    `continue` while nothing waits for one, `approve` after approval, `retry`
    outside needs-human. Nothing changed; the API answers 409 with the reason.
    """


class UpgradeRulesInvalidError(OrchestratorError):
    """The day1 upgrade rules for an MCE are missing or do not validate.

    `upgrade/ladder.yaml` or `upgrade/mces/<mce>.yaml` is absent, or fails
    `scripts/validate_upgrade_rules.py`. Permanent until someone fixes git.
    """


class Day1FileChangedError(OrchestratorError):
    """The cluster file is no longer the one the run last wrote or read.

    Someone edited it between two of the run's commits. The run never commits
    over a person: it waits for one (needs-human), and a retry re-reads the
    file and carries on from it.
    """


class Day1ChangeRejectedError(OrchestratorError):
    """The day1 validator refused the edited cluster file, so nothing was pushed.

    `scripts/validate_all_clusters.py` failed on the result; the message is its
    output. Permanent: the same edit fails the same way.
    """


class ReleaseRegistryError(OrchestratorError):
    """The release registry could not be read: unreachable, a 5xx, or refused credentials.

    RETRYABLE on purpose, and so not in the workflow's non-retryable list: an
    outage clears by itself, and a refused credential (401/403 on the release
    repository itself) clears once the registry auth file is fixed, without a
    new run. What the registry answers as absent (404) is never this error: it
    is reported in the result, as a missing release or an incomplete payload.
    """


class ArgoSyncRefusedError(OrchestratorError):
    """The cluster's Application has changes pending that this run did not make.

    Syncing would deploy someone else's commit under this run's name, so the
    run waits for a person instead. The message names the resources.
    """


class ArgoSyncFailedError(OrchestratorError):
    """Argo CD ran the sync and it ended Failed or Error, or did not finish in time.

    RETRYABLE: the next attempt asks for the same revision again, so a
    transient apply failure clears by itself; one that never clears shows on
    the activity, its message naming Argo CD's own.
    """


class ArgoOperationInProgressError(OrchestratorError):
    """Another Argo CD operation holds the cluster's Application, so the run asked for nothing.

    The Application's `operation` is set, or its operationState is Running, for
    a revision that is not the run's — someone's manual sync, an auto-sync.
    Argo CD's own API refuses a second operation then ("another operation is
    already in progress"), and a patch would replace the one in flight.
    RETRYABLE on purpose, so not in the workflow's non-retryable list: the
    other operation ends by itself, and the next attempt reads again.
    """


class AmbiguousHostedClusterError(OrchestratorError):
    """Two HostedClusters on the MCE bear the name a cluster-upgrade request looks for.

    Only a request that names no namespace (a run planned before the
    HostedCluster's own name was carried) is found by listing, so only it can
    meet two. Deterministic: the limb never guesses which one is meant; a
    person removes one, or a new run names the namespace. cluster-upgrade
    waits on it (not in its non-retryable list) rather than fail a run that
    may already have committed; it shows on the pending activity, naming both.
    """


class HostedClusterNotFoundError(OrchestratorError):
    """The HostedCluster a cluster-upgrade WRITE is for is not on the MCE; nothing was written.

    Reads answer `found: False` / `reachable: False` instead; a write cannot.
    The run read the HostedCluster moments before, so a missing one is being
    recreated (Argo CD applies it from day1) or was removed by a person.
    Retried, so not in the workflow's non-retryable list: the write goes ahead
    once it is back, and until then it shows on the pending activity.
    """


class AdminAckNotAppliedError(OrchestratorError):
    """An admin ack the limb wrote did not read back as "true".

    The write was accepted but the ConfigMap read just after does not hold it
    (someone or something rewrote it in between). RETRYABLE: the next attempt
    reads the gates and the acks and writes again; it never reports an ack
    the cluster does not hold.
    """


class AdminGateNotFoundError(OrchestratorError):
    """give_admin_ack was asked to ack a gate the hosted admin-gates does not hold.

    The limb writes an ack only for a gate the cluster itself asks for: the
    run read the gates moments before, so a missing one means they changed
    under it, and it reads them again rather than writing a key nobody checks.
    """


class ProposedActionRefusedError(OrchestratorError):
    """A tier-2 action names a kind the typed action catalog does not have.

    The agent proposed it; a person approved it; the limb still refuses it,
    because permissions live in the catalog and the admission policies, never
    in a proposal.
    """


class UpgradeAgentUnavailableError(OrchestratorError):
    """The upgrade agent service could not answer: unreachable, timed out, 429 or 5xx.

    RETRYABLE, within the agent call's two attempts (CLAUDE.md §5): the second
    covers a pod being rescheduled, and the service joins or returns the first
    attempt's run by its invocation id. Past that the workflow answers
    needs_human.
    """


class UpgradeAgentRefusedError(OrchestratorError):
    """The upgrade agent service refused the request (a 4xx other than 429).

    A wrong token, or a request the service's copy of the contract cannot
    decode: no retry fixes either, so the limb raises it non-retryable and the
    workflow answers needs_human at once. It is configuration, not a diagnosis,
    so no incident is written.
    """


# --- vm-lifecycle (create-vm, kv-zone-lock) ----------------------------------------------


class KvClusterApiError(OrchestratorError):
    """A KV cluster's own API server could not answer its vm-lifecycle worker: 5xx, 401, 429, a timeout, a dropped connection.

    Transient, retried without bound: the worker is inside the cluster, so
    this is that cluster's API rolling or overloaded. (401 is here, not with
    403: a ServiceAccount token is rotated under a running pod and the next
    call carries the new one.) The figures read never raises it — an
    unreadable cluster is answered `readable: false`.
    """


class KvClusterAccessError(OrchestratorError):
    """A KV cluster's API server refused its vm-lifecycle worker's ServiceAccount (403).

    Deterministic: the chart's ClusterRole is missing a verb, which a retry
    does not grant — create-vm lists it as non-retryable. delete-vm and
    remove-server-from-mce's check of a VM RETRY it (2026-11-30): their caller
    has deleted, or is about to delete, the host whose labels are the only
    record of where the VM lives, so they wait for the chart to be synced.
    """


class KvClusterMismatchError(OrchestratorError):
    """A vm-lifecycle worker was asked to act for another KV cluster, or another site, than its own.

    Deterministic, non-retryable: the worker's `KV_CLUSTER` is not the day1
    file name its queue was built from (a chart value typed wrong), or a VM of
    one site was sent to a cluster of another. Nothing was created.
    """


class VmIdentityConflictError(OrchestratorError):
    """The VM under this name is not this run's: its MAC or its `redbull.io/created-by` label differs.

    Deterministic, non-retryable. Raised on the DELETE only: someone replaced
    the run's VM, which the run then leaves alone. (On the create a taken name
    or MAC is drawn again by the worker and never reaches the workflow.)
    """


class VmNamespaceNotFoundError(OrchestratorError):
    """The VM namespace does not exist on the chosen KV cluster.

    Deterministic, non-retryable: a namespace is created by the platform (a
    kubevirt-redfish chassis namespace), never by this run.
    """


class VmRequestRejectedError(OrchestratorError):
    """The KV cluster's API server, or an admission webhook, refused the VirtualMachine (400/422).

    Deterministic, non-retryable: the same object is refused again. The
    message carries the API's own sentence, bounded.
    """


class VmDisappearedError(OrchestratorError):
    """The VM this run created is gone before its root disk bound.

    Deterministic, non-retryable: something else deleted it, and creating it
    again would be a second VM under a name the run no longer owns.
    """


class VmSerialExhaustedError(OrchestratorError):
    """Every serial the KV cluster's worker drew named a VM that exists, MAX_DRAWS times over.

    Deterministic, non-retryable: three taken names in a row out of 2.8 trillion
    serials is not bad luck but something else naming VMs this way. Nothing of
    this run was created. (Until 2026-11-25 the name carried the MAC and this was
    `VmMacExhaustedError`.)
    """


class VmMacNotAssignedError(OrchestratorError):
    """KubeMacPool gave the VM no MAC: the VM came back without one, or KubeMacPool refused it.

    Deterministic, non-retryable: KubeMacPool is not installed on the KV cluster,
    or the VM namespace is labelled `mutatevirtualmachines.kubemacpool.io=ignore`.
    A BareMetalHost needs a fixed boot MAC, so the VM is deleted and nothing of
    this run is left (the operator, 2026-11-25: KubeMacPool picks every VM's MAC).
    """


class VmLeaseExpiredError(OrchestratorError):
    """The create reached the KV cluster's worker after the zone lease it was sent under had ended.

    Deterministic, non-retryable: the lock has moved on and the next run has
    measured the cluster without this VM, so the worker creates nothing. The
    caller asks again.
    """


class NoKvClusterError(OrchestratorError):
    """WORKFLOW-RAISED. The zone's seed folder in day1 lists no usable KV cluster.

    Names the folder, the day1 commit and every file listed with a problem.
    Nothing was read from or written to any cluster.
    """


class NoKvClusterFitsError(OrchestratorError):
    """WORKFLOW-RAISED. No KV cluster of the zone takes a VM of this size under the buffer.

    Summarises the per-cluster table per skip reason (no worker, unreadable,
    no usable node, no node with the room, the buffer). Nothing was created.
    """


class KvZoneLockTimeoutError(OrchestratorError):
    """WORKFLOW-RAISED. The run waited for its zone's lock longer than the bound and gave up.

    It took itself out of the line first. Nothing was created.
    """


class KvZoneLeaseExpiredError(OrchestratorError):
    """WORKFLOW-RAISED. The run's zone leases ran out while it was still reading clusters.

    Each lease is five minutes and a cluster with no worker costs thirty
    seconds, so a zone with many dead workers can outlast one; the run asks
    for the lock again and carries on from the cluster it had reached, a
    bounded number of times. Names the clusters skipped. Nothing was created.
    """


class VmRootDiskNotBoundError(OrchestratorError):
    """WORKFLOW-RAISED. The VM's root disk never bound within the deadline; the VM was deleted.

    Quotes the last root-disk phase, whether the VM was admitted, and says that a
    WaitForFirstConsumer storage class never binds a Halted VM's disk. The run
    deleted its own VM first (phase `removing-vm`): a re-run draws a new MAC
    and could never converge on the orphan.
    """


class KvClusterWorkerAbsentError(OrchestratorError):
    """WORKFLOW-RAISED. No vm-lifecycle worker picked up delete-vm's first call on the KV cluster's queue.

    Nothing polled `vm-lifecycle-activity-<kv cluster>` within the bound: the
    cluster's worker is not running, cannot reach Temporal, or is deployed
    under another `kvCluster` than the day1 file name. Names the queue.
    Nothing was read and nothing was deleted; run again once it polls.

    Only a run recorded before 2026-11-30 can raise it: since then the
    inspection has no schedule-to-start limit and waits for the worker, for as
    long as it takes (the operator: "wait forever").
    """


class VmVolumesLeftInStorageError(OrchestratorError):
    """WORKFLOW-RAISED. delete-vm deleted everything it may, and the storage is not provably clean.

    The VM, its DataVolumes and its claims are gone (or were never there), but
    one of these stands: a PersistentVolume still there — `Retain` keeps the
    volume by design, another policy did not finish within the deadline — a
    VolumeSnapshot of one of the VM's disks (the backend keeps the volume
    under it), or a claim that only LOOKS like the VM's boot ISO (a name cut
    short) and was left alone. Names each PersistentVolume with its CSI driver
    and volume handle, each snapshot and each such claim, and what a person
    does. The run never deletes a PersistentVolume or a snapshot; a re-run
    fails the same way until a person has, then completes.
    """


class VmDeletionTimeoutError(OrchestratorError):
    """WORKFLOW-RAISED. The VM, a DataVolume or a claim of it was still there at delete-vm's deadline.

    Every delete was sent; something holds an object: a guest that does not
    shut down, a pod still mounting a claim, a finalizer nobody removes. Names
    each object left with its finalizers and the pods using it. A re-run
    resumes: it inspects again and waits for the same objects.

    Only a run recorded before `delete-vm-waits-forever` (2026-11-30) can
    raise it: since then the run keeps waiting for those objects, round after
    round, and says in its progress what holds them.
    """


class DeleteVmAlreadyRunningError(OrchestratorError):
    """WORKFLOW-RAISED. remove-server-from-mce's delete-vm child is already running under its id.

    The id is `delete-vm-<kv cluster>_<vm name>`: one already running there was
    started by hand, or by an earlier removal that was stopped while its child
    went on. The removal still finishes its MCE half and then fails with this,
    naming the id; that run deletes the VM by itself.
    """


class DeleteVmFailedError(OrchestratorError):
    """WORKFLOW-RAISED. remove-server-from-mce's delete-vm child failed for a reason no wait fixes.

    Raised at the END of the removal, after its MCE half (the Agent, the PXE
    map, the final check) is done: the host is out of the MCE, the VM is not
    deleted. Carries the child's own failure type and message, the KV cluster,
    the VM and its run-id label, so a person can start delete-vm again with
    them. A storage leftover (VmVolumesLeftInStorageError) is NOT this: the VM
    is deleted then, and the removal completes listing the volumes.
    """


class VmHostLabelsIncompleteError(OrchestratorError):
    """WORKFLOW-RAISED. A BareMetalHost carries one of the two labels that say where its VM lives, not both.

    add-server-to-mce writes `redbull.io/kv-cluster` and `redbull.io/created-by`
    together on a VM's BareMetalHost. One without the other cannot be followed
    to its VM, and removing the host would lose the only record of it, so the
    removal stops with NOTHING changed and names the label that is missing.
    """


# --- cluster-lifecycle ------------------------------------------------------


class MceFolderNotFoundError(OrchestratorError):
    """No `sites/<site>/mces/<mce>` folder of that exact name exists at day1 `main`.

    The MCE folder is where the cluster file goes, named by the caller
    verbatim; retrying cannot make a folder appear. Deterministic — non-retryable.
    """


class AmbiguousMceFolderError(OrchestratorError):
    """More than one site holds a `mces/<mce>` folder of that name. An MCE lives
    at one site, so this is a day1 layout mistake a human must resolve — the
    run never guesses which. Deterministic — non-retryable."""


class ClusterAlreadyProvisionedError(OrchestratorError):
    """`sites/<site>/mces/<mce>/hostedClusters/<cluster>.yaml` already exists at
    day1 `main`: the cluster is provisioned (or a file of its name is), and this
    workflow creates files, never rewrites one. Deterministic — non-retryable;
    changing an existing cluster is an edit on day1, not a run here."""


class ClusterValuesRejectedError(OrchestratorError):
    """The hosted-cluster YAML would not render as a cluster: a required key is
    missing (`mastertag`, `nodepool`, `owner.{merkaz,anaf,mador}`), a key this
    workflow writes or the chain adds is already there (`vlanId`, `dhcp_values`,
    `mcConfigMap`, `tuningConfigmap`, `AutomateAllocation`), `clusterName` disagrees with the file
    name, a config name is not a DNS-1123 label, a key is written twice, or the
    merged value layers have a problem. The message lists EVERY reason.
    Deterministic — non-retryable."""


class ClusterFileConflictError(OrchestratorError):
    """The branch `provision-cluster/<cluster>` exists and does not carry THIS
    cluster file: a different spec, no file at all, or one that does not parse.
    A re-run converges only onto its own work (the day1 chain's appended
    `mcConfigMap` and `tuningConfigmap` are not differences); anything else a human has to look at.
    Deterministic — non-retryable."""


class GitProviderError(OrchestratorError):
    """The day1 git provider's API (GitLab) failed in a way a retry can
    fix: unreachable, a 5xx, a 409 for a merge request born between the find
    and the create (the retry finds it). Transient by classification —
    deliberately NOT in non_retryable_error_types."""


class GitProviderAuthError(OrchestratorError):
    """The git provider rejected the token (401/403). Deterministic — a bad
    REDBULL_GIT_TOKEN, or one without `api` scope, never fixes itself. Non-retryable."""


class GitProviderRequestRejectedError(OrchestratorError):
    """The git provider refused the request as sent (400/404/422): no such
    project at DAY1_REPO_URL for this token, no `main` to merge
    into, a merge request that is gone. The provider's own message is carried
    through, bounded. Deterministic — non-retryable."""


class AllocateSegmentAlreadyRunningError(OrchestratorError):
    """WORKFLOW-RAISED. allocate-segment is already running for this cluster
    (someone started it by hand, or a previous provision-cluster run's child is
    still going). The id is named; let it finish, then re-run."""


class AllocateSegmentFailedError(OrchestratorError):
    """WORKFLOW-RAISED. The allocate-segment child failed; the message carries
    the child's own failure type and message (an unknown site, an exhausted
    pool, an allocation that did not verify). Nothing was pushed to day1."""


class MergeRequestClosedError(OrchestratorError):
    """WORKFLOW-RAISED. The merge request was closed WITHOUT merging while the
    run waited for the merge. The branch and the allocation stand; a person
    decided against the cluster, and this run says so instead of waiting on.
    Re-running the same cluster re-opens a merge request for the same branch."""


class Day2EnvMissingError(OrchestratorError):
    """WORKFLOW-RAISED. The target lists day2 sigs to register the cluster in but
    carries no environment folder for them — a limb older than the field, or a
    limb bug: inspect_cluster_target derives both together. Nothing was pushed
    to day2; the merged cluster file stands."""


class ShortcutsApiError(OrchestratorError):
    """The shortcuts service (SHORTCUTS_API_URL) failed or refused: unreachable,
    any non-2xx — a 401/403 token, a 400/422 request, a lost race on create —
    or an answer that is not what its API documents. RETRYABLE BY DESIGN, even
    for a refusal: the shortcut is provision-cluster's last step, after the
    merge, and a failed run could not be re-run (ClusterAlreadyProvisionedError),
    so the run waits at `creating-shortcut` with the service's words on the
    activity until the token or the config is fixed (the day2 precedent).
    Deliberately NOT in non_retryable_error_types."""


class ShortcutTakenError(OrchestratorError):
    """The cluster's shortcut name is already taken by ANOTHER owner than
    SHORTCUT_OWNER, so it cannot be pointed at this cluster's console. The owner
    the service reports is named. Deterministic — non-retryable: a person
    decides whether the existing shortcut is removed or kept."""


class Day1QueryInvalidError(OrchestratorError):
    """`list_day1_clusters` was asked with a filter that could shape a path or
    name nothing: a `site` or `env` that is not a token of the naming convention,
    a `zone` that is not `az<N>`, a `kind` that is not all/hc/kv. Refused before
    day1 is read. Deterministic — and raised by the activity itself as a
    NON-RETRYABLE ApplicationError of this type, so no calling workflow has to
    list it: the activity is shared by other domains, and each would otherwise
    have to remember to."""


# --- upi-lifecycle (create-upi-cluster, add-server-to-upi; 2026-11-27) ------------------


class InstallerConfigRejectedError(OrchestratorError):
    """create-upi-cluster's `install_config` sets a key the run owns (`cluster_name`,
    `site`, `segment`, `vlan_id`, the secret paths, any `argocd_*` key), or the
    site has no bootstrap-installer profile in the limb's sites ConfigMap. Every
    reason is named. Deterministic — non-retryable."""


class InstallerJobFailedError(OrchestratorError):
    """A bootstrap-installer Job (prepare or install) ended Failed, or ran past its
    activeDeadlineSeconds. The message carries the last lines of its log, bounded.
    Deterministic for this run: the Job is not started again by a retry (its name is
    the run's). A person reads the log, fixes the cause — and, after a failed
    `install`, destroys what terraform made — then starts the cluster again: the new
    run makes new Jobs, and its `prepare` refuses a work volume whose terraform state
    still holds resources."""


class HubApiError(OrchestratorError):
    """The hub's own Kubernetes API failed for the upi-provisioning limb: 5xx, a
    timeout, a dropped connection, a 401 of a rotated token. Retryable."""


class HubAccessError(OrchestratorError):
    """The hub refused the upi-provisioning limb (403: a verb missing from its
    chart's Role), or answered 400/422 to a manifest it built. Deterministic —
    non-retryable: the chart or the code is fixed, then the run is started again."""


class UpiClusterAccessError(OrchestratorError):
    """The installed UPI cluster cannot be reached as its admin: its kubeconfig
    Secret is missing or unusable on the hub, or its API answered 403.
    Deterministic — non-retryable."""


class UpiClusterApiError(OrchestratorError):
    """The installed UPI cluster's API failed transiently (5xx, timeout, connection
    refused while it comes up, a 401 of a token not yet valid). Retryable."""


class UpiClusterNotReadyError(OrchestratorError):
    """The installed cluster did not serve in time: an expected node not Ready, or
    ClusterVersion not Available, at the deadline. The message names what was
    missing and the pending CSRs. Deterministic for the run — a person looks at the
    cluster (`oc get nodes,co,csr`)."""


class ArgoClusterSecretConflictError(OrchestratorError):
    """The hub's Argo CD already has a cluster Secret of this name for ANOTHER API
    server. This workflow never overwrites one. Deterministic — non-retryable."""


class Day1SiteNotFoundError(OrchestratorError):
    """create-upi-cluster's site has no `sites/<site>/` folder at day1 main, so an
    MCE cannot be added under it (the `<site>-mces` ApplicationSet would not see it).
    Deterministic — non-retryable."""


class MceFolderConflictError(OrchestratorError):
    """The MCE's day1 folder already exists — at main or on the run's branch — with
    other content than this run's (or another site holds an MCE of that name). This
    workflow never overwrites day1. Deterministic — non-retryable."""


class UpiNetworkNotFoundError(OrchestratorError):
    """WORKFLOW-RAISED. The UPI cluster holds no MCE or UPI segment in the Segments
    Manager, so there is no VLAN for its new node's bond. Nothing was allocated."""


class SegmentWithoutDhcpError(OrchestratorError):
    """WORKFLOW-RAISED. The UPI cluster's node segment says `dhcp: false` in the
    Segments Manager, and add-server-to-upi's nodes take their address by DHCP on
    `bond0.<vlan>`. Nothing was allocated."""


class BootFromIsoBusyError(OrchestratorError):
    """WORKFLOW-RAISED. add-server-to-upi could not start its boot-from-iso child: a
    run of that id already holds the server's media (an earlier one still ending).
    Let it end, then run again."""


class BootFromIsoFailedError(OrchestratorError):
    """WORKFLOW-RAISED. add-server-to-upi's boot-from-iso child failed before the
    Node joined (the message names the child's own failure type); the join wait
    is cancelled. The server's server-scan lock is left to its TTL."""


class RedfishAuthError(OrchestratorError):
    """The BMC refused the worker's credentials (401/403). Deterministic —
    non-retryable: iDRAC9 locks an address out after repeated failures."""


class RedfishError(OrchestratorError):
    """A Redfish call to the BMC failed transiently (5xx, a timeout, a busy BMC).
    Retryable. The message is bounded."""


class VirtualMediaUnavailableError(OrchestratorError):
    """The BMC exposes no CD/DVD virtual media slot with an InsertMedia action, or
    refused the insert as sent (400/405/422). Deterministic — non-retryable."""


class NodeImageBuildError(OrchestratorError):
    """`oc adm node-image create` exited non-zero: its stderr, bounded, is in the
    message (a nodes-config the agent refuses, a release it cannot read). A run
    that took too long is the retryable UpiNodeApiError instead. Deterministic —
    non-retryable."""


class UpiNodeApiError(OrchestratorError):
    """The UPI cluster's own API (as the upi-server worker's ServiceAccount) failed
    transiently, or `oc adm node-image create` timed out. Retryable."""


class UpiNodeAccessError(OrchestratorError):
    """The UPI cluster refused the upi-server worker (403: its chart's role lacks a
    verb). Deterministic — non-retryable."""


class NodeJoinTimeoutError(OrchestratorError):
    """The server did not become a Ready Node of the UPI cluster in time. The message
    names the Node's last state and the CSRs seen. Deterministic for the run — a
    person looks at the server's console."""


# --- segment-lifecycle: allocate-pflex-segment -------------------------------
# A cluster's PowerFlex storage networks: the Segments Manager's layer 2 arrays
# (activities/segment_lifecycle/layer2_api.py) and two day2 sig repos, read and
# written on the cluster-lifecycle limb (csi_folder.py, nncp_values.py).


class Layer2ArrayNotFoundError(OrchestratorError):
    """The Segments Manager has no storage array of the name csi.yaml points at
    (`GET /api/layer2-segments?storage_name=` answered an empty list, or the
    allocation answered 404 and the list then confirmed it). Deterministic —
    non-retryable: the array is created there first
    (`POST /api/layer2-segments`), or csi.yaml names the wrong one. A 404 from
    a Segments Manager WITHOUT the layer 2 routes is not this: that one is the
    retryable SegmentsManagerError."""


class Layer2ArrayFullError(OrchestratorError):
    """The storage array has no free cluster slot: the allocation answered 503
    and the array then read back `free == 0`. Deterministic — non-retryable: a
    slot frees only when a cluster is released from the array. A 503 with a
    free slot still reported (the Segments Manager's database unreachable) is
    the retryable SegmentsManagerError."""


class Layer2ClusterOnAnotherArrayError(OrchestratorError):
    """The cluster is already attached to ANOTHER array of the vendor: the
    allocation answered 409 and the list of the cluster's arrays then named a
    different one. The Segments Manager allows a cluster one array per vendor.
    Deterministic — non-retryable: it is released there first
    (release-pflex-segment), or csi.yaml names the wrong array. A 409 with no other array holding the
    cluster (a concurrent allocation) is the retryable SegmentsManagerError."""


class Layer2AllocationRejectedError(OrchestratorError):
    """The Segments Manager refused the layer 2 allocation as invalid (400 or
    422): a site it does not know, a cluster or storage name it does not
    accept, or an array that is not of the site and vendor asked for.
    Deterministic — non-retryable; its own message is carried, bounded."""


class CsiFileNotFoundError(OrchestratorError):
    """The branch the request named has no `csi/csi.yaml` in the cluster's
    folder of the block sig — or what is there is not a regular file of the
    clone (a symlink, a directory) or is larger than a deploy config can be.
    Deterministic — non-retryable: the path or the branch of the request is
    wrong, or the file is not pushed yet."""


class CsiStorageNameError(OrchestratorError):
    """csi.yaml does not say which storage array the cluster uses: it is not
    one YAML mapping, it has no `extraValuesFile`, or that value's file name
    is not `values-<storage-name>.yaml`. Deterministic — non-retryable. The
    YAML parser's own text is never carried: the branch is caller-named."""


class Day2PathInvalidError(OrchestratorError):
    """A request reached the cluster-lifecycle limb with a site, env, kind,
    MCE, cluster folder or branch that could not name one day2 folder or one
    branch. The API edge refuses these with a 422, so this is a run started
    around the router. Refused before any git call. Deterministic —
    non-retryable."""


class NncpClusterFolderMissingError(OrchestratorError):
    """The cluster has no folder in the redbull sig: `…/mces/<mce>/<cluster>`
    for a hosted cluster, the MCE's own `…/mces/<mce>` for an MCE. A folder is
    a registration, and registering a cluster is not allocate-pflex-segment's.
    Raised by `inspect_nncp_target` before anything is allocated, and again by
    `publish_nncp_values` in the clone it would push from. Deterministic —
    non-retryable."""


class NncpValuesConflictError(OrchestratorError):
    """`nncp-pf/values.yaml` already exists for the cluster and does not record
    this allocation: another `cluster_seg`, other `id`/`ip` pairs, a key
    written twice, or a file that is not one YAML mapping. Nothing was pushed.
    Deterministic — non-retryable: a person decides which is right (the file
    is never overwritten)."""


class NncpValuesInvalidError(OrchestratorError):
    """`publish_nncp_values` was handed values it does not write: a
    `cluster_seg` or a segment `ip` that is not the first three octets of an
    IPv4 /24, a segment `id` that is not a VLAN, or the same VLAN twice. The
    workflow derives them from the Segments Manager's answers and refuses a
    non-/24 itself, so this is a run started around it. Refused before any git
    call. Deterministic — non-retryable."""


class ClusterSegmentNotFoundError(OrchestratorError):
    """WORKFLOW-RAISED. The Segments Manager holds no layer 3 segment of the
    cluster's type (HC for a hosted cluster, MCE for an MCE) under the name
    allocate-pflex-segment looks up: the day2 folder name without `ocp4-`.
    Raised before anything is allocated or written."""


class ClusterSegmentUnusableError(OrchestratorError):
    """WORKFLOW-RAISED. The cluster's layer 3 segment cannot be written as
    `cluster_seg`: it is not an IPv4 /24, or the Segments Manager holds it at
    another site than the csi path's. Raised before anything is allocated."""


class Layer2ArrayMismatchError(OrchestratorError):
    """WORKFLOW-RAISED. The storage array csi.yaml points at is not a PowerFlex
    array, is not at the csi path's site, or does not have the four networks a
    PowerFlex array has. Raised before anything is allocated."""


# --- segment-lifecycle: release-pflex-segment -------------------------------
# allocate-pflex-segment's undo: the block branch must have deleted the csi
# folder, the redbull sig loses nncp-pf (and a hosted cluster's nmstate), and
# the cluster is detached from its PowerFlex array.


class CsiFolderStillPresentError(OrchestratorError):
    """The block sig branch the request named still has the cluster's `csi/`
    folder — csi.yaml, any other file in it, or a symbolic link at its path.
    release-pflex-segment releases a cluster only once its WHOLE csi folder is
    deleted on that branch. Raised before anything is deleted or released.
    Deterministic — non-retryable: delete the folder on the branch, push, run
    again."""


class Layer2ReleaseRejectedError(OrchestratorError):
    """The Segments Manager refused the layer 2 release as invalid (400 or
    422). Deterministic — non-retryable; its own message is carried, bounded."""


class CsiStorageNameMismatchError(OrchestratorError):
    """WORKFLOW-RAISED. csi.yaml on the block sig's default branch names one
    storage array, and the Segments Manager has the cluster on another — or on
    an array at another site than the csi path's. allocate-pflex-segment
    attached the cluster to the array that file names, so the two must agree.
    Raised before anything is deleted or released."""


class Layer2AllocationAmbiguousError(OrchestratorError):
    """WORKFLOW-RAISED. The Segments Manager lists the cluster on more than one
    PowerFlex array, which it does not allow: a person decides which is right.
    Raised before anything is deleted or released."""


class Layer2ReleaseNotConfirmedError(OrchestratorError):
    """WORKFLOW-RAISED. After the release, the Segments Manager still lists the
    cluster on a PowerFlex array. The redbull sig's folders are already
    deleted; a re-run releases again."""
