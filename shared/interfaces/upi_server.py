"""UPI-server activity signatures — the limb INSIDE each UPI cluster (upi-lifecycle domain).

Implemented in activities/upi_server/activities.py, registered on
`upi_server_activity_queue(<cluster>)` by that cluster's `upi-server-worker`. The
worker acts on its OWN cluster's API as its own ServiceAccount (node-image, CSRs,
Nodes), holds the BMC credentials and server-scan's token, and serves the ISOs it
builds from its own volume over HTTP (ISO_BASE_URL) for the BMCs to fetch.

It also boots a UCS-managed CISCO server (IPMI: no Redfish) over its KVM —
boot-from-iso's UCS path, the last three signatures below, implemented in
activities/upi_server/ucs_kvm/ — with the UCS Central and UCS Manager accounts
of its Secret and a headless Chromium SIDECAR of the same pod (the chart's
`ucs.enabled`). WHY A BROWSER: the UEFI of the C220 M5 lists the KVM's virtual
DVD as a boot option only when Cisco's own KVM page owns the virtual-media
session (found live by the tool this was ported from, 2026-12-20), so the page
maps and streams; discovery, preparation, the power cycle and the boot watch
are this worker's. The ISO is mapped exactly as long as the boot activity runs,
and nothing in UCS is changed: no policy, no service profile, no boot order.
"""

from __future__ import annotations

from temporalio import activity

from shared.models.server_lifecycle import AcquiredServer
from shared.models.upi_lifecycle import (
    AllocateUpiServerRequest,
    FinishedUpiNode,
    FinishUpiNodeRequest,
    IsoPrepRequest,
    NodeIso,
    NodeIsoRequest,
    NodeJoined,
    NodeJoinRequest,
    PreparedIso,
    UcsKvmBootOutcome,
    UcsKvmBootRequest,
    UcsKvmTarget,
    UcsServiceProfileRef,
    UpiNodeInspectRequest,
    UpiNodeState,
    UpiServerLockRequest,
    VirtualMediaBoot,
    VirtualMediaBootRequest,
    VirtualMediaEjectRequest,
)


@activity.defn
async def allocate_upi_server(request: AllocateUpiServerRequest) -> AcquiredServer:
    """Take a server for this run: server-scan's `POST /servers/available`, for the NAMED
    server (`server_name`) or a pool draw (`pattern`, `zone`).

    The server comes back locked (holder `add-server-to-upi` + the workflow id,
    `mce_cluster` = the UPI cluster) and live-checked, with its BMC endpoint and
    interfaces. server-scan refuses a locked server to its own holder too, so a
    refusal is checked against the server's record: a live lock of this same
    workflow id (an earlier run of the server that failed, a lost answer) is
    extended and the server taken over. Not for a draw: a retry draws again, and the
    server a lost answer locked waits out its TTL. Raises ServerNotAvailableError,
    ServerScanAuthError, AmbiguousServerNameError, ServerScanRequestInvalidError
    — deterministic; any other failure is the retryable ServerScanError.
    """
    ...


@activity.defn
async def extend_upi_server_lock(request: UpiServerLockRequest) -> None:
    """Extend the run's server-scan lock (same holder + workflow id = an extension).

    Called right before the boot, for the join timeout and an hour — the ISO
    wipes the server, so the lock must be this run's then and until the Node is
    Ready — and once it is Ready, for a day, so the server is not drawn again
    before server-scan's collectors see it in the cluster. Idempotent. Raises
    ServerReservedError (another holder's lock) and ServerScanAuthError —
    deterministic; anything else is retryable.
    """
    ...


@activity.defn
async def release_upi_server(request: UpiServerLockRequest) -> None:
    """Give the run's server-scan lock back (a server the run cannot use). Idempotent:
    a lock already gone is success."""
    ...


@activity.defn
async def inspect_upi_node(request: UpiNodeInspectRequest) -> UpiNodeState:
    """The Node of that name in this cluster, if any: exists, Ready. Observe-only.
    Raises UpiNodeAccessError (400, 403, 422) — deterministic; an outage is retryable."""
    ...


@activity.defn
async def build_node_iso(request: NodeIsoRequest) -> NodeIso:
    """Render the host's nodes-config.yaml and build its ISO with `oc adm node-image create`.

    bond0 (`bond_mode`) over the two members, by MAC, with `bond0.<vlan>` on DHCP,
    all at the worker's NODE_IMAGE_MTU (9000);
    the install disk from `root_device` (None: no hint, the installer picks it). Built in a
    scratch folder of ISO_DIR and renamed to `<hostname>.iso` only when complete,
    beside `<hostname>.sha256` (the config's hash): an ISO already there for the
    SAME config is returned with `built=False`, so a retry builds nothing twice.
    Heartbeats while `oc` runs. Raises NodeImageBuildError (oc exited non-zero —
    its stderr, bounded) — deterministic; a timeout is the retryable
    UpiNodeApiError.
    """
    ...


@activity.defn
async def boot_from_virtual_media(request: VirtualMediaBootRequest) -> VirtualMediaBoot:
    """Mount the ISO through the server's Redfish virtual media and boot it once.

    Finds the system (server-scan's BMC path, else the first of
    `/redfish/v1/Systems`) and the manager's CD/DVD virtual media slot; ejects
    whatever another image left there, inserts `iso_url` and READS IT BACK; sets
    a one-time boot override to Cd; then powers on (`On`) or restarts
    (`ForceRestart`). Credentials are the worker's, per vendor. Raises
    BmcCredentialsMissingError, RedfishAuthError, VirtualMediaUnavailableError —
    deterministic; a busy or unreachable BMC is the retryable RedfishError.
    """
    ...


@activity.defn
async def eject_virtual_media(request: VirtualMediaEjectRequest) -> bool:
    """Eject whatever the server's Redfish CD/DVD virtual media slot holds.

    boot-from-iso's Redfish path, once its parent released the ISO (the Node is
    Ready). True when something was ejected; an empty slot is success, False.
    Raises BmcCredentialsMissingError, RedfishAuthError,
    VirtualMediaUnavailableError — deterministic; a busy or unreachable BMC is
    the retryable RedfishError.
    """
    ...


@activity.defn
async def await_node_joined(request: NodeJoinRequest) -> NodeJoined:
    """Approve THIS host's CSRs until its Node is Ready, heartbeating.

    Every 15 s: a pending CSR is approved only when it is this host's — a
    node-bootstrapper client CSR whose subject is `system:node:<hostname>`, or a
    serving CSR requested by `system:node:<hostname>` — never any other. Done
    when the Node `<hostname>` is Ready. Its clock is in the heartbeat details.
    Raises NodeJoinTimeoutError (deadline: the Node's last state and the CSRs
    seen) and UpiNodeAccessError — deterministic; an outage is retryable.
    """
    ...


@activity.defn
async def finish_upi_node(request: FinishUpiNodeRequest) -> FinishedUpiNode:
    """After the join: set the Node's labels (read back) and delete the ISO. The
    labels are required; the delete is best effort, a failure a note (the media
    is boot-from-iso's, ejected before this). Idempotent. Raises
    UpiNodeAccessError — deterministic; an outage is retryable.
    """
    ...


# --- boot-from-iso's UCS path: a UCS-managed CISCO server, over its KVM ---------------


@activity.defn
async def resolve_ucs_kvm_target(ref: UcsServiceProfileRef) -> UcsKvmTarget:
    """The service profile's server as the KVM needs it. Observe-only.

    UCS Central: exactly one service-profile INSTANCE of that name, bound to a
    rack unit (the fleet has no blades), and its domain's UCS Manager address.
    That UCS Manager: the profile's pooled out-of-band address
    (`vnicIpV4PooledAddr`), else the rack unit's own (`mgmt/if-1` extIp), and
    its serial and model. Raises BmcCredentialsMissingError (this worker has no
    UCS keys), UcsServiceProfileError (which of those is missing) and
    UcsAuthError — deterministic; an unreachable Central or UCS Manager is the
    retryable UcsError.
    """
    ...


@activity.defn
async def prepare_ucs_iso(request: IsoPrepRequest) -> PreparedIso:
    """The ISO as the KVM maps it: in KVM_ISO_DIR, its EFI image FAT16.

    The node-image ISO this worker built (an `iso_url` under ISO_BASE_URL) is
    LINKED from ISO_DIR, nothing downloaded; any other URL is downloaded.
    Cached by the source's identity (its sha256, or the server's ETag,
    Last-Modified and length) — or by `cache_scope` when a server sends none —
    so a retry or a second boot of the same ISO prepares nothing. The C220 M5's
    UEFI refuses a FAT12 El Torito EFI image, so one is rebuilt as FAT16 of the
    same size and spliced in place; every other byte is kept. Heartbeats while
    it works. Raises IsoRejectedError (4xx, not a bootable ISO, an EFI image
    too small for FAT16) — deterministic; IsoDownloadError and
    IsoCacheFullError are retried.
    """
    ...


@activity.defn
async def boot_ucs_iso_over_kvm(request: UcsKvmBootRequest) -> UcsKvmBootOutcome:
    """One KVM session: map the ISO as the virtual DVD, hard power cycle, hold.

    Opens Cisco's HTML5 KVM page in the headless browser with compute tokens
    minted for the rack unit, activates virtual media and maps the prepared
    ISO as the CD/DVD, HARD-resets the server (escalating to off/on when the
    reset is ignored; one that is off is powered on), then HOLDS the session,
    heartbeating the ISO bytes the server read and the boot watch's reading,
    until the run cancels it (its release), `hold_seconds` pass, or — with
    `auto_eject` — the server stopped reading. Then unmaps, closes the tab and
    returns how it ended. A page lost once the watch says `complete` is an end
    (`lost-after-read`), not an error.

    A retry after the power cycle (its heartbeat says so) does not map again:
    the stream was cut mid-boot, KvmSessionLostError. Raises
    BmcCredentialsMissingError, IsoNotReadError (nothing, or only a firmware's
    probe, read within the POST window), KvmSessionLostError,
    UcsRequestRejectedError and UcsAuthError — deterministic; KvmBrowserError
    and UcsError before the power cycle are retried, and during it a UCS
    Manager silent for up to 5 min is waited for.
    """
    ...
