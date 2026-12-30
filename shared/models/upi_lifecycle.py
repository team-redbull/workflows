"""UPI-lifecycle contract — the models crossing the boundary for the `upi-lifecycle` domain.

Two workflows (2026-11-27, with the operator):

  * create-upi-cluster — an OpenShift UPI `platform: none` cluster on vSphere,
    built by the team's bootstrap-installer run as Kubernetes Jobs on the hub, then
    verified, registered in the hub's Argo CD and — for an MCE — added to day1's
    list of MCEs through a merge request a person merges.
  * add-server-to-upi — ONE bare-metal server joined to a running UPI cluster as a
    Node: an `oc adm node-image create` ISO with bond0 over two link-UP NICs and a
    DHCP VLAN on it, booted by boot-from-iso: the BMC's Redfish virtual media, or
    a UCS-managed Cisco server's KVM virtual DVD.

Two limbs, so two interface modules: `upi_provisioning` on the hub (the Jobs, the
installed cluster's admin kubeconfig, Argo CD's cluster Secret) and `upi_server`
INSIDE each UPI cluster (node-image, CSRs, Nodes, the BMCs — Redfish and the UCS
KVM — and server-scan).

Every history-decoded model follows CLAUDE.md §5: new fields default to None, no
`extra="forbid"` (strictness is on the router's request models).
"""

from __future__ import annotations

import re
from datetime import datetime
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field

from shared.models.cluster_lifecycle import MergeRequestRef
from shared.models.segment_lifecycle import AllocateSegmentResult, SegmentType
from shared.models.server_lifecycle import AcquiredServer, BondMember


class UpiClusterKind(str, Enum):
    """What the UPI cluster is FOR — it decides its segment types and its GitOps registration.

    `mce`: an MCE cluster (3 masters + 3 infra). Its node network is an MCE
    segment, it also gets the INVENTORY segment add-server-to-mce boots
    BareMetalHosts on, and it is added to day1's `sites/<site>/mces/<cluster>/`
    so the hub's Argo CD (the `<site>-mces` ApplicationSet) starts managing it.
    `standalone`: any other UPI cluster. A UPI segment, no day1 folder.
    """

    MCE = "mce"
    STANDALONE = "standalone"


def node_segment_type(kind: UpiClusterKind) -> SegmentType:
    """The segment type of a UPI cluster's node network, by its kind."""
    return SegmentType.MCE if kind == UpiClusterKind.MCE else SegmentType.UPI


class InstallerStep(str, Enum):
    """One bootstrap-installer invocation, run as one Kubernetes Job on the hub.

    `prepare` = `bootstrap.py --skip-dns --skip-terraform --skip-argocd`: the IPs
    from the segment, the rendered install-config / tfvars / v4InternalSubnet and
    the ignition configs; the Job then stores the cluster's admin kubeconfig and
    its addresses in a Secret.
    `install` = `bootstrap.py --skip-ignition --skip-dns --skip-argocd`:
    `terraform apply` (the VMs, their DNS records, api and api-int),
    bootstrap-installer's own CSR approval loop, and the bootstrap's address out
    of api and api-int. The ingress DNS records, the DHCP scope and the Argo CD
    registration are the limb's, never the Job's.
    """

    PREPARE = "prepare"
    INSTALL = "install"


# --- create-upi-cluster --------------------------------------------------------------------


# The ONLY bootstrap-installer keys `install_config` may set. An allowlist, because the
# cluster YAML wins over the site profile and the Jobs hold the site's vCenter password:
# `vcenter`, `vcenter_user` or `vsphere_insecure_skip_verify` would send it to any host,
# `*_url`, `*_bin`, `*_dir` and `*_env` would run or call something else, and `base_domain`
# reaches a shell in terraform's nsupdate step. Those stay the site profile's; the names,
# the segment and Argo CD are the run's.
INSTALL_CONFIG_KEYS = frozenset({
    # node sizing
    "control_plane_num_cpus", "control_plane_memory", "control_plane_disk_size",
    "infra_num_cpus", "infra_memory", "infra_disk_size",
    "compute_num_cpus", "compute_memory", "compute_disk_size",
    "bootstrap_disk_size", "vm_template",
    # node addresses, offsets in the segment
    "gateway_offset", "infra_ip_offsets", "control_plane_ip_offsets", "bootstrap_ip_offset", "compute_ip_offsets",
    # networking
    "cluster_network_cidr", "cluster_network_host_prefix", "service_network_cidr", "dns_servers", "image_mirrors",
})
_PLAIN_TEXT = re.compile(r"[A-Za-z0-9._:/@-]*")
# A vSphere port group (`|` and spaces included), pasted between quotes in terraform.tfvars:
# a quote or a newline there would add terraform variables of the caller's own.
VM_NETWORK_PATTERN = r'^[^"\\\x00-\x1f\x7f]{1,80}$'


def _is_plain(value: Any) -> bool:
    """Numbers and plain words, nested or not: bootstrap-installer's templates paste a value raw."""
    if isinstance(value, dict):
        return all(_is_plain(k) and _is_plain(v) for k, v in value.items())
    if isinstance(value, list):
        return all(_is_plain(v) for v in value)
    return value is None or isinstance(value, (bool, int, float)) or bool(_PLAIN_TEXT.fullmatch(str(value)))


def refused_install_config(install_config: dict[str, Any]) -> list[str]:
    """What `install_config` may not carry, sorted, each with why — never a value: it may be a secret.

    Refused by the router (a 422) and again by the limb (InstallerConfigRejectedError)."""
    refused = []
    for key in sorted(install_config):
        if key not in INSTALL_CONFIG_KEYS:
            refused.append(f"{key[:64]} (not a key a request may set)")
        elif not _is_plain(install_config[key]):
            refused.append(f"{key} (only numbers and plain words, no spaces or quotes)")
    return refused


class CreateUpiClusterInput(BaseModel):
    """What to build. Decoded from history on every replay: new fields default to None.

    `install_config` is merged on top of bootstrap-installer's three layers
    (defaults → site profile → this), as the cluster YAML it reads. Only
    INSTALL_CONFIG_KEYS — node sizing, IP offsets, cluster networking,
    `image_mirrors` — are taken; any other key is refused at the edge and again
    by the limb.
    `mce_values` is the text of the MCE's day1 `values.yaml` (kind `mce` only;
    None writes a values file holding only a header comment — the site's and the
    global layers then apply alone). The MCE's `version.yaml` is written from the
    installed cluster's own version, never from input.
    """

    cluster: str = Field(min_length=1)
    site: str = Field(min_length=1)
    kind: UpiClusterKind = UpiClusterKind.MCE
    vm_network: str | None = None
    install_config: dict[str, Any] = Field(default_factory=dict)
    mce_values: str | None = None
    requested_by: str | None = None


class SegmentAllocations(BaseModel):
    """The cluster's segments: its node network, and an MCE's inventory network."""

    node: AllocateSegmentResult
    inventory: AllocateSegmentResult | None = None


class InstalledClusterRequest(BaseModel):
    """Whether an EARLIER run already installed this cluster (then this one resumes at readiness)."""

    cluster: str = Field(min_length=1)
    run_token: str = Field(min_length=4, max_length=8)
    # The node segment this run was given: an installed cluster's nodes must be in it.
    segment: str = Field(min_length=1)


class InstalledCluster(BaseModel):
    """`installed` only on proof: an install Job that finished AND the cluster's API answering.

    `detail` says what was, or was not, found."""

    installed: bool
    detail: str | None = None


class InstallerStepRequest(BaseModel):
    """Run one bootstrap-installer step as a Job and wait for it (heartbeating)."""

    cluster: str = Field(min_length=1)
    site: str = Field(min_length=1)
    step: InstallerStep
    # Fixed for the whole run (stored in its state): every attempt of an activity
    # finds the SAME Job by name, and a new run of the same cluster makes new Jobs.
    run_token: str = Field(min_length=4, max_length=8)
    segment: str = Field(min_length=1)
    vlan_id: int = Field(ge=1, le=4094)
    epg_name: str
    vm_network: str | None = None
    install_config: dict[str, Any] = Field(default_factory=dict)


class InstallerStepResult(BaseModel):
    """A Job that completed. A failed Job is InstallerJobFailedError, never a result."""

    step: InstallerStep
    job_name: str
    started_at: datetime | None = None
    completed_at: datetime | None = None
    log_tail: str = ""


class UpiNetworkRequest(BaseModel):
    """Which cluster's DNS records or DHCP scope: the rest is the site profile's and the prepare Job's."""

    cluster: str = Field(min_length=1)
    site: str = Field(min_length=1)
    segment: str = Field(min_length=1)


class UpiIngressDns(BaseModel):
    """The ingress records, as put: `avi` has the addresses, `ingress` and `*.apps` are CNAMEs."""

    names: list[str]
    addresses: list[str]


class UpiDhcpScope(BaseModel):
    """The node network's DHCP scope, read back.

    `created=False`: it was there, and only `excluded` (this cluster's addresses it could
    still give out) was added to it. `note` names what else of it is not what this cluster
    expects, or why there is none (`network` None)."""

    network: str | None = None
    created: bool = False
    excluded: list[str] = Field(default_factory=list)
    note: str | None = None


class ClusterReadyRequest(BaseModel):
    """Wait until the installed cluster serves: every expected node Ready, ClusterVersion Available."""

    cluster: str = Field(min_length=1)
    timeout_seconds: int = Field(ge=60, le=4 * 3600)


class UpiNode(BaseModel):
    name: str
    internal_ip: str | None = None
    ready: bool
    roles: list[str] = Field(default_factory=list)


class UpiClusterStatus(BaseModel):
    """The installed cluster as its own API reports it."""

    api_url: str
    version: str | None = None
    nodes: list[UpiNode] = Field(default_factory=list)
    expected_ips: list[str] = Field(default_factory=list)
    csrs_approved: list[str] = Field(default_factory=list)


class ArgoRegistrationRequest(BaseModel):
    cluster: str = Field(min_length=1)
    kind: UpiClusterKind


class ArgoRegistration(BaseModel):
    """The hub Argo CD cluster Secret, read back: `name` is the destination name the
    hub's ApplicationSets target — for an MCE, its day1 folder name."""

    secret_name: str
    namespace: str
    name: str
    server: str
    changed: bool


class MceFolderCheckRequest(BaseModel):
    """The MCE's day1 folder as far as it is known before the install: everything but its version."""

    mce: str = Field(min_length=1)
    site: str = Field(min_length=1)
    branch: str = Field(min_length=1)
    values: str | None = None


class MceFolderPublishRequest(MceFolderCheckRequest):
    """The MCE's day1 folder (`sites/<site>/mces/<mce>/`: values.yaml + version.yaml) on its branch."""

    mastertag: str = Field(min_length=1)


class MceFolderRef(BaseModel):
    """Where the MCE folder is. `on_main`: day1 main already has it, with this
    run's content (a re-run past the merge) — nothing pushed, no merge request."""

    folder: str
    files: list[str] = Field(default_factory=list)
    branch: str
    commit_sha: str | None = None
    changed: bool
    on_main: bool = False


class CreateUpiClusterState(BaseModel):
    """What the run has done, carried across continue-as-new (the merge wait)."""

    run_token: str | None = None
    segments: SegmentAllocations | None = None
    # An earlier run installed the cluster: `prepared` and `installed` stay None.
    already_installed: bool | None = None
    prepared: InstallerStepResult | None = None
    ingress_dns: UpiIngressDns | None = None
    dhcp_scope: UpiDhcpScope | None = None
    installed: InstallerStepResult | None = None
    status: UpiClusterStatus | None = None
    argo: ArgoRegistration | None = None
    mce_folder: MceFolderRef | None = None
    merge_request: MergeRequestRef | None = None
    merged_sha: str | None = None
    waited_since: datetime | None = None
    polls: int = 0


class CreateUpiClusterRunArgs(BaseModel):
    input: CreateUpiClusterInput
    state: CreateUpiClusterState | None = None


class CreateUpiClusterProgress(BaseModel):
    phase: str
    segment: str | None = None
    vlan_id: int | None = None
    job_name: str | None = None
    api_url: str | None = None
    nodes_ready: int | None = None
    merge_request_url: str | None = None
    merge_request_state: str | None = None
    waited_since: datetime | None = None


class CreateUpiClusterResult(BaseModel):
    cluster: str
    site: str
    kind: UpiClusterKind
    segment: str
    vlan_id: int
    epg_name: str
    inventory_segment: str | None = None
    inventory_vlan_id: int | None = None
    api_url: str
    version: str | None = None
    nodes: list[UpiNode] = Field(default_factory=list)
    argo_secret: str
    mce_folder: str | None = None
    merge_request_url: str | None = None
    merged_sha: str | None = None
    already_installed: bool | None = None
    requested_by: str | None = None
    # None from a run past the install before these steps existed (2026-12-29).
    ingress_dns: UpiIngressDns | None = None
    dhcp_scope: UpiDhcpScope | None = None


# --- add-server-to-upi ---------------------------------------------------------------------


class AddServerToUpiInput(BaseModel):
    """One server into one UPI cluster as a Node. Decoded from history: new fields default to None.

    `cluster` is the UPI cluster's name — the suffix of the per-cluster queue its
    upi-server worker polls. The server is NAMED (`server_name`) or DRAWN from a
    pool (`flavor`, and optionally `zone`; 2026-12-27): server-scan hands out a
    free `ocp-<flavor>-mtl-<site>-…` server, the site being the cluster's
    segment's. The Node's name is the server's, lowercased.
    `hostname` and `node_labels` are not on the API since 2026-12-27: only a run
    started before carries them.
    """

    cluster: str = Field(min_length=1)
    server_name: str | None = None
    flavor: str | None = None
    zone: str | None = None
    hostname: str | None = None
    root_device: str | None = None
    bond_mode: str = "802.3ad"
    node_labels: dict[str, str] = Field(default_factory=dict)
    join_timeout_minutes: int = Field(default=90, ge=10, le=480)
    requested_by: str | None = None


class AddServerToUpiRunArgs(BaseModel):
    input: AddServerToUpiInput


class AllocateUpiServerRequest(BaseModel):
    """server-scan's `POST /servers/available`, locked for the run: a NAMED server, or a pool draw.

    Exactly one of `server_name` / `pattern` (server-scan's own contract); `zone`
    narrows a draw. An upi-server worker from before the pool draw cannot decode a
    draw (`server_name` was required): the activity is retried until it is upgraded.
    """

    server_name: str | None = None
    pattern: str | None = None
    zone: str | None = None
    cluster: str = Field(min_length=1)
    workflow_id: str = Field(min_length=1)
    ttl_seconds: int = Field(ge=300, le=86_400)


class UpiServerLockRequest(BaseModel):
    """Extend (after the join) or give back (a server the run cannot use) its server-scan lock."""

    server: AcquiredServer
    cluster: str = Field(min_length=1)
    workflow_id: str = Field(min_length=1)
    ttl_seconds: int = Field(ge=300, le=86_400)


class UpiNodeInspectRequest(BaseModel):
    hostname: str = Field(min_length=1)


class UpiNodeState(BaseModel):
    """The Node of that name, if the cluster has one."""

    exists: bool
    ready: bool = False


class NodeIsoRequest(BaseModel):
    """Build the node-image ISO for one host: its nodes-config.yaml, rendered by the limb."""

    hostname: str = Field(min_length=1)
    root_device: str | None = None
    members: list[BondMember] = Field(min_length=2, max_length=2)
    bond_mode: str = Field(min_length=1)
    vlan_id: int = Field(ge=1, le=4094)


class NodeIso(BaseModel):
    """The ISO the BMC fetches: `url` under the worker's ISO_BASE_URL."""

    url: str
    config_sha256: str
    size_bytes: int
    built: bool


class VirtualMediaBootRequest(BaseModel):
    """Insert the ISO through the server's Redfish virtual media and boot it once."""

    server: AcquiredServer
    iso_url: str = Field(min_length=1)


class VirtualMediaBoot(BaseModel):
    system_path: str
    media_path: str
    reset_type: str


class NodeJoinRequest(BaseModel):
    """Approve this host's CSRs (and only this host's) until its Node is Ready."""

    hostname: str = Field(min_length=1)
    timeout_seconds: int = Field(ge=300, le=8 * 3600)


class NodeJoined(BaseModel):
    node: UpiNode
    csrs_approved: list[str] = Field(default_factory=list)
    waited_seconds: int = 0


class FinishUpiNodeRequest(BaseModel):
    """After the join: the Node's labels, the ISO removed."""

    hostname: str = Field(min_length=1)
    node_labels: dict[str, str] = Field(default_factory=dict)


class FinishedUpiNode(BaseModel):
    """The media is not this step's: boot-from-iso ejected (or unmapped) it."""

    labelled: bool
    iso_removed: bool
    notes: list[str] = Field(default_factory=list)


class VirtualMediaEjectRequest(BaseModel):
    """Eject whatever the server's Redfish CD/DVD virtual media slot holds."""

    server: AcquiredServer


# --- boot-from-iso: the server booted from its ISO, Redfish or UCS KVM ------------------


class BootFromIsoInput(BaseModel):
    """One server to boot from the ISO, by add-server-to-upi (its parent).

    `cluster` is the UPI cluster whose upi-server worker holds the BMC
    credentials (the Redfish path) and serves the ISO at `iso_url`. The path is
    the server's: `media` is decided from its `bmc_vendor`. `hold_hours` caps a
    UCS KVM session nobody releases; `started_by` is the parent's workflow id.
    """

    cluster: str
    server: AcquiredServer
    iso_url: str
    hold_hours: int = 4
    started_by: str | None = None


class BootFromIsoRunArgs(BaseModel):
    """The ONE argument `run()` takes (CLAUDE.md §5)."""

    input: BootFromIsoInput


class BootFromIsoProgress(BaseModel):
    phase: str
    media: str | None = None
    server_name: str | None = None
    iso_url: str | None = None
    # Redfish
    media_path: str | None = None
    reset_type: str | None = None
    # UCS KVM
    server_dn: str | None = None
    ucsm_host: str | None = None
    kvm_ip: str | None = None
    serial: str | None = None
    iso_size: int | None = None
    remastered: bool | None = None
    waiting_on: str | None = None


class BootFromIsoResult(BaseModel):
    """How the server was booted, and how the ISO's hold ended.

    `ended`: `released` (the parent's release), `released-before-boot` (a UCS
    release before the power cycle: nothing booted), or a UCS session's own
    end, `expired` (hold_hours), `ejected` or `lost-after-read` (the KVM page
    went after the server had finished reading the ISO).
    """

    server_name: str
    media: str
    iso_url: str
    ended: str
    release_reason: str | None = None
    # Redfish
    media_path: str | None = None
    reset_type: str | None = None
    ejected: bool | None = None
    # UCS KVM
    server_dn: str | None = None
    serial: str | None = None
    iso_size: int | None = None
    iso_sha256: str | None = None
    remastered: bool | None = None
    bytes_read: int | None = None
    boot_state: str | None = None
    boot_detail: str | None = None
    power_cycle_escalated: bool | None = None


# --- boot-from-iso's UCS path, on the upi-server limb (activities/upi_server/ucs_kvm/) -----


class UcsServiceProfileRef(BaseModel):
    service_profile: str


class UcsKvmTarget(BaseModel):
    """Everything the KVM flow needs about one server, resolved through UCS.

    `server_dn` is the DOMAIN's DN (`sys/rack-unit-<n>`), the one UCS Manager
    and the KVM page take; `ucsm_host` the domain's UCS Manager address;
    `kvm_ip` the profile's pooled out-of-band address, where the CIMC's KVM
    service listens.
    """

    service_profile: str
    sp_dn: str
    server_dn: str
    ucsm_host: str
    kvm_ip: str
    serial: str
    model: str | None = None


class IsoPrepRequest(BaseModel):
    """Download one ISO onto the worker's volume and make it UEFI-bootable there.

    `cache_scope` keys the cache when the server gives the ISO no validator
    (no ETag, no Last-Modified): the run id, so a retry reuses its own
    download and another run downloads afresh — an image service may serve
    new content at the same URL.
    """

    iso_url: str
    cache_scope: str


class PreparedIso(BaseModel):
    """The ISO as the KVM will stream it, on the worker's volume.

    `remastered` is True when its El Torito EFI image was FAT12 (refused by the
    C220 M5's UEFI) and was rebuilt as FAT16 in place. `sha256` is the
    DOWNLOADED file's. `notes` carry what a person should know (an EFI image
    with long file names, kept under their short names).
    """

    path: str
    size: int
    sha256: str
    volume_id: str
    efi_fat: str | None = None
    remastered: bool = False
    notes: list[str] = Field(default_factory=list)


class UcsKvmBootRequest(BaseModel):
    """One KVM session: map the ISO, hard power cycle, hold until cancelled or expired."""

    target: UcsKvmTarget
    iso: PreparedIso
    hold_seconds: int
    auto_eject: bool = False


class UcsKvmBootOutcome(BaseModel):
    """How a KVM session ended — when it ENDED, not when it was cancelled.

    `ended`: `ejected` (the run asked), `read` (auto_eject: the server stopped
    reading the ISO), `lost-after-read` (the KVM page went, `boot_state` already
    `complete`) or `expired` (hold_seconds passed). `boot_state` is the
    boot watch's last reading: `waiting` (no read yet), `streaming` or
    `complete` (the server stopped reading). The bytes are the ISO bytes the
    server read, counted from the KVM's own frames.
    """

    ended: str
    power_cycle_escalated: bool = False
    bytes_read: int = 0
    read_frames: int = 0
    boot_state: str
    boot_detail: str | None = None


class AddServerToUpiProgress(BaseModel):
    phase: str
    cluster: str | None = None
    server_name: str | None = None
    hostname: str | None = None
    vlan_id: int | None = None
    bond_macs: list[str] = Field(default_factory=list)
    iso_url: str | None = None
    waited_seconds: int | None = None
    requested_by: str | None = None
    # "redfish" (the BMC's virtual media) or "ucs-kvm" (the KVM's virtual DVD),
    # and the boot-from-iso child that does it.
    boot_media: str | None = None
    boot_from_iso: str | None = None


class AddServerToUpiResult(BaseModel):
    """`already_joined`: its Node was Ready before anything was allocated, so nothing
    about the server itself was read (`server_id`, `bmc_vendor`, `bond_macs`)."""

    cluster: str
    server_name: str
    server_id: str | None = None
    hostname: str
    vlan_id: int
    segment: str
    bond_macs: list[str] = Field(default_factory=list)
    bmc_vendor: str | None = None
    requested_by: str | None = None
    iso_url: str | None = None
    node: UpiNode
    already_joined: bool = False
    csrs_approved: list[str] = Field(default_factory=list)
    finished: FinishedUpiNode | None = None
    boot_media: str | None = None
    # The boot-from-iso child: its id and its result; a failure of it after the
    # Node joined (the eject) is only a note.
    boot_from_iso: str | None = None
    boot: BootFromIsoResult | None = None
    boot_note: str | None = None
