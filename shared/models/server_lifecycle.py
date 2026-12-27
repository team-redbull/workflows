"""Typed state for the server-lifecycle workflows — the contract between brain and limbs.

Everything that crosses the workflow/activity boundary is a Pydantic model, never
an untyped dict.

None of these models carries `extra="forbid"`: they are decoded from Temporal
history on every replay, so a field removed later would wedge in-flight runs.
Strictness about unknown fields belongs on the API-edge request models in the
router (RemoveServerFromMceRequest, AddServerToMceRequest), exactly as
InitializeSegmentRequest does it.
"""

from __future__ import annotations

import re
from enum import Enum
from typing import Any, ClassVar, Literal, get_args

from pydantic import BaseModel, Field, SerializerFunctionWrapHandler, model_serializer

_MAC_RE = re.compile(r"(?:[0-9A-Fa-f]{2}:){5}[0-9A-Fa-f]{2}")

# server-scan's health tiers, best first (its HealthSeverity; its ADR-0063).
# add-server-to-mce's `max_health` names the worst tier a server may have and
# allows every better one, and server-scan hands out the best tier it has
# first. UNKNOWN is in no tier (server-scan's ADR-0027): a server never
# evaluated is never handed out.
MaxHealth = Literal["HEALTHY", "WARNING", "MAJOR", "CRITICAL"]
HEALTH_TIERS: tuple[str, ...] = get_args(MaxHealth)


def mac_is_valid(mac: str) -> bool:
    """Whether a string is a colon-separated MAC.

    Lives in `shared/` because BOTH sides check it: the workflow rejects a bad
    MAC before the first resource is written, and the resource builders keep
    the check as a last guard on their own inputs.
    """
    return bool(_MAC_RE.fullmatch(mac))


class _QuietDefaults(BaseModel):
    """Leaves the fields named in `_quiet_defaults` OUT of a payload while they hold their default.

    Made for add-server-to-mce's `allow_unhealthy`, hidden until `max_health`
    replaced it (2026-11-26): a field serialized as `false` / `[]` into EVERY
    run's input, progress, result and create showed the knob to anyone browsing
    a run in the Temporal UI. It still keeps the retired field, `candidate_count`
    and the empty `allowed_unhealthy` lists out. Absent on the wire decodes back
    to the same default, so nothing reading a payload changes — and a run that
    does not use them records byte-for-byte what it recorded before.
    """

    _quiet_defaults: ClassVar[tuple[str, ...]] = ()

    @model_serializer(mode="wrap")
    def _leave_quiet_defaults_out(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        data = handler(self)
        for name in self._quiet_defaults:
            default = type(self).model_fields[name].get_default(call_default_factory=True)
            if name in data and getattr(self, name) == default:
                del data[name]
        return data


class WaivedHealthCheck(BaseModel):
    """One health refusal add-server-to-mce did NOT apply, because the request asked.

    Since 2026-11-26 the request asks with `max_health`: a server whose tier is
    worse than HEALTHY yet within it is recorded as `server-scan-health`. A run
    recorded with the retired `allow_unhealthy` waived more, each with its own
    `check`.

    `check` names the rule — `server-scan-health` (its health tier, every
    category worse than HEALTHY listed), `network-health` (its network
    category: two link-up NICs actually read), `bmc-reachable`,
    `server-scan-recheck` (its live recheck refused a server whose stored
    record shows nothing wrong), `bond-link-up` (a bond member whose link is not
    UP) — and `observed` what was actually seen, so the run's history says what
    was waived and why it would otherwise have been refused.
    """

    check: str
    observed: str


class LinkState(str, Enum):
    """A NIC's link state as server-scan normalizes it across every collector.

    The enum is uniform; the DATA behind it is not. Dell (OpenManage) and
    standalone Redfish report a real Redfish `LinkStatus`. Cisco UCS gained a
    usable vNIC signal in 2026-09 (`operability`). HPE OneView reports
    `UNKNOWN` unconditionally — its `portMap` carries no link state at all, so
    there is nothing to normalize — and Intersight vNICs mostly report it
    empty. add-server-to-mce requires UP strictly (see `select_bond_members`), so
    those two vendors fail the bond selection rather than being silently
    skipped; that is a deliberate, accepted gap.
    """

    UP = "UP"
    DOWN = "DOWN"
    UNKNOWN = "UNKNOWN"
    DISABLED = "DISABLED"


class BmcEndpoint(BaseModel):
    """A server's BMC as server-scan parsed it, not as a vendor table guesses it.

    server-scan already splits the address it collected into parts, so the BMH's
    `bmc.address` is rebuilt from these rather than from a hardcoded per-vendor
    path. That is what keeps a BMC behind an OpenShift Route working: it has a
    DNS `host`, a non-default `port` and its own `path`, all of which a fixed
    `redfish-virtualmedia://{ip}/redfish/v1/Systems/1` template would discard.

    `host_is_ip` is why nothing here is validated as an IPv4 address.
    """

    scheme: str | None = None
    host: str
    host_is_ip: bool = False
    port: int | None = None
    path: str | None = None


class ServerInterface(BaseModel):
    """One NIC of a candidate server, as `GET /servers/available` reports it.

    This is the ONLY source add-server-to-mce selects bond members from. The
    server's `nic_macs` list is deliberately not modelled: server-scan reduces
    NPAR partitions to one entry per physical port in `network.interfaces` but
    leaves `identity.nic_macs` whole on purpose, so a partitioned Dell card
    exposes four ports here and sixteen MACs there. Selecting from the MAC list
    can bond two partitions of a single physical port — one wire, no redundancy.

    `location` is `controller/port/partition` for Dell via OpenManage and the
    BMC's own raw identifier (often absent) elsewhere; `physical_port_key`
    turns whichever form into a port identity.
    """

    name: str
    mac: str | None = None
    location: str | None = None
    link_state: LinkState = LinkState.UNKNOWN

    def physical_port_key(self) -> str:
        """The identity of the physical port this interface rides.

        A Dell `controller/port/partition` location collapses to
        `controller/port`, so two NPAR partitions of one port share a key.
        Anything else falls back to the interface name, which is the finest
        distinction the data supports for that vendor.
        """
        if self.location is not None:
            parts = self.location.split("/")
            if len(parts) == 3 and all(part.isdigit() for part in parts):
                return f"{parts[0]}/{parts[1]}"
        return self.name


class AcquiredServer(BaseModel):
    """One server from server-scan's `/servers/available`: a candidate of the GET, or the POST's allocation.

    A projection of `AvailableServerItem`, carrying only what building a
    BareMetalHost + Secret + NMStateConfig needs. `id` is the identity the run
    is keyed on: server NAMES are not unique in server-scan (correlation is on
    vendor + serial), while `srv_…` ids are.
    """

    id: str
    name: str
    vendor: str
    source_provider: str | None = None
    bmc_vendor: str | None = None
    bmc: BmcEndpoint
    interfaces: list[ServerInterface] = Field(default_factory=list)
    site_id: str | None = None
    health_overall: str
    live_recheck_performed: bool = False


class AcquireServerRequest(BaseModel):
    """What to ask server-scan's `GET /servers/available` for — runs recorded before allocation only.

    Exactly one of `pattern`/`name`, mirroring the endpoint's own contract.
    `pattern` is how an InfraEnv resolved to hardware for these runs: the whole
    InfraEnv name after an `ocp-` prefix. (A run since the allocation sends
    AllocateServerRequest, built from the InfraEnv's flavor, size and site
    agentLabels — from its name's first three words for a limb predating them.)

    `health` is sent as `max_health` since server-scan's ADR-0063 (2026-11-16):
    `health` is a 400 there now, and HEALTHY means the same in both — that
    tier and none worse. A run started since asks with AllocateServerRequest.
    """

    pattern: str | None = None
    name: str | None = None
    count: int = 1
    health: str = "HEALTHY"


class AllocateServerRequest(BaseModel):
    """`POST /servers/available`: ONE server, locked for this run and live-checked (server-scan ADR-0063).

    server-scan draws a candidate, takes the install lock on it as `holder` +
    `workflow_id` for `ttl_seconds`, live-rechecks it against its vendor
    manager WHILE locked, and returns it — or releases it and tries the next,
    up to its own attempt cap. So the server that comes back is already the
    run's: no separate reserve, and nothing another run could take in between.
    Exactly one of `pattern`/`name`, as for AcquireServerRequest.

    `max_health` is the worst acceptable tier (HEALTHY: that tier only);
    server-scan also requires its network category Healthy whatever this
    says. `min_nic_macs` 2: a bond needs two MACs read.

    `zone` (`az<N>`) narrows a pool draw to servers an admin put in that zone
    in server-scan — a server with no zone never matches (server-scan PR #61).
    None = any zone, and the key is then NOT sent: server-scan's body forbids
    unknown fields, so one from before the filter refuses it with a 422.
    """

    pattern: str | None = None
    name: str | None = None
    zone: str | None = None
    max_health: str = "HEALTHY"
    min_nic_macs: int = Field(default=2, ge=0, le=16)
    holder: str = Field(min_length=1, max_length=64)
    workflow_id: str = Field(min_length=1)
    mce_cluster: str = Field(min_length=1)
    infra_env: str | None = None
    namespace: str | None = None
    ttl_seconds: int = Field(ge=300, le=86_400)


class ReserveServerRequest(BaseModel):
    """Take — or extend — server-scan's install lock on one machine (ADR-0035).

    `/servers/available` hands out candidates WITHOUT locking them, because it
    cannot know which one a caller will choose; the claim belongs to the caller,
    after it has chosen. server-scan treats a repeat claim with the same
    `holder` + `workflow_id` as an EXTENSION, never a lost race, which is what
    makes this safe to retry and lets the same call renew the lock later.

    `server_name` is not sent — the lock is keyed on the `srv_…` id — it only
    makes a refusal readable.
    """

    server_id: str = Field(min_length=1)
    server_name: str
    holder: str = Field(min_length=1, max_length=64)
    workflow_id: str = Field(min_length=1)
    mce_cluster: str = Field(min_length=1)
    infra_env: str | None = None
    namespace: str | None = None
    ttl_seconds: int = Field(ge=300, le=86_400)


class ReleaseServerRequest(BaseModel):
    """Give server-scan's install lock back, so the machine is drawable at once.

    `holder` + `workflow_id` are always sent: without them server-scan treats a
    release as an operator override and clears ANYONE's lock, and a run whose
    own lock expired would then free the machine another run had since taken.
    """

    server_id: str = Field(min_length=1)
    server_name: str
    holder: str = Field(min_length=1, max_length=64)
    workflow_id: str = Field(min_length=1)


class ServerReservation(BaseModel):
    """What a reserve or release left behind on the server.

    `held` is True after a reserve, and False after a release — including the
    releases server-scan answers without clearing anything (the server has left
    the inventory, or the lock is no longer ours), which `detail` then names.
    """

    server_id: str
    held: bool
    expires_at: str | None = None
    detail: str | None = None


class ServerMaintenanceRequest(BaseModel):
    """Put one server in maintenance in server-scan (`PUT /servers/{id}/maintenance`).

    add-server-to-mce's, for a server that produced no Agent within the hour:
    server-scan then hands it to no draw until a person ends the maintenance,
    so the run can give its lock back without the next run drawing it again.
    `reason` is what that person reads in server-scan.
    """

    server_id: str = Field(min_length=1)
    server_name: str
    reason: str = Field(min_length=1)


class ServerMaintenance(BaseModel):
    """What a maintenance request left on the server.

    `enabled` False only when server-scan no longer knows the server (404),
    which `detail` then says: there is nothing left to keep out of a draw.
    """

    server_id: str
    enabled: bool
    detail: str | None = None


class BondMember(BaseModel):
    """One resolved bond member: a MAC bound to a logical interface name.

    The name is a placeholder (`nic1`, `nic2`), not the kernel's own device
    name. NMStateConfig binds MAC -> name in `spec.interfaces` and the agent
    renames the NIC to match before applying `spec.config`, so nothing here has
    to agree with what the OS would have called it — which is what removed
    bmhgen's per-server-type NIC-name profile ConfigMap entirely.
    """

    logical_name: str
    mac: str
    port_key: str


class BmhResourceRequest(_QuietDefaults):
    """Everything the three Kubernetes resources are built from.

    One request model for all three creates: they share every field, and
    splitting it would let a BareMetalHost and its NMStateConfig disagree about
    the server they describe.

    `allowed_unhealthy` builds nothing: it is carried so each create's input in
    history — and the limb's log — says which health refusals this install
    waived. Left out of the payload when empty (_QuietDefaults).

    `labels` go on the BareMetalHost only. `installed_by` is the add-server-to-mce
    RUN id, and labels all three objects `redbull.io/installed-by` (the naming
    convention's §3, AD37): the Inventory Controller matches an install run still
    open to the Agent it already produced, and counts the machine once. A run id,
    because a pool slot's workflow id is used again by later runs. None from a
    brain predating it: nothing is labelled.
    """

    _quiet_defaults: ClassVar[tuple[str, ...]] = ("allowed_unhealthy",)

    server_name: str
    namespace: str
    infra_env: str
    bmc_vendor: str
    bmc: BmcEndpoint
    bond_members: list[BondMember]
    vlan_id: int
    bond_name: str = "bond0"
    bond_mode: str = "802.3ad"
    labels: dict[str, str] = Field(default_factory=dict)
    allowed_unhealthy: list[WaivedHealthCheck] = Field(default_factory=list)
    installed_by: str | None = None


class BmcCredentialsCheck(BaseModel):
    """check_bmc_credentials: whether this worker has a login for the server's BMC.

    `configured=False` is an observation, not an error: the workflow turns it
    into the candidate's `no-bmc-credentials` reason before anything is written
    for it. `detail` says where the login was looked for (a vendor's two keys,
    or a STANDALONE server's own entry) — never a credential.
    """

    configured: bool
    detail: str = ""


class NmStateConfigReplaceRequest(BaseModel):
    """replace_conflicting_nmstate_config: the NMStateConfig this install wants.

    `resource` is the same request the creates take, so the NMStateConfig
    compared is exactly the one create_nmstate_config would write. (Payloads
    recorded before 2026-10-31's revision also carry `server_macs`, the MACs an
    in-use check looked for; it is ignored.)
    """

    resource: BmhResourceRequest


class NmStateConfigReplacement(BaseModel):
    """What replace_conflicting_nmstate_config found and did.

    `found=False`: no NMStateConfig of that name — create_nmstate_config makes
    it as always. `found` without `replaced`: it matches, and converges as
    always. `replaced`: it differed (`differences`, as `want …, found …`) and
    was deleted and created again from this install — so its creationTimestamp
    is NEW, which is what an IPMI blade's boot-entry publish waits for an image
    to postdate.
    """

    found: bool = False
    replaced: bool = False
    differences: list[str] = Field(default_factory=list)


class PxeBootRequest(BaseModel):
    """Point an IPMI server's NICs at the InfraEnv's iPXE script.

    `site` picks the PXE VM: it is the site of the MCE's inventory segment —
    the network the host DHCPs on, and so the site whose PXE VM answers it.
    `macs` is the BareMetalHost's boot MAC alone (the first link-up NIC
    server-scan lists). Runs recorded before `pxe-map-boot-mac-only` carry BOTH
    bond members here, from when the NIC the firmware PXE-boots from was
    treated as unknowable; the limb maps whatever list it is given.

    The iPXE URL is NOT here: the activity reads it from the InfraEnv on the
    MCE itself, so it never enters workflow history.

    `mce_cluster` set means the MACs are pointed at the InfraEnv's BOOT ENTRY
    on the PXE VM (`<mce_cluster>/<infra_env>.ipxe`) instead of at the URL
    itself — see InfraEnvBootRequest. None in payloads recorded before the
    entry existed, and from a brain that predates it: the limb then maps the
    URL directly, as it always did.
    """

    server_name: str = Field(min_length=1)
    namespace: str = Field(min_length=1)
    infra_env: str = Field(min_length=1)
    site: str = Field(min_length=1)
    macs: list[str] = Field(min_length=1)
    mce_cluster: str | None = None


class PxeBootRegistration(BaseModel):
    """What register_pxe_boot told the site's PXE VM."""

    site: str
    pxe_map_url: str
    macs: list[str]


class InfraEnvBootRequest(BaseModel):
    """Publish an InfraEnv's iPXE script as its boot entry on the site's PXE VM.

    ONE entry per (MCE, InfraEnv) — `/var/www/pxe-map/<mce_cluster>/<infra_env>.ipxe`
    — that every MAC mapped to the InfraEnv chains to, so a newer discovery
    image is one write instead of one per host.

    `server_name` is the host whose NMStateConfig the published image must
    already include: the activity publishes only once the InfraEnv's
    `status.createdTime` is no older than that NMStateConfig. None
    (publish-infraenv-to-pxe-server) publishes the InfraEnv's CURRENT image as soon as
    it is ready, tied to no host. Like PxeBootRequest, the URL itself never
    enters history.
    """

    server_name: str | None = Field(default=None, min_length=1)
    namespace: str = Field(min_length=1)
    infra_env: str = Field(min_length=1)
    mce_cluster: str = Field(min_length=1)
    site: str = Field(min_length=1)


class InfraEnvBootState(BaseModel):
    """What one publish attempt found.

    `published=False` is the normal answer while assisted-service regenerates
    the discovery image after the NMStateConfig — `detail` says what is still
    awaited, and the workflow's bounded timer owns the waiting.

    `superseded` means the PXE VM already held an entry for a NEWER image (a
    concurrent install of the same InfraEnv published after a later
    NMStateConfig). That is success: the newer image includes this host's
    config too.
    """

    published: bool = False
    image_created_at: str | None = None
    superseded: bool = False
    detail: str | None = None


class PxeMapRef(BaseModel):
    """The PXE map entries one candidate's rollback removes: the MACs it mapped, at its site."""

    server_name: str = Field(min_length=1)
    site: str = Field(min_length=1)
    macs: list[str] = Field(min_length=1)


class PxeUnregistration(BaseModel):
    """What a rollback removed from the site's PXE VM.

    `absent` MACs had no entry left — success, since that is the state the
    rollback wants. `detail` says why nothing could be removed at all (the
    site's PXE VM is no longer configured on this worker).
    """

    removed: list[str] = Field(default_factory=list)
    absent: list[str] = Field(default_factory=list)
    detail: str | None = None


class PxeHostEntriesRef(BaseModel):
    """remove-server-from-mce: clear one host's MACs from every PXE VM this MCE's worker knows.

    `mce_cluster` is the MCE the host is being removed from. The PXE VM deletes
    a MAC only if it does NOT chain to another MCE's boot entry, so a machine
    since mapped by another MCE keeps its boot.
    """

    server_name: str = Field(min_length=1)
    mce_cluster: str = Field(min_length=1)
    macs: list[str] = Field(min_length=1)
    # The MCE's inventory-segment site: only THAT site's PXE VM is cleared,
    # the same one add-server-to-mce mapped the host on. None in payloads of a
    # run recorded before `remove-server-pxe-own-site`, which tried every VM
    # in PXE_MAP_URLS — and failed on every site but its own, whose token and
    # network path the worker does not have.
    site: str | None = None


class PxeHostEntriesRemoval(BaseModel):
    """What remove-server-from-mce's PXE cleanup did, as `<site>/<mac key>` entries.

    `cleared` MACs are no longer mapped on that VM — removed, or never there
    (the PXE map answers 204 for both). `kept` belong to another MCE's boot
    entry and were left in place, with the PXE VM's reason. `detail` says why
    nothing was tried (no PXE VM configured on this worker).
    """

    cleared: list[str] = Field(default_factory=list)
    kept: list[str] = Field(default_factory=list)
    detail: str | None = None


class PowerOnRequest(BaseModel):
    """remove-server-from-mce's last step: power one removed server's host on.

    The BMC comes from the BareMetalHost's address, captured before the host was
    deleted; a host with none falls back to server-scan, asked by name.
    """

    server_name: str = Field(min_length=1)
    # The BareMetalHost's `spec.bmc.address`, read before the host was deleted. When
    # set it IS the target (its scheme names the vendor); when None the activity
    # asks server-scan instead.
    bmc_address: str | None = None


class PowerOnResult(BaseModel):
    """What the power-on did. `skipped` says why it tried nothing (a vendor that is
    not DELL, a server server-scan does not know); `power_state` is what the iDRAC
    read back, and `changed` False means it was already On."""

    attempted: bool = False
    changed: bool = False
    power_state: str | None = None
    skipped: str | None = None


class InfraEnvRef(BaseModel):
    """One InfraEnv on the target MCE: the one this run fills."""

    name: str = Field(min_length=1)
    namespace: str = Field(min_length=1)


class InfraEnvState(BaseModel):
    """The InfraEnv as read back. Only returned when it exists — absence raises."""

    name: str
    namespace: str
    # Set for an EARLY-binding InfraEnv: every Agent registering in it is bound
    # to this cluster at once, so a host added to it can be installed rather
    # than wait in the inventory. Reported, not refused.
    cluster_ref: str | None = None
    # `spec.agentLabels`, as found (`{}` when it has none): every Agent that
    # registers from it carries them. add-server-to-mce builds its pool draw
    # from three of them. Always emitted, so a workflow can tell this limb from
    # one predating the field (`"agent_labels" in model_fields_set`).
    agent_labels: dict[str, str] = Field(default_factory=dict)


class AssistedServiceCheckRequest(BaseModel):
    """check_assisted_service: which install asks — carried for the worker's log."""

    infra_env: str = Field(min_length=1)
    namespace: str = Field(min_length=1)


class AssistedServiceState(BaseModel):
    """The Assisted Installer on this MCE, as read — observe-only, never raised on.

    `agent_service_config`: the AgentServiceConfig `agent` exists (the only name
    the infrastructure operator reconciles; without it nothing deploys
    assisted-service and no host can register). `not_ready`: one line per
    component (`assisted-service`, `assisted-image-service`) with NO Ready pod in
    `pods_namespace`, naming each pod found and its state; empty = both up.
    The workflow judges it: a missing config fails at once, a component down is
    waited for, bounded.
    """

    agent_service_config: bool
    pods_namespace: str
    not_ready: list[str] = Field(default_factory=list)
    ready: list[str] = Field(default_factory=list)


class KubevirtBmcConfigRequest(BaseModel):
    """read_kubevirt_bmc_config: which install asks — carried for the worker's log and its refusal."""

    infra_env: str = Field(min_length=1)
    namespace: str = Field(min_length=1)


class KubevirtBmcConfig(BaseModel):
    """How this MCE's worker reaches a VM's BMC: the kubevirt-redfish host of a KV cluster.

    `host_template` is `host[:port]` naming `{kv_cluster}` once
    (shared/bmc_address.kubevirt_bmc_endpoint fills it). Not a secret — the
    Redfish user and password stay in the worker's Secret and are only ever
    confirmed to be set, never returned.
    """

    host_template: str = Field(min_length=1)


class CreatedResource(BaseModel):
    """The outcome of one idempotent create.

    `changed` is False when the resource already existed (HTTP 409), which is a
    success: it is what makes a re-run visibly a no-op instead of a failure.
    """

    kind: str
    name: str
    changed: bool


class BmhRef(BaseModel):
    """Just enough to name one BareMetalHost: its name and namespace.

    Separate from BmhResourceRequest because reading a host back needs neither
    a BMC vendor nor a bond nor a VLAN — and the candidate probe that runs
    BEFORE a server is chosen has none of them to give.
    """

    server_name: str = Field(min_length=1)
    namespace: str = Field(min_length=1)


class BmhState(BaseModel):
    """A BareMetalHost's observed status, for the registration poll.

    `provisioning_state` empty means the API server has stored the object but
    Ironic has not acted on it yet — which is why creating the resource is not
    the same as the host being registered, and why the workflow waits.

    `operational_status` and `error_type` are what distinguish "still working
    on it" from "tried and failed": Metal3 leaves a host that cannot be
    registered in the `registering` state indefinitely, marking the failure
    only in these two fields.
    """

    found: bool = False
    provisioning_state: str | None = None
    operational_status: str | None = None
    error_type: str | None = None
    error_message: str | None = None
    # `status.poweredOn` as metal3 last observed it through the BMC. None from
    # a limb that predates the field — read only by remove-server-from-mce, which also
    # needs that newer limb for its own activities.
    powered_on: bool | None = None

    def is_errored(self) -> bool:
        """Metal3 has recorded a failure rather than work still in progress."""
        return (self.operational_status or "").lower() == "error"

    def is_registration_error(self) -> bool:
        """The failure is specifically Ironic failing to reach or log in to the BMC.

        Metal3 sets errorType `registration error` (and `provisioned
        registration error` once provisioned) for a wrong BMC address, a wrong
        credential, or an unreachable BMC — the exact faults this workflow can
        introduce and nothing downstream can correct.
        """
        return self.is_errored() and "registration error" in (self.error_type or "").lower()


class AgentRef(BaseModel):
    """Which host to look for an Agent for: a namespace and the host's bond MACs.

    MATCHED ON MAC, never on name. BMAC names an Agent after the host's own
    inventory UUID, and `agent.spec` carries no reference back to the
    BareMetalHost at all — verified against the live CRD, whose spec holds
    `approved`, `clusterDeploymentName`, role and installation disk and nothing
    else. `status.inventory.interfaces[].macAddress` is the only link between
    the two that holds across BMAC versions, so it is the one used.

    The MACs are the bond members, both of them: the host registers with
    whichever NIC brought the discovery ISO up, and which of the two that was
    is not knowable in advance.
    """

    namespace: str = Field(min_length=1)
    macs: list[str] = Field(min_length=1)


class AgentState(BaseModel):
    """Whether an Agent has registered for one host, and which one it is.

    `found=False` is the normal answer for most of the wait — bare metal takes
    far longer to POST, boot the ISO and phone home than a VM does — so it is
    an observation, not an error, and the workflow's bounded timer owns the
    waiting.
    """

    found: bool = False
    name: str | None = None
    approved: bool | None = None


class TeardownResult(BaseModel):
    """What rolling one candidate back actually removed.

    `finalizers_cleared` records the blunt path being taken: Metal3 holds
    `baremetalhost.metal3.io` while it tries to deprovision through the BMC,
    and a rollback happens precisely when that BMC never answered — so the
    teardown detaches the host first and, if the object still stands at the
    deadline, drops the finalizer itself. True here means that happened, which
    is worth seeing in the history of a run rather than inferring.

    The Secret is absent from `removed` when it cascaded: it carries an
    ownerReference to the BareMetalHost, so the API server's garbage collector
    takes it once the host is really gone — which is only after the finalizer
    clears, never at the moment delete is called.
    """

    removed: list[str] = Field(default_factory=list)
    finalizers_cleared: bool = False


class AgentBinding(BaseModel):
    """One Agent found for a host, and the cluster it is bound to, if any."""

    name: str
    # `<namespace>/<name>` of `spec.clusterDeploymentName`; None = unbound,
    # i.e. the host only sits in the MCE's inventory.
    cluster_deployment: str | None = None


class InventoryHostState(BaseModel):
    """What one server has on its MCE: the BMH, its NMStateConfig, its Agents.

    Agents are matched to the host by BMAC's `agent-install.openshift.io/bmh`
    label OR by any MAC of the machine — those the BMH / NMStateConfig carry
    and every one server-scan holds for the server's name. server-scan's are
    what still find an Agent whose BMH and NMStateConfig are already gone, or
    that registered before BMAC linked it.
    """

    bmh_found: bool = False
    nmstate_found: bool = False
    powered_on: bool | None = None
    agents: list[AgentBinding] = Field(default_factory=list)
    # The MACs server-scan holds for the server; [] when it does not know it.
    server_scan_macs: list[str] = Field(default_factory=list)
    # EVERY MAC the host is known by — the BMH's boot MAC, the NMStateConfig's
    # and server-scan's — which is what remove-server-from-mce clears from the PXE map.
    # Always emitted by the limb (an empty list included); absent from payloads
    # of a limb that predates it, which the workflow tells apart by
    # `model_fields_set` and falls back to `server_scan_macs` for (CLAUDE.md §5).
    macs: list[str] = Field(default_factory=list)
    # Where the host's VM lives, from its BareMetalHost's labels (add-server-to-mce
    # writes them on a VM's host): `redbull.io/kv-cluster` (the KV cluster's day1
    # file name) and `redbull.io/created-by` (the create-vm run id the VM carries).
    # None on a bare-metal host or when the BMH is gone. Always emitted by the
    # limb; absent from a limb predating them, which the workflow tells apart by
    # `model_fields_set` (CLAUDE.md §5).
    vm_kv_cluster: str | None = None
    vm_created_by: str | None = None
    # The BareMetalHost's `spec.bmc.address` — the URL Ironic drove the BMC by
    # (`idrac-virtualmedia://<host>/redfish/v1/Systems/System.Embedded.1` for a Dell).
    # remove-server-from-mce reads it BEFORE the host is deleted, to power the host
    # back on at the end. None when there is no BareMetalHost. Always emitted by the
    # limb; absent from a limb predating it, which the workflow tells apart by
    # `model_fields_set` (CLAUDE.md §5).
    bmc_address: str | None = None

    @property
    def bound_agents(self) -> list[AgentBinding]:
        return [a for a in self.agents if a.cluster_deployment]


class HostPowerRequest(BaseModel):
    """Set a BareMetalHost's `spec.online`.

    `agents_must_be_unbound` is re-checked by the activity right before it
    acts: a host whose Agent was bound to a cluster since the inspection is
    refused rather than powered off under that cluster.
    """

    server_name: str = Field(min_length=1)
    namespace: str = Field(min_length=1)
    online: bool
    agents_must_be_unbound: list[str] = Field(default_factory=list)


class HostDeleteRequest(BaseModel):
    """Delete one host's NMStateConfig and BareMetalHost, and leave metal3 to finish.

    `agents_must_be_unbound` is re-checked by the activity before it deletes
    anything: a host whose Agent was bound to a cluster since the inspection is
    refused with nothing deleted.
    """

    server_name: str = Field(min_length=1)
    namespace: str = Field(min_length=1)
    agents_must_be_unbound: list[str] = Field(default_factory=list)


class HostDeletion(BaseModel):
    """What `delete_host_resources` deleted, as `Kind/name`.

    `bmc_secret` is the BareMetalHost's own `spec.bmc.credentialsName`, read
    before the delete. metal3 still needs that Secret to power the host off
    while it deletes it, so it is deleted only once the host is gone. None
    when there was no BareMetalHost to read it from.
    """

    removed: list[str] = Field(default_factory=list)
    bmc_secret: str | None = None


class BmcSecretRef(BaseModel):
    """One BMC credentials Secret, by name and namespace."""

    namespace: str = Field(min_length=1)
    name: str = Field(min_length=1)


class AgentDeleteRequest(BaseModel):
    """Agents to delete in one namespace. Each is re-checked as unbound first."""

    namespace: str = Field(min_length=1)
    names: list[str] = Field(min_length=1)


class AgentDeletion(BaseModel):
    """`absent` Agents were already gone — success, it is the state wanted."""

    deleted: list[str] = Field(default_factory=list)
    absent: list[str] = Field(default_factory=list)


class RemoveServerFromMceInput(BaseModel):
    """Input to RemoveServerFromMceWorkflow: which server to take out of which MCE's inventory.

    `namespace` is required HERE; the API defaults it to `inventory` on its
    edge model, so a recorded run always carries the namespace it acted on.
    """

    server_name: str = Field(min_length=1)
    mce_cluster: str = Field(min_length=1)
    namespace: str = Field(min_length=1)


class RemoveServerFromMceRunArgs(BaseModel):
    """The workflow's single argument (see AddServerToMceRunArgs for why a wrapper)."""

    input: RemoveServerFromMceInput


class RemoveServerFromMceProgress(BaseModel):
    """Returned by the `progress` query; `activity_queue` names the MCE's queue."""

    phase: str
    activity_queue: str | None = None
    # A VM's host: where its VM lives and the delete-vm child removing it.
    vm_kv_cluster: str | None = None
    delete_vm_workflow_id: str | None = None
    # What the run waits on when it waits long: a VM's BareMetalHost metal3 has not
    # let go past the usual deadline (metal3's state and error).
    waiting_on: str | None = None


class RemoveServerFromMceResult(BaseModel):
    """What the removal did. `found=False`: nothing of the server was on the MCE."""

    server_name: str
    namespace: str
    mce_cluster: str
    found: bool
    # The run itself powered the host off (`spec.online: false`). Only a run
    # recorded before `remove-server-delete-without-power-off` does; since then
    # metal3's own delete of the BareMetalHost powers it off, and this is False.
    powered_off: bool = False
    agents_removed: list[str] = Field(default_factory=list)
    resources_removed: list[str] = Field(default_factory=list)
    # `<site>/<mac key>` entries cleared from / kept on the site PXE VMs (see
    # PxeHostEntriesRemoval). Defaulted for results recorded before the cleanup.
    pxe_cleared: list[str] = Field(default_factory=list)
    pxe_kept: list[str] = Field(default_factory=list)
    # Why the PXE cleanup could not be done, when it could not. Best effort:
    # by then the host is gone from the MCE, so a PXE VM that rejects the token
    # or cannot be reached is reported here (and logged), never a failed run.
    pxe_failed: list[str] = Field(default_factory=list)
    # server-scan's install lock, once nothing of the host is left here and
    # the PXE cleanup had no failure: add-server-to-mce's lock FOR THIS MCE is
    # released (`lock_released`); any other — another MCE's, uninstall-server-from-hc's,
    # none live — is left, and `lock_detail` says what was found and why.
    # None/False on a found=false run and on runs recorded before the release.
    lock_released: bool = False
    lock_detail: str | None = None
    # A VM's host (its BareMetalHost labelled with where its VM lives): the VM is
    # deleted by the delete-vm child, right after metal3 let the host go.
    # `vm_removed` is True once that VM is gone (deleted, or already absent) —
    # ALWAYS emitted, False for a bare-metal host, so a caller tells an older
    # removal that never deleted a VM by the key's absence (add-server-to-mce's
    # cancel rollback deletes the VM itself then). `vm_storage_left` is
    # delete-vm's own account of what stayed in the storage array (a Retain
    # PersistentVolume, a snapshot, a volume the driver had not yet removed):
    # the VM is deleted and the removal completes, naming them.
    vm_removed: bool = False
    vm_kv_cluster: str | None = None
    vm_name: str | None = None
    delete_vm_workflow_id: str | None = None
    vm_storage_left: str | None = None
    # remove-server-from-mce's last step (`remove-server-powers-on`, 2026-12-27): a DELL
    # host powered ON through its iDRAC so it learns its hardware and the port comes up.
    # BEST EFFORT, like the PXE cleanup: `power_on_failed` names why it could not be
    # done and the removal still completes. `power_on_detail` says what was found
    # or why nothing was tried. All False/None on a run recorded before it.
    powered_on: bool = False
    power_on_failed: str | None = None
    power_on_detail: str | None = None


class PublishInfraEnvToPxeServerInput(BaseModel):
    """Input to PublishInfraEnvToPxeServerWorkflow: which InfraEnv's boot entry to (re)publish.

    `namespace` is required HERE; the API defaults it to `inventory` on its
    edge model, so a recorded run always carries the namespace it read.
    """

    mce_cluster: str = Field(min_length=1)
    infra_env: str = Field(min_length=1)
    namespace: str = Field(min_length=1)


class PublishInfraEnvToPxeServerRunArgs(BaseModel):
    """The workflow's single argument (see AddServerToMceRunArgs for why a wrapper)."""

    input: PublishInfraEnvToPxeServerInput


class PublishInfraEnvToPxeServerProgress(BaseModel):
    """Returned by the `progress` query; `activity_queue` names the MCE's queue."""

    phase: str
    activity_queue: str | None = None


class PublishInfraEnvToPxeServerResult(BaseModel):
    """The boot entry this run published to the PXE VM of the MCE's site.

    `image_created_at` is the discovery image THIS run read and sent.
    `superseded` means the VM already held a NEWER image (another publish got
    there first) and kept it, so the VM serves that newer one, not the time
    reported here; the entry is current either way.
    """

    mce_cluster: str
    infra_env: str
    namespace: str
    site: str
    image_created_at: str | None = None
    superseded: bool = False


class AddServerToMceInput(_QuietDefaults):
    """Input to AddServerToMceWorkflow: which InfraEnv to fill, and from where.

    `infra_env` does double duty by design. It labels the BareMetalHost and the
    NMStateConfig, and its name states which hardware the InfraEnv is for
    (`cisco-m6-bat-yam-64c-512gb` — vendor, model, site, cores, memory), so it
    is also what selects the server. A caller wanting one specific machine
    passes `server_name` instead and the InfraEnv is then only a label.

    `mce_cluster` resolves the VLAN: each MCE holds its own inventory segment,
    so the VLAN is a property of the target cluster and is looked up in the
    Segments Manager rather than supplied here. There is deliberately no
    `vlan_id` field — a caller-supplied VLAN could contradict the segment the
    MCE actually owns.

    `max_health` is the worst server-scan health tier the server may have
    (CLAUDE.md §4): HEALTHY takes that tier only; WARNING, MAJOR or CRITICAL
    accept it and every better one, and server-scan hands out the best it has
    first. For a pool draw and a named server alike; server-scan still requires
    the network HEALTHY at every tier. Its default, HEALTHY, is what every run
    recorded before it (2026-11-26) asked for, so their input decodes to it.

    `allow_unhealthy` was the hidden option `max_health` replaced: install the
    named server although its own condition failed a health check — fewer than
    two link-up NICs, a RAID or storage fault, any tier — never past a safety
    refusal. The API refuses it now; it stays only because runs recorded with
    it carry it, and is left out of the payload while false.

    `candidate_count` sized the candidate draw of a run recorded before
    `add-server-allocates-one-server` (2026-11-17). A run started since asks
    server-scan for ONE server, which server-scan locks and live-checks itself,
    and ignores it; it stays only because recorded runs carry it, and is left
    out of the payload at its default.
    """

    _quiet_defaults: ClassVar[tuple[str, ...]] = ("allow_unhealthy", "candidate_count")

    infra_env: str = Field(min_length=1)
    mce_cluster: str = Field(min_length=1)
    namespace: str = Field(min_length=1)
    server_name: str | None = None
    candidate_count: int = Field(default=3, ge=1, le=20)
    labels: dict[str, str] = Field(default_factory=dict)
    max_health: MaxHealth = "HEALTHY"
    allow_unhealthy: bool = False


class AddServerToMceRunArgs(BaseModel):
    """The workflow's single argument.

    A single-model argument is the Temporal-recommended shape, and it avoids an
    SDK gotcha: typed conversion is silently SKIPPED when the payload count
    differs from the declared run() parameter count, so a multi-parameter run()
    started with one payload receives a raw dict. The wrapper stays even with
    one field — it is the shape run() is pinned to.
    """

    input: AddServerToMceInput


class AddServerToMceProgress(_QuietDefaults):
    """Returned by the workflow's `progress` query (surfaced by the status API).

    `activity_queue` names the MCE-scoped queue this run's cluster writes go
    to. It is what turns "the run is stuck" into "no server-lifecycle-worker is
    polling this queue, so that MCE has none deployed or it cannot reach
    Temporal".

    `allowed_unhealthy` lists the health refusals waived for the server being
    installed — its tier, when worse than HEALTHY within `max_health` (or,
    for a run recorded with it, what `allow_unhealthy` waived) — here as well
    as on the result, because a run that FAILS has no result to say it. Left
    out while empty.
    """

    _quiet_defaults: ClassVar[tuple[str, ...]] = (
        "allowed_unhealthy",
        "kv_cluster",
        "create_vm_workflow_id",
        "create_vm_run_id",
        "vm_rollback",
    )

    phase: str
    server_name: str | None = None
    activity_queue: str | None = None
    allowed_unhealthy: list[WaivedHealthCheck] = Field(default_factory=list)
    # A CANCELLED run has no result: what its rollback did (or could not) is
    # here, from phase `cancelled` on. None until the run is cancelled.
    cancel_rollback: str | None = None
    # A KubeVirt InfraEnv's run only (left out otherwise): the create-vm child
    # that makes its VM and that child's run id — the VM's
    # `redbull.io/created-by` label — from the moment it starts; the KV cluster
    # once the VM is there; and, for a run that FAILED after its VM existed,
    # what was undone (the VM deleted, or kept and why). A failed run has no
    # result, so this is where a VM left behind is named.
    kv_cluster: str | None = None
    create_vm_workflow_id: str | None = None
    create_vm_run_id: str | None = None
    vm_rollback: str | None = None


class AddServerToMceResult(_QuietDefaults):
    """The run's outcome: the server that is now installable in the InfraEnv.

    `resources_changed` is False for a re-run that found all three resources
    already present — the run still succeeds, and the flag says nothing was
    written this time.
    """

    _quiet_defaults: ClassVar[tuple[str, ...]] = (
        "allowed_unhealthy",
        "kv_cluster",
        "create_vm_workflow_id",
        "create_vm_run_id",
        "stray_cleanups",
    )

    # server-scan's id of the server. None for a VM the run had made (a KubeVirt
    # InfraEnv): server-scan allocated nothing, and lists the VM only later.
    server_id: str | None = None
    server_name: str
    infra_env: str
    namespace: str
    mce_cluster: str
    vlan_id: int
    bmc_vendor: str
    bmc_address: str
    bond_macs: list[str]
    boot_mac: str
    resources_changed: bool
    bmh_registered: bool
    # The Agent that proved the host actually booted and reached
    # assisted-service. Defaulted because a run COMPLETED before this field
    # existed has a result payload in history without it, and the status
    # endpoint decodes those.
    agent_name: str | None = None
    # How many candidates were installed and watched before one produced an
    # Agent. 1 is the happy path; more means earlier candidates were created,
    # waited on for the full deadline, and rolled back.
    attempts: int = 1
    # Until when server-scan's install lock keeps the machine out of every
    # other MCE's draw. None for a run that predates the lock, and for one whose
    # final extension was refused — which its log then explains.
    reservation_expires_at: str | None = None
    # Whether the bond MACs were mapped to the InfraEnv's iPXE script on the
    # site's PXE VM — True only for an IPMI (network-booted) server. Defaulted
    # for result payloads recorded before the field existed.
    pxe_registered: bool = False
    # Every health refusal waived for this server, with what was observed —
    # only ever non-empty when the request asked: its tier, worse than HEALTHY
    # within `max_health` (or what a run recorded with `allow_unhealthy` waived).
    allowed_unhealthy: list[WaivedHealthCheck] = Field(default_factory=list)
    # What differed in an NMStateConfig this run found under the server's name
    # and replaced. Empty when there was none or it matched, and in results
    # recorded before.
    nmstate_replaced: list[str] = Field(default_factory=list)
    # The install lock after success, once the run waited for server-scan to
    # show the machine INSTALLED_TO_INVENTORY / INSTALLED (up to a day): True =
    # released then, False = kept to expire on its own (`lock_detail` says
    # why). None for a run that did not wait — recorded before the step, or
    # whose hold server-scan refused. `server_scan_state` is the last state read.
    lock_released: bool | None = None
    server_scan_state: str | None = None
    lock_detail: str | None = None
    # A KubeVirt InfraEnv's run only (left out otherwise): the KV cluster the
    # VM is on, the create-vm child that made it and that child's run id — the
    # VM's `redbull.io/created-by` label, which is what finds and deletes it
    # later — and the child's own delete-stray-vm cleanups, if a KV cluster it
    # moved on from could not say whether a VM had landed there.
    kv_cluster: str | None = None
    create_vm_workflow_id: str | None = None
    create_vm_run_id: str | None = None
    stray_cleanups: list[str] = Field(default_factory=list)


# --- uninstall-server-from-hc ---------------------------------------------------------


class ServerMembershipRequest(BaseModel):
    """uninstall-server-from-hc: which server to ask server-scan about, by exact name."""

    server_name: str = Field(min_length=1)


class ServerLockRecord(BaseModel):
    """server-scan's install lock on one server, as its document stores it (ADR-0035).

    `live` is judged by the limb at read time — held, and either no expiry or
    one still ahead — the same test server-scan applies. server-scan keys "the
    same claim" on `workflow_id`, so that is what says the lock is a run's own.
    """

    live: bool = False
    holder: str | None = None
    workflow_id: str | None = None
    mce_cluster: str | None = None
    expires_at: str | None = None


class ServerMembership(BaseModel):
    """server-scan's record of WHERE one server is — the authority for it.

    Read from `GET /servers/{id}` after `GET /servers?search=` and an exact,
    case-insensitive name match — never `/servers/available`, which hides
    exactly the claimed and reserved machines an uninstall is about.

    `lifecycle_state` is server-scan's reading (`AVAILABLE`, `INSTALLED`,
    `INSTALLED_TO_INVENTORY`), kept as a string so a state server-scan adds
    later decodes instead of failing the run. `cluster_name` is set on
    INSTALLED (for an MCE's Agent it is the ClusterDeployment's name, i.e. the
    hosted cluster's); `mce_name` only when an MCE's agents job wrote it — a
    hosted cluster's own nodes job leaves it None. `contested_with` is set when
    two claims are flipping the server between them (server-scan ADR-0041).
    """

    found: bool = False
    server_id: str | None = None
    server_name: str | None = None
    lifecycle_state: str | None = None
    cluster_name: str | None = None
    mce_name: str | None = None
    contested_with: str | None = None
    maintenance: bool = False
    maintenance_reason: str | None = None
    # The install lock on it, as lookup_server_membership read it — what
    # remove-server-from-mce releases once the host is gone from this MCE. Absent from a
    # limb predating it, so a workflow reads it only by the key's presence
    # (CLAUDE.md §5). lookup_install_candidate reports the lock as its own
    # `InstallCandidateRecord.lock` and leaves this one at its default.
    lock: ServerLockRecord = Field(default_factory=ServerLockRecord)


class InstallCandidateRecord(BaseModel):
    """lookup_install_candidate: a NAMED server as server-scan STORES it — every fact,
    including the ones that make `/servers/available` refuse it.

    Read only once `/servers/available` has refused a named machine, so the
    workflow can see WHY (its 404 detail names neither the network category nor
    the install lock): `membership` is uninstall-server-from-hc's reading (found,
    lifecycle state, contest, maintenance), `server` the same projection
    `/servers/available` would have handed out (no live recheck behind it),
    `health` every category server-scan rolls up (`overall`, `network`,
    `storage`, …), `reachable` whether it can reach the BMC, and `lock` the
    install lock. The limb never decides anything from it.
    """

    membership: ServerMembership = Field(default_factory=ServerMembership)
    server: AcquiredServer | None = None
    health: dict[str, str] = Field(default_factory=dict)
    reachable: bool | None = None
    lock: ServerLockRecord = Field(default_factory=ServerLockRecord)


class HostAgent(BaseModel):
    """One Agent matched to the host, with everything that says whose node it is.

    `agent_machine` is `<namespace>/<name>` of the AgentMachine behind it,
    found EITHER through the `agentMachineRef` label (+ its namespace
    annotation) the Agent provider puts on a bound Agent, OR through an
    AgentMachine whose `status.agentRef` still names it. The second is what a
    re-run needs: once a Machine starts deleting, the provider clears the
    Agent's binding and label FIRST and then holds the Machine on its
    pre-terminate hook until the host is unbound — an Agent that reads unbound
    while its Machine is still going away.

    A HyperShift deletion that broke half-way leaves other shapes, and
    `hcp_namespaces` is what still recognises them: a Machine found by the
    Agent's providerID with no AgentMachine left, or a binding into a
    HostedCluster's control plane with neither left.
    """

    name: str
    namespace: str
    # `<namespace>/<name>` of spec.clusterDeploymentName; None = unbound.
    cluster_deployment: str | None = None
    # status.debugInfo.state (`known-unbound`, `unbinding`, `added-to-existing-cluster`…).
    state: str | None = None
    approved: bool | None = None
    agent_machine: str | None = None
    # Whether the Agent still carries the provider's `agentMachineRef` label.
    agent_machine_label: bool = False
    # `<namespace>/<name>` that label (+ its namespace annotation) names, whether
    # or not that AgentMachine still exists — what the run started from, so a
    # NodePool replacement taking the Agent again reads as a DIFFERENT one.
    # The limb always sends the key; absent = a limb predating the field.
    labelled_agent_machine: str | None = None
    # The name its Node registers under (`spec.hostname`, else the discovered
    # one). None from a limb predating the field.
    hostname: str | None = None
    # Every hosted control-plane namespace something of this Agent's points
    # into: its AgentMachine's, its Machine's (any link), and its binding's when
    # that namespace is a HostedCluster's. Normally one; several is a
    # contradiction. Empty from a limb predating the field.
    hcp_namespaces: list[str] = Field(default_factory=list)


class MachineRef(BaseModel):
    """One CAPI Machine on the MCE: in a hosted cluster's control-plane namespace.

    `api_version` is the one the AgentMachine's ownerReference names
    (`cluster.x-k8s.io/v1beta1` or `/v1beta2`), so the read uses whichever
    version the installed CAPI serves.
    """

    namespace: str = Field(min_length=1)
    name: str = Field(min_length=1)
    api_version: str = "cluster.x-k8s.io/v1beta1"


class MachineState(BaseModel):
    """A Machine as read back: whether it is going, and what holds it.

    `pending_hooks` are the `pre-drain.delete.hook.machine.cluster.x-k8s.io/*`
    and `pre-terminate.delete.hook.machine.cluster.x-k8s.io/*` annotations
    still on it — the Agent provider's own `…/agentmachine` among them, which
    is how it holds the Machine until the host is unbound. `conditions` are its
    deletion conditions that are not True yet, as `Type=Status (Reason):
    message`, for an operator to act on.
    """

    found: bool = False
    deleting: bool = False
    deletion_timestamp: str | None = None
    node_name: str | None = None
    phase: str | None = None
    pending_hooks: list[str] = Field(default_factory=list)
    conditions: list[str] = Field(default_factory=list)
    # The Agent provider's own pre-terminate hook is on it.
    provider_hook: bool = False
    # Deleting and past its drain, waiting on its pre-terminate hooks — where
    # the provider would unbind the Agent and release its hook.
    at_pre_terminate_hook: bool = False
    # `<namespace>/<name>` of the AgentMachine its infrastructureRef names, and
    # whether that AgentMachine still exists (None: not read — a limb
    # predating the field, or no AgentMachine named).
    agent_machine: str | None = None
    agent_machine_found: bool | None = None


class HostedClusterRef(BaseModel):
    """The HostedCluster a Machine's control-plane namespace belongs to.

    `hcp_namespace` is where its Machines, AgentMachines and API server
    Service live — `<namespace>-<name>` by HyperShift's rule.
    """

    namespace: str = Field(min_length=1)
    name: str = Field(min_length=1)
    hcp_namespace: str = Field(min_length=1)


class BoundHostState(BaseModel):
    """inspect_bound_host: one server on its MCE, as a hosted-cluster node or not.

    Reads only. `machine` and `hosted_cluster` are resolved for the ONE Agent
    linked to a hosted cluster — by an AgentMachine, a Machine, or a binding
    into a HostedCluster's control plane; with none (an inventory host) or more
    than one (the workflow refuses) they stay None. `machine_state` is that
    Machine's state at inspection — None when no Machine is linked any more.
    """

    bmh_found: bool = False
    bmh_operational_status: str | None = None
    # The BMH's InfraEnv label, carried into the install lock's record.
    infra_env: str | None = None
    agents: list[HostAgent] = Field(default_factory=list)
    machine: MachineRef | None = None
    machine_state: MachineState | None = None
    hosted_cluster: HostedClusterRef | None = None
    # Every Machine linked to the hosted Agent (owner, infrastructureRef,
    # providerID), `<namespace>/<name>`. More than one is refused.
    machines_matched: list[str] = Field(default_factory=list)

    @property
    def bound_agents(self) -> list[HostAgent]:
        return [a for a in self.agents if a.cluster_deployment]

    @property
    def hosted_agents(self) -> list[HostAgent]:
        return [a for a in self.agents if a.agent_machine or a.hcp_namespaces]


class MachineDeletion(BaseModel):
    """What ensure_machine_deleting found and did.

    `already_deleting`: the Machine had a deletionTimestamp — a scale-down, an
    operator, or an earlier run of this id — so nothing was written.
    `found=False`: the Machine was already gone.
    """

    found: bool = False
    already_deleting: bool = False
    deleted: bool = False


class AgentMachineRef(BaseModel):
    """One AgentMachine, in a hosted cluster's control-plane namespace."""

    namespace: str = Field(min_length=1)
    name: str = Field(min_length=1)


class AgentMachineState(BaseModel):
    found: bool = False
    deleting: bool = False


class AgentNameRef(BaseModel):
    """One Agent by name, in the InfraEnv namespace."""

    namespace: str = Field(min_length=1)
    name: str = Field(min_length=1)


class AgentBindingState(BaseModel):
    """One Agent's binding as read back now — the Machine wait's other half."""

    found: bool = False
    cluster_deployment: str | None = None
    agent_machine_label: bool = False
    # `<namespace>/<name>` of the AgentMachine the provider's label names now
    # (hosted_resources.labelled_agent_machine). The limb always sends the key;
    # absent = a limb predating the field, so the workflow gates on its presence.
    agent_machine: str | None = None
    state: str | None = None
    approved: bool | None = None


class HostedNodeRef(BaseModel):
    """One Node of a hosted cluster, read through its control plane on the MCE."""

    hosted_cluster: HostedClusterRef
    node_name: str = Field(min_length=1)


class HostedNodeState(BaseModel):
    found: bool = False
    node_name: str


# --- uninstall-server-from-hc: what a broken HyperShift deletion left behind ----------


class HostedNodeQuery(BaseModel):
    """find_hosted_nodes: which hosted cluster to look in, and what makes a Node this server's.

    The cluster is `hosted_cluster` when the MCE links the server to one, else
    `cluster_name` — server-scan's INSTALLED reading — resolved to the one
    HostedCluster of that name on the MCE. A Node is the server's by
    `provider_id` (`agent://<agent>`, CAPI's own link), or by name — the
    Machine's nodeRef, the Agent's hostname, the server's own name — when it
    carries no other providerID.
    """

    hosted_cluster: HostedClusterRef | None = None
    cluster_name: str | None = None
    server_name: str = Field(min_length=1)
    agent_name: str | None = None
    hostname: str | None = None
    node_name: str | None = None


class HostedNode(BaseModel):
    """One Node of the hosted cluster that is this server."""

    name: str
    provider_id: str | None = None
    # Ready=True: a kubelet is running as it.
    ready: bool = False
    unschedulable: bool = False
    # `provider-id` and/or `name`.
    matched_by: list[str] = Field(default_factory=list)


class HostedNodes(BaseModel):
    """find_hosted_nodes' answer. `hosted_cluster` None: no cluster to look in (`reason` says why)."""

    hosted_cluster: HostedClusterRef | None = None
    reason: str | None = None
    nodes: list[HostedNode] = Field(default_factory=list)


class HostedNodeAction(BaseModel):
    """One Node to drain or delete, with the providerID it was matched with (None: it had none).

    Acted on only while the Node still carries exactly that providerID.
    """

    hosted_cluster: HostedClusterRef
    node_name: str = Field(min_length=1)
    provider_id: str | None = None


class HostedNodeDrain(BaseModel):
    """One drain pass: cordon, then an eviction for every Pod a drain moves.

    `remaining` are those Pods still on the Node (evicted or not yet);
    `blocked` the evictions refused this pass, with why — a
    PodDisruptionBudget, typically. `matches=False`: the Node's providerID is
    no longer the one it was matched with, and nothing was done.
    """

    found: bool = False
    matches: bool = True
    cordoned: bool = False
    evicted: list[str] = Field(default_factory=list)
    remaining: list[str] = Field(default_factory=list)
    blocked: list[str] = Field(default_factory=list)


class HostedNodeDeletion(BaseModel):
    """delete_hosted_node: deleted only when NOT Ready — nothing runs as it any more."""

    found: bool = False
    matches: bool = True
    ready: bool = False
    deleted: bool = False


class AgentReleaseRequest(BaseModel):
    """release_agent: unbind this Agent from THIS ClusterDeployment (`<namespace>/<name>`)."""

    agent: AgentNameRef
    cluster_deployment: str = Field(min_length=1)


class AgentRelease(BaseModel):
    """`released`: this call wrote the unbind. Already released is found=True, released=False."""

    found: bool = False
    released: bool = False


# The label uninstall-server-from-hc puts on every Agent of the server it takes
# out, right after its lock and before anything else is written (the operator,
# 2026-11-12). A NodePool whose `agentLabelSelector` carries
# `matchExpressions: [{key: redbull.io/uninstalling, operator: DoesNotExist}]`
# then never takes that server — neither while it is still a node nor once its
# Agent is free — so the replacement for the deleted Machine is another server.
# It goes with the Agent, which remove-server-from-mce deletes: a re-install
# registers a new Agent without it.
UNINSTALLING_AGENT_LABEL = "redbull.io/uninstalling"
UNINSTALLING_AGENT_LABEL_VALUE = "true"


class AgentMarkRequest(BaseModel):
    """mark_agents_uninstalling: put UNINSTALLING_AGENT_LABEL on each of these Agents."""

    agents: list[AgentNameRef]


class AgentMarks(BaseModel):
    """What one mark_agents_uninstalling call did, each Agent as `<namespace>/<name>`.

    `changed` it labelled, `unchanged` already carried the label, `missing` were gone.
    """

    changed: list[str] = Field(default_factory=list)
    unchanged: list[str] = Field(default_factory=list)
    missing: list[str] = Field(default_factory=list)


class MachineHookRelease(BaseModel):
    """release_machine_hook: the provider's hook removed from a Machine whose AgentMachine is gone.

    `released=False` with a `reason` when it was not the run's to remove: no
    hook, not deleting, or the AgentMachine is back (then it is the provider's).
    """

    found: bool = False
    released: bool = False
    reason: str | None = None


class AgentMachineCleanupRequest(BaseModel):
    """clean_up_agent_machines: every AgentMachine that still names this Agent, plus `known`.

    `clear_finalizers`: also drop the provider's own finalizer from one that is
    deleting with no owner Machine at all, which the provider keeps for ever.
    One whose owner Machine is merely gone is left to the provider.
    """

    agent: AgentNameRef
    known: list[AgentMachineRef] = Field(default_factory=list)
    clear_finalizers: bool = False


class AgentMachineCleanup(BaseModel):
    """What is left of the Agent's AgentMachines and Machines, and what this pass did.

    `remaining`: AgentMachines still there after the pass (`<ns>/<name>`, with
    their finalizers). `held_by_machine`: ones a Machine still owns or names —
    never touched, the Machine's deletion is CAPI's. `machines`: Machines still
    linked to the Agent by providerID or to one of its AgentMachines.
    """

    remaining: list[str] = Field(default_factory=list)
    deleted: list[str] = Field(default_factory=list)
    finalizers_cleared: list[str] = Field(default_factory=list)
    held_by_machine: list[str] = Field(default_factory=list)
    machines: list[str] = Field(default_factory=list)


class UninstallServerFromHcInput(BaseModel):
    """Input to UninstallServerFromHcWorkflow: which server to take out of which MCE.

    No cluster, NodePool or HostedCluster input on purpose: server-scan and the
    Agent's own binding say where the server is, and a caller-supplied cluster
    could only contradict them. `namespace` is the InfraEnv namespace of its
    BareMetalHost and Agent — required HERE; the API defaults it to
    `inventory` on its edge model, so a recorded run always carries the
    namespace it acted on.
    """

    server_name: str = Field(min_length=1)
    mce_cluster: str = Field(min_length=1)
    namespace: str = Field(min_length=1)
    # REMOVED as an option on 2026-11-02. Kept on this model only because runs
    # recorded before then carry it — one of those started with True still
    # stops after the hosted cluster and keeps the server in the inventory. The
    # API refuses the field, and a run started since ignores it: one started
    # between 2026-11-02 and 2026-11-19 ends in remove-server-from-mce, one
    # started since always leaves the server a free Agent.
    keep_inventory: bool = False


class UninstallServerFromHcRunArgs(BaseModel):
    """The workflow's single argument (see AddServerToMceRunArgs for why a wrapper)."""

    input: UninstallServerFromHcInput


class UninstallServerFromHcProgress(BaseModel):
    """Returned by the `progress` query.

    `sub_phase` is set while the run waits for the Machine to go:
    `draining` (the Agent is still bound — pre-drain hooks, the drain, volume
    detach), `releasing` (the provider cannot release the Agent — its Machine
    or AgentMachine is gone — so the run does it) or `unbinding` (the Agent is
    released; the host is rebooting back into the discovery image).
    `agent_state` is the Agent's last `status.debugInfo.state`.
    """

    phase: str
    sub_phase: str | None = None
    activity_queue: str | None = None
    agent_state: str | None = None


class UninstallServerFromHcResult(BaseModel):
    """What the uninstall did.

    `hosted` says whether the hosted-cluster half ran (the host was a hosted
    cluster's node, or still going away as one). `skipped` names every step
    that did not need doing and why — a Machine already deleting, a Node
    check with no Node to check, the whole hosted-cluster half for an
    inventory host. A run started since 2026-11-19 ends there, the server a
    free Agent on the MCE (`kept_in_inventory`), with no lock and no child.
    `remove_server` is a recorded run's awaited remove-server-from-mce child's own
    result, on `remove_server_workflow_id` — None with `kept_in_inventory`. `leftovers_at_start` and
    `cleaned_up` say what HyperShift had left behind and what the run did
    about it.
    """

    server_name: str
    namespace: str
    mce_cluster: str
    server_id: str | None = None
    lifecycle_state_at_start: str | None = None
    hosted: bool = False
    bound_at_start: bool = False
    agent_state_at_start: str | None = None
    agent_name: str | None = None
    hosted_cluster: str | None = None
    hcp_namespace: str | None = None
    machine: str | None = None
    agent_machine: str | None = None
    node_name: str | None = None
    machine_deleted_by_run: bool = False
    skipped: list[str] = Field(default_factory=list)
    # What a broken HyperShift deletion had left, as found at inspection, and
    # every write the run made on HyperShift's behalf because the controller
    # that owns it could no longer make it (each with why).
    leftovers_at_start: list[str] = Field(default_factory=list)
    cleaned_up: list[str] = Field(default_factory=list)
    # Every Agent of the server carrying UNINSTALLING_AGENT_LABEL once the run
    # labelled them, `<namespace>/<name>` — labelled by it or already so. Empty
    # on a run recorded before the label, and for a host with no Agent.
    agents_marked: list[str] = Field(default_factory=list)
    reservation_expires_at: str | None = None
    # The run's own install lock was given back once remove-server-from-mce completed
    # with nothing left on the MCE and no PXE cleanup failure, so the server can
    # be installed again at once. False otherwise (a PXE failure, a release
    # server-scan refused, an old run kept in the inventory — `skipped` says
    # which) and on runs
    # recorded before the release: the hold then runs to `reservation_expires_at`.
    lock_released: bool = False
    # The server was left in the MCE's inventory, and remove-server-from-mce
    # never started (remove_server* stay None): every run started since
    # 2026-11-19, and one recorded before 2026-11-02 with keep_inventory.
    kept_in_inventory: bool = False
    remove_server_workflow_id: str | None = None
    remove_server: RemoveServerFromMceResult | None = None


# --- update-nodepool, scale-up-nodepool, scale-down-nodepool -----------------------------


class ScaleDownPolicy(str, Enum):
    """How a scale-down picks a NodePool's leaving servers.

    The request's `scale_down_policy`, else the NodePool's own
    `redbull.io/scale-down-policy`. Neither means no policy: the run marks
    nothing, and CAPI's MachineSet picks at random. Under every policy a
    Machine with no Node, then a Node that is NotReady or cordoned, goes first.
    """

    FEWEST_PODS = "fewest-pods"  # the least for the drain to move
    LEAST_REQUESTED = "least-requested"  # the lowest share of CPU / memory its pods request
    LEAST_UTILIZED = "least-utilized"  # the lowest live CPU / memory use (metrics.k8s.io)


class UpdateNodePoolInput(BaseModel):
    """Input to UpdateNodePoolWorkflow: how many workers one NodePool of a hosted cluster runs.

    `cluster` is the day1 cluster file's name without `.yaml` (also its Argo
    CD Application), as upgrade-cluster takes it. `nodepool` is the NodePool,
    `replicas` its own, set exactly as asked whatever its siblings hold (the
    operator, 2026-11-08); 0 is allowed.

    `infra_env_kind` is HISTORY: until 2026-11-18 a run could name a kind
    instead — `replicas` the TOTAL over the cluster's NodePools of it, spread
    so none are more than one apart — and a run recorded so still runs that
    way. The API takes `nodepool` only and refuses the kind (the operator:
    "no need infraenv kind"); both stay optional HERE because the first runs
    were recorded before `nodepool` existed.

    Only a SCALE-DOWN reads the last two (the operator, 2026-11-18); a run
    that scales up, or changes nothing, ignores them and says so in its
    result. At most one of them (the API refuses both):

      * `scale_down_policy` — picks the servers that leave, ahead of the
        NodePool's own `redbull.io/scale-down-policy`;
      * `server_names` — the servers that leave, exactly as many as the
        replicas removed, each a Machine of the NodePool; they are marked
        and only then is the change pushed.
    """

    mce_cluster: str = Field(min_length=1)
    cluster: str = Field(min_length=1)
    replicas: int = Field(ge=0)
    infra_env_kind: str | None = None
    nodepool: str | None = None
    scale_down_policy: ScaleDownPolicy | None = None
    server_names: list[str] | None = None


class UpdateNodePoolRunArgs(BaseModel):
    """The workflow's single argument (see AddServerToMceRunArgs for why a wrapper)."""

    input: UpdateNodePoolInput


class NodePoolProgress(BaseModel):
    """Returned by the `progress` query of all three NodePool workflows.

    `direction` (`up`, `down`, `none`) once the parent has planned;
    `child_workflow_id` while its scale-up / scale-down child runs.
    """

    phase: str
    direction: str | None = None
    child_workflow_id: str | None = None


class NodePoolReplicasChange(BaseModel):
    """One NodePool of the run: its replicas before and after, as planned.

    `scale_down_policy` is what a scale-down picks its servers by (None:
    none): the request's on the NodePool that shrinks, else the NodePool's
    own `redbull.io/scale-down-policy` as written.
    """

    name: str
    infra_env: str
    before: int
    after: int
    scale_down_policy: str | None = None


class NodePoolScalePlan(BaseModel):
    """What update-nodepool hands its child: the file, the HostedCluster, every NodePool of the kind.

    `expected_blob` is the day1 file's git blob the parent read: the commit is
    compare-and-set on it. `hosted_cluster` / `hosted_cluster_namespace` are
    the HostedCluster as day1 renders it (`openshift-<clusterName>` in
    `hcp-<clusterName>`), its NodePools in that namespace.

    `server_names` only on a scale-down whose request named its servers: the
    one shrinking NodePool loses exactly those, whatever its policy. Empty on
    every plan recorded before 2026-11-18.
    """

    mce_cluster: str
    cluster: str
    infra_env_kind: str | None = None  # None when the run names one NodePool
    path: str
    expected_blob: str
    hosted_cluster: str
    hosted_cluster_namespace: str
    nodepools: list[NodePoolReplicasChange]
    server_names: list[str] = Field(default_factory=list)


class ScaleUpNodePoolRunArgs(BaseModel):
    """The workflow's single argument (see AddServerToMceRunArgs for why a wrapper)."""

    input: NodePoolScalePlan


class ScaleDownNodePoolRunArgs(BaseModel):
    """The workflow's single argument (see AddServerToMceRunArgs for why a wrapper)."""

    input: NodePoolScalePlan


class NodePoolLiveReplicas(BaseModel):
    """One NodePool on the MCE as read back after the sync: `spec.replicas` and `status.replicas`."""

    name: str
    replicas: int | None = None
    ready_replicas: int | None = None


class ScaleDownChoice(BaseModel):
    """One server a scale-down chose to leave, and what put it first.

    `reason` is the policy's reading, e.g. `no Node`, `NotReady`,
    `3 workload pods`, `requested 41%`, `used 12%`. A server the request named
    has `policy` `named` and `server` set.
    """

    nodepool: str
    machine: str
    node: str | None = None
    policy: str
    reason: str
    server: str | None = None


class NodePoolScaleResult(BaseModel):
    """What a scale-up-nodepool or scale-down-nodepool child did.

    `committed` False: day1 already held the replicas (a re-run), and
    `revision` is then main's HEAD. `chosen` and `deleting` only on a
    scale-down that marked servers — named in the request, or picked by a
    policy: the servers it marked, and the marked Machines it saw deleting.
    """

    revision: str
    committed: bool
    nodepools: list[NodePoolLiveReplicas] = Field(default_factory=list)
    chosen: list[ScaleDownChoice] = Field(default_factory=list)
    deleting: list[str] = Field(default_factory=list)


class UpdateNodePoolResult(BaseModel):
    """What update-nodepool did: the NodePool before and after, and its child's own result.

    `direction` is `up`, `down` or `none` (the replicas were already the
    request: nothing written, no child). `scale` is the child's result, on
    `child_workflow_id`. Exactly one of `infra_env_kind` / `nodepool` is set,
    as in the request (the kind on a run recorded before 2026-11-18 only);
    `nodepools` is then the one NodePool, or that kind's. `ignored` names a
    `scale_down_policy` / `server_names` the request sent that a run which
    did not scale down had no use for.
    """

    mce_cluster: str
    cluster: str
    infra_env_kind: str | None = None
    nodepool: str | None = None
    day1_path: str
    hosted_cluster: str
    hosted_cluster_namespace: str
    direction: str
    total_before: int
    total_after: int
    nodepools: list[NodePoolReplicasChange] = Field(default_factory=list)
    child_workflow_id: str | None = None
    scale: NodePoolScaleResult | None = None
    ignored: list[str] = Field(default_factory=list)


# --- scale-down-nodepool: choosing and marking the servers that leave --------------------


class ScaleDownNodePoolRef(BaseModel):
    """One NodePool a scale-down shrinks (`name` in the HostedCluster's namespace).

    `policy` None: the request named the servers, so nothing is ranked and the
    hosted cluster is not read for this NodePool (a limb from before
    2026-11-18 cannot decode None, and its read is retried until the new one
    polls).
    """

    name: str = Field(min_length=1)
    policy: ScaleDownPolicy | None = None


class ScaleDownCandidatesRequest(BaseModel):
    """read_scale_down_candidates: the Machines of these NodePools, with what each policy ranks by.

    The HostedCluster by its namespace and name, as day1 renders it; the limb
    derives its control-plane namespace (HyperShift's rule) and reports it.
    `with_servers`: also say which server each Machine is (its Agent's
    BareMetalHost), for a scale-down whose request named its servers.
    """

    hosted_cluster_namespace: str = Field(min_length=1)
    hosted_cluster: str = Field(min_length=1)
    nodepools: list[ScaleDownNodePoolRef]
    with_servers: bool = False


class ScaleDownMachine(BaseModel):
    """One Machine of a NodePool, as a scale-down candidate. Data only: the brain decides.

    `delete_mark` is its `cluster.x-k8s.io/delete-machine` annotation's value
    (None: unmarked). `node` is its `status.nodeRef`; `node_found` whether the
    hosted cluster has that Node. `workload_pods` counts the Pods a drain
    would move that are still running (not DaemonSet, not mirror, not
    finished). `requested_permille` / `used_permille` are the larger of CPU
    and memory, requested by its Pods / used now, per thousand of the Node's
    allocatable — `used_permille` only for a `least-utilized` NodePool.

    `server` (only when the request asked `with_servers`) is the server the
    Machine is, lowercased: its Agent's BareMetalHost
    (`agent-install.openshift.io/bmh`), else the Agent's hostname, else its
    Node's name — add-server-to-mce names all three after the server. None
    when none can be read. The limb always sends the key; a worker from
    before 2026-11-18 does not, and the brain refuses to guess.
    """

    nodepool: str
    namespace: str
    name: str
    created: str | None = None
    deleting: bool = False
    delete_mark: str | None = None
    # CAPI's own isMachineHealthy (no nodeRef, a failure, NodeHealthy or
    # HealthCheckSucceeded False): what CAPI ranks a Machine by, besides the mark.
    capi_healthy: bool = True
    # The MachineSet that owns it. Two in one NodePool = a rollout in progress.
    machine_set: str | None = None
    node: str | None = None
    node_found: bool = False
    ready: bool = False
    unschedulable: bool = False
    workload_pods: int = 0
    requested_permille: int | None = None
    used_permille: int | None = None
    server: str | None = None


class ScaleDownCandidates(BaseModel):
    """The HostedCluster's control-plane namespace (where its Machines live), and every candidate."""

    hcp_namespace: str
    machines: list[ScaleDownMachine] = Field(default_factory=list)


class MachineMarkRequest(BaseModel):
    """mark / unmark: these Machines in the control-plane namespace, with this run's mark value."""

    namespace: str = Field(min_length=1)
    machines: list[str]
    mark: str = Field(min_length=1)


class MachineMarks(BaseModel):
    """What one mark / unmark call did: `changed` it wrote, `unchanged` were already so (or gone, on unmark)."""

    changed: list[str] = Field(default_factory=list)
    unchanged: list[str] = Field(default_factory=list)


class MarkedMachinesWatchRequest(BaseModel):
    """watch_marked_machines: until every marked Machine is deleting or gone, or the deadline.

    `nodepools` (in `hosted_cluster_namespace`) are the NodePools whose other
    Machines must NOT start deleting; the Machines are in `hcp_namespace`.
    """

    hcp_namespace: str = Field(min_length=1)
    hosted_cluster_namespace: str = Field(min_length=1)
    nodepools: list[str]
    marked: list[str]
    deadline_minutes: int = Field(ge=1)


class MarkedMachinesOutcome(str, Enum):
    DONE = "done"
    WRONG_MACHINE = "wrong-machine"  # an UNMARKED Machine of those NodePools is deleting
    DEADLINE = "deadline"


class MarkedMachinesWatch(BaseModel):
    """watch_marked_machines' answer: `deleting` marked Machines deleting or gone, `pending` not yet."""

    result: MarkedMachinesOutcome
    deleting: list[str] = Field(default_factory=list)
    pending: list[str] = Field(default_factory=list)
    unexpected: list[str] = Field(default_factory=list)
