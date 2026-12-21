"""Typed state for the server-provisioning workflows — the contract between brain and limb.

provision-dell-server takes a Dell server that has an iDRAC IP and nothing
else, and leaves it named, templated, RAID-configured and visible in server-scan.
boot-iso-ucs boots a UCS-managed server from an ISO on its KVM virtual DVD
and holds it until a person (or its parent, add-server-to-upi) ejects it. Everything crossing the workflow/activity boundary is a model from
this file.

NO PASSWORD EVER CROSSES THIS BOUNDARY. Activity inputs and results are recorded
verbatim in Temporal history and shown in the UI, so an iDRAC credential is
referred to by its POSITION in the limb's configured candidate list
(`IdracRef.credential`), and the limb looks the password up itself.

None of these models carries `extra="forbid"`: they are decoded from Temporal
history on every replay. Strictness about unknown fields belongs on the API-edge
subclass in the router (ProvisionDellServerRequest).
"""

from __future__ import annotations

from pydantic import BaseModel, Field

# Position of the TARGET root password in the limb's candidate list. Every other
# position is one of the factory passwords a server may arrive with.
TARGET_CREDENTIAL = 0

# Lifecycle Controller job states, HERE because both sides read them and must
# read them the same way: the limb decides from these whether it may reset the
# machine, and the workflow decides from them whether storage has converged. Two
# copies could drift apart on a firmware change and the run would then reset a
# machine mid-apply, or wait forever for a state the limb no longer reports.
IDRAC_JOB_SUCCESS = "Completed"
# After any of these a job never changes again.
IDRAC_TERMINAL_JOB_STATES = frozenset({IDRAC_JOB_SUCCESS, "Failed", "CompletedWithErrors", "RebootFailed"})
# A staged (OnReset) job waiting for the reset that runs it. Anything neither
# this nor terminal is ACTIVE — e.g. a PERC's Non-RAID conversion, which Dell
# runs at once as a RealTimeNoRebootConfiguration job — and no reset may happen
# until it is done.
IDRAC_AWAITING_RESET_STATE = "Scheduled"


class ProvisionDellServerInput(BaseModel):
    """One machine to provision, as the technician names it: its iDRAC address.

    `region` is resolved from the iDRAC's address prefix at the API edge, so a
    run started through the router always carries one; the workflow refuses a
    run without it rather than guessing.
    """

    idrac_ip: str
    region: str | None = None


class ProvisionDellServerRunArgs(BaseModel):
    """The ONE argument `run()` takes (CLAUDE.md §5, single-model workflow argument)."""

    input: ProvisionDellServerInput


class IdracRef(BaseModel):
    """Which iDRAC to talk to and which configured credential to talk to it with.

    `credential` is an index into the limb's candidate list —
    TARGET_CREDENTIAL (0) is the password the template enforces, the rest are
    the factory passwords in their configured order.
    """

    idrac_ip: str
    credential: int = TARGET_CREDENTIAL


class IdracProbeResult(BaseModel):
    """Outcome of trying the candidate root passwords against one iDRAC.

    Answered as DATA rather than raised, because the workflow owns what happens
    next: an unreachable iDRAC is waited on (a technician may still be cabling
    it), and a full round of rejections is waited out past the iDRAC's
    IP-blocking penalty before the next round — neither is an activity retry.
    """

    reachable: bool
    credential: int | None = None
    rejected: int = 0
    detail: str | None = None


class IdracIdentity(BaseModel):
    """What the iDRAC says the machine is. The service tag is Redfish `SKU`."""

    service_tag: str
    model: str
    manufacturer: str | None = None
    idrac_firmware: str
    bios_version: str | None = None
    power_state: str | None = None


class IdracDrive(BaseModel):
    """One physical drive behind a storage controller.

    `raid_status` is Dell's `Oem.Dell.DellPhysicalDisk.RaidStatus`: `Ready`
    (unconfigured), `NonRAID`, `Online` (member of a volume), `Foreign`, ...
    """

    odata_id: str
    raid_status: str | None = None


class IdracVolume(BaseModel):
    """One existing volume on a controller, with the drives it spans."""

    odata_id: str
    raid_type: str | None = None
    drives: list[str] = Field(default_factory=list)


class IdracController(BaseModel):
    """One storage controller as Redfish reports it (a Storage resource)."""

    odata_id: str
    id: str
    name: str
    drives: list[IdracDrive] = Field(default_factory=list)
    volumes: list[IdracVolume] = Field(default_factory=list)


class StorageLayout(BaseModel):
    """Every storage controller on the machine, unclassified.

    Deciding which controller is the BOSS and which drives to touch is POLICY,
    and lives in workflow_domains/server_provisioning/storage_plan.py — the
    limb only reports what is there.
    """

    controllers: list[IdracController] = Field(default_factory=list)


class StorageConfigRequest(BaseModel):
    """What to stage on the iDRAC before the one reboot that applies it all."""

    idrac: IdracRef
    boss_controller: str | None = None
    boss_drives: list[str] = Field(default_factory=list)
    non_raid_drives: list[str] = Field(default_factory=list)


class IdracJobsRef(BaseModel):
    """A set of iDRAC (Lifecycle Controller) job ids on one machine."""

    idrac: IdracRef
    job_ids: list[str]


class IdracJobState(BaseModel):
    """One Lifecycle Controller job, as `Managers/iDRAC.Embedded.1/Jobs/<id>` reports it."""

    job_id: str
    state: str
    # e.g. RAIDConfiguration (staged, runs on reset) or
    # RealTimeNoRebootConfiguration (a PERC applying at once).
    job_type: str | None = None
    message: str | None = None
    percent_complete: int | None = None


class IdracJobsState(BaseModel):
    jobs: list[IdracJobState]


class RebootResult(BaseModel):
    """Whether this call power-cycled the machine to run the staged jobs.

    `rebooted=False` is the idempotent answer on a retry: once the Lifecycle
    Controller has picked the jobs up they are no longer `Scheduled`, and a
    second reset then would interrupt them mid-apply.
    """

    rebooted: bool
    reset_type: str | None = None


class OmeDeviceRef(BaseModel):
    service_tag: str


class OmeDevice(BaseModel):
    """A device in OpenManage Enterprise, looked up by service tag."""

    found: bool
    device_id: int | None = None
    device_name: str | None = None


class OmeDiscoveryRequest(BaseModel):
    """Discover one iDRAC into OME with one of the configured root credentials.

    `group_name` is deterministic per run and per purpose, so a retried
    activity finds the discovery it already created instead of stacking a
    second one.
    """

    idrac: IdracRef
    group_name: str


class OmeJobRef(BaseModel):
    job_id: int


class OmeJobState(BaseModel):
    """An OME job's `LastRunStatus`. `finished` and `succeeded` are the limb's
    reading of the status id, so the workflow never interprets OME codes."""

    job_id: int
    status_id: int
    status: str
    finished: bool
    succeeded: bool


class TemplateDeployRequest(BaseModel):
    """Deploy the template for this machine's (model, iDRAC firmware) to it."""

    device_id: int
    service_tag: str
    model: str
    idrac_firmware: str


class TemplateDeployResult(BaseModel):
    """The job that deploys (or already deployed) the template.

    When the device already carries a profile from this template, `job_id` is
    that profile's own `DeploymentTaskId`, so a retry or re-run waits on the
    real deployment; None only when OME recorded no task for it.
    """

    template_name: str
    template_id: int
    job_id: int | None = None


class OmeProfileRef(BaseModel):
    device_id: int


class OmeProfile(BaseModel):
    """The server profile OME holds for a device — whose NAME server-scan reads."""

    found: bool
    profile_id: int | None = None
    profile_name: str | None = None
    template_name: str | None = None
    template_id: int | None = None
    # 0 unassigned, 1 assigned for auto-deploy, 4 deployed.
    profile_state: int | None = None
    deployment_task_id: int | None = None


class ServerNameRequest(BaseModel):
    """Everything the naming service could need to name one server.

    The service computes the name itself from what it reads in OME (cores,
    memory and disks, rounded its own way), so nothing here is a name — only
    which device, and the region the convention needs.
    """

    service_tag: str
    ome_device_id: int
    region: str
    idrac_ip: str


class ServerScanLookup(BaseModel):
    """Ask server-scan what it holds for one service tag."""

    service_tag: str


class ServerScanState(BaseModel):
    """What server-scan holds for one service tag.

    Read for ONE reason: `claimed_by` is set when any document with this serial
    is in use by a cluster (`INSTALLED ocp4-x`, `INSTALLED_TO_INVENTORY mce-y`),
    which is the one thing that makes rebooting and re-templating the machine
    unsafe. `name` only names the machine in that refusal.

    The run does not read this again at the end: being LISTED by server-scan is
    not this workflow's definition of done (see provision_dell_server.py).
    """

    name: str | None = None
    claimed_by: str | None = None


class ProvisionDellServerProgress(BaseModel):
    """The `progress` query. `waiting_on` names what a long phase is waiting for."""

    phase: str
    idrac_ip: str | None = None
    service_tag: str | None = None
    model: str | None = None
    ome_device_id: int | None = None
    template_name: str | None = None
    profile_name: str | None = None
    waiting_on: str | None = None


class ProvisionDellServerResult(BaseModel):
    idrac_ip: str
    region: str
    service_tag: str
    model: str
    idrac_firmware: str
    # Which credential first opened the iDRAC: "target" means it had already
    # been provisioned (or shipped) with the enforced password.
    initial_credential: str
    ome_device_id: int
    template_name: str
    profile_name: str
    boss_raid1_created: bool
    non_raid_drives_converted: int


# --- boot-iso-ucs: an ISO booted from a UCS server's KVM virtual DVD ----------


class EjectIsoDecision(BaseModel):
    """The argument of the `eject` Update: who ends the ISO's hold, and why.

    A person's decision (CLAUDE.md §5): only they know when the OS booted from
    the ISO stopped needing it — an installer that copied itself to disk, a
    live system running from RAM.
    """

    by: str
    reason: str | None = None


class BootIsoUcsInput(BaseModel):
    """One UCS-managed Cisco rack server to boot from an ISO.

    `service_profile` is the server as UCS names it — the profile UCS Central
    holds, bound to the rack unit or blade; server-scan names a UCS server
    after it. The ISO is downloaded by the ucs-kvm worker
    (so the URL must be reachable from the WORKER, not from the server) and
    streamed to the server through the KVM. `hold_hours` caps how long the
    KVM session may hold the ISO when nobody ejects it. `auto_eject` ends the
    session by itself once the server has stopped reading the ISO
    (`KVM_BOOT_IDLE_MINUTES` quiet after `KVM_BOOT_MIN_BYTES`) — off by
    default: a person ejects.
    """

    service_profile: str
    iso_url: str
    hold_hours: int = 4
    auto_eject: bool = False
    # The parent's workflow id when started as a child (add-server-to-upi): the
    # parent already holds the server's server-scan lock, so the run's own
    # server-scan check is skipped, and the parent ends the session with the
    # `release` signal. Never accepted from the API.
    started_by: str | None = None


class BootIsoUcsRunArgs(BaseModel):
    """The ONE argument `run()` takes (CLAUDE.md §5)."""

    input: BootIsoUcsInput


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
    reading the ISO) or `expired` (hold_seconds passed). `boot_state` is the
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


class BootIsoUcsProgress(BaseModel):
    """The `progress` query. `waiting_on` names what a long phase waits for."""

    phase: str
    service_profile: str | None = None
    server_dn: str | None = None
    ucsm_host: str | None = None
    kvm_ip: str | None = None
    serial: str | None = None
    iso_url: str | None = None
    iso_size: int | None = None
    remastered: bool | None = None
    ejected_by: str | None = None
    waiting_on: str | None = None


class BootIsoUcsResult(BaseModel):
    service_profile: str
    server_dn: str
    serial: str
    iso_url: str
    iso_size: int
    iso_sha256: str
    remastered: bool
    ended: str
    bytes_read: int | None = None
    boot_state: str | None = None
    boot_detail: str | None = None
    # UCS Manager ignored the hard reset and the server was powered off and on.
    power_cycle_escalated: bool | None = None
    ejected_by: str | None = None
    eject_reason: str | None = None
