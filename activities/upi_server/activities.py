"""UPI-server activities — the worker INSIDE one UPI cluster (`upi-server-worker`). Thin.

Polls `upi_server_activity_queue(UPI_CLUSTER)`, acts on its own cluster's API as its
own ServiceAccount (node_api.py, and `oc` for node_image.py), drives BMCs over
Redfish (redfish_media.py) with this worker's per-vendor credentials, and asks
server-scan for the server through server-lifecycle's own client
(activities/server_lifecycle/server_scan.py, plain parameters — reused, not copied).

boot-from-iso's UCS path lives in ucs_kvm/, one technology per module, plain
parameters: ucs_central.py (UCS Central, Cisco's ucscsdk in a thread),
ucsm_xml.py (a domain's UCS Manager XML API), kvm_browser.py (the DevTools
protocol to the Chromium sidecar), iso_prep.py (the ISO linked from the
volume, its EFI image FAT16), boot_watch.py (what the bytes read say, pure) and
kvm_session.py (one session from map to unmap). No password and no KVM token
is ever logged or returned.

Budgets, under the workflow's timeouts (workflow_domains/upi_lifecycle/add_server_to_upi.py):
  * build_node_iso: `oc adm node-image create`, heartbeating every 20 s, killed at 30 min;
  * boot_from_virtual_media: a dozen Redfish calls, 30 s each at most;
  * await_node_joined: one heartbeating activity polling every 15 s, its clock
    (started_at) and the CSRs it approved in the heartbeat details;
  * prepare_ucs_iso / boot_ucs_iso_over_kvm: heartbeating; the session holds until
    boot-from-iso cancels it (its release), and the worker's 10 s heartbeat
    throttle (worker_init.py) delivers that cancel within seconds.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from temporalio import activity

from activities.server_lifecycle import server_scan
from activities.upi_server import node_api, node_image, nodes_config, redfish_media
from activities.upi_server.ucs_kvm import iso_prep, kvm_session
from activities.upi_server.ucs_kvm.boot_watch import BootWatchRules
from shared.exceptions import (
    BmcCredentialsMissingError,
    NodeImageBuildError,
    NodeJoinTimeoutError,
    ServerNotAvailableError,
    UpiNodeApiError,
)
from shared.models.server_lifecycle import (
    AcquiredServer,
    AllocateServerRequest,
    ReleaseServerRequest,
    ReserveServerRequest,
)
from shared.models.upi_lifecycle import (
    AllocateUpiServerRequest,
    FinishUpiNodeRequest,
    FinishedUpiNode,
    IsoPrepRequest,
    NodeIso,
    NodeIsoRequest,
    NodeJoinRequest,
    NodeJoined,
    PreparedIso,
    UcsKvmBootOutcome,
    UcsKvmBootRequest,
    UcsKvmTarget,
    UcsServiceProfileRef,
    UpiNode,
    UpiNodeInspectRequest,
    UpiNodeState,
    UpiServerLockRequest,
    VirtualMediaBoot,
    VirtualMediaBootRequest,
    VirtualMediaEjectRequest,
)
from shared.settings.upi_server import UpiServerActivitySettings

_settings = UpiServerActivitySettings()

LOCK_HOLDER = "add-server-to-upi"
OC_BIN = "oc"
_JOIN_POLL_SECONDS = 15


def _store() -> Path:
    return Path(_settings.iso_dir)


def _bmc_credentials(server: AcquiredServer) -> tuple[str, str]:
    vendor = (server.bmc_vendor or "").upper()
    username = getattr(_settings, f"{vendor.lower()}_bmc_username", "") if vendor else ""
    password = getattr(_settings, f"{vendor.lower()}_bmc_password", "") if vendor else ""
    if not username or not password:
        raise BmcCredentialsMissingError(
            f"no BMC credentials for vendor {vendor or 'unknown'} on this worker "
            f"({vendor or '<VENDOR>'}_BMC_USERNAME / _PASSWORD in Secret upi-server-credentials)"
        )
    return username, password


def _require_ucs() -> None:
    """A Cisco server boots over its KVM only where this worker holds the UCS keys."""
    missing = _settings.ucs_missing()
    if missing:
        raise BmcCredentialsMissingError(
            f"this worker cannot boot a UCS server over its KVM: {', '.join(missing)} not set (the chart's "
            "`ucs` values and Secret upi-server-credentials)"
        )


def _local_iso(iso_url: str) -> str | None:
    """The file behind `iso_url` when it is one this worker serves (ISO_BASE_URL/<name>), else None."""
    base = _settings.iso_base_url.rstrip("/") + "/"
    name = iso_url[len(base):] if iso_url.startswith(base) else ""
    if not name or "/" in name or name.startswith("."):
        return None
    path = _store() / name
    return str(path) if path.is_file() else None


def _heartbeat(details: dict[str, Any]) -> None:
    activity.heartbeat(details)


def _bmc_url(server: AcquiredServer) -> str:
    return redfish_media.base_url(server.bmc.scheme, server.bmc.host, server.bmc.port)


def _node_view(node: dict, hostname: str) -> UpiNode:
    return UpiNode(name=hostname, internal_ip=node_api.node_ip(node), ready=node_api.node_ready(node),
                   roles=node_api.node_roles(node))


async def _reserve(server: AcquiredServer, *, cluster: str, workflow_id: str, ttl_seconds: int) -> None:
    """Take or extend the lock: the same holder and workflow id is an extension."""
    await server_scan.reserve_server(
        _settings.server_scan_url,
        _settings.server_scan_api_token,
        ReserveServerRequest(server_id=server.id, server_name=server.name, holder=LOCK_HOLDER,
                             workflow_id=workflow_id, mce_cluster=cluster, ttl_seconds=ttl_seconds),
    )


async def _own_locked_server(request: AllocateUpiServerRequest) -> AcquiredServer | None:
    """The named server when what hides it is this workflow id's OWN lock, extended; else None.

    server-scan hides a locked server from its own holder too: an earlier run of
    the same server that failed, or an allocation whose answer was lost, would
    refuse the re-run until the lock's TTL (add-server-to-mce's
    _named_server_refused recovers the same way). A cluster's claim, two
    contested claims or maintenance stay a refusal. No second live check: the
    allocation that took this lock made one.
    """
    record = await server_scan.install_candidate_by_name(
        _settings.server_scan_url, _settings.server_scan_api_token, request.server_name or "")
    lock, claim = record.lock, record.membership
    if record.server is None or not lock.live or (lock.holder, lock.workflow_id) != (LOCK_HOLDER, request.workflow_id):
        return None
    if claim.lifecycle_state not in (None, "AVAILABLE") or claim.contested_with or claim.maintenance:
        return None
    await _reserve(record.server, cluster=request.cluster, workflow_id=request.workflow_id,
                   ttl_seconds=request.ttl_seconds)
    return record.server


@activity.defn
async def allocate_upi_server(request: AllocateUpiServerRequest) -> AcquiredServer:
    try:
        server = await server_scan.allocate_available_server(
            _settings.server_scan_url,
            _settings.server_scan_api_token,
            AllocateServerRequest(
                name=request.server_name or None,
                pattern=None if request.server_name else request.pattern,
                zone=None if request.server_name else request.zone,
                holder=LOCK_HOLDER,
                workflow_id=request.workflow_id,
                mce_cluster=request.cluster,
                ttl_seconds=request.ttl_seconds,
            ),
        )
    except ServerNotAvailableError:
        own = await _own_locked_server(request) if request.server_name else None
        if own is None:
            raise
        activity.logger.info("%s was already locked by %s: taken over", own.name, request.workflow_id)
        return own
    activity.logger.info("allocated %s (%s, BMC %s %s) for %s", server.name, server.id, server.bmc_vendor,
                         server.bmc.host, request.cluster)
    return server


@activity.defn
async def extend_upi_server_lock(request: UpiServerLockRequest) -> None:
    await _reserve(request.server, cluster=request.cluster, workflow_id=request.workflow_id,
                   ttl_seconds=request.ttl_seconds)
    activity.logger.info("extended the lock on %s for %d s", request.server.name, request.ttl_seconds)


@activity.defn
async def release_upi_server(request: UpiServerLockRequest) -> None:
    await server_scan.release_server(
        _settings.server_scan_url,
        _settings.server_scan_api_token,
        ReleaseServerRequest(server_id=request.server.id, server_name=request.server.name, holder=LOCK_HOLDER,
                             workflow_id=request.workflow_id),
    )
    activity.logger.info("released the lock on %s", request.server.name)


@activity.defn
async def inspect_upi_node(request: UpiNodeInspectRequest) -> UpiNodeState:
    node = await node_api.get_node(request.hostname)
    return UpiNodeState(exists=node is not None, ready=node_api.node_ready(node))


_BUILD_SLOTS: asyncio.Semaphore | None = None
_SLOT_HEARTBEAT_SECONDS = 20


def _build_slots() -> asyncio.Semaphore:
    """The worker's ISO build slots, NODE_IMAGE_MAX_PARALLEL_BUILDS of them (made on first use)."""
    global _BUILD_SLOTS
    if _BUILD_SLOTS is None:
        _BUILD_SLOTS = asyncio.Semaphore(_settings.node_image_max_parallel_builds)
    return _BUILD_SLOTS


async def _heartbeat_until(awaitable: Any, note: str) -> Any:
    """Await `awaitable`, heartbeating meanwhile (a cancel still reaches the activity)."""

    async def beat() -> None:
        while True:
            await asyncio.sleep(_SLOT_HEARTBEAT_SECONDS)
            activity.heartbeat(note)

    beater = asyncio.create_task(beat())
    try:
        return await awaitable
    finally:
        beater.cancel()


@activity.defn
async def build_node_iso(request: NodeIsoRequest) -> NodeIso:
    if not request.root_device:
        # Required on the request since 2026-12-27, with no default: only a run
        # started before then reaches here without one.
        raise NodeImageBuildError(
            f"no install disk for {request.hostname}: add-server-to-upi needs `root_device` "
            "(there is no default); start the run again with it"
        )
    text = nodes_config.render(nodes_config.nodes_config(
        hostname=request.hostname,
        root_device=request.root_device,
        members=request.members,
        bond_mode=request.bond_mode,
        vlan_id=request.vlan_id,
    ))
    sha = nodes_config.config_hash(text)
    store = _store()
    iso = node_image.existing(store, request.hostname, sha)
    built = iso is None
    if iso is None:
        # NODE_IMAGE_MAX_PARALLEL_BUILDS at a time: every `oc` shares this
        # container's memory. A pool draw of N servers queues the rest here,
        # heartbeating; their boots and joins stay parallel.
        slots = _build_slots()
        await _heartbeat_until(slots.acquire(), f"{request.hostname}: waiting for a build slot")
        try:
            activity.logger.info("building the node-image ISO for %s (vlan %d, %s)", request.hostname,
                                 request.vlan_id, request.bond_mode)
            iso = await node_image.build(
                oc_bin=OC_BIN, store=store, hostname=request.hostname, config_text=text, config_sha256=sha,
                registry_config=_settings.node_image_registry_config, insecure=_settings.node_image_insecure,
                heartbeat=lambda: activity.heartbeat(request.hostname),
            )
        finally:
            slots.release()
    name = node_image.iso_name(request.hostname)
    return NodeIso(url=f"{_settings.iso_base_url.rstrip('/')}/{name}", config_sha256=sha,
                   size_bytes=iso.stat().st_size, built=built)


@activity.defn
async def boot_from_virtual_media(request: VirtualMediaBootRequest) -> VirtualMediaBoot:
    username, password = _bmc_credentials(request.server)
    system_path, media_path, reset_type = await redfish_media.insert_and_boot(
        url=_bmc_url(request.server), username=username, password=password,
        system_hint=request.server.bmc.path, iso_url=request.iso_url,
    )
    activity.logger.info("%s: %s inserted at %s, one-time boot to CD, %s", request.server.name, request.iso_url,
                         media_path, reset_type)
    return VirtualMediaBoot(system_path=system_path, media_path=media_path, reset_type=reset_type)


@activity.defn
async def eject_virtual_media(request: VirtualMediaEjectRequest) -> bool:
    username, password = _bmc_credentials(request.server)
    ejected = await redfish_media.eject(url=_bmc_url(request.server), username=username, password=password,
                                        system_hint=request.server.bmc.path)
    activity.logger.info("%s: virtual media %s", request.server.name, "ejected" if ejected else "already empty")
    return ejected


@activity.defn
async def await_node_joined(request: NodeJoinRequest) -> NodeJoined:
    hostname = request.hostname
    details = activity.info().heartbeat_details
    started_at = datetime.fromisoformat(details[0]) if details else datetime.now(UTC)
    approved: list[str] = list(details[1]) if details and len(details) > 1 else []
    last = "no Node yet"
    while True:
        try:
            for csr in await node_api.list_csrs():
                if node_api.is_pending(csr) and node_api.csr_is_for_host(csr, hostname):
                    await node_api.approve_csr(csr, hostname)
                    approved.append(csr["metadata"]["name"])
                    activity.logger.info("approved CSR %s for %s", csr["metadata"]["name"], hostname)
            node = await node_api.get_node(hostname)
            if node_api.node_ready(node):
                waited = int((datetime.now(UTC) - started_at).total_seconds())
                return NodeJoined(node=_node_view(node, hostname), csrs_approved=approved, waited_seconds=waited)
            last = "a Node, not Ready yet" if node else "no Node yet"
        except UpiNodeApiError as err:
            last = str(err)
        if (datetime.now(UTC) - started_at).total_seconds() > request.timeout_seconds:
            raise NodeJoinTimeoutError(
                f"{hostname} did not become a Ready Node within {request.timeout_seconds // 60} min: {last[:300]}; "
                f"CSRs approved: {', '.join(approved) or 'none'}. Look at the server's console (it boots the "
                "node-image ISO, writes the disk and reboots into the cluster)"
            )
        activity.heartbeat(started_at.isoformat(), approved[-50:])
        await asyncio.sleep(_JOIN_POLL_SECONDS)


@activity.defn
async def finish_upi_node(request: FinishUpiNodeRequest) -> FinishedUpiNode:
    notes: list[str] = []
    labelled = True
    if request.node_labels:
        labels = await node_api.label_node(request.hostname, request.node_labels)
        wrong = {k: v for k, v in request.node_labels.items() if labels.get(k) != v}
        if wrong:
            raise UpiNodeApiError(f"Node {request.hostname}'s labels did not read back: {sorted(wrong)}")
    try:
        removed = node_image.remove(_store(), request.hostname)
    except OSError as err:
        removed = False
        notes.append(f"ISO not removed: {err.strerror}")
    activity.logger.info("finished %s: labels %s, ISO removed %s", request.hostname,
                         sorted(request.node_labels), removed)
    return FinishedUpiNode(labelled=labelled, iso_removed=removed, notes=notes)


# --- boot-from-iso's UCS path: a UCS-managed CISCO server, over its KVM ---------------


@activity.defn
async def resolve_ucs_kvm_target(ref: UcsServiceProfileRef) -> UcsKvmTarget:
    """The service profile's server as the KVM needs it."""
    _require_ucs()
    target = await kvm_session.resolve_target(
        ucsc_host=_settings.ucsc_host,
        ucsc_username=_settings.ucsc_username,
        ucsc_password=_settings.ucsc_password,
        ucsm_username=_settings.ucsm_username,
        ucsm_password=_settings.ucsm_password,
        service_profile=ref.service_profile,
    )
    activity.logger.info(
        "%s is %s on %s (serial %s), KVM at %s",
        target.service_profile, target.server_dn, target.ucsm_host, target.serial, target.kvm_ip,
    )
    return target


@activity.defn
async def prepare_ucs_iso(request: IsoPrepRequest) -> PreparedIso:
    """The ISO in the KVM's folder of the volume, its EFI image FAT16: linked when it is ours."""
    local = _local_iso(request.iso_url)
    prepared = await iso_prep.prepare(
        iso_url=request.iso_url,
        iso_dir=_settings.kvm_iso_dir,
        cache_scope=request.cache_scope,
        cache_gb=_settings.kvm_iso_cache_gb,
        min_free_gb=_settings.kvm_iso_min_free_gb,
        heartbeat=_heartbeat,
        local_source=local,
    )
    activity.logger.info(
        "ISO %s ready at %s (%d bytes, %s, EFI %s%s)",
        request.iso_url, prepared.path, prepared.size, "linked from the volume" if local else "downloaded",
        prepared.efi_fat, ", rebuilt as FAT16" if prepared.remastered else "",
    )
    return prepared


@activity.defn
async def boot_ucs_iso_over_kvm(request: UcsKvmBootRequest) -> UcsKvmBootOutcome:
    """One KVM session: map the ISO, hard power cycle, hold until cancelled or expired."""
    _require_ucs()
    details = list(activity.info().heartbeat_details or [])
    previous = details[0] if details and isinstance(details[0], dict) else None
    outcome = await kvm_session.boot_and_hold(
        target=request.target,
        iso_path=request.iso.path,
        iso_size=request.iso.size,
        hold_seconds=request.hold_seconds,
        auto_eject=request.auto_eject,
        endpoints=kvm_session.KvmEndpoints(
            cdp_url=_settings.kvm_browser_cdp_url,
            fi_web_host=_settings.kvm_fi_web_host,
            kvm_port=_settings.kvm_port,
            ucsm_username=_settings.ucsm_username,
            ucsm_password=_settings.ucsm_password,
        ),
        rules=BootWatchRules(
            post_window_seconds=_settings.kvm_boot_post_window_minutes * 60,
            min_bytes=_settings.kvm_boot_min_bytes,
            idle_seconds=_settings.kvm_boot_idle_minutes * 60,
            fullstream_quiet_seconds=_settings.kvm_boot_fullstream_quiet_minutes * 60,
        ),
        heartbeat=_heartbeat,
        previous=previous,
        log=activity.logger.info,
        cancel_is_eject=lambda: not activity.is_worker_shutdown(),
    )
    activity.logger.info(
        "%s: KVM session ended (%s), %d ISO bytes read, boot %s",
        request.target.service_profile, outcome.ended, outcome.bytes_read, outcome.boot_state,
    )
    return outcome
