"""ucs-kvm activity implementations — the limb that boots a UCS server from an ISO over its KVM.

These run in the `ucs-kvm-worker` deployment: ONE for the estate, on the hub,
with a headless Chromium as a sidecar in the same pod. This module is the
@activity.defn surface and nothing else; the work lives beside it, one
technology each, taking plain parameters:

  * ucs_central.py — UCS Central (Cisco's ucscsdk, in a thread): the profile's server.
  * ucsm_xml.py    — a domain's UCS Manager XML API: KVM address, serial, tokens, power.
  * kvm_browser.py — the DevTools protocol to the sidecar: Cisco's KVM page.
  * iso_prep.py    — the ISO on the shared volume, its EFI image FAT16.
  * boot_watch.py  — what the ISO bytes the server read say (pure).
  * kvm_session.py — one session from map to unmap, and the target's resolution.

What only this module does: hold the settings (read at import, so a missing key
crash-loops the worker instead of failing a run), heartbeat, and log through
`activity.logger`. No password and no KVM token is ever logged or returned.
"""

from __future__ import annotations

from typing import Any

from temporalio import activity

from activities.ucs_kvm import iso_prep, kvm_session
from activities.ucs_kvm.boot_watch import BootWatchRules
from shared.models.server_provisioning import (
    IsoPrepRequest,
    PreparedIso,
    UcsKvmBootOutcome,
    UcsKvmBootRequest,
    UcsKvmTarget,
    UcsServiceProfileRef,
)
from shared.settings.ucs_kvm import UcsKvmActivitySettings

_settings = UcsKvmActivitySettings()


def _heartbeat(details: dict[str, Any]) -> None:
    activity.heartbeat(details)


@activity.defn
async def resolve_ucs_kvm_target(ref: UcsServiceProfileRef) -> UcsKvmTarget:
    """The service profile's server as the KVM needs it."""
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
    """Download the ISO onto the shared volume and make its EFI image FAT16."""
    prepared = await iso_prep.prepare(
        iso_url=request.iso_url,
        iso_dir=_settings.iso_dir,
        cache_scope=request.cache_scope,
        cache_gb=_settings.iso_cache_gb,
        min_free_gb=_settings.iso_min_free_gb,
        heartbeat=_heartbeat,
    )
    activity.logger.info(
        "ISO %s ready at %s (%d bytes, EFI %s%s)",
        request.iso_url, prepared.path, prepared.size, prepared.efi_fat,
        ", rebuilt as FAT16" if prepared.remastered else "",
    )
    return prepared


@activity.defn
async def boot_ucs_iso_over_kvm(request: UcsKvmBootRequest) -> UcsKvmBootOutcome:
    """One KVM session: map the ISO, hard power cycle, hold until cancelled or expired."""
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
