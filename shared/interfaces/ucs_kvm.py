"""ucs-kvm activity signatures — the limb that boots a UCS server from an ISO over its KVM.

Implemented in activities/ucs_kvm/activities.py and registered on
UCS_KVM_ACTIVITY_QUEUE by the `ucs-kvm-worker` deployment: ONE for the estate,
on the hub, holding the UCS Central and UCS Manager accounts and running a
headless Chromium as a sidecar. A limb of its own because nothing else holds
those accounts or that browser (CLAUDE.md §2); the models are the
upi-lifecycle domain's (boot-from-iso, add-server-to-upi's boot step, is its caller).

WHY A BROWSER. A UCS-managed rack server has no Redfish, and the UEFI of the
C220 M5 lists the KVM's virtual DVD as a boot option only when Cisco's own KVM
page owns the virtual-media session — a byte-identical client of the protocol
maps the ISO and a RUNNING OS reads it, but the firmware does not offer it
(found live by the tool this limb was ported from, 2026-12-20). So the page
runs in a real browser and does the mapping and the streaming; discovery,
preparation, the power cycle and the boot watch are this limb's.

THE ISO IS MAPPED EXACTLY AS LONG AS THE BOOT ACTIVITY RUNS. The KVM session
lives in a browser tab this worker opened, so it ends with the activity — on
the run's eject (a cancel), on `hold_seconds`, or with the worker. Nothing is
changed in UCS: no policy, no service profile, no boot order.
"""

from __future__ import annotations

from temporalio import activity

from shared.models.upi_lifecycle import (
    IsoPrepRequest,
    PreparedIso,
    UcsKvmBootOutcome,
    UcsKvmBootRequest,
    UcsKvmTarget,
    UcsServiceProfileRef,
)


@activity.defn
async def resolve_ucs_kvm_target(ref: UcsServiceProfileRef) -> UcsKvmTarget:
    """The service profile's server as the KVM needs it. Observe-only.

    UCS Central: exactly one service-profile INSTANCE of that name, bound to a
    rack unit, and its domain's UCS Manager address. That UCS Manager: the
    profile's pooled out-of-band address (`vnicIpV4PooledAddr`, the KVM IP
    pool) and the rack unit's serial and model. Raises UcsServiceProfileError
    (which of those is missing) and UcsAuthError — deterministic; an
    unreachable Central or UCS Manager is the retryable UcsError.
    """
    ...


@activity.defn
async def prepare_ucs_iso(request: IsoPrepRequest) -> PreparedIso:
    """Download the ISO onto the shared volume and make its EFI image FAT16.

    Cached by the URL and the server's validators (ETag, Last-Modified,
    length) — or by `cache_scope` when it sends none — so a retry or a second
    boot of the same ISO downloads nothing. The C220 M5's UEFI refuses a FAT12
    El Torito EFI image, so one is rebuilt as FAT16 of the same size and
    spliced in place; every other byte of the ISO is kept. Heartbeats while it
    works. Raises IsoRejectedError (4xx, not a bootable ISO, an EFI image too
    small for FAT16) — deterministic; IsoDownloadError and IsoCacheFullError
    are retried.
    """
    ...


@activity.defn
async def boot_ucs_iso_over_kvm(request: UcsKvmBootRequest) -> UcsKvmBootOutcome:
    """One KVM session: map the ISO as the virtual DVD, hard power cycle, hold.

    Opens Cisco's HTML5 KVM page in the headless browser with compute tokens
    minted for the rack unit, activates virtual media and maps the prepared
    ISO as the CD/DVD, HARD-resets the server (escalating to off/on when the
    reset is ignored), then HOLDS the session, heartbeating the ISO bytes the
    server read and the boot watch's reading, until the run cancels it (its
    eject), `hold_seconds` pass, or — with `auto_eject` — the server stopped
    reading. Then unmaps, closes the tab and returns how it ended.

    A retry after the power cycle (its heartbeat says so) does not map again:
    the stream was cut mid-boot, KvmSessionLostError. Raises IsoNotReadError
    (nothing read within the POST window), KvmSessionLostError,
    UcsRequestRejectedError and UcsAuthError — deterministic; KvmBrowserError
    and UcsError before the power cycle are retried.
    """
    ...
