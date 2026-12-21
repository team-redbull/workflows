"""UcsKvmActivitySettings — the ucs-kvm activity worker only.

One settings module per worker (shared/settings/__init__.py says why): this file
is loaded by the image that reads it and by no other.
"""

from __future__ import annotations

from urllib.parse import urlsplit

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})


class UcsKvmActivitySettings(BaseSettings):
    """Config for the ucs-kvm activity worker only.

    Keep aligned with redbull-platform's gitops/charts/ucs-kvm-worker/ (its
    ucs-kvm-config ConfigMap and ucs-kvm-credentials Secret). The usernames and
    passwords belong in that Secret.
    """

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # --- UCS Central: where a service profile is found ---------------------
    # The host only (the SDK speaks HTTPS to it). The account needs read
    # access to service profiles and compute systems — nothing is written to
    # Central by this flow.
    ucsc_host: str
    ucsc_username: str
    ucsc_password: str

    # --- UCS Manager of each domain: tokens, the KVM address, the power ----
    # ONE account for every domain (Central-managed domains share it). It must
    # be allowed to mint KVM compute tokens and to hard-reset a rack unit.
    ucsm_username: str
    ucsm_password: str

    # --- the headless browser ----------------------------------------------
    # Chrome DevTools endpoint of the Chromium SIDECAR in this pod. It must be
    # loopback: the protocol has no authentication, and whoever reaches it
    # drives a browser that holds KVM sessions to production servers.
    kvm_browser_cdp_url: str = "http://127.0.0.1:9222"
    # The host serving Cisco's kvm.html. Empty = the domain's UCS Manager
    # address, which is right whenever the FI's management IP serves the UI.
    kvm_fi_web_host: str = ""
    # The CIMC's out-of-band KVM service port.
    kvm_port: int = 2068

    # --- the ISO volume ----------------------------------------------------
    # Shared with the browser sidecar AT THE SAME PATH: the page is handed the
    # file by path, and the path is resolved on the browser's filesystem.
    iso_dir: str = "/data/iso"
    # Evict ISOs no session touched for an hour until the volume holds at most
    # this much, and keep this much free.
    iso_cache_gb: int = 20
    iso_min_free_gb: int = 5

    # --- the boot watch (what the ISO bytes the server read mean) -----------
    # After the power cycle the server must read the virtual DVD within this
    # many minutes (POST of a large-memory C-series takes about five), or the
    # run fails IsoNotReadError: its boot order skipped the vDVD.
    kvm_boot_post_window_minutes: int = 15
    # The server has "stopped reading" the ISO after at least this many bytes
    # (or half the ISO, for a small one) and this many quiet minutes — or,
    # once it read the whole ISO, this many. Reported in every heartbeat; it
    # ends the session only for a run started with auto_eject.
    kvm_boot_min_bytes: int = 100 * 1024 * 1024
    kvm_boot_idle_minutes: int = 12
    kvm_boot_fullstream_quiet_minutes: int = 5

    @field_validator("kvm_browser_cdp_url")
    @classmethod
    def _require_loopback_cdp(cls, url: str) -> str:
        """The DevTools protocol has no authentication: a sidecar on loopback only."""
        parts = urlsplit(url)
        if parts.scheme not in ("http", "ws") or (parts.hostname or "") not in _LOOPBACK_HOSTS:
            raise ValueError(
                f"kvm_browser_cdp_url must be http://127.0.0.1:<port> (got {url!r}): the browser's "
                "debugging protocol has no authentication, so it runs as a sidecar on loopback only"
            )
        return url.rstrip("/")

    @field_validator("kvm_boot_post_window_minutes", "kvm_boot_idle_minutes", "kvm_boot_fullstream_quiet_minutes")
    @classmethod
    def _positive_minutes(cls, minutes: int) -> int:
        if minutes < 1:
            raise ValueError("the boot watch's minutes must be at least 1")
        return minutes
