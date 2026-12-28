"""UpiServerActivitySettings — the upi-server activity worker only (one deployment INSIDE each UPI cluster).

One settings module per worker (shared/settings/__init__.py says why): this file
is loaded by the images that read it and by no other.
"""

from __future__ import annotations

from urllib.parse import urlsplit

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})


class UpiServerActivitySettings(BaseSettings):
    """Config for the upi-server worker of ONE UPI cluster.

    Keep aligned with deploy/charts/upi-server-worker (ConfigMap
    `upi-server-config`, Secret `upi-server-credentials`).
    """

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # --- which cluster this worker serves -------------------------------------
    # EXACTLY the name create-upi-cluster was given: the queue is
    # `upi-server-activity-<UPI_CLUSTER>`, built the same way on the hub.
    upi_cluster: str

    # --- server-scan (ADMIN token: the allocation locks the server) -------------
    server_scan_url: str
    server_scan_api_token: str

    # --- BMC credentials, per vendor (Redfish virtual media) -------------------
    hp_bmc_username: str = ""
    hp_bmc_password: str = ""
    dell_bmc_username: str = ""
    dell_bmc_password: str = ""
    intersight_bmc_username: str = ""
    intersight_bmc_password: str = ""

    # --- the ISOs ---------------------------------------------------------------
    # Where the worker writes them (the chart mounts a volume, shared with the
    # nginx sidecar that serves it) and the URL the BMCs fetch them from (the
    # chart's Route or NodePort in front of that sidecar), without a trailing `/`.
    iso_dir: str = "/isos"
    iso_base_url: str
    # `oc adm node-image create`: an optional registry auth file (the runbook's
    # `--registry-config`) and `--insecure` for a mirror with its own CA.
    node_image_registry_config: str = ""
    node_image_insecure: bool = False
    # How many `oc adm node-image create` run at once in this worker: each shares
    # the container's memory, so a pool draw of many servers queues its builds.
    node_image_max_parallel_builds: int = 3
    # The MTU of the node's NICs, bond0 and bond0.<vlan>, from the installer's first
    # packet on. The switch ports, and a UCS server's vNICs, must carry it.
    node_image_mtu: int = 9000

    # --- boot-from-iso's UCS path: a UCS-managed CISCO server (IPMI, no Redfish) ---
    # OPTIONAL as a whole: a cluster with no Cisco servers sets none of it, and a
    # Cisco server's boot then fails BmcCredentialsMissingError naming these keys.
    # UCS Central (the host only; the SDK speaks HTTPS) finds the service profile:
    # its account reads service profiles and compute systems, nothing is written.
    ucsc_host: str = ""
    ucsc_username: str = ""
    ucsc_password: str = ""
    # ONE UCS Manager account for every domain (Central-managed domains share it):
    # it mints KVM compute tokens and hard-resets a rack unit.
    ucsm_username: str = ""
    ucsm_password: str = ""
    # The Chrome DevTools endpoint of the chart's Chromium SIDECAR. Loopback only:
    # the protocol has no authentication, and whoever reaches it drives a browser
    # that holds KVM sessions to production servers.
    kvm_browser_cdp_url: str = "http://127.0.0.1:9222"
    # The host serving Cisco's kvm.html. Empty = the domain's UCS Manager address,
    # right whenever the FI's management IP serves the UI.
    kvm_fi_web_host: str = ""
    # The CIMC's out-of-band KVM service port.
    kvm_port: int = 2068
    # The KVM's copies of the ISOs (linked from iso_dir, their EFI image rebuilt as
    # FAT16 when it is FAT12): a folder of the ISO volume, which the browser
    # mounts AT THE SAME PATH (the page is handed the file by path). Copies no
    # session touched for an hour are evicted to stay under the cap and keep the
    # floor free; the node-image ISOs beside them are never touched.
    kvm_iso_dir: str = "/isos/ucs-kvm"
    kvm_iso_cache_gb: int = 20
    kvm_iso_min_free_gb: int = 5
    # The boot watch. After the power cycle the server must read the virtual DVD
    # within this many minutes (POST of a large-memory C-series takes about five),
    # or the run fails IsoNotReadError: its boot order skipped the vDVD. Under
    # 1 MiB and then kvm_boot_idle_minutes quiet is the firmware's probe: the same.
    kvm_boot_post_window_minutes: int = 15
    # "Stopped reading": at least this many bytes (or half a small ISO) and this
    # many quiet minutes — or the whole ISO, then this many. Reported in every
    # heartbeat; add-server-to-upi ends the session itself, at Node Ready.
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

    @field_validator("node_image_max_parallel_builds")
    @classmethod
    def _at_least_one_build(cls, builds: int) -> int:
        if builds < 1:
            raise ValueError("node_image_max_parallel_builds must be at least 1")
        return builds

    @field_validator("node_image_mtu")
    @classmethod
    def _ethernet_mtu(cls, mtu: int) -> int:
        if not 1500 <= mtu <= 9216:
            raise ValueError(f"node_image_mtu must be 1500 to 9216, got {mtu}")
        return mtu

    @field_validator("kvm_boot_post_window_minutes", "kvm_boot_idle_minutes", "kvm_boot_fullstream_quiet_minutes")
    @classmethod
    def _positive_minutes(cls, minutes: int) -> int:
        if minutes < 1:
            raise ValueError("the boot watch's minutes must be at least 1")
        return minutes

    def ucs_missing(self) -> list[str]:
        """The UCS keys left empty: none means a Cisco server can boot over its KVM."""
        keys = ("ucsc_host", "ucsc_username", "ucsc_password", "ucsm_username", "ucsm_password")
        return [key.upper() for key in keys if not getattr(self, key)]
