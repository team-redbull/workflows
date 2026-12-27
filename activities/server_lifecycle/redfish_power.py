"""Power a Dell server's host ON through its iDRAC's Redfish API — async httpx.

Plain parameters, no settings, no Temporal (CLAUDE.md §1). remove-server-from-mce
ends with it: metal3 powers a host off when it lets the BareMetalHost go, and an
iDRAC whose host stays off does not learn the host-side hardware (NICs, ports,
link state), which is what Collect System Inventory on Restart gathers during POST.
A server left off therefore reads incomplete in server-scan and shows its switch
port down.

The sequence: read `PowerState`; when it is Off, POST `ComputerSystem.Reset`
`{"ResetType": "On"}`; read `PowerState` back. Idempotent — On already is success,
`changed=False` — so a retry after a lost answer converges. The call returns once
the iDRAC reports On: POST and the inventory collection that follows are the
iDRAC's, not waited for (the operator, 2026-12-27).

TLS is not verified: iDRACs serve self-signed certificates (every limb's rule here).
One AsyncClient per call (AC001), its timeout below the activity's (AC002).

CLASSIFICATION: 401/403 -> RedfishAuthError (permanent — an iDRAC9 locks an address
out after repeated failures); anything else — 5xx, a timeout, a busy BMC, a state
that did not read back On — RedfishError (retried). Error text is bounded (AC007).
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

import httpx

from shared.exceptions import RedfishAuthError, RedfishError

VERIFY_TLS = False
TIMEOUT = httpx.Timeout(30.0, connect=10.0)
MAX_DETAIL_CHARS = 300
# Dell's one ComputerSystem. server-scan's collected path wins when it is a
# Systems path (system_path_for), this is the fallback.
DEFAULT_SYSTEM_PATH = "/redfish/v1/Systems/System.Embedded.1"
_SYSTEMS_PREFIX = "/redfish/v1/Systems/"
# How long the iDRAC may take to report On after the reset was accepted, and how
# often it is asked. Well under the activity's start_to_close_timeout.
_READ_BACK_ATTEMPTS = 6
_READ_BACK_INTERVAL_SECONDS = 5.0


@dataclass(frozen=True)
class PowerOn:
    """What power_on did: the state it found, whether it acted, the state it read back."""

    found: str
    changed: bool
    power_state: str


def base_url(host: str, port: int | None) -> str:
    """`https://host[:port]` — an iDRAC's Redfish is always HTTPS."""
    return f"https://{host}:{port}" if port else f"https://{host}"


def system_path_for(path: str | None) -> str:
    """server-scan's collected path when it names a Systems member, else Dell's own."""
    if path and path.startswith(_SYSTEMS_PREFIX) and len(path) > len(_SYSTEMS_PREFIX):
        return path.rstrip("/")
    return DEFAULT_SYSTEM_PATH


@dataclass(frozen=True)
class Target:
    """Where one iDRAC's ComputerSystem is: its Redfish base URL and the system path."""

    url: str
    system_path: str


# The Ironic driver a DELL server is installed under (shared/bmc_address.py). Its
# scheme names the vendor, so a BareMetalHost's address needs no vendor lookup.
_DELL_SCHEME = "idrac-virtualmedia"


def target_from_bmh_address(address: str) -> Target | str:
    """The iDRAC a BareMetalHost's `spec.bmc.address` names, or why it is not one.

    `idrac-virtualmedia://<host>[:<port>]/redfish/v1/Systems/<id>` is a DELL's, the
    host and port are the iDRAC's and the path is its system; any other scheme
    (`redfish-virtualmedia` for HP and Intersight, `ipmi`) is the reason string.
    """
    parts = urlsplit(address)
    if parts.scheme != _DELL_SCHEME:
        return f"the BareMetalHost's BMC driver is {parts.scheme or 'unknown'!r}, only {_DELL_SCHEME!r} (DELL) is powered on"
    try:
        host, port = parts.hostname, parts.port
    except ValueError:
        return "the BareMetalHost's BMC address has an invalid port"
    if not host:
        return "the BareMetalHost's BMC address names no host"
    return Target(url=base_url(host, port), system_path=system_path_for(parts.path))


def _detail(resp: httpx.Response) -> str:
    return resp.text[:MAX_DETAIL_CHARS].replace("\n", " ")


def _check(resp: httpx.Response, what: str) -> None:
    if resp.status_code < 300:
        return
    if resp.status_code in (401, 403):
        raise RedfishAuthError(f"the iDRAC refused the worker's credentials ({resp.status_code}) for {what}")
    raise RedfishError(f"the iDRAC answered {resp.status_code} to {what}: {_detail(resp)}")


async def _get_system(client: httpx.AsyncClient, system_path: str) -> dict[str, Any]:
    try:
        resp = await client.get(system_path)
    except httpx.HTTPError as err:
        raise RedfishError(f"the iDRAC could not be reached for GET {system_path}: {type(err).__name__}") from None
    _check(resp, f"GET {system_path}")
    body = resp.json()
    return body if isinstance(body, dict) else {}


async def power_on(
    *,
    url: str,
    username: str,
    password: str,
    system_path: str = DEFAULT_SYSTEM_PATH,
    read_back_interval: float = _READ_BACK_INTERVAL_SECONDS,
) -> PowerOn:
    """Power the host on; return once the iDRAC reports it On (already On is success)."""
    async with httpx.AsyncClient(
        base_url=url, auth=(username, password), verify=VERIFY_TLS, timeout=TIMEOUT,
        headers={"Accept": "application/json"},
    ) as client:
        system = await _get_system(client, system_path)
        found = str(system.get("PowerState") or "")
        if found == "On":
            return PowerOn(found=found, changed=False, power_state=found)

        reset = (
            ((system.get("Actions") or {}).get("#ComputerSystem.Reset") or {}).get("target")
            or f"{system_path}/Actions/ComputerSystem.Reset"
        )
        try:
            resp = await client.post(reset, json={"ResetType": "On"})
        except httpx.HTTPError as err:
            raise RedfishError(f"the iDRAC could not be reached for the On reset: {type(err).__name__}") from None
        _check(resp, "the On reset")

        # Verify after mutate (§6): the reset is accepted before the host moves.
        state = found
        for attempt in range(_READ_BACK_ATTEMPTS):
            state = str((await _get_system(client, system_path)).get("PowerState") or "")
            if state == "On":
                return PowerOn(found=found, changed=True, power_state=state)
            if attempt + 1 < _READ_BACK_ATTEMPTS:
                await asyncio.sleep(read_back_interval)
        raise RedfishError(f"the iDRAC accepted the On reset but reports PowerState {state!r}, not On; retrying")
