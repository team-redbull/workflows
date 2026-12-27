"""UCS Central: which server a service profile is, and which UCS Manager runs it. Read-only.

Through Cisco's `ucscsdk`, as the ucs-iso-boot tool this is ported from did
live: Central's XML API routes each class to one of several services, and the
SDK is what knows that routing. It is synchronous, so every call runs in a
thread (`asyncio.to_thread`) under a deadline, never on the worker's event
loop. Plain parameters, no settings, no Temporal (CLAUDE.md §1).

Central names a rack unit `compute/sys-<id>/rack-unit-<n>`; its domain's UCS
Manager names the same server `sys/rack-unit-<n>`. Both are returned. RACK UNITS
ONLY: the fleet has no blades (the operator, 2026-12-21), so a profile bound to
anything else is refused.
"""

from __future__ import annotations

import asyncio
import re
from dataclasses import dataclass

from shared.exceptions import UcsAuthError, UcsError, UcsServiceProfileError

# Ample for a login, two queries and a logout against a Central that answers.
DEADLINE_SECONDS = 120
# A UCS name: letters, digits and `_ . : -`, at most 32 (the router refuses
# anything else, so nothing else reaches the SDK's filter string).
SERVICE_PROFILE_NAME = re.compile(r"[A-Za-z0-9_.:-]{1,32}")
_AUTH_WORDS = ("authentication", "authorization", "login", "credentials", "password")


@dataclass(frozen=True)
class CentralProfile:
    sp_dn: str
    central_server_dn: str
    server_dn: str
    ucsm_host: str


def _classify(exc: Exception, what: str) -> Exception:
    """The SDK's error as this repo's classes: a refused login is permanent, the rest retried."""
    text = str(exc)[:300]
    if any(word in text.lower() for word in _AUTH_WORDS):
        return UcsAuthError(f"UCS Central refused the worker's account during {what}: {text}")
    return UcsError(f"UCS Central failed during {what}: {type(exc).__name__}: {text}")


def _system_dn(central_server_dn: str) -> str:
    """`compute/sys-1008/rack-unit-3` -> `compute/sys-1008`, the domain."""
    return "/".join(central_server_dn.split("/", 2)[:2])


def _domain_dn(central_server_dn: str) -> str:
    """`compute/sys-1008/rack-unit-3` -> `sys/rack-unit-3`, the same server in its UCS Manager."""
    parts = central_server_dn.split("/", 2)
    return f"sys/{parts[2]}" if central_server_dn.startswith("compute/") and len(parts) == 3 else central_server_dn


def _find(host: str, username: str, password: str, service_profile: str) -> CentralProfile:
    from ucscsdk.ucschandle import UcscHandle  # the SDK is this limb's alone

    handle = UcscHandle(host, username, password)
    try:
        if handle.login() is False:
            raise UcsAuthError(f"UCS Central {host} refused the login of {username!r}")
    except (UcsAuthError, UcsServiceProfileError):
        raise
    except Exception as exc:  # noqa: BLE001 — classified, never swallowed
        raise _classify(exc, "the login") from None
    try:
        try:
            found = handle.query_classid("LsServer", filter_str=f'(name, "{service_profile}", type="eq")')
        except Exception as exc:  # noqa: BLE001
            raise _classify(exc, "the service-profile query") from None
        # Templates are LsServer too; only an INSTANCE is a server's profile.
        instances = [sp for sp in found if "template" not in str(getattr(sp, "type", "") or "")]
        if len(instances) != 1:
            raise UcsServiceProfileError(
                f"UCS Central holds {len(instances)} service profiles named {service_profile!r}; exactly one "
                "is needed (names are matched exactly, case included)"
            )
        sp = instances[0]
        central_server_dn = str(getattr(sp, "pn_dn", "") or "")
        if not central_server_dn:
            raise UcsServiceProfileError(
                f"service profile {service_profile!r} is bound to no server (its pnDn is empty): associate it first"
            )
        if "/rack-unit-" not in central_server_dn:
            raise UcsServiceProfileError(
                f"service profile {service_profile!r} runs on {central_server_dn}, not a rack unit: only rack "
                "units boot over the KVM (the fleet has no blades)"
            )
        try:
            system = handle.query_dn(_system_dn(central_server_dn))
        except Exception as exc:  # noqa: BLE001
            raise _classify(exc, "the domain lookup") from None
        address = str(getattr(system, "address", "") or "") if system is not None else ""
        if not address:
            raise UcsServiceProfileError(f"UCS Central reports no UCS Manager address for {central_server_dn}")
        return CentralProfile(
            sp_dn=str(sp.dn),
            central_server_dn=central_server_dn,
            server_dn=_domain_dn(central_server_dn),
            ucsm_host=address,
        )
    finally:
        try:
            handle.logout()
        except Exception:  # noqa: BLE001 — a failed logout leaves a session Central times out
            pass


async def find_service_profile(host: str, username: str, password: str, service_profile: str) -> CentralProfile:
    """The service profile's server and its domain's UCS Manager."""
    if not SERVICE_PROFILE_NAME.fullmatch(service_profile):
        raise UcsServiceProfileError(f"{service_profile!r} is not a UCS service profile name")
    try:
        return await asyncio.wait_for(
            asyncio.to_thread(_find, host, username, password, service_profile), DEADLINE_SECONDS
        )
    except TimeoutError:
        raise UcsError(f"UCS Central {host} did not answer within {DEADLINE_SECONDS} s") from None
