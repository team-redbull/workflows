"""What a UPI cluster needs in DNS and DHCP beyond bootstrap-installer's own records. Pure.

From the site profile (which API, which token), the segment and the addresses the prepare
Job recorded (NODES_KEY of the kubeconfig Secret), to the requests network_services.py sends.

  * DNS: `avi.<cluster>.<domain>`, one A record per infra node; `ingress` a CNAME to it;
    `*.apps` a CNAME to `ingress`. api and api-int are bootstrap-installer's.
  * DHCP: the scope of the node network, for the nodes that take their address by DHCP
    (add-server-to-upi). The VMs' addresses are static, so they are its exclusions.
"""

from __future__ import annotations

import ipaddress
from collections.abc import Iterable
from typing import Any

import yaml

from shared.exceptions import InstallerConfigRejectedError

IPv4 = ipaddress.IPv4Address

# The most records the DNS API takes for one name.
MAX_RECORDS = 16
# The hosted clusters' own value (day1's dhcp_values).
DEFAULT_LEASE_DAYS = 8
# What the DHCP API's PUT takes, of what its GET answers.
_SCOPE_KEYS = ("scopeName", "leaseDurationDays", "subnetMask", "startRange", "endRange", "gateway", "dnsServers",
               "dnsDomain", "nextServer", "bootFile", "description", "exclusions", "failover")


def _mapping(text: str | None) -> dict[str, Any]:
    try:
        found = yaml.safe_load(text or "")
    except yaml.YAMLError:
        return {}
    return found if isinstance(found, dict) else {}


def site_profile(sites: dict[str, str], site: str) -> dict[str, Any]:
    return _mapping(sites.get(f"{site}.yaml"))


def service(profile: dict[str, Any], name: str, *, site: str, secret_name: str, secret_keys: Iterable[str]) -> tuple[str, str]:
    """(base URL, the install Secret's key of the token) of the site's `dns` or `dhcp` API.

    The profile says `<name>_api_url` and `<name>_api_token_env`, bootstrap-installer's
    `*_env` form: DNS_API_TOKEN is the Secret's `dns-api-token`, as VSPHERE_PASSWORD is its
    `vsphere-password`. Read by the worker, never given to the Jobs."""
    url = str(profile.get(f"{name}_api_url") or "")
    if not url.startswith(("http://", "https://")):
        raise InstallerConfigRejectedError(f"site {site!r}'s profile has no {name}_api_url (http:// or https://)")
    key = str(profile.get(f"{name}_api_token_env") or f"{name}_api_token").lower().replace("_", "-")
    if key not in secret_keys:
        raise InstallerConfigRejectedError(f"the install Secret {secret_name} has no {key}, the token of {url}")
    return url, key


def recorded(nodes_text: str | None) -> dict[str, Any]:
    """What the prepare Job kept of cluster-context.yaml."""
    return _mapping(nodes_text)


def _addresses(values: Any, *, segment: str, what: str) -> list[IPv4]:
    network = ipaddress.ip_network(segment, strict=False)
    addresses = [IPv4(str(value)) for value in values or []]
    outside = [str(ip) for ip in addresses if ip not in network]
    if outside:
        raise InstallerConfigRejectedError(f"{what} {', '.join(outside)} is not in the segment {segment}")
    return addresses


def cluster_domain(cluster: str, profile: dict[str, Any], nodes: dict[str, Any], *, site: str) -> str:
    base = nodes.get("base_domain") or profile.get("base_domain")
    if not base:
        raise InstallerConfigRejectedError(f"site {site!r}'s profile has no base_domain")
    return f"{cluster}.{base}"


def ingress_records(domain: str, nodes: dict[str, Any], *, segment: str) -> dict[str, list[dict[str, Any]]]:
    """Name -> every record it must have, in the order they are made: a CNAME after its target."""
    infra = _addresses(nodes.get("infra_ips"), segment=segment, what="the infra address")
    if not 0 < len(infra) <= MAX_RECORDS:
        raise InstallerConfigRejectedError(f"{domain} has {len(infra)} infra nodes: the ingress record takes 1 to {MAX_RECORDS}")
    return {
        f"avi.{domain}": [{"type": "a", "address": str(ip)} for ip in infra],
        f"ingress.{domain}": [{"type": "cname", "alias": f"avi.{domain}"}],
        f"*.apps.{domain}": [{"type": "cname", "alias": f"ingress.{domain}"}],
    }


def _ranges(addresses: Iterable[IPv4]) -> list[dict[str, str]]:
    """The addresses as the fewest ranges."""
    found: list[list[IPv4]] = []
    for ip in sorted(set(addresses)):
        if found and int(ip) == int(found[-1][1]) + 1:
            found[-1][1] = ip
        else:
            found.append([ip, ip])
    return [{"startAddress": str(first), "endAddress": str(last)} for first, last in found]


def scope_request(
    cluster: str, domain: str, nodes: dict[str, Any], profile: dict[str, Any], *, segment: str
) -> dict[str, Any] | None:
    """The scope a new network gets. None when the prepare Job recorded no gateway (one of before 2026-12-29)."""
    if not nodes.get("gateway"):
        return None
    network = ipaddress.ip_network(segment, strict=False)
    gateway = _addresses([nodes["gateway"]], segment=segment, what="the gateway")[0]
    static = _addresses(
        [ip for key in ("infra_ips", "control_plane_ips", "compute_ips") for ip in nodes.get(key) or []]
        + ([nodes["bootstrap_ip"]] if nodes.get("bootstrap_ip") else []),
        segment=segment, what="the node address")
    servers = [str(server) for server in nodes.get("dns_servers") or []]
    if not servers:
        raise InstallerConfigRejectedError(f"{cluster} has no dns_servers, and its DHCP scope needs one")
    # Every host address but the gateway, which the API refuses at either end of the range.
    first, last = IPv4(int(network.network_address) + 1), IPv4(int(network.broadcast_address) - 1)
    first, last = first + (first == gateway), last - (last == gateway)
    kept_out = [ip for ip in (*static, gateway) if first <= ip <= last]
    name = cluster.upper()
    failover = _failover(profile.get("dhcp_failover"), name)
    return {
        "scopeName": name,
        "description": f"create-upi-cluster: the nodes of {cluster}",
        "leaseDurationDays": int(profile.get("dhcp_lease_duration_days") or DEFAULT_LEASE_DAYS),
        "subnetMask": str(network.netmask),
        "startRange": str(first),
        "endRange": str(last),
        "gateway": str(gateway),
        "dnsServers": servers,
        "dnsDomain": domain,
        "exclusions": _ranges(kept_out),
        # Left out, not null: the API calls it optional and says nothing about null.
        **({"failover": failover} if failover else {}),
    }


def _failover(configured: Any, scope_name: str) -> dict[str, Any] | None:
    """The site's `dhcp_failover` with the scope's own relationship name, as the hosted clusters' chart sends it."""
    if not configured:
        return None
    if not isinstance(configured, dict) or not configured.get("partnerServer") or \
            configured.get("mode") not in ("HotStandby", "LoadBalance"):
        raise InstallerConfigRejectedError("dhcp_failover needs a partnerServer and a mode, HotStandby or LoadBalance")
    balanced = configured["mode"] == "LoadBalance"
    return {
        "relationshipName": f"{scope_name}-failover",
        "serverRole": "Active",
        "maxClientLeadTimeMinutes": 60,  # Windows' own default; the API refuses a relationship without one
        **configured,
        "reservePercent": 0 if balanced else int(configured.get("reservePercent") or 0),
        "loadBalancePercent": int(configured.get("loadBalancePercent") or 0) if balanced else 0,
    }


def _given_out(scope: dict[str, Any], wanted: dict[str, Any]) -> list[IPv4]:
    """The addresses `wanted` keeps out that `scope` could still hand to another machine."""
    first, last = IPv4(scope["startRange"]), IPv4(scope["endRange"])
    excluded = [(IPv4(e["startAddress"]), IPv4(e["endAddress"])) for e in scope.get("exclusions") or []]
    kept_out = [IPv4(number) for e in wanted["exclusions"]
                for number in range(int(IPv4(e["startAddress"])), int(IPv4(e["endAddress"])) + 1)]
    return [ip for ip in kept_out if first <= ip <= last and not any(low <= ip <= high for low, high in excluded)]


def still_given_out(scope: dict[str, Any], wanted: dict[str, Any]) -> list[str]:
    return [str(ip) for ip in _given_out(scope, wanted)]


def with_exclusions(scope: dict[str, Any], wanted: dict[str, Any]) -> dict[str, Any]:
    """The scope as it is, plus the exclusions it lacks. A UPI segment may be shared: a scope
    that exists may be another cluster's, or made by hand, and nothing else of it is changed."""
    body = {key: scope[key] for key in _SCOPE_KEYS if scope.get(key) is not None}
    return {**body, "exclusions": [*(scope.get("exclusions") or []), *_ranges(_given_out(scope, wanted))]}


def differences(scope: dict[str, Any], wanted: dict[str, Any]) -> list[str]:
    """What a node would get from the scope that is not this cluster's, each with the value expected."""
    return [f"{key} is {scope.get(key)}, expected {wanted[key]}"
            for key in ("subnetMask", "gateway", "dnsServers") if scope.get(key) != wanted[key]]
