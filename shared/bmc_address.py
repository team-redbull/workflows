"""BMC address and secret naming — pure string logic, no I/O.

Lives in the contract layer because both sides need it: the activity puts the
address on the BareMetalHost, and the workflow reports it in the run result.
Pure functions only, so a workflow can import it through the sandbox.

The address is BUILT FROM WHAT SERVER-SCAN REPORTED, not from a per-vendor
template. bmhgen took only an IP from the vendor manager and reconstructed
`redfish-virtualmedia://{ip}/redfish/v1/Systems/1` (or an iDRAC/IPMI variant)
around it, discarding any real port or path. server-scan already parsed the
address it collected into scheme/host/port/path, so only the DRIVER has to be
decided here — everything else is carried through.

That distinction is what lets a BMC behind an OpenShift Route work: it has a
DNS host, a non-default port and a path per machine, all of which a fixed
template would throw away. Nothing here validates the host as an IPv4 address
for the same reason.
"""

from __future__ import annotations

import re

from shared.exceptions import InvalidServerNameError
from shared.models.server_lifecycle import BmcEndpoint

# BMC driver per server-scan's `bmc_vendor` vocabulary. Cisco splits by how the
# server is managed, not by who made it: a UCS-managed blade is driven over
# IPMI while an Intersight-managed one exposes Redfish on its CIMC — which is
# exactly why server-scan reports INTERSIGHT as a fourth value beside CISCO
# rather than collapsing both into its own `cisco` vendor.
#
# STANDALONE is not server-scan's: it reports `bmc_vendor: null` for a machine
# its standalone Redfish collector read (a manufacturer it does not model), and
# leaves the driver to the caller. The server-lifecycle limb names it STANDALONE
# (server_scan.py) and it is driven over IPMI like a UCS blade, so it PXE-boots
# too — decided with the operator 2026-12-07. Its BMC credentials are its OWN,
# one pair per server, not a vendor's (activities/server_lifecycle/bmc_credentials.py).
_DRIVER_BY_VENDOR = {
    "HP": "redfish-virtualmedia",
    "DELL": "idrac-virtualmedia",
    "INTERSIGHT": "redfish-virtualmedia",
    "CISCO": "ipmi",
    # A VirtualMachine on a KV cluster, driven through that cluster's
    # kubevirt-redfish. Not a server-scan vendor: add-server-to-mce names it
    # itself for the VM its create-vm child made (kubevirt_bmc_endpoint).
    "KUBEVIRT": "redfish-virtualmedia",
    "STANDALONE": "ipmi",
}

# The vendors whose collected BMC port is not an IPMI port. server-scan reads a
# STANDALONE machine over Redfish, so the port it parsed (8443 behind a proxy,
# say) is the HTTPS one; IPMI over LAN is always UDP 623 there.
_REDFISH_PORT_ONLY = frozenset({"STANDALONE"})

# The vendor add-server-to-mce installs a create-vm VM under.
KUBEVIRT_BMC_VENDOR = "KUBEVIRT"
# kubevirt-redfish runs `systemIdConvention: legacy` (the operator, 2026-11-05,
# confirmed 2026-11-25): a VM's Redfish system id IS its name.
_KUBEVIRT_SYSTEMS_PATH = "/redfish/v1/Systems/"
# The one placeholder of KUBEVIRT_BMC_HOST_TEMPLATE: the KV cluster's name as
# its day1 file spells it (`ocp4-prod-kv-five-az1-a`).
KUBEVIRT_HOST_PLACEHOLDER = "{kv_cluster}"

# Where a vendor's Redfish system lives, when the BMC did not tell us. Used
# only as a fallback: a path server-scan actually collected always wins.
_DEFAULT_PATH_BY_VENDOR = {
    "HP": "/redfish/v1/Systems/1",
    "DELL": "/redfish/v1/Systems/System.Embedded.1",
    "INTERSIGHT": "/redfish/v1/Systems/1",
}

_DEFAULT_IPMI_PORT = 623


# The vendor vocabulary this module can drive, as ONE definition. add-server-to-mce
# gates on it before writing anything, because server-scan reports
# `bmc_vendor: null` for a machine it names no driver for (a KubeVirt VM; a
# STANDALONE one from a limb predating STANDALONE) and guessing a driver would
# be silently wrong. Exported so that adding a vendor to the
# driver map above does not also require adding it to a second list in the
# workflow, where forgetting it would reject a vendor this module can drive and
# the disagreement would be invisible until a run failed.
BMC_VENDORS = frozenset(_DRIVER_BY_VENDOR)


def boots_from_network(bmc_vendor: str) -> bool:
    """Whether this vendor's driver has no virtual media, so the host PXE-boots.

    Read off the driver map rather than a second vendor list, so a vendor moved
    to another driver changes both at once. Today that is IPMI — a UCS-managed
    Cisco blade, a STANDALONE machine — for which Ironic can only power the host on and set it to
    boot from the network; the site's PXE VM serves it the InfraEnv's iPXE
    script, by MAC.

    Raises:
        KeyError: the vendor has no driver mapping (see build_bmc_address).
    """
    return _DRIVER_BY_VENDOR[bmc_vendor.upper()] == "ipmi"


def build_bmc_address(bmc_vendor: str, bmc: BmcEndpoint) -> str:
    """The Ironic BMC address for a BareMetalHost's `spec.bmc.address`.

    Args:
        bmc_vendor: server-scan's `bmc_vendor` — HP, DELL, CISCO or INTERSIGHT —
            or STANDALONE, the limb's name for what server-scan leaves null.
        bmc: the BMC endpoint as server-scan parsed it.

    Returns:
        A driver URL, e.g. `redfish-virtualmedia://10.0.0.5/redfish/v1/Systems/1`
        or `ipmi://10.0.0.5:623`, preserving whatever host, port and path the
        collector actually observed — except a STANDALONE machine's port, which
        is its Redfish one (_REDFISH_PORT_ONLY), so IPMI's 623 is used.

    Raises:
        KeyError: the vendor has no driver mapping. Callers classify this as
            UnknownBmcVendorError rather than guessing a driver.
    """
    driver = _DRIVER_BY_VENDOR[bmc_vendor.upper()]
    # Stripped first: an IPv6 literal must be bracketed in a URL authority, but
    # server-scan may already have bracketed it, and `[[fd00::5]]` is not an
    # address Ironic can parse.
    bare_host = bmc.host.strip("[]")
    host = f"[{bare_host}]" if ":" in bare_host else bare_host

    if driver == "ipmi":
        # IPMI carries no path, and the port is part of the address that
        # Ironic expects to see spelled out.
        port = None if bmc_vendor.upper() in _REDFISH_PORT_ONLY else bmc.port
        return f"{driver}://{host}:{port or _DEFAULT_IPMI_PORT}"

    authority = f"{host}:{bmc.port}" if bmc.port else host
    path = bmc.path or _DEFAULT_PATH_BY_VENDOR.get(bmc_vendor.upper(), "")
    return f"{driver}://{authority}{path}"


_HOST_WITH_PORT = re.compile(r"^(?P<host>[A-Za-z0-9.-]+)(?::(?P<port>[0-9]{1,5}))?$")


def kubevirt_bmc_host_template_problem(template: str) -> str | None:
    """Why `template` cannot be a KV cluster's kubevirt-redfish host; None when it can.

    The template is `host[:port]` — no scheme, no path — naming `{kv_cluster}`
    exactly once and no other brace: the kubevirt-redfish Route's host is a
    fixed pattern in which only the KV cluster's name changes (the operator,
    2026-11-25). One rule, applied by the worker's settings at start and again
    by whoever fills it.
    """
    if not template:
        return "it is empty"
    if template.count(KUBEVIRT_HOST_PLACEHOLDER) != 1:
        return f"it must name {KUBEVIRT_HOST_PLACEHOLDER} exactly once"
    filled = template.replace(KUBEVIRT_HOST_PLACEHOLDER, "kv")
    if "{" in filled or "}" in filled:
        return f"it must name {KUBEVIRT_HOST_PLACEHOLDER} and nothing else in braces"
    if _HOST_WITH_PORT.fullmatch(filled) is None:
        return (
            "it must be a host, optionally with a port (`kubevirt-redfish-kubevirt-redfish."
            f"apps.{KUBEVIRT_HOST_PLACEHOLDER}.example.com`): no scheme, no path"
        )
    return None


def kubevirt_bmc_endpoint(template: str, kv_cluster: str, vm_name: str) -> BmcEndpoint:
    """Where a VM's Redfish BMC is: its KV cluster's kubevirt-redfish, system `<vm name>`.

    `template` is the worker's KUBEVIRT_BMC_HOST_TEMPLATE, already judged by
    kubevirt_bmc_host_template_problem. Filled with `str.replace`, never
    `.format`: this runs in workflow code, where a stray brace must not raise.
    """
    authority = template.replace(KUBEVIRT_HOST_PLACEHOLDER, kv_cluster)
    host, _, port = authority.partition(":")
    return BmcEndpoint(
        scheme="https",
        host=host,
        host_is_ip=False,
        port=int(port) if port.isdigit() else None,
        path=f"{_KUBEVIRT_SYSTEMS_PATH}{vm_name}",
    )


_RFC1123_NAME = re.compile(r"[a-z0-9]([-a-z0-9.]*[a-z0-9])?")
_MAX_NAME_LENGTH = 253


def is_k8s_resource_name(server_name: str) -> bool:
    """Whether k8s_resource_name can turn this name into a Kubernetes name.

    The same rule as below, as a PREDICATE, because the two callers need
    different things from it. An activity wants the converted name and an
    exception when there is none. The WORKFLOW wants to skip an unusable
    candidate and try the next one, and cannot use the raising form to decide:
    a bare InvalidServerNameError raised in workflow code fails the workflow
    TASK, which retries forever and leaves the run hanging RUNNING instead of
    failing.
    """
    lowered = server_name.lower()
    return bool(_RFC1123_NAME.fullmatch(lowered)) and len(lowered) <= _MAX_NAME_LENGTH


def k8s_resource_name(server_name: str) -> str:
    """One server-scan name as a Kubernetes object name.

    Lowercased, because server-scan names carry an uppercase vendor serial
    (`ocp-hp-gen11-nyc-64c-128gb-HP0001592`) and Kubernetes rejects any
    uppercase letter in a resource name outright — a 422 the API server raises
    identically on every attempt.

    bmhgen never needed this: its names came from a BareMetalHostGenerator CR,
    where a human had already written something Kubernetes accepts. Taking the
    name from the vendor's inventory instead is what introduced the gap. The
    transform is the identity for any name bmhgen could have been given, so
    resources it created are still converged on rather than duplicated.

    Only case is corrected. A name that is still not a valid RFC 1123 subdomain
    (an underscore, a leading dash) is a naming-convention problem for a human,
    not something to paper over by rewriting characters and installing the
    server under a name nobody can correlate back to the inventory.
    """
    if not is_k8s_resource_name(server_name):
        raise InvalidServerNameError(
            f"server-scan name {server_name!r} cannot be a Kubernetes resource "
            "name even lowercased: it must be alphanumerics, '-' or '.', start "
            f"and end alphanumeric, and be at most {_MAX_NAME_LENGTH} characters"
        )
    return server_name.lower()


def bmc_secret_name(server_name: str) -> str:
    """The server's own name, lowercased — the Secret the BareMetalHost references.

    Named like the BareMetalHost and the NMStateConfig of the server, whatever its
    vendor (the operator, 2026-12-28; the Secret is a different kind, so the three
    never collide). Until then it was bmhgen's `{vendor}-cred-{server}`
    (legacy_bmc_secret_name), which a host installed before keeps: every removal
    reads the host's own `credentialsName`, never rebuilds it.
    """
    return k8s_resource_name(server_name)


def legacy_bmc_secret_name(bmc_vendor: str, server_name: str) -> str:
    """`{vendor}-cred-{server}` — bmhgen's name, written until 2026-12-28.

    Never created any more. Read where an install meets what an earlier run of it
    made (create_bmc_secret, baremetal_host_differences), until no cluster holds
    one (`oc get secret -A | grep -- -cred-`).
    """
    return f"{bmc_vendor.lower()}-cred-{k8s_resource_name(server_name)}"


def is_legacy_bmc_secret_name(existing: str | None, server_name: str) -> bool:
    """Whether `existing` is the legacy Secret name of this server, under any vendor.

    A BareMetalHost does not carry its vendor, and a conflict check has none to
    rebuild the name with, so every vendor the legacy scheme could have used is tried.
    """
    return bool(existing) and any(
        existing == legacy_bmc_secret_name(vendor, server_name) for vendor in sorted(BMC_VENDORS)
    )


def nmstate_config_name(server_name: str) -> str:
    """The server's own name — what an NMStateConfig is CREATED under.

    Since 2026-11-25 (the operator): one name for a server's BareMetalHost and
    its NMStateConfig, bare metal and VM alike. Before, it was
    `nmstate-config-{server}` (legacy_nmstate_config_name), and hosts installed
    then keep that object: nothing renames it, so every read and delete looks
    under BOTH names.
    """
    return k8s_resource_name(server_name)


def legacy_nmstate_config_name(server_name: str) -> str:
    """`nmstate-config-{server}` — bmhgen's name, written until 2026-11-25.

    Never created any more. Read and deleted wherever nmstate_config_name is,
    until no cluster holds one (`oc get nmstateconfig -A`).
    """
    return f"nmstate-config-{k8s_resource_name(server_name)}"


def nmstate_config_names(server_name: str) -> tuple[str, str]:
    """Both names a server's NMStateConfig may be under: the current one first."""
    return nmstate_config_name(server_name), legacy_nmstate_config_name(server_name)
