"""allocate-pflex-segment's rules — pure, so the workflow can apply them in the sandbox.

What the workflow decides from the Segments Manager's answers, and no limb
does: which layer 3 type a cluster's kind holds, how a /24 is written in
nncp-pf's values (its first three octets — the chart appends each node's own
fourth), what a PowerFlex array must look like, and whether the allocation
read back is the one that was handed out.

Nothing here raises: a rule that does not hold answers None or a list of
reasons, and the workflow turns that into its own classified failure. A plain
exception in workflow code would fail the workflow TASK, which retries for
ever (CLAUDE.md §5). Stdlib only, no I/O, no clock.
"""

from __future__ import annotations

from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from shared.day2_paths import KIND_HOSTED, KIND_MCE, POWERFLEX_VENDOR
    from shared.models.segment_lifecycle import (
        Layer2Allocation,
        Layer2AllocationLookup,
        Layer2Array,
        Layer2Segment,
        NncpSegment,
        SegmentType,
    )

# A PowerFlex array exposes four networks (the Segments Manager's vendor
# profile), and nncp-pf configures exactly those four VLANs.
POWERFLEX_NETWORKS = 4

_TYPE_OF_KIND = {KIND_HOSTED: SegmentType.HC, KIND_MCE: SegmentType.MCE}


def segment_type_of(kind: str) -> SegmentType | None:
    """The layer 3 type a cluster of this kind holds: HC for a hosted cluster, MCE for an MCE."""
    return _TYPE_OF_KIND.get(kind)


def three_octets(cidr: str) -> str | None:
    """`10.1.2.0/24` -> `10.1.2`; None for anything that is not an IPv4 /24 written at its network address.

    Parsed by hand on purpose: the answer must be the same on every replay, and
    only this one shape is ever written."""
    if not isinstance(cidr, str):
        return None
    address, slash, prefix = cidr.partition("/")
    if slash != "/" or prefix != "24":
        return None
    octets = address.split(".")
    if len(octets) != 4:
        return None
    for octet in octets:
        if not octet.isascii() or not octet.isdigit() or len(octet) > 3 or int(octet) > 255:
            return None
        if len(octet) > 1 and octet.startswith("0"):
            return None
    if octets[3] != "0":
        return None
    return ".".join(octets[:3])


def array_problems(array: Layer2Array, site: str) -> list[str]:
    """Why this array cannot serve a PowerFlex cluster of `site`; empty when it can."""
    problems = []
    if array.vendor != POWERFLEX_VENDOR:
        problems.append(f"it is a {array.vendor!r} array, not {POWERFLEX_VENDOR}")
    if array.site != site:
        problems.append(f"it is at site {array.site!r}, the cluster's csi folder is under site {site!r}")
    if len(array.networks) != POWERFLEX_NETWORKS:
        problems.append(f"it has {len(array.networks)} networks, a {POWERFLEX_VENDOR} array has {POWERFLEX_NETWORKS}")
    return problems


def _pairs(segments: list[Layer2Segment]) -> list[tuple[int, str]]:
    return [(segment.vlan_id, segment.segment) for segment in segments]


def allocation_problems(
    allocation: Layer2Allocation, array: Layer2Array, lookup: Layer2AllocationLookup
) -> list[str]:
    """Every way the allocation read back differs from the one handed out; empty when it verifies.

    Required, all of it: the Segments Manager lists the cluster on exactly ONE
    array of the vendor, the one asked for; with the segments the allocation
    returned; one per network of the array, on that network's VLAN, in the
    array's order; each an IPv4 /24."""
    problems = []
    listed = [found.storage_name for found in lookup.allocations]
    if len(listed) != 1:
        problems.append(
            f"the cluster is listed on {len(listed)} {array.vendor} arrays "
            f"({', '.join(sorted(listed)) or 'none'}), expected exactly one"
        )
    elif listed[0] != array.storage_name:
        problems.append(f"the cluster is listed on array {listed[0]!r}, not {array.storage_name!r}")
    elif _pairs(lookup.allocations[0].segments) != _pairs(allocation.segments):
        problems.append(
            f"the segments read back {_pairs(lookup.allocations[0].segments)} are not the ones "
            f"allocated {_pairs(allocation.segments)}"
        )
    if allocation.storage_name != array.storage_name:
        problems.append(f"the allocation is on array {allocation.storage_name!r}, not {array.storage_name!r}")
    vlans = [segment.vlan_id for segment in allocation.segments]
    array_vlans = [network.vlan_id for network in array.networks]
    if vlans != array_vlans:
        problems.append(f"the allocated VLANs {vlans} are not the array's {array_vlans}, one per network in its order")
    not_24 = [segment.segment for segment in allocation.segments if three_octets(segment.segment) is None]
    if not_24:
        problems.append(f"{', '.join(not_24)} is not an IPv4 /24")
    return problems


def nncp_segments(segments: list[Layer2Segment]) -> list[NncpSegment] | None:
    """The allocation as nncp-pf's values record it: `id` the VLAN, `ip` the /24's first
    three octets, in the order given. None when one of them is not an IPv4 /24."""
    written = []
    for segment in segments:
        ip = three_octets(segment.segment)
        if ip is None:
            return None
        written.append(NncpSegment(id=segment.vlan_id, ip=ip))
    return written
