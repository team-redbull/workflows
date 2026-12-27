"""allocate-pflex-segment's pure rules (workflow_domains/segment_lifecycle/layer2_values.py)."""

from __future__ import annotations

import pytest

from shared.models.segment_lifecycle import (
    Layer2Allocation,
    Layer2AllocationLookup,
    Layer2Array,
    Layer2Segment,
    NncpSegment,
    SegmentType,
)
from workflow_domains.segment_lifecycle import layer2_values

NETWORKS = [Layer2Segment(vlan_id=347 + index, segment=f"10.{index + 1}.0.0/16") for index in range(4)]
SEGMENTS = [Layer2Segment(vlan_id=347 + index, segment=f"10.{index + 1}.2.0/24") for index in range(4)]
ARRAY = Layer2Array(storage_name="pflex-site1-a", vendor="PowerFlex", site="site1", networks=NETWORKS, free=250)


def _allocation(**changes) -> Layer2Allocation:
    fields = {"storage_name": "pflex-site1-a", "vendor": "PowerFlex", "site": "site1", "cluster": "prod-herzi-site1",
              "segments": SEGMENTS}
    return Layer2Allocation(**{**fields, **changes})


def _lookup(*allocations: Layer2Allocation) -> Layer2AllocationLookup:
    return Layer2AllocationLookup(allocations=list(allocations))


class TestTheLayer3Type:
    def test_a_hosted_cluster_holds_hc_and_an_mce_holds_mce(self):
        assert layer2_values.segment_type_of("hosted") is SegmentType.HC
        assert layer2_values.segment_type_of("mce") is SegmentType.MCE

    @pytest.mark.parametrize("kind", ["upi", "", "HOSTED", "hc"])
    def test_any_other_kind_is_none_never_an_exception(self, kind):
        assert layer2_values.segment_type_of(kind) is None


class TestThreeOctets:
    @pytest.mark.parametrize(
        ("cidr", "written"),
        [("111.43.2.0/24", "111.43.2"), ("10.1.2.0/24", "10.1.2"), ("0.0.0.0/24", "0.0.0"), ("255.255.255.0/24", "255.255.255")],
    )
    def test_a_slash_24_at_its_network_address(self, cidr, written):
        assert layer2_values.three_octets(cidr) == written

    @pytest.mark.parametrize(
        "cidr",
        [
            "10.1.2.0/23", "10.1.2.0/25", "10.1.0.0/16", "10.1.2.0", "10.1.2.5/24", "10.1.2/24", "10.1.2.0.0/24",
            "256.1.2.0/24", "10.01.2.0/24", "a.b.c.0/24", "10.1.2.0/24 ", " 10.1.2.0/24", "10.1.-2.0/24", "",
            "fd00::/24", "10.1.2.0/024", "١٠.1.2.0/24", None, 24,
        ],
    )
    def test_anything_else_is_none(self, cidr):
        assert layer2_values.three_octets(cidr) is None


class TestTheArray:
    def test_a_powerflex_array_of_the_site_with_four_networks_passes(self):
        assert layer2_values.array_problems(ARRAY, "site1") == []

    def test_each_reason_is_named_and_all_are_reported_together(self):
        wrong = ARRAY.model_copy(update={"vendor": "NetApp", "site": "site2", "networks": NETWORKS[:3]})
        problems = layer2_values.array_problems(wrong, "site1")
        assert len(problems) == 3
        assert "NetApp" in problems[0] and "site2" in problems[1] and "3 networks" in problems[2]

    def test_the_site_is_compared_exactly(self):
        assert layer2_values.array_problems(ARRAY, "Site1")


class TestTheReadBack:
    def test_the_allocation_read_back_as_handed_out_verifies(self):
        assert layer2_values.allocation_problems(_allocation(), ARRAY, _lookup(_allocation())) == []

    def test_listed_on_no_array(self):
        problems = layer2_values.allocation_problems(_allocation(), ARRAY, _lookup())
        assert problems == ["the cluster is listed on 0 PowerFlex arrays (none), expected exactly one"]

    def test_listed_on_two_arrays(self):
        other = _allocation(storage_name="pflex-site1-b")
        problems = layer2_values.allocation_problems(_allocation(), ARRAY, _lookup(_allocation(), other))
        assert "listed on 2 PowerFlex arrays (pflex-site1-a, pflex-site1-b)" in problems[0]

    def test_listed_on_another_array(self):
        problems = layer2_values.allocation_problems(_allocation(), ARRAY, _lookup(_allocation(storage_name="pflex-site1-b")))
        assert problems == ["the cluster is listed on array 'pflex-site1-b', not 'pflex-site1-a'"]

    def test_other_segments_read_back(self):
        moved = [Layer2Segment(vlan_id=pair.vlan_id, segment=pair.segment.replace(".2.0/", ".3.0/")) for pair in SEGMENTS]
        problems = layer2_values.allocation_problems(_allocation(), ARRAY, _lookup(_allocation(segments=moved)))
        assert len(problems) == 1 and "are not the ones allocated" in problems[0]

    def test_the_order_is_part_of_the_answer(self):
        problems = layer2_values.allocation_problems(_allocation(), ARRAY, _lookup(_allocation(segments=SEGMENTS[::-1])))
        assert problems

    def test_vlans_that_are_not_the_arrays(self):
        off = [Layer2Segment(vlan_id=900 + index, segment=pair.segment) for index, pair in enumerate(SEGMENTS)]
        allocation = _allocation(segments=off)
        problems = layer2_values.allocation_problems(allocation, ARRAY, _lookup(allocation))
        assert problems == ["the allocated VLANs [900, 901, 902, 903] are not the array's [347, 348, 349, 350], one per network in its order"]

    def test_fewer_segments_than_networks(self):
        allocation = _allocation(segments=SEGMENTS[:3])
        assert layer2_values.allocation_problems(allocation, ARRAY, _lookup(allocation))

    def test_a_segment_that_is_not_a_slash_24(self):
        wide = [SEGMENTS[0].model_copy(update={"segment": "10.1.0.0/16"}), *SEGMENTS[1:]]
        allocation = _allocation(segments=wide)
        assert layer2_values.allocation_problems(allocation, ARRAY, _lookup(allocation)) == ["10.1.0.0/16 is not an IPv4 /24"]

    def test_an_allocation_answered_for_another_array(self):
        allocation = _allocation(storage_name="pflex-site1-b")
        problems = layer2_values.allocation_problems(allocation, ARRAY, _lookup(_allocation()))
        assert "the allocation is on array 'pflex-site1-b', not 'pflex-site1-a'" in problems


class TestWhatIsWritten:
    def test_id_is_the_vlan_and_ip_the_first_three_octets_in_order(self):
        assert layer2_values.nncp_segments(SEGMENTS) == [
            NncpSegment(id=347, ip="10.1.2"), NncpSegment(id=348, ip="10.2.2"),
            NncpSegment(id=349, ip="10.3.2"), NncpSegment(id=350, ip="10.4.2"),
        ]

    def test_one_segment_that_is_not_a_slash_24_writes_nothing(self):
        assert layer2_values.nncp_segments([*SEGMENTS[:3], Layer2Segment(vlan_id=350, segment="10.4.2.0/25")]) is None
