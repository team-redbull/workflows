"""Unit tests for health_waiver: which of server-scan's refusals a request may waive.

Pure functions, no Temporal. The split they encode is the whole safety of
`max_health` and of the `allow_unhealthy` it replaced (CLAUDE.md §4): the
server's own HEALTH may be accepted on request, and nothing about who else has
the machine ever is.
"""

from __future__ import annotations

import pytest

from shared.models.server_lifecycle import (
    HEALTH_TIERS,
    AcquiredServer,
    BmcEndpoint,
    InstallCandidateRecord,
    LinkState,
    ServerInterface,
    ServerLockRecord,
    ServerMembership,
)
from workflow_domains.server_lifecycle.bond_selection import select_bond_members
from workflow_domains.server_lifecycle.health_waiver import (
    accepted_below_healthy,
    bond_link_waiver,
    health_findings,
    holds_own_lock,
    safety_refusal,
    tiers_up_to,
)

RUN = "add-server-to-mce-ocp4-mce-a_ocp-x"


def _server(*links: LinkState) -> AcquiredServer:
    return AcquiredServer(
        id="srv_x",
        name="ocp-x",
        vendor="dell",
        bmc_vendor="DELL",
        bmc=BmcEndpoint(host="10.0.0.5", host_is_ip=True),
        interfaces=[
            ServerInterface(
                name=f"NIC.Integrated.1-{i}-1",
                mac=f"aa:bb:cc:dd:ee:0{i}",
                location=f"1/{i}/1",
                link_state=link,
            )
            for i, link in enumerate(links, start=1)
        ],
        health_overall="HEALTHY",
    )


def _record(
    *,
    health: dict[str, str] | None = None,
    reachable: bool | None = True,
    lock: ServerLockRecord | None = None,
    **membership,
) -> InstallCandidateRecord:
    return InstallCandidateRecord(
        membership=ServerMembership(
            found=True,
            server_id="srv_x",
            server_name="ocp-x",
            **{"lifecycle_state": "AVAILABLE", **membership},
        ),
        server=_server(LinkState.UP, LinkState.UP),
        health=health if health is not None else {"overall": "HEALTHY", "network": "HEALTHY"},
        reachable=reachable,
        lock=lock or ServerLockRecord(),
    )


class TestSafetyIsNeverWaived:
    def test_a_clean_record_has_no_safety_reason(self):
        assert safety_refusal(_record(), RUN) is None

    def test_a_name_server_scan_does_not_know(self):
        refusal = safety_refusal(InstallCandidateRecord(), RUN)
        assert refusal is not None and "no server of that exact name" in refusal.reason

    @pytest.mark.parametrize("state", ["INSTALLED", "INSTALLED_TO_INVENTORY", "SOMETHING_NEW"])
    def test_any_claim_but_available(self, state):
        # A state server-scan adds later is a claim too, not a pass.
        refusal = safety_refusal(_record(lifecycle_state=state, mce_name="ocp4-b"), RUN)
        assert refusal is not None
        assert f"server-scan reads it {state} (MCE ocp4-b)" in refusal.reason
        assert refusal.another_runs_lock is False

    def test_a_contest(self):
        refusal = safety_refusal(_record(contested_with="hc-b"), RUN)
        assert refusal is not None and "contest" in refusal.reason

    def test_maintenance(self):
        refusal = safety_refusal(_record(maintenance=True, maintenance_reason="DIMM swap"), RUN)
        assert refusal is not None and refusal.reason.endswith(": DIMM swap")

    def test_another_runs_live_lock(self):
        lock = ServerLockRecord(
            live=True, holder="add-server-to-mce", workflow_id="other", mce_cluster="ocp4-b",
            expires_at="2026-10-31T12:00:00Z",
        )
        refusal = safety_refusal(_record(lock=lock), RUN)
        assert refusal is not None and refusal.another_runs_lock is True
        assert "'other'" in refusal.reason and "ocp4-b" in refusal.reason

    def test_its_own_live_lock_is_no_reason(self):
        own = ServerLockRecord(live=True, holder="add-server-to-mce", workflow_id=RUN)
        assert safety_refusal(_record(lock=own), RUN) is None
        assert holds_own_lock(_record(lock=own), RUN) is True

    def test_an_expired_lock_is_no_reason(self):
        stale = ServerLockRecord(live=False, holder="add-server-to-mce", workflow_id="other")
        assert safety_refusal(_record(lock=stale), RUN) is None
        assert holds_own_lock(_record(lock=stale), RUN) is False

    def test_a_claim_is_reported_before_unhealthy_health(self):
        """Health is never even looked at when a safety reason exists."""
        sick = {"overall": "CRITICAL", "network": "MAJOR"}
        assert safety_refusal(_record(health=sick, lifecycle_state="INSTALLED"), RUN) is not None


class TestHealthFindings:
    def test_a_healthy_record_has_none(self):
        assert health_findings(_record()) == []

    def test_the_tier_lists_only_categories_worse_than_healthy(self):
        record = _record(
            health={
                "overall": "MAJOR", "storage": "MAJOR", "power": "WARNING",
                "cpu": "HEALTHY", "gpu": "UNKNOWN", "network": "HEALTHY",
            }
        )
        [finding] = health_findings(record)
        assert finding.check == "server-scan-health"
        assert finding.observed == "overall MAJOR (storage=MAJOR, power=WARNING)"

    def test_a_network_category_that_is_not_healthy(self):
        record = _record(health={"overall": "HEALTHY", "network": "MAJOR"})
        assert [(f.check, f.observed) for f in health_findings(record)] == [
            ("network-health", "network MAJOR: server-scan reads fewer than two link-up NICs")
        ]

    def test_links_never_read(self):
        # UNKNOWN ranks below HEALTHY in the roll-up, so `overall` alone would
        # pass it — the network category is its own check, as in server-scan.
        record = _record(health={"overall": "HEALTHY", "network": "UNKNOWN"})
        assert [f.observed for f in health_findings(record)] == [
            "network UNKNOWN: server-scan never read its links"
        ]

    def test_no_health_at_all_is_two_findings(self):
        assert [f.check for f in health_findings(_record(health={}))] == [
            "server-scan-health",
            "network-health",
        ]

    def test_an_unreachable_bmc(self):
        assert [f.check for f in health_findings(_record(reachable=False))] == ["bmc-reachable"]

    def test_reachability_server_scan_does_not_report_is_not_a_finding(self):
        assert health_findings(_record(reachable=None)) == []


class TestMaxHealth:
    """The tier a request accepts (`max_health`), judged as server-scan's allocation judges it."""

    def test_the_tiers_are_server_scans_best_first(self):
        # Its HEALTH_ORDER (ADR-0063): the order its allocation tries them in.
        assert HEALTH_TIERS == ("HEALTHY", "WARNING", "MAJOR", "CRITICAL")

    @pytest.mark.parametrize(
        ("max_health", "allowed"),
        [
            ("HEALTHY", ("HEALTHY",)),
            ("WARNING", ("HEALTHY", "WARNING")),
            ("MAJOR", ("HEALTHY", "WARNING", "MAJOR")),
            ("CRITICAL", ("HEALTHY", "WARNING", "MAJOR", "CRITICAL")),
            ("UNKNOWN", ()),
            ("major", ()),
        ],
    )
    def test_a_tier_allows_itself_and_every_better_one(self, max_health, allowed):
        assert tiers_up_to(max_health) == allowed

    @pytest.mark.parametrize("max_health", ["WARNING", "MAJOR", "CRITICAL"])
    def test_a_tier_within_it_is_no_finding(self, max_health):
        record = _record(health={"overall": "WARNING", "power": "WARNING", "network": "HEALTHY"})
        assert health_findings(record, max_health) == []

    def test_a_tier_past_it_is_a_finding_naming_its_categories(self):
        record = _record(health={"overall": "CRITICAL", "storage": "CRITICAL", "network": "HEALTHY"})
        [finding] = health_findings(record, "MAJOR")
        assert (finding.check, finding.observed) == ("server-scan-health", "overall CRITICAL (storage=CRITICAL)")

    @pytest.mark.parametrize("max_health", HEALTH_TIERS)
    def test_the_network_and_the_bmc_count_at_every_tier(self, max_health):
        # server-scan requires the network HEALTHY whatever `max_health` says.
        record = _record(health={"overall": "HEALTHY", "network": "MAJOR"}, reachable=False)
        assert [f.check for f in health_findings(record, max_health)] == ["network-health", "bmc-reachable"]

    @pytest.mark.parametrize("max_health", HEALTH_TIERS)
    def test_a_tier_never_evaluated_is_refused_at_every_tier(self, max_health):
        record = _record(health={"overall": "UNKNOWN", "network": "HEALTHY"})
        assert [f.check for f in health_findings(record, max_health)] == ["server-scan-health"]

    def test_a_tier_worse_than_healthy_within_it_is_recorded(self):
        waiver = accepted_below_healthy({"overall": "WARNING", "power": "WARNING"}, "MAJOR")
        assert waiver is not None
        assert (waiver.check, waiver.observed) == (
            "server-scan-health",
            "overall WARNING (power=WARNING), accepted by max_health MAJOR",
        )

    @pytest.mark.parametrize(
        ("overall", "max_health"),
        [
            ("HEALTHY", "CRITICAL"),  # nothing to record
            ("MAJOR", "WARNING"),  # outside it: a refusal, never a record
            ("UNKNOWN", "CRITICAL"),  # in no tier
        ],
    )
    def test_nothing_else_is_recorded(self, overall, max_health):
        assert accepted_below_healthy({"overall": overall}, max_health) is None


class TestTheBondWaiver:
    def test_both_members_up_need_no_waiver(self):
        server = _server(LinkState.UP, LinkState.UP)
        assert bond_link_waiver(server, select_bond_members(server) or []) is None

    def test_a_member_down_is_named_with_its_link(self):
        server = _server(LinkState.UP, LinkState.DOWN)
        members = select_bond_members(server, allow_link_down=True) or []
        waiver = bond_link_waiver(server, members)
        assert waiver is not None and waiver.check == "bond-link-up"
        assert waiver.observed == (
            "1 of 2 bond members link-UP: nic1 aa:bb:cc:dd:ee:01 [1/1] UP, "
            "nic2 aa:bb:cc:dd:ee:02 [1/2] DOWN"
        )
