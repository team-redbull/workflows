"""Fail-fast parsing of the limbs' settings: the DHCP scope API keys
(SegmentLifecycleActivitySettings), and DHCP_EXCLUSION_OCTET_RANGES, the
DAY1_REPO_URL scheme and the day2 sig URL template
(ClusterLifecycleActivitySettings — the day1 and DHCP-policy keys moved there
from segment-lifecycle with the cluster file, 2026-11-11).

The activity worker's config is fail-fast by design: it is instantiated at
module import, so a bad value crash-loops the pod at startup rather than
mis-rendering a DHCP scope hours into a run. These tests pin that behaviour for
the one knob that still carries structure.

(SITE_NETWORKS and the PORTS_* profiles were the other two, and had tests of
their own here. Both keys are gone with the firewall flow that read them.)
"""

from __future__ import annotations

import pytest
from pydantic import ValidationError
from pydantic_settings import SettingsError

from shared.models.segment_lifecycle import SegmentType
from shared.settings.cluster_lifecycle import ClusterLifecycleActivitySettings
from shared.settings.segment_lifecycle import SegmentLifecycleActivitySettings


class TestDay1RepoUrl:
    """The push token is injected into https URLs only. Any other scheme would
    drop it silently and every run would retry an auth failure forever, so the
    worker refuses to start instead."""

    def test_https_is_accepted(self, monkeypatch):
        monkeypatch.setenv("DAY1_REPO_URL", "https://gitlab.internal/redbull/day1.git")
        assert ClusterLifecycleActivitySettings().day1_repo_url.startswith("https://")

    @pytest.mark.parametrize(
        "url",
        [
            "http://gitlab.internal/redbull/day1.git",
            "git@gitlab.internal:redbull/day1.git",
            "ssh://git@gitlab.internal/redbull/day1.git",
        ],
    )
    def test_any_other_scheme_is_rejected_at_startup(self, monkeypatch, url):
        monkeypatch.setenv("DAY1_REPO_URL", url)
        with pytest.raises(ValidationError, match="must be an https:// URL"):
            ClusterLifecycleActivitySettings()


class TestDhcpExclusionOctetRanges:
    """The ONE DHCP policy knob, keyed by segment type — a bad edit must
    crash-loop the worker at startup, never mis-render a scope hours later.
    Every per-range rule is enforced for EVERY type in the map, not just HC:
    a type configured ahead of the code that uses it is validated now.
    (provision-cluster's limb reads it: it writes the block into the cluster file.)"""

    def test_parses_the_per_type_configmap_json_object(self, monkeypatch):
        monkeypatch.setenv(
            "DHCP_EXCLUSION_OCTET_RANGES",
            '{"HC": [[1, 10], [100, 110], [241, 254]], "PXE": [[1, 20]]}',
        )
        s = ClusterLifecycleActivitySettings()
        assert s.dhcp_exclusion_octet_ranges == {
            SegmentType.HC: [(1, 10), (100, 110), (241, 254)],
            SegmentType.PXE: [(1, 20)],
        }

    def test_empty_policy_is_rejected(self, monkeypatch):
        # Same env-not-kwarg rule as the empty topology above.
        monkeypatch.setenv("DHCP_EXCLUSION_OCTET_RANGES", "{}")
        with pytest.raises(ValidationError, match="must not be empty"):
            ClusterLifecycleActivitySettings()

    def test_a_policy_without_hc_is_rejected(self, monkeypatch):
        # HC is the only type provision-cluster allocates, so a map that omits it
        # configures nothing any run can reach.
        monkeypatch.setenv("DHCP_EXCLUSION_OCTET_RANGES", '{"PXE": [[1, 10]]}')
        with pytest.raises(ValidationError, match="must carry a policy for type 'HC'"):
            ClusterLifecycleActivitySettings()

    def test_an_unknown_type_key_is_rejected(self, monkeypatch):
        # The map is keyed by SegmentType, so a key that is not one is a typo
        # or a type this service does not know — either way, not a silent drop.
        monkeypatch.setenv(
            "DHCP_EXCLUSION_OCTET_RANGES", '{"HC": [[1, 10]], "STORAGE": [[1, 10]]}'
        )
        with pytest.raises(ValidationError):
            ClusterLifecycleActivitySettings()

    def test_a_types_empty_range_list_means_no_exclusions(self, monkeypatch):
        # A type that excludes nothing is a real configuration: its block
        # carries a network and no exclusions, and the scope distributes the
        # DHCP API's whole derived .1-.253.
        monkeypatch.setenv("DHCP_EXCLUSION_OCTET_RANGES", '{"HC": [], "PXE": []}')
        s = ClusterLifecycleActivitySettings()
        assert s.dhcp_exclusion_octet_ranges == {SegmentType.HC: [], SegmentType.PXE: []}

    @pytest.mark.parametrize("ranges", ["[[0, 10]]", "[[1, 255]]", "[[241, 300]]"])
    def test_octets_outside_the_slash_24_host_range_are_rejected(self, monkeypatch, ranges):
        monkeypatch.setenv("DHCP_EXCLUSION_OCTET_RANGES", '{"HC": %s}' % ranges)
        with pytest.raises(ValidationError, match=r"1\.\.254"):
            ClusterLifecycleActivitySettings()

    def test_inverted_pair_is_rejected(self, monkeypatch):
        monkeypatch.setenv("DHCP_EXCLUSION_OCTET_RANGES", '{"HC": [[10, 1]]}')
        with pytest.raises(ValidationError, match="inverted"):
            ClusterLifecycleActivitySettings()

    @pytest.mark.parametrize("ranges", ["[[241, 254], [1, 10]]", "[[1, 10], [5, 20]]"])
    def test_descending_or_overlapping_pairs_are_rejected(self, monkeypatch, ranges):
        monkeypatch.setenv("DHCP_EXCLUSION_OCTET_RANGES", '{"HC": %s}' % ranges)
        with pytest.raises(ValidationError, match="ascending"):
            ClusterLifecycleActivitySettings()

    @pytest.mark.parametrize("ranges", ["[[1, 254]]", "[[1, 253]]"])
    def test_excluding_every_distributable_octet_is_rejected(self, monkeypatch, ranges):
        # .1-.253 is what the DHCP API distributes, so covering all of it
        # leaves nothing to lease — whether or not .254 is named too.
        monkeypatch.setenv("DHCP_EXCLUSION_OCTET_RANGES", '{"HC": %s}' % ranges)
        with pytest.raises(ValidationError, match="nothing left to distribute"):
            ClusterLifecycleActivitySettings()

    def test_a_non_hc_types_ranges_are_validated_too(self, monkeypatch):
        monkeypatch.setenv(
            "DHCP_EXCLUSION_OCTET_RANGES", '{"HC": [[1, 10]], "PXE": [[10, 1]]}'
        )
        with pytest.raises(ValidationError, match="inverted"):
            ClusterLifecycleActivitySettings()


class TestDhcpApiKeys:
    """release-segment's DHCP scope API: both keys are required, so a chart
    that forgot either crash-loops the worker at startup instead of failing
    every release once a cluster is decommissioned."""

    @pytest.mark.parametrize("key", ["DHCP_API_URL", "DHCP_API_TOKEN"])
    def test_a_missing_key_is_rejected_at_startup(self, monkeypatch, key):
        monkeypatch.delenv(key)
        with pytest.raises(ValidationError, match=key.lower()):
            SegmentLifecycleActivitySettings()


class TestClusterUpgradeActivitySettings:
    """The per-MCE cluster-upgrade limb: its MCE, and where Argo CD keeps the hosted clusters' Applications."""

    def test_the_defaults_are_the_hcappset_s(self):
        from shared.settings.cluster_upgrade import ClusterUpgradeActivitySettings

        settings = ClusterUpgradeActivitySettings()
        assert (settings.mce_cluster, settings.argo_namespace, settings.argo_values_ref) == (
            "ocp4-mce-test", "openshift-gitops", "values")

    def test_both_argo_keys_are_read_from_the_environment(self, monkeypatch):
        from shared.settings.cluster_upgrade import ClusterUpgradeActivitySettings

        monkeypatch.setenv("ARGO_NAMESPACE", "gitops-hc")
        monkeypatch.setenv("ARGO_VALUES_REF", "day1")
        settings = ClusterUpgradeActivitySettings()
        assert (settings.argo_namespace, settings.argo_values_ref) == ("gitops-hc", "day1")

    @pytest.mark.parametrize("key, value", [
        ("ARGO_NAMESPACE", "Openshift-GitOps"), ("ARGO_NAMESPACE", ""), ("ARGO_NAMESPACE", "a" * 64),
        ("ARGO_VALUES_REF", "$values"), ("ARGO_VALUES_REF", ""),
    ])
    def test_a_value_argo_could_not_mean_is_rejected_at_startup(self, monkeypatch, key, value):
        from shared.settings.cluster_upgrade import ClusterUpgradeActivitySettings

        monkeypatch.setenv(key, value)
        with pytest.raises(ValidationError, match=key.lower()):
            ClusterUpgradeActivitySettings()


class TestVmLifecycleSettings:
    """The worker inside a KV cluster starts only with its cluster's name, MAC prefix and storage
    class (the knobs themselves: tests/test_vm_lifecycle_limb.py::TestSettings)."""

    def test_the_agents_the_day1_repo_and_the_buffer_are_no_longer_this_workers(self, monkeypatch):
        from shared.settings.vm_lifecycle import VmLifecycleActivitySettings

        # A chart still rendering the hub limb's old keys (the image ships first) changes nothing.
        for key, value in {"KV_CAPACITY_URL_TEMPLATE": "not a url", "KV_VM_API_TOKEN": "x", "KV_AGENT_CA": "/nowhere",
                           "HEADROOM_BUFFER_PERCENT": "999", "DAY1_REPO_URL": "git@x:y.git"}.items():
            monkeypatch.setenv(key, value)
        parsed = VmLifecycleActivitySettings()
        assert parsed.kv_cluster == "ocp4-prod-kv-five-az1-a"
        for gone in ("kv_capacity_url_template", "kv_vm_api_token", "kv_agent_ca", "headroom_buffer_percent", "day1_repo_url"):
            assert not hasattr(parsed, gone)

    def test_the_queue_is_built_from_the_name_exactly_as_day1_spells_it(self):
        from shared.consts import vm_lifecycle_activity_queue
        from shared.settings.vm_lifecycle import VmLifecycleActivitySettings

        assert vm_lifecycle_activity_queue(VmLifecycleActivitySettings().kv_cluster) == "vm-lifecycle-activity-ocp4-prod-kv-five-az1-a"


class TestClusterLifecycleSettings:
    """provision-cluster's limb: the day2 sig URL template and the day2 token fallback
    fail at worker start, never on the first run."""

    def _settings(self, monkeypatch, **env):
        for key, value in env.items():
            monkeypatch.setenv(key, value)
        return ClusterLifecycleActivitySettings()

    @pytest.mark.parametrize("key", ["DAY1_GIT_PROVIDER", "DAY2_SIG_PATH_TEMPLATE"])
    def test_the_removed_keys_are_ignored_not_read(self, monkeypatch, key):
        """GitLab is the only provider and a sig is always its own project: a chart
        still rendering either key (the image ships first) changes nothing."""
        s = self._settings(monkeypatch, **{key: "anything"})
        assert not hasattr(s, key.lower())
        assert s.day2_sig_repo_url("a") == "https://git.test/redbull/gitops-day2-prod/sigs/a.git"

    def test_the_sig_url_template_fills_the_sig(self, monkeypatch):
        s = self._settings(monkeypatch, DAY2_SIG_REPO_URL_TEMPLATE="https://g/redbull/gitops-day2-prod/sigs/{sig}.git/")
        assert s.day2_sig_repo_url("redbull") == "https://g/redbull/gitops-day2-prod/sigs/redbull.git"

    def test_a_url_template_without_the_sig_is_refused(self, monkeypatch):
        with pytest.raises(ValidationError, match="does not name {sig}"):
            self._settings(monkeypatch, DAY2_SIG_REPO_URL_TEMPLATE="https://g/day2.git")

    @pytest.mark.parametrize("template", ["https://g/{sgi}.git", "https://g/{}.git", "https://g/{sig}/{env}.git", "https://g/{sig.name}.git"])
    def test_a_placeholder_that_is_not_sig_is_refused(self, monkeypatch, template):
        with pytest.raises(ValidationError):
            self._settings(monkeypatch, DAY2_SIG_REPO_URL_TEMPLATE=template)

    @pytest.mark.parametrize("template", ["http://g/{sig}.git", "git@g:{sig}.git"])
    def test_the_sig_url_must_be_https(self, monkeypatch, template):
        with pytest.raises(ValidationError, match="https://"):
            self._settings(monkeypatch, DAY2_SIG_REPO_URL_TEMPLATE=template)

    def test_the_day2_sigs_are_a_json_list_and_none_unless_set(self, monkeypatch):
        """The chart's config.day2Sigs, rendered with toJson: every provisioned cluster's sigs."""
        assert self._settings(monkeypatch, DAY2_SIGS='["redbull", "data-eng"]').day2_sigs == ["redbull", "data-eng"]
        assert self._settings(monkeypatch, DAY2_SIGS="[]").day2_sigs == []
        monkeypatch.delenv("DAY2_SIGS", raising=False)
        assert self._settings(monkeypatch).day2_sigs == []  # optional: the image may ship before the chart

    @pytest.mark.parametrize(("value", "said"), [
        ('["Redbull"]', "not a sig repo name"), ('["a/b"]', "not a sig repo name"),
        ('["redbull", "redbull"]', "named twice"), ("redbull", "day2_sigs"),
    ])
    def test_a_day2_sig_that_could_not_be_a_project_fails_at_startup(self, monkeypatch, value, said):
        with pytest.raises((ValidationError, SettingsError), match=said):
            self._settings(monkeypatch, DAY2_SIGS=value)

    def test_the_placement_buffer_is_one_value_here_fifteen_percent_unless_set(self, monkeypatch):
        """create-vm's buffer is this hub worker's, for every KV cluster — not each cluster's."""
        monkeypatch.delenv("HEADROOM_BUFFER_PERCENT", raising=False)
        assert self._settings(monkeypatch).headroom_buffer_percent == 15
        assert self._settings(monkeypatch, HEADROOM_BUFFER_PERCENT="0").headroom_buffer_percent == 0
        assert self._settings(monkeypatch, HEADROOM_BUFFER_PERCENT="90").headroom_buffer_percent == 90

    @pytest.mark.parametrize("value", ["-1", "91", "x", "15.5"])
    def test_the_placement_buffer_is_a_whole_percentage_up_to_90(self, monkeypatch, value):
        with pytest.raises(ValidationError):
            self._settings(monkeypatch, HEADROOM_BUFFER_PERCENT=value)

    def test_the_day2_token_falls_back_to_the_day1_token(self, monkeypatch):
        monkeypatch.delenv("DAY2_GIT_TOKEN", raising=False)
        assert self._settings(monkeypatch).day2_token == "test-git-token"
        assert self._settings(monkeypatch, DAY2_GIT_TOKEN="other").day2_token == "other"

    @pytest.mark.parametrize("key", ["DAY1_REPO_URL", "DHCP_EXCLUSION_OCTET_RANGES", "DAY2_SIG_REPO_URL_TEMPLATE"])
    def test_each_required_key_is_required(self, monkeypatch, key):
        monkeypatch.delenv(key)
        with pytest.raises(ValidationError, match=key.lower()):
            ClusterLifecycleActivitySettings()

    def test_the_git_token_is_required_under_one_of_its_two_names(self, monkeypatch):
        monkeypatch.delenv("DAY1_GIT_TOKEN")
        monkeypatch.delenv("REDBULL_GIT_TOKEN", raising=False)
        with pytest.raises(ValidationError, match="REDBULL_GIT_TOKEN"):
            ClusterLifecycleActivitySettings()

    def test_the_air_gap_name_alone_is_enough(self, monkeypatch):
        # The air-gap's `redbull-git-token` Secret, passed through unrenamed.
        monkeypatch.delenv("DAY1_GIT_TOKEN")
        s = self._settings(monkeypatch, REDBULL_GIT_TOKEN="rb-token")
        assert s.redbull_git_token == "rb-token" and s.day2_token == "rb-token"

    def test_the_dev_name_alone_is_enough(self, monkeypatch):
        # A chart mapping a `day1-git-token` Secret's DAY1_GIT_TOKEN (the dev cluster).
        monkeypatch.delenv("REDBULL_GIT_TOKEN", raising=False)
        assert self._settings(monkeypatch).redbull_git_token == "test-git-token"

    def test_the_air_gap_name_wins_when_both_are_set(self, monkeypatch):
        assert self._settings(monkeypatch, REDBULL_GIT_TOKEN="rb-token").redbull_git_token == "rb-token"
