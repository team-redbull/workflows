"""shared/day2_paths.py: the csi path parsed once at the edge, and the paths built from its parts."""

from __future__ import annotations

import pytest

from shared import day2_paths
from shared.day2_paths import CsiLocation, Day2PathError, parse_csi_path

HOSTED = "sites/site1/prod/mces/ocp4-prod-mce-site1-a/ocp4-prod-herzi-site1/csi/csi.yaml"
IN_CLUSTER = "sites/site1/prod/mces/ocp4-prod-mce-site1-a/in-cluster/csi/csi.yaml"
HOSTED_PARTS = {
    "site": "site1", "env": "prod", "kind": "hosted", "mce": "ocp4-prod-mce-site1-a",
    "cluster_folder": "ocp4-prod-herzi-site1",
}
MCE_PARTS = {"site": "site1", "env": "prod", "kind": "mce", "mce": "ocp4-prod-mce-site1-a", "cluster_folder": None}


class TestParsing:
    def test_a_hosted_clusters_csi_file(self):
        assert parse_csi_path(HOSTED) == CsiLocation(**HOSTED_PARTS, cluster="prod-herzi-site1")

    def test_the_mces_own_in_cluster_folder(self):
        assert parse_csi_path(IN_CLUSTER) == CsiLocation(**MCE_PARTS, cluster="prod-mce-site1-a")

    @pytest.mark.parametrize("env", ["prep", "test", "dev"])
    def test_every_day2_environment_is_parsed(self, env):
        path = HOSTED.replace("/prod/", f"/{env}/")
        assert parse_csi_path(path) == CsiLocation(**{**HOSTED_PARTS, "env": env}, cluster="prod-herzi-site1")

    @pytest.mark.parametrize("path", [HOSTED, IN_CLUSTER])
    def test_the_folder_is_accepted_like_its_file(self, path):
        assert parse_csi_path(path.removesuffix("/csi.yaml")) == parse_csi_path(path)

    def test_the_example_is_one_the_parser_takes(self):
        assert parse_csi_path(day2_paths.EXAMPLE_CSI_PATH).cluster == "prod-herzi-site1"
        assert day2_paths.branch_problem(day2_paths.EXAMPLE_BRANCH) is None

    @pytest.mark.parametrize(
        ("folder", "name"),
        [
            ("ocp4-prod-herzi-site1", "prod-herzi-site1"),
            ("ocp4-prod-mce-site1-a", "prod-mce-site1-a"),
            ("prod-herzi-site1", "prod-herzi-site1"),  # no prefix: used as it is
            ("ocp4-", "ocp4-"),  # nothing would be left
            ("xocp4-a", "xocp4-a"),
        ],
    )
    def test_the_segments_managers_name_is_the_folder_without_ocp4(self, folder, name):
        assert day2_paths.segments_manager_name(folder) == name

    def test_a_upi_clusters_folder_is_refused_by_name(self):
        for path in ("sites/site1/prod/upi/ocp4-prod-upi-site1/csi", "sites/site1/prod/upi/ocp4-prod-upi-site1/csi/csi.yaml"):
            with pytest.raises(Day2PathError, match="UPI cluster's csi folder is not supported"):
                parse_csi_path(path)

    @pytest.mark.parametrize(
        "path",
        [
            "",
            "csi",
            "/" + HOSTED,  # not from the sig's root
            HOSTED + "/",
            HOSTED.replace("/csi/csi.yaml", "/csi/values.yaml"),
            HOSTED.replace("/csi/csi.yaml", "/nncp-pf/csi.yaml"),  # another operator's folder
            HOSTED.replace("mces", "clusters"),
            HOSTED.replace("sites/", "site/"),
            HOSTED.replace("/prod/", "/stage/"),  # not an env day2 has
            HOSTED.replace("site1/prod", "../prod"),
            HOSTED.replace("ocp4-prod-herzi-site1", "Ocp4-Prod"),
            HOSTED.replace("ocp4-prod-herzi-site1", ".."),
            HOSTED.replace("ocp4-prod-herzi-site1", "a b"),
            HOSTED.replace("ocp4-prod-mce-site1-a", ""),
            "sites/site1/prod/mces/ocp4-prod-mce-site1-a/csi",  # no cluster folder
            "sites/site1/prod/mces/ocp4-prod-mce-site1-a/a/b/csi",
            "sites/site1/mces/ocp4-prod-mce-site1-a/hostedClusters/x.yaml",  # day1's layout
            "x" * 500,
        ],
    )
    def test_anything_else_is_refused(self, path):
        with pytest.raises(Day2PathError):
            parse_csi_path(path)

    def test_the_error_is_a_value_error_so_the_edge_answers_422(self):
        assert issubclass(Day2PathError, ValueError)


class TestBranchNames:
    @pytest.mark.parametrize("branch", ["main", "feature/add-csi", "add-csi_prod.1", "A1", "release/1.2/x"])
    def test_a_plain_branch_name(self, branch):
        assert day2_paths.branch_problem(branch) is None

    @pytest.mark.parametrize(
        "branch",
        [
            "", "-x", "--upload-pack=x", ".hidden", "a..b", "a//b", "a/", "a.", "a.lock", "a/.b", "a.lock/b",
            "a b", "a~1", "a^", "a:b", "a?b", "a*", "a[b", "a\\b", "a@{1}", "refs/heads/\n", "x" * 201,
        ],
    )
    def test_everything_else_is_refused(self, branch):
        assert day2_paths.branch_problem(branch) is not None


class TestPartsAreCheckedAgain:
    def test_the_parsers_own_parts_pass(self):
        assert day2_paths.parts_problem(**HOSTED_PARTS) is None
        assert day2_paths.parts_problem(**MCE_PARTS) is None

    @pytest.mark.parametrize(
        "change",
        [
            {"site": "../x"}, {"site": "a/b"}, {"site": ""}, {"env": "stage"}, {"env": "Prod"}, {"mce": ".."},
            {"kind": "upi"}, {"kind": ""}, {"cluster_folder": None}, {"cluster_folder": "a/b"},
            {"cluster_folder": "in-cluster"}, {"cluster_folder": ".."},
        ],
    )
    def test_a_hosted_location_with_one_bad_part(self, change):
        assert day2_paths.parts_problem(**{**HOSTED_PARTS, **change}) is not None

    def test_an_mce_location_has_no_cluster_folder(self):
        assert day2_paths.parts_problem(**{**MCE_PARTS, "cluster_folder": "ocp4-x"}) is not None


class TestPaths:
    def test_a_hosted_clusters_paths(self):
        folder = "sites/site1/prod/mces/ocp4-prod-mce-site1-a/ocp4-prod-herzi-site1"
        assert day2_paths.registering_folder(**HOSTED_PARTS) == folder
        assert day2_paths.cluster_folder_path(**HOSTED_PARTS) == folder
        assert day2_paths.csi_file_path(**HOSTED_PARTS) == HOSTED
        assert day2_paths.nncp_values_path(**HOSTED_PARTS) == f"{folder}/nncp-pf/values.yaml"
        assert day2_paths.nmstate_values_path(**HOSTED_PARTS) == f"{folder}/nmstate/values.yaml"

    def test_an_mce_is_registered_by_its_own_folder_and_written_in_in_cluster(self):
        mce = "sites/site1/prod/mces/ocp4-prod-mce-site1-a"
        assert day2_paths.registering_folder(**MCE_PARTS) == mce
        assert day2_paths.cluster_folder_path(**MCE_PARTS) == f"{mce}/in-cluster"
        assert day2_paths.csi_file_path(**MCE_PARTS) == IN_CLUSTER
        assert day2_paths.nncp_values_path(**MCE_PARTS) == f"{mce}/in-cluster/nncp-pf/values.yaml"
        assert day2_paths.nmstate_values_path(**MCE_PARTS) == f"{mce}/in-cluster/nmstate/values.yaml"

    def test_the_csi_file_path_is_the_path_parsed(self):
        for path in (HOSTED, IN_CLUSTER):
            location = parse_csi_path(path)
            parts = {key: getattr(location, key) for key in HOSTED_PARTS}
            assert day2_paths.csi_file_path(**parts) == path

    def test_where_day2_looks_for_nncp_pfs_deploy_config(self):
        assert day2_paths.nncp_deploy_config_paths(**HOSTED_PARTS) == [
            "operators/nncp-pf/nncp-pf.yaml",
            "defaults/all/nncp-pf/nncp-pf.yaml",
            "defaults/hosted-clusters/nncp-pf/nncp-pf.yaml",
            "sites/site1/prod/mces/ocp4-prod-mce-site1-a/ocp4-prod-herzi-site1/nncp-pf/nncp-pf.yaml",
        ]
        assert day2_paths.nncp_deploy_config_paths(**MCE_PARTS)[2:] == [
            "defaults/mces/nncp-pf/nncp-pf.yaml",
            "sites/site1/prod/mces/ocp4-prod-mce-site1-a/in-cluster/nncp-pf/nncp-pf.yaml",
        ]

    def test_the_constants_a_caller_cannot_choose(self):
        assert (day2_paths.BLOCK_SIG, day2_paths.REDBULL_SIG) == ("block", "redbull")
        assert (day2_paths.CSI_OPERATOR, day2_paths.NNCP_PF_OPERATOR) == ("csi", "nncp-pf")
        assert day2_paths.POWERFLEX_VENDOR == "PowerFlex"


class TestReleasePaths:
    """release-pflex-segment: the csi folder that must be gone, and the redbull folders it deletes."""

    def test_the_csi_folder_is_csi_yaml_s_parent(self):
        assert day2_paths.csi_folder_path(**HOSTED_PARTS) + "/csi.yaml" == day2_paths.csi_file_path(**HOSTED_PARTS)
        assert day2_paths.csi_folder_path(**MCE_PARTS) == "sites/site1/prod/mces/ocp4-prod-mce-site1-a/in-cluster/csi"

    def test_a_hosted_cluster_loses_nncp_pf_then_nmstate(self):
        folder = "sites/site1/prod/mces/ocp4-prod-mce-site1-a/ocp4-prod-herzi-site1"
        assert day2_paths.release_folder_paths(**HOSTED_PARTS) == [f"{folder}/nncp-pf", f"{folder}/nmstate"]

    def test_an_mce_loses_nncp_pf_only(self):
        """Its nmstate is the redbull sig's defaults/mces/, never the run's to delete."""
        assert day2_paths.release_folder_paths(**MCE_PARTS) == [
            "sites/site1/prod/mces/ocp4-prod-mce-site1-a/in-cluster/nncp-pf",
        ]

    def test_the_values_files_sit_in_the_folders_deleted(self):
        nncp, nmstate = day2_paths.release_folder_paths(**HOSTED_PARTS)
        assert day2_paths.nncp_values_path(**HOSTED_PARTS) == f"{nncp}/values.yaml"
        assert day2_paths.nmstate_values_path(**HOSTED_PARTS) == f"{nmstate}/values.yaml"
