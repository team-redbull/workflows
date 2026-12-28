"""upi-lifecycle's pure rules: the installer Job, the nodes-config, CSR choice, readiness, the edge."""

from __future__ import annotations

import base64

import pytest
import yaml
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

from activities.upi_provisioning import cluster_ready, installer_job
from activities.upi_server import node_api, nodes_config
from shared.exceptions import InstallerConfigRejectedError
from shared.models.segment_lifecycle import SegmentEntry
from shared.models.server_lifecycle import BondMember
from shared.models.upi_lifecycle import (
    INSTALL_CONFIG_KEYS,
    InstallerStep,
    InstallerStepRequest,
    UpiNode,
)
from workflow_domains.upi_lifecycle.router import AddServerToUpiRequest, CreateUpiClusterRequest

REQ = InstallerStepRequest(cluster="ocp4-prod-mce-tlv-a", site="tlv", step=InstallerStep.PREPARE, run_token="abcd1234",
                           segment="10.1.5.0/24", vlan_id=105, epg_name="EPG_tlv_105")


def _csr(cn: str, username: str, approved: bool = False) -> dict:
    key = ec.generate_private_key(ec.SECP256R1())
    pem = x509.CertificateSigningRequestBuilder().subject_name(
        x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, cn)])).sign(key, hashes.SHA256()).public_bytes(
        serialization.Encoding.PEM)
    return {"metadata": {"name": f"csr-{cn}-{username}"},
            "spec": {"username": username, "request": base64.b64encode(pem).decode()},
            "status": {"conditions": [{"type": "Approved"}]} if approved else {}}


def test_the_cluster_yaml_carries_the_runs_keys_over_install_config():
    text = installer_job.cluster_yaml(REQ.model_copy(update={"install_config": {"compute_ip_offsets": [8]}}),
                                      vm_network="EPG_tlv_105")
    assert "segment: 10.1.5.0/24" in text and "compute_ip_offsets" in text and "terraform_dir: /work/ocp4-prod-mce-tlv-a/vsphere" in text


# What an attacker, or a typo, would reach for in bootstrap-installer's defaults and site profile.
@pytest.mark.parametrize("key", [
    "segment", "cluster_name", "argocd_hub_token", "pull_secret_path",                  # the run's
    "vcenter", "vcenter_user", "vcenter_password", "vcenter_password_env", "vsphere_insecure_skip_verify",
    "vsphere_required_tag_name", "vsphere_cluster", "datacenter",                       # where the password goes
    "wildcard_dns_api_url", "vlan_manager_url", "openshift_install_bin", "terraform_bin", "terraform_plugin_dir",
    "base_domain",                                                                      # reaches a shell in terraform
])
def test_install_config_may_not_reach_the_credentials_or_the_runs_keys(key):
    with pytest.raises(ValueError, match=f"install_config may not set: {key} "):
        CreateUpiClusterRequest(cluster=REQ.cluster, site="tlv", install_config={key: "s3cret"})
    with pytest.raises(InstallerConfigRejectedError, match=key) as refused:
        installer_job.cluster_yaml(REQ.model_copy(update={"install_config": {key: "s3cret"}}), vm_network="n")
    assert "s3cret" not in str(refused.value)


@pytest.mark.parametrize("value", ["8\nvsphere_server = x", '8"', "$(id)", ["ok", "a b"], [{"source": "a", "mirror": "b: c"}]])
def test_install_config_values_are_plain_because_the_templates_paste_them(value):
    with pytest.raises(ValueError, match="only numbers and plain words"):
        CreateUpiClusterRequest(cluster=REQ.cluster, site="tlv", install_config={"compute_memory": value})


@pytest.mark.parametrize("name", ['VLAN105"\nvsphere_folder = "/x', "a\nb", "a\n", "a\\", ""])
def test_the_port_group_cannot_leave_its_quotes(name):
    """It is pasted into terraform.tfvars like install_config's values."""
    with pytest.raises(ValueError, match="vm_network"):
        CreateUpiClusterRequest(cluster=REQ.cluster, site="tlv", vm_network=name)
    if name:  # an empty one is no port group: the template's
        with pytest.raises(InstallerConfigRejectedError, match="port group"):
            installer_job.vm_network_for("{epg_name}", request=REQ.model_copy(update={"vm_network": name}))


def test_a_port_group_may_have_spaces_and_bars():
    name = "tenant|app|EPG 105"
    assert CreateUpiClusterRequest(cluster=REQ.cluster, site="tlv", vm_network=name).run_input().vm_network == name
    assert installer_job.vm_network_for("{epg_name}", request=REQ.model_copy(update={"vm_network": name})) == name


def test_install_config_takes_sizing_and_network_keys():
    """bootstrap-installer's config/defaults.yaml, less its tool paths, vSphere tag guard and API URLs."""
    legitimate = {
        "gateway_offset": 254, "infra_ip_offsets": [1, 2, 3], "control_plane_ip_offsets": [4, 5, 6],
        "bootstrap_ip_offset": 7, "compute_ip_offsets": [], "control_plane_num_cpus": 8, "control_plane_memory": 24576,
        "control_plane_disk_size": 120, "infra_num_cpus": 8, "infra_memory": 32768, "infra_disk_size": 120,
        "compute_num_cpus": 4, "compute_memory": 8192, "compute_disk_size": 120, "bootstrap_disk_size": 100,
        "cluster_network_cidr": "10.132.0.0/14", "cluster_network_host_prefix": 23,
        "service_network_cidr": "172.31.0.0/16", "vm_template": "rhcos-420", "dns_servers": ["10.100.0.10"],
        "image_mirrors": [{"source": "registry.redhat.io", "mirror": "mirror.registry.example.local:5000"}],
    }
    assert set(legitimate) == INSTALL_CONFIG_KEYS
    request = CreateUpiClusterRequest(cluster=REQ.cluster, site="tlv", install_config=legitimate)
    text = installer_job.cluster_yaml(REQ.model_copy(update={"install_config": request.install_config}), vm_network="n")
    assert yaml.safe_load(text).items() >= legitimate.items()


def test_the_job_names_and_scripts():
    assert installer_job.job_name(REQ.cluster, InstallerStep.INSTALL, "abcd1234") == "upi-ocp4-prod-mce-tlv-a-install-abcd1234"
    prepare = installer_job.job_script(REQ.cluster, InstallerStep.PREPARE, csr_timeout_minutes=90)
    assert "--skip-terraform --skip-argocd" in prepare and "REFUSED" in prepare and "nodes.yaml" in prepare
    install = installer_job.job_script(REQ.cluster, InstallerStep.INSTALL, csr_timeout_minutes=90)
    assert install.count("printf 'yes\\n' | python3 bootstrap.py") == 1 and "--csr-timeout 90" in install
    assert installer_job.vm_network_for("{epg_name}-{vlan_id}", request=REQ) == "EPG_tlv_105-105"


def test_the_bond_config_binds_macs_to_logical_names_with_dhcp_on_the_vlan():
    members = [BondMember(logical_name="nic1", mac="aa:00:00:00:00:01", port_key="a"),
               BondMember(logical_name="nic2", mac="aa:00:00:00:00:02", port_key="b")]
    host = nodes_config.nodes_config(hostname="w1", root_device="/dev/sda", members=members, bond_mode="802.3ad",
                                     vlan_id=105, mtu=9000)["hosts"][0]
    assert [i["macAddress"] for i in host["interfaces"]] == ["aa:00:00:00:00:01", "aa:00:00:00:00:02"]
    ifaces = {i["name"]: i for i in host["networkConfig"]["interfaces"]}
    assert ifaces["bond0"]["link-aggregation"] == {"mode": "802.3ad", "port": ["nic1", "nic2"]}
    assert ifaces["bond0.105"]["ipv4"] == {"enabled": True, "dhcp": True}
    assert {name: i["mtu"] for name, i in ifaces.items()} == dict.fromkeys(["nic1", "nic2", "bond0", "bond0.105"], 9000)


def test_only_a_disk_the_request_names_becomes_a_hint():
    members = [BondMember(logical_name="nic1", mac="aa:00:00:00:00:01", port_key="a"),
               BondMember(logical_name="nic2", mac="aa:00:00:00:00:02", port_key="b")]

    def host(root_device: str | None) -> dict:
        config = nodes_config.nodes_config(hostname="w1", root_device=root_device, members=members,
                                           bond_mode="802.3ad", vlan_id=105, mtu=9000)
        return yaml.safe_load(nodes_config.render(config))["hosts"][0]

    named = host("/dev/nvme0n1")
    assert named.pop("rootDeviceHints") == {"deviceName": "/dev/nvme0n1"}
    assert host(None) == host("") == named, "nothing else changes, and an empty name is no hint"


def test_only_this_hosts_csrs_are_approved():
    assert node_api.csr_is_for_host(_csr("system:node:w1", node_api.NODE_BOOTSTRAPPER), "w1")
    assert node_api.csr_is_for_host(_csr("system:node:w1", "system:node:w1"), "w1")
    assert not node_api.csr_is_for_host(_csr("system:node:w2", node_api.NODE_BOOTSTRAPPER), "w1")
    assert not node_api.csr_is_for_host(_csr("system:node:w1", "system:serviceaccount:x:y"), "w1")


def test_a_new_clusters_node_csrs_and_readiness():
    pending = [_csr("system:node:m0", cluster_ready.NODE_BOOTSTRAPPER), _csr("x", "someone"),
               _csr("system:node:m1", "system:node:m1", approved=True)]
    assert [c["spec"]["username"] for c in cluster_ready.to_approve(pending)] == [cluster_ready.NODE_BOOTSTRAPPER]
    nodes = [UpiNode(name="m0", internal_ip="10.1.5.4", ready=True)]
    assert cluster_ready.missing(nodes, ["10.1.5.4", "10.1.5.5"], True, "4.20.1") == ["no Ready node at 10.1.5.5"]
    assert cluster_ready.missing(nodes, ["10.1.5.4"], True, "4.20.1") == []
    assert installer_job.expected_ips("control_plane_ips: [a]\ninfra_ips: [b]\ncompute_ips: []\n") == ["a", "b"]


def test_a_upi_segment_is_held_through_its_list():
    entry = SegmentEntry(segment="s", site="t", vlan_id=1, status="Allocated", type="UPI", cluster_name=["a", "b"])
    assert entry.held_by("b") and not entry.held_by("c")


def test_the_edge_refuses_what_the_run_would():
    with pytest.raises(ValueError):
        CreateUpiClusterRequest(cluster="Bad_Name", site="tlv", kind="standalone")
    with pytest.raises(ValueError, match="only for kind `mce`"):
        CreateUpiClusterRequest(cluster="ocp4-x", site="tlv", kind="standalone", mce_values="a: 1")
    disk = "/dev/disk/by-path/pci-0000:18:00.0-scsi-0:2:0:0"
    run = AddServerToUpiRequest(cluster="ocp4-x", server_names=["OCP-R760-1"], root_device=disk).run_input("OCP-R760-1")
    assert (run.server_name, run.root_device) == ("OCP-R760-1", disk)
    with pytest.raises(ValueError):
        AddServerToUpiRequest(cluster="ocp4-x", server_names=["s1"], root_device=disk, bond_mode="balance-rr")
    # root_device is optional (2026-12-28); one that is sent must be a /dev/ path.
    assert AddServerToUpiRequest(cluster="ocp4-x", server_names=["s1"]).run_input("s1").root_device is None
    with pytest.raises(ValueError):
        AddServerToUpiRequest(cluster="ocp4-x", server_names=["s1"], root_device="sda")


def test_an_mce_is_named_by_the_convention_for_its_own_site():
    assert CreateUpiClusterRequest(cluster="ocp4-prod-mce-bat-yam-a", site="bat-yam").run_input().site == "bat-yam"
    assert CreateUpiClusterRequest(cluster="ocp4-x", site="tlv", kind="standalone").run_input().cluster == "ocp4-x"
    with pytest.raises(ValueError, match="names site 'tlv', not 'jlm'"):
        CreateUpiClusterRequest(cluster="ocp4-prod-mce-tlv-a", site="jlm")
    with pytest.raises(ValueError, match="is not named"):
        CreateUpiClusterRequest(cluster="mce-lab-1", site="jlm")


@pytest.mark.parametrize("values", ["a: [1", "- a", "a:\n\tb: 1", "a: 1\n---\nb: 2"])
def test_mce_values_that_are_not_one_mapping_are_refused_at_the_edge(values):
    with pytest.raises(ValueError, match="mce_values"):
        CreateUpiClusterRequest(cluster=REQ.cluster, site="tlv", mce_values=values)


def test_mce_values_travel_verbatim():
    for values in ("imagePath: registry/ocp  # ours\n", "# nothing yet\n", "", None):
        assert CreateUpiClusterRequest(cluster=REQ.cluster, site="tlv", mce_values=values).run_input().mce_values == values
