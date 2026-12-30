"""The upi-cluster-worker's Jobs: the script run by a real `sh`, the activities over a fake hub API.

The script runs in a temp dir standing in for the Job's pod: /work, /cluster, /app and
/tmp are folders of it, `bootstrap.py` leaves what bootstrap-installer leaves (its log,
openshift-install's directory, cluster-context.yaml), `oc` records its calls. The
activities run the REAL hub_api and Kubernetes client against a small HTTP server.
"""

from __future__ import annotations

import asyncio
import base64
import dataclasses
import json
import os
import re
import subprocess
import sys
import threading
import time
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest
import yaml
from kubernetes import client as k8s_client
from temporalio.testing import ActivityEnvironment

from activities.upi_provisioning import activities, hub_api, installer_job, spoke_api
from shared.exceptions import (
    HubApiError,
    InstallerConfigRejectedError,
    InstallerJobFailedError,
    UpiClusterAccessError,
    UpiClusterApiError,
)
from shared.models.upi_lifecycle import InstalledClusterRequest, InstallerStep, InstallerStepRequest

CLUSTER = "ocp4-prod-mce-tlv-a"
TOKEN = "abcd1234"
NAMESPACE = "redbull-workflows-test"  # tests/conftest.py
PREPARE_JOB = f"upi-{CLUSTER}-prepare-{TOKEN}"
KUBECONFIG_SECRET = f"upi-{CLUSTER}-kubeconfig"
REQUEST = InstallerStepRequest(cluster=CLUSTER, site="tlv", step=InstallerStep.PREPARE, run_token=TOKEN,
                               segment="10.1.5.0/24", vlan_id=105, epg_name="EPG_tlv_105")

# --- the script ----------------------------------------------------------------------------

_CONTEXT = "control_plane_ips: [10.1.5.4]\ncompute_ips: []\ngateway: 10.1.5.254\nvcenter_password: hunter2\nvm_template: rhcos-422\n"
_BOOTSTRAP = '''
import os, pathlib, sys
if os.environ.get("CONFIG_REFUSED"):
    sys.exit("no vm_network")
work = pathlib.Path(sys.argv[sys.argv.index("--work-dir") + 1]) / os.environ["CLUSTER"]
work.mkdir(parents=True, exist_ok=True)
(work / "seen").write_text(" ".join(sorted(p.name for p in work.iterdir())))
(work / "flags").write_text(" ".join(a for a in sys.argv if a.startswith("--skip")))
(work / "auth").mkdir(exist_ok=True)
(work / "auth" / "kubeconfig").write_text("new")
(work / "cluster-context.yaml").write_text(os.environ["CONTEXT"])
'''
_OC = '''#!/bin/sh
echo "$*" >> "$OC_CALLS"
case "$*" in
  "label --overwrite"*) [ -z "$HUB_DOWN" ] ;;
  "get secret"*) [ -z "$HUB_DOWN" ] && printf %s "$INSTALLED" ;;
  *"get configmap bootstrap"*) printf %s "$BOOTSTRAP" ;;
  "create secret"*) echo "nodes: $(cat "$TMP_DIR/nodes.yaml" | tr '\\n' ' ')" >> "$OC_CALLS"; echo manifest ;;
  *) cat ;;
esac
'''


class _Pod:
    def __init__(self, root: Path) -> None:
        self.root, self.work, self.calls = root, root / "work" / CLUSTER, root / "oc-calls"
        for folder in (self.work, root / "app" / "vsphere", root / "tmp", root / "bin"):
            folder.mkdir(parents=True)
        (root / "app" / "bootstrap.py").write_text(_BOOTSTRAP)
        self.calls.write_text("")
        for name, text in {"oc": _OC, "sleep": "#!/bin/sh\n", "python3": f'#!/bin/sh\nexec "{sys.executable}" "$@"\n'}.items():
            (root / "bin" / name).write_text(text)
            (root / "bin" / name).chmod(0o755)

    def run(self, step: InstallerStep, **env: str) -> subprocess.CompletedProcess:
        script = installer_job.job_script(CLUSTER, step, csr_timeout_minutes=90)
        script = re.sub(r"(?<=['= ])/(work|cluster|app|tmp)(?=[/'\s])", rf"{self.root}/\1", script)
        return subprocess.run(
            ["sh", "-c", script], cwd=self.root / "app", capture_output=True, text=True, timeout=60,
            env={"PATH": f"{self.root}/bin:/usr/bin:/bin", "CLUSTER": CLUSTER, "OC_CALLS": str(self.calls),
                 "TMP_DIR": f"{self.root}/tmp", "HUB_DOWN": "", "INSTALLED": "", "BOOTSTRAP": "", "CONTEXT": _CONTEXT,
                 **env},
        )

    def leave_an_earlier_attempt(self, tfstate: str) -> None:
        (self.work / "terraform.tfstate").write_text(tfstate)
        for folder in ("install", "ignition", "auth"):
            (self.work / folder).mkdir()
        (self.work / "install" / ".openshift_install_state.json").write_text("{}")
        (self.work / "auth" / "kubeconfig").write_text("old")
        (self.work / "cluster-context.yaml").write_text(_CONTEXT)
        for role in ("bootstrap", "master", "worker"):
            (self.work / "ignition" / f"{role}.ign").write_text("old")

    def age_the_ignition(self, hours: float) -> None:
        when = time.time() - hours * 3600
        os.utime(self.work / "ignition" / "bootstrap.ign", (when, when))


@pytest.fixture
def pod(tmp_path: Path) -> _Pod:
    return _Pod(tmp_path)


HALF_WAY = json.dumps({"resources": [
    {"mode": "data", "type": "vsphere_network"}, {"mode": "managed", "type": "vsphere_virtual_machine"},
    {"mode": "managed", "type": "null_resource"}]})


@pytest.mark.parametrize(("hours", "bootstrap"), [(0, ""), (11, "progressing"), (72, "complete")])
def test_an_install_that_stopped_half_way_goes_on_with_its_ignition(pod, hours, bootstrap):
    """New ignition would not fit the VMs that stand; terraform makes the ones that are missing."""
    pod.leave_an_earlier_attempt(HALF_WAY)
    pod.age_the_ignition(hours)
    result = pod.run(InstallerStep.PREPARE, BOOTSTRAP=bootstrap)
    assert result.returncode == 0, result.stderr
    assert "RESUME: terraform already made 2 things (null_resource, vsphere_virtual_machine)" in result.stderr
    assert (pod.work / "ignition" / "bootstrap.ign").read_text() == (pod.work / "auth" / "kubeconfig").read_text() == "old"
    assert not (pod.work / "seen").exists(), "bootstrap.py did not run on the volume"
    assert f"{installer_job.INSTALLED_LABEL}=false" in pod.calls.read_text()


def test_what_the_vms_do_not_carry_may_be_corrected_before_going_on(pod):
    pod.leave_an_earlier_attempt(HALF_WAY)
    result = pod.run(InstallerStep.PREPARE, CONTEXT=_CONTEXT + "vm_network: other\ndns_update_server: 10.0.0.10\n")
    assert result.returncode == 0 and "RESUME" in result.stderr


@pytest.mark.parametrize(("tfstate", "hours", "env", "message"), [
    ('{"resources": [trunca', 0, {}, "cannot be read"),
    (HALF_WAY, 0, {"INSTALLED": "true"}, "its API does not answer"),
    (HALF_WAY, 0, {"HUB_DOWN": "1"}, "could not be read"),
    (HALF_WAY, 0, {"CONTEXT": _CONTEXT.replace("422", "500").replace("5.254", "5.1")}, "gateway, vm_template changed"),
    (HALF_WAY, 0, {"CONTEXT": _CONTEXT + "ntp_servers: [ntp1]\n"}, "ntp_servers changed"),
    (HALF_WAY, 0, {"CONFIG_REFUSED": "1"}, "refuses today's configuration"),
    (HALF_WAY, 13, {"BOOTSTRAP": "progressing"}, "13 hours old"),
])
def test_prepare_refuses_what_cannot_go_on_and_leaves_it_as_it_is(pod, tfstate, hours, env, message):
    pod.leave_an_earlier_attempt(tfstate)
    pod.age_the_ignition(hours)
    result = pod.run(InstallerStep.PREPARE, **env)
    assert result.returncode == 3 and "REFUSED" in result.stderr and message in result.stderr, result.stderr
    assert "--destroy" in result.stderr
    assert (pod.work / "auth" / "kubeconfig").read_text() == "old"
    assert (pod.work / "install" / ".openshift_install_state.json").exists()
    assert not (pod.work / "seen").exists() and "create secret" not in pod.calls.read_text()


def test_vms_without_their_ignition_are_refused(pod):
    pod.leave_an_earlier_attempt(HALF_WAY)
    (pod.work / "ignition" / "master.ign").unlink()
    result = pod.run(InstallerStep.PREPARE)
    assert result.returncode == 3 and "ignition/master.ign is not in" in result.stderr


@pytest.mark.parametrize("tfstate", ['{"resources": []}', '{"resources": [{"mode": "data", "type": "vsphere_network"}]}', ""])
def test_prepare_starts_openshift_install_from_a_fresh_directory(pod, tfstate):
    """Nothing was made, only looked up. The bootstrap certificates in the old state live 24 h."""
    pod.leave_an_earlier_attempt(tfstate)
    (pod.work / "cluster-context.yaml").unlink()
    result = pod.run(InstallerStep.PREPARE)
    assert result.returncode == 0, result.stderr
    assert (pod.work / "seen").read_text().split() == ["terraform.tfstate", "vsphere"]
    assert (pod.work / "auth" / "kubeconfig").read_text() == "new"


def test_prepare_stores_the_addresses_and_marks_the_cluster_not_installed(pod):
    result = pod.run(InstallerStep.PREPARE)
    assert result.returncode == 0, result.stderr
    calls = pod.calls.read_text()
    assert "control_plane_ips: - 10.1.5.4 gateway: 10.1.5.254 \n" in calls, "and nothing else: the file has the vCenter password"
    assert f"{installer_job.INSTALLED_LABEL}=false" in calls and "apply -f -" in calls


@pytest.mark.parametrize("step", list(InstallerStep))
def test_neither_step_asks_bootstrap_installer_for_the_ingress_dns(pod, step):
    """The worker makes it (ensure_upi_ingress_dns); an older image would call the service that is gone."""
    assert pod.run(step).returncode == 0
    assert "--skip-dns" in (pod.work / "flags").read_text().split()


def test_a_finished_install_marks_the_cluster_installed(pod):
    result = pod.run(InstallerStep.INSTALL)
    assert result.returncode == 0, result.stderr
    assert pod.calls.read_text() == f"label --overwrite secret {KUBECONFIG_SECRET} {installer_job.INSTALLED_LABEL}=true\n"


def test_an_install_the_hub_could_not_be_told_about_still_succeeds(pod):
    result = pod.run(InstallerStep.INSTALL, HUB_DOWN="1")
    assert result.returncode == 0 and "WARNING" in result.stderr
    assert len(pod.calls.read_text().splitlines()) == 5


def test_an_install_that_failed_is_not_marked(pod):
    (pod.root / "app" / "bootstrap.py").write_text("raise SystemExit(1)")
    assert pod.run(InstallerStep.INSTALL).returncode == 1
    assert pod.calls.read_text() == ""


# --- the Job's mounts ------------------------------------------------------------------------


def _mounts(trust_bundle: bool) -> dict[str, dict]:
    job = installer_job.job_manifest(
        CLUSTER, InstallerStep.PREPARE, TOKEN, image="i", service_account="s", secret_name="install",
        trust_bundle=trust_bundle, sites_config_map="sites", active_deadline_seconds=1, csr_timeout_minutes=1)
    return {m["mountPath"]: m for m in job["spec"]["template"]["spec"]["containers"][0]["volumeMounts"]}


def test_the_install_files_are_at_the_paths_bootstrap_installer_reads():
    """ocp_bootstrap/constants.py: fixed names under /app/config. Not over it: defaults.yaml is the image's."""
    mounts = _mounts(trust_bundle=True)
    assert {path: m.get("subPath") for path, m in mounts.items() if path.startswith("/app/config")} == {
        "/app/config/sites": None,
        "/app/config/pull-secret.json": "pull-secret.json",
        "/app/config/ssh-public-key.pub": "ssh.pub",
        "/app/config/additional-trust-bundle.pem": "additional-trust-bundle.pem",
    }


def test_an_absent_trust_bundle_is_not_mounted():
    """A subPath the Secret lacks is mounted as an empty directory, which would be read as the bundle."""
    assert "/app/config/additional-trust-bundle.pem" not in _mounts(trust_bundle=False)
    assert "/app/config/pull-secret.json" in _mounts(trust_bundle=False)


SITE = "site_name: tlv\ndns_api_url: https://dns.test\ndhcp_api_url: https://dhcp.test\n"
SECRET_KEYS = ("pull-secret.json", "ssh.pub", "vsphere-password", "dns-api-token", "dhcp-api-token")


# --- the activities, on a fake hub ------------------------------------------------------------


class _Hub:
    """The objects a namespace holds, by `<plural>/<name>`; `on_get` may change them before a read."""

    def __init__(self) -> None:
        self.objects: dict[str, dict] = {}
        self.writes: list[str] = []
        self.on_get = lambda path: None

    def put(self, plural: str, name: str, **body) -> dict:
        body.setdefault("metadata", {}).update({"name": name, "resourceVersion": "1"})
        self.objects[f"{plural}/{name}"] = body
        return body

    def job(self, name: str, *, status: dict, age_minutes: float = 0) -> None:
        created = (datetime.now(UTC) - timedelta(minutes=age_minutes)).strftime("%Y-%m-%dT%H:%M:%SZ")
        self.put("jobs", name, status=status,
                 metadata={"labels": {installer_job.CLUSTER_LABEL: CLUSTER}, "creationTimestamp": created})

    def install_secret(self, *keys: str) -> None:
        self.put("secrets", "upi-cluster-install", data={k: base64.b64encode(b"x").decode() for k in keys})


def _handler(hub: _Hub) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def _answer(self, status: int, body: dict) -> None:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(body).encode())

        def do_GET(self) -> None:  # noqa: N802 - http.server's name
            url = urlsplit(self.path)
            path = url.path.split(f"/namespaces/{NAMESPACE}/", 1)[1]
            hub.on_get(path)
            if "/" in path:
                found = hub.objects.get(path)
                return self._answer(200 if found else 404, found or {"message": "not found"})
            key, _, value = parse_qs(url.query).get("labelSelector", ["="])[0].partition("=")
            items = [o for k, o in hub.objects.items() if k.startswith(f"{path}/")
                     and (not key or (o["metadata"].get("labels") or {}).get(key) == value)]
            return self._answer(200, {"items": items})

        def do_POST(self) -> None:  # noqa: N802
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            plural = urlsplit(self.path).path.rsplit("/", 1)[1]
            hub.writes.append(f"{plural}/{body['metadata']['name']}")
            self._answer(201, hub.put(plural, body["metadata"].pop("name"), **body))

        def log_message(self, *args) -> None:
            pass

    return Handler


@pytest.fixture
def hub(monkeypatch):
    fake = _Hub()
    fake.put("configmaps", "upi-cluster-sites", data={"tlv.yaml": SITE})
    fake.install_secret(*SECRET_KEYS)
    server = ThreadingHTTPServer(("127.0.0.1", 0), _handler(fake))
    threading.Thread(target=server.serve_forever, args=(0.01,), daemon=True).start()
    configuration = k8s_client.Configuration()
    configuration.host = f"http://127.0.0.1:{server.server_port}"
    monkeypatch.setattr(hub_api, "_api_client", k8s_client.ApiClient(configuration))
    monkeypatch.setattr(activities, "_JOB_POLL_SECONDS", 0)
    monkeypatch.setattr(activities, "_API_RETRY_SECONDS", 0)
    yield fake
    server.shutdown()
    server.server_close()


DONE = {"conditions": [{"type": "Complete", "status": "True"}]}
ACTIVE = {"active": 1}


def _ends_when_read(hub: _Hub, name: str) -> None:
    def on_get(path: str) -> None:
        if path == f"jobs/{name}" and path in hub.objects:
            hub.objects[path]["status"] = DONE
    hub.on_get = on_get


async def _step(request: InstallerStepRequest = REQUEST, *, heartbeat_details=()):
    env = ActivityEnvironment()
    env.info = dataclasses.replace(env.info, heartbeat_details=heartbeat_details)
    return await asyncio.wait_for(env.run(activities.run_installer_step, request), 30)


async def test_a_step_makes_its_volume_config_and_job_and_waits_for_it(hub):
    _ends_when_read(hub, PREPARE_JOB)
    result = await _step()
    assert result.job_name == PREPARE_JOB
    assert hub.writes == [f"persistentvolumeclaims/upi-{CLUSTER}-work", f"configmaps/upi-{CLUSTER}-config",
                          f"jobs/{PREPARE_JOB}"]
    config = yaml.safe_load(hub.objects[f"configmaps/upi-{CLUSTER}-config"]["data"]["cluster.yaml"])
    assert config["segment"] == "10.1.5.0/24" and not [k for k in config if k.endswith("_path")]
    mounts = hub.objects[f"jobs/{PREPARE_JOB}"]["spec"]["template"]["spec"]["containers"][0]["volumeMounts"]
    assert "/app/config/additional-trust-bundle.pem" not in [m["mountPath"] for m in mounts], "the Secret has none"


@pytest.mark.parametrize("step", list(InstallerStep))
@pytest.mark.parametrize(("own", "expected"), [(None, "tenant|app-tlv|EPG_tlv_105"), ("mine", "mine")])
async def test_the_sites_port_group_template_stands_over_the_workers(hub, step, own, expected):
    """A port group's path differs per vCenter: one template for all sites cannot say it."""
    hub.put("configmaps", "upi-cluster-sites", data={"tlv.yaml": SITE + "vm_network_template: 'tenant|app-{site}|{epg_name}'\n"})
    _ends_when_read(hub, f"upi-{CLUSTER}-{step.value}-{TOKEN}")
    await _step(REQUEST.model_copy(update={"step": step, "vm_network": own}))
    config = yaml.safe_load(hub.objects[f"configmaps/upi-{CLUSTER}-config"]["data"]["cluster.yaml"])
    assert config["vm_network"] == expected


async def test_an_install_secret_without_a_key_is_refused_before_anything_is_made(hub):
    hub.install_secret("ssh.pub", "vsphere-password")
    with pytest.raises(InstallerConfigRejectedError, match="pull-secret.json"):
        await _step()
    assert hub.writes == []


@pytest.mark.parametrize(("keys", "site", "message"), [
    (SECRET_KEYS[:-1], SITE, "has no dhcp-api-token"), (SECRET_KEYS, "site_name: tlv", "no dns_api_url")])
async def test_prepare_is_refused_without_the_dns_or_the_dhcp_api(hub, keys, site, message):
    """Before the Job, not after it: the steps that need them come next."""
    hub.install_secret(*keys)
    hub.put("configmaps", "upi-cluster-sites", data={"tlv.yaml": site})
    with pytest.raises(InstallerConfigRejectedError, match=message):
        await _step()
    assert hub.writes == []


async def test_a_step_waits_while_another_runs_job_uses_the_volume(hub):
    hub.job(f"upi-{CLUSTER}-install-0ldt0ken", status=ACTIVE)
    with pytest.raises(HubApiError, match="install-0ldt0ken"):  # retried by the workflow's policy
        await _step()
    assert hub.writes == [], "the active Job's cluster YAML was not rewritten"
    hub.job(f"upi-{CLUSTER}-install-0ldt0ken", status={"failed": 1})
    _ends_when_read(hub, PREPARE_JOB)
    assert (await _step()).job_name == PREPARE_JOB


async def test_a_job_deleted_while_it_is_watched_fails_the_step(hub):
    hub.job(PREPARE_JOB, status=ACTIVE)
    reads = []

    def on_get(path: str) -> None:
        reads.append(path)
        if reads.count(f"jobs/{PREPARE_JOB}") == 3:
            del hub.objects[path]
    hub.on_get = on_get
    with pytest.raises(InstallerJobFailedError, match="disappeared"):
        await _step()
    # The attempt after a worker restart: it was seen, so it is not made again either.
    hub.on_get = lambda path: None
    with pytest.raises(InstallerJobFailedError, match="disappeared"):
        await _step(heartbeat_details=[PREPARE_JOB])
    assert hub.writes == []


def _pending_pod(hub: _Hub, reason: str) -> None:
    waiting = {"name": "bootstrap-installer", "image": "i", "imageID": "", "ready": False, "restartCount": 0,
               "state": {"waiting": {"reason": reason, "message": "why"}}}
    hub.put("pods", "p1", metadata={"labels": {"job-name": PREPARE_JOB}},
            status={"phase": "Pending", "containerStatuses": [waiting]})


@pytest.mark.parametrize(("reason", "age_minutes"), [("CreateContainerConfigError", 0), ("ImagePullBackOff", 16),
                                                     ("ContainerCreating", 16)])
async def test_a_pod_that_will_not_start_fails_the_step(hub, reason, age_minutes):
    hub.job(PREPARE_JOB, status=ACTIVE, age_minutes=age_minutes)
    _pending_pod(hub, reason)
    with pytest.raises(InstallerJobFailedError, match=f"did not start.*{reason} why.*delete the Job"):
        await _step()


async def test_an_image_pull_that_recovers_is_waited_out(hub):
    hub.job(PREPARE_JOB, status=ACTIVE, age_minutes=5)
    _pending_pod(hub, "ImagePullBackOff")
    polls = []

    def on_get(path: str) -> None:
        polls.append(path)
        if polls.count("pods") == 3:
            hub.objects["pods/p1"]["status"] = {"phase": "Running"}
        if polls.count("pods") >= 3 and path.startswith("jobs/"):
            hub.objects[path]["status"] = DONE
    hub.on_get = on_get
    assert (await _step()).job_name == PREPARE_JOB


def test_a_job_without_a_pod_or_a_node_names_the_reason():
    late = installer_job.POD_START_MINUTES * 60
    unscheduled = {"status": {"phase": "Pending", "conditions": [
        {"type": "PodScheduled", "status": "False", "reason": "Unschedulable", "message": "0/6 nodes"}]}}
    assert installer_job.start_problem([], late - 1) is None
    assert installer_job.start_problem([], late) == "it has no pod"
    assert installer_job.start_problem([unscheduled], late) == "its pod is Pending: Unschedulable 0/6 nodes"


# --- is the cluster installed already? ----------------------------------------------------------


def _kubeconfig_secret(hub: _Hub, installed: str | None) -> None:
    b64 = base64.b64encode(b"x").decode()
    kubeconfig = yaml.safe_dump({
        "current-context": "admin",
        "contexts": [{"name": "admin", "context": {"cluster": "c", "user": "u"}}],
        "clusters": [{"name": "c", "cluster": {"server": "https://api.test:6443", "certificate-authority-data": b64}}],
        "users": [{"name": "u", "user": {"client-certificate-data": b64, "client-key-data": b64}}],
    })
    data = {"kubeconfig": kubeconfig, "nodes.yaml": "control_plane_ips: [10.1.5.4]\ninfra_ips: [10.1.5.1]\n"}
    labels = {installer_job.INSTALLED_LABEL: installed} if installed else {}
    hub.put("secrets", KUBECONFIG_SECRET, metadata={"labels": labels},
            data={k: base64.b64encode(v.encode()).decode() for k, v in data.items()})


def _cluster_answers(monkeypatch, *answers) -> list:
    """What each read of ClusterVersion gives, in order; the calls made."""
    calls = []

    async def call(_creds, _cluster, what, _fn, **_kwargs):
        calls.append(what)
        answer = answers[min(len(calls), len(answers)) - 1]
        if isinstance(answer, Exception):
            raise answer
        return answer
    monkeypatch.setattr(spoke_api, "call", call)
    return calls


async def _find(segment: str = "10.1.5.0/24"):
    return await ActivityEnvironment().run(
        activities.find_installed_upi_cluster,
        InstalledClusterRequest(cluster=CLUSTER, run_token=TOKEN, segment=segment))


async def test_a_finished_install_whose_api_answers_is_installed(hub, monkeypatch):
    _kubeconfig_secret(hub, "true")
    calls = _cluster_answers(monkeypatch, UpiClusterApiError("a blip"), {"status": {}})
    assert (await _find()).installed is True
    assert len(calls) == 2 and hub.writes == []


@pytest.mark.parametrize("label", [None, "false"])
async def test_a_kubeconfig_alone_is_no_proof_even_if_the_api_answers(hub, monkeypatch, label):
    """The bootstrap node serves the API of an install that then failed."""
    _kubeconfig_secret(hub, label)
    calls = _cluster_answers(monkeypatch, {"status": {}})
    assert (await _find()).installed is False and calls == []


@pytest.mark.parametrize("answer", [UpiClusterApiError("no route"), UpiClusterAccessError("another CA"), None])
async def test_a_cluster_that_does_not_answer_as_itself_is_not_installed(hub, monkeypatch, answer):
    _kubeconfig_secret(hub, "true")
    _cluster_answers(monkeypatch, answer)
    found = await _find()
    assert found.installed is False and "an install Job finished, but" in found.detail


async def test_the_check_waits_for_an_earlier_runs_job(hub, monkeypatch):
    """Its install may be about to finish: deciding now would send this run to `prepare`."""
    _kubeconfig_secret(hub, "false")
    hub.job(f"upi-{CLUSTER}-install-0ldt0ken", status=ACTIVE)
    with pytest.raises(HubApiError, match="still active"):
        await _find()


async def test_an_installed_cluster_of_another_kind_or_site_is_refused(hub, monkeypatch):
    _kubeconfig_secret(hub, "true")
    _cluster_answers(monkeypatch, {"status": {}})
    with pytest.raises(InstallerConfigRejectedError, match="another kind or site"):
        await _find(segment="10.1.7.0/24")
