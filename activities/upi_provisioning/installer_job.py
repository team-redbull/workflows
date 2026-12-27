"""bootstrap-installer as Kubernetes Jobs — the names, the cluster YAML and the manifests. Pure.

Plain parameters, no settings, no Temporal, no I/O (CLAUDE.md §1): what hub_api.py
applies and what the tests pin.

THE INSTALLER IS team-redbull/bootstrap-installer (`main`: disconnected vSphere,
`platform: none`, no VIPs — DNS round-robin), run as it is. Decided with the
operator 2026-11-27: the workflow drives it, it stays the ONE place the install
logic lives. Two invocations, one Job each (shared/models/upi_lifecycle.InstallerStep):

  prepare  `bootstrap.py --skip-terraform --skip-argocd`: IPs from the segment,
           install-config / tfvars / v4InternalSubnet, ignition, the *.apps DNS
           record. Then the script stores the admin kubeconfig and the node IP
           lists (of cluster-context.yaml, which also holds the vCenter password,
           so never the file itself) in the Secret `upi-<cluster>-kubeconfig`.
           bootstrap-installer only LOGS a DNS record it could not make and exits 0,
           so the script fails on that line of its log.
  install  `bootstrap.py --skip-ignition --skip-dns --skip-argocd`: terraform
           apply (it asks "yes" on stdin, so the script answers it) and its CSR
           loop. A loop that times out exits 0 — the workflow's own readiness
           check (await_upi_cluster_ready) is what decides. Then the script marks the
           Secret INSTALLED_LABEL=true: a later run of the cluster finds it installed
           (find_installed_upi_cluster) and runs neither Job.

What the Job gets:
  /work            the cluster's work volume (PVC, never deleted: terraform state).
                   bootstrap.py `--work-dir /work` keeps everything in /work/<cluster>.
  /cluster         the run's cluster YAML (ConfigMap `upi-<cluster>-config`).
  /app/config/sites  the site profiles (the limb's sites ConfigMap), over the image's.
  /app/config/<file>  the pull secret, the SSH key and the trust bundle of
                   INSTALLER_SECRET_NAME, one subPath mount each: bootstrap-installer
                   reads these three fixed paths and no key names others, and a mount
                   over /app/config would hide the image's defaults.yaml. The bundle
                   is mounted only when the Secret has it (its key is optional): a
                   subPath the Secret lacks is mounted as an empty DIRECTORY, which
                   bootstrap-installer would take for the bundle.
                   VSPHERE_PASSWORD from the `vsphere-password` key — the site
                   profile names it with `vcenter_password_env: VSPHERE_PASSWORD`.
The image's /app is read-only under OpenShift's restricted SCC, and
bootstrap-installer writes into its terraform folder (tfvars, .providers.tfrc,
.terraform), so the script copies /app/vsphere into the work volume first and the
cluster YAML points `terraform_dir` there.

A `prepare` refuses a work volume whose terraform state still lists resources (or
cannot be read): a cluster terraform made must be destroyed (`bootstrap.py
--destroy`) before it is prepared again, or new ignition would meet old VMs. Only
past that check does it delete the previous attempt's openshift-install state,
whose bootstrap certificates live 24 h.
"""

from __future__ import annotations

import hashlib
import ipaddress
import re
from typing import Any

import yaml

from shared.exceptions import InstallerConfigRejectedError
from shared.models.upi_lifecycle import (
    VM_NETWORK_PATTERN,
    InstallerStep,
    InstallerStepRequest,
    refused_install_config,
)

WORK_MOUNT = "/work"
CLUSTER_MOUNT = "/cluster"
CONFIG_DIR = "/app/config"
SITES_MOUNT = f"{CONFIG_DIR}/sites"
CLUSTER_FILE = "cluster.yaml"

# INSTALLER_SECRET_NAME's keys, and the fixed file bootstrap-installer reads each at
# (its ocp_bootstrap/constants.py).
PULL_SECRET_KEY = "pull-secret.json"
TRUST_BUNDLE_KEY = "additional-trust-bundle.pem"
SSH_KEY_KEY = "ssh.pub"
VSPHERE_PASSWORD_KEY = "vsphere-password"
REQUIRED_SECRET_KEYS = (PULL_SECRET_KEY, SSH_KEY_KEY, VSPHERE_PASSWORD_KEY)
_CONFIG_FILES = {
    PULL_SECRET_KEY: "pull-secret.json",
    SSH_KEY_KEY: "ssh-public-key.pub",
    TRUST_BUNDLE_KEY: "additional-trust-bundle.pem",
}

KUBECONFIG_KEY = "kubeconfig"
NODES_KEY = "nodes.yaml"

APP_LABEL = "app.kubernetes.io/managed-by"
APP_VALUE = "upi-provisioning-worker"
CLUSTER_LABEL = "redbull.io/upi-cluster"
STEP_LABEL = "redbull.io/installer-step"
# On the kubeconfig Secret: "false" from the prepare Job, "true" once an install Job finished.
INSTALLED_LABEL = "redbull.io/upi-installed"

# A Job's pod that has not started by then is not starting: an image it cannot pull, a
# volume it cannot mount, no node to run on.
POD_START_MINUTES = 15
# Waiting reasons no outage explains: not worth those minutes.
_HOPELESS_WAITS = ("InvalidImageName", "ErrImageNeverPull", "CreateContainerConfigError")

# The log lines a failure carries (the message is recorded in history verbatim).
LOG_TAIL_LINES = 40
LOG_TAIL_CHARS = 3000


def pvc_name(cluster: str) -> str:
    return f"upi-{cluster}-work"


def config_map_name(cluster: str) -> str:
    return f"upi-{cluster}-config"


def kubeconfig_secret_name(cluster: str) -> str:
    return f"upi-{cluster}-kubeconfig"


def job_name(cluster: str, step: InstallerStep, run_token: str) -> str:
    """`upi-<cluster>-<step>-<token>`: the same for every attempt of one run, new for a new run.

    At most 4 + 27 + 1 + 7 + 1 + 8 = 48 characters, under the 63 a Job's pods allow.
    """
    return f"upi-{cluster}-{step.value}-{run_token}"


def vm_network_for(template: str, *, request: InstallerStepRequest) -> str:
    """The vSphere port group: the request's own, else VM_NETWORK_TEMPLATE filled in."""
    try:
        name = request.vm_network or template.format(
            epg_name=request.epg_name, vlan_id=request.vlan_id, site=request.site, cluster=request.cluster
        )
    except (KeyError, IndexError, ValueError) as err:
        raise InstallerConfigRejectedError(
            f"VM_NETWORK_TEMPLATE {template!r} names a field it cannot have ({err}); "
            "it may use {epg_name}, {vlan_id}, {site}, {cluster}"
        ) from None
    if not re.fullmatch(VM_NETWORK_PATTERN, name):
        raise InstallerConfigRejectedError(
            f"port group {name[:100]!r} is not 1-80 characters without quotes, backslashes or line breaks"
        )
    return name


def cluster_yaml(request: InstallerStepRequest, *, vm_network: str) -> str:
    """bootstrap-installer's cluster YAML (the top layer): `install_config` + the run's keys."""
    refused = refused_install_config(request.install_config)
    if refused:
        raise InstallerConfigRejectedError(
            f"install_config may not set {', '.join(refused)}: the vCenter, the tools and the endpoints "
            "are the site profile's, the names, the segment and Argo CD the workflow's"
        )
    document: dict[str, Any] = dict(request.install_config)
    document.update({
        "cluster_name": request.cluster,
        "site": request.site,
        "segment": request.segment,
        "vlan_id": request.vlan_id,
        "vm_network": vm_network,
        "terraform_dir": f"{WORK_MOUNT}/{request.cluster}/vsphere",
    })
    header = (
        f"# Written by the upi-provisioning worker for create-upi-cluster ({request.cluster}).\n"
        "# Layers: config/defaults.yaml -> config/sites/<site>.yaml -> this file.\n"
    )
    return header + yaml.safe_dump(document, sort_keys=True, default_flow_style=False)


def config_digest(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()[:16]


def _shell_quote(value: str) -> str:
    return "'" + value.replace("'", "'\"'\"'") + "'"


def job_script(cluster: str, step: InstallerStep, *, csr_timeout_minutes: int) -> str:
    """The Job's shell: one bootstrap.py invocation, with what it needs around it."""
    work = f"{WORK_MOUNT}/{cluster}"
    secret = kubeconfig_secret_name(cluster)
    q = _shell_quote
    lines = [
        "set -eu",
        "export HOME=/tmp",
        f"W={q(work)}",
        'mkdir -p "$W"',
    ]
    if step == InstallerStep.PREPARE:
        lines += [
            # Refuse a volume whose terraform state still lists resources, or cannot be
            # read (see the module doc). First: a refused volume is left as it is.
            'if [ -s "$W/terraform.tfstate" ] && ! python3 -c '
            "'import json,sys; sys.exit(1 if json.load(open(sys.argv[1])).get(\"resources\") else 0)' "
            '"$W/terraform.tfstate"; then',
            '  echo "REFUSED: $W/terraform.tfstate still lists resources (or cannot be read), and no finished '
            "install of this cluster answers at its API. If it IS installed: bring its API back"
            f" (and, if its install Job did not finish, oc label --overwrite secret {secret} {INSTALLED_LABEL}=true),"
            ' then run it again. If not: destroy it (bootstrap.py --destroy) before preparing it again" >&2',
            "  exit 3",
            "fi",
            # A fresh openshift-install directory (its bootstrap certificates live 24 h),
            # and a log that holds this attempt only: it is searched below.
            'rm -rf "$W/install" "$W/ignition" "$W/auth"',
            f'LOG="$W"/{q(cluster + "-bootstrap.log")}',
            'rm -f "$LOG"',
        ]
    # A writable copy of the terraform code (and its provider mirror), fresh each step.
    lines.append('rm -rf "$W/vsphere" && cp -r /app/vsphere "$W/vsphere"')
    args = f"--config {q(CLUSTER_MOUNT + '/' + CLUSTER_FILE)} --work-dir {q(WORK_MOUNT)}"
    if step == InstallerStep.PREPARE:
        lines += [
            f"python3 bootstrap.py {args} --skip-terraform --skip-argocd",
            # Without *.apps the cluster installs and never becomes Available.
            'if grep -q "Failed to create wildcard DNS record" "$LOG"; then',
            '  echo "the *.apps DNS record was not created (the DNS API error above): fix it, then run again" >&2',
            "  exit 5",
            "fi",
            # The admin kubeconfig and the IPs the cluster must have, for the limb.
            'KC=""',
            'for f in "$W/auth/kubeconfig" "$W/install/auth/kubeconfig" "$W/ignition/auth/kubeconfig"; do',
            '  if [ -s "$f" ]; then KC="$f"; break; fi',
            "done",
            '[ -n "$KC" ] || { echo "no auth/kubeconfig under $W after prepare" >&2; exit 4; }',
            # ONLY the node IP lists of cluster-context.yaml: the file also holds the
            # vCenter password (bootstrap-installer dumps its whole template context).
            "python3 -c 'import sys, yaml; c = yaml.safe_load(open(sys.argv[1])) or {}; "
            'yaml.safe_dump({k: c.get(k) or [] for k in ("control_plane_ips", "infra_ips", "compute_ips")}, '
            "sys.stdout)' \"$W/cluster-context.yaml\" > /tmp/nodes.yaml",
            f"oc create secret generic {q(secret)}"
            f' --from-file={KUBECONFIG_KEY}="$KC"'
            f" --from-file={NODES_KEY}=/tmp/nodes.yaml"
            " --dry-run=client -o yaml"
            f" | oc label --local -f - {CLUSTER_LABEL}={q(cluster)} {INSTALLED_LABEL}=false -o yaml"
            " | oc apply -f -",
        ]
    else:
        lines += [
            # terraform's plan asks for "yes" on stdin before it applies.
            f"printf 'yes\\n' | python3 bootstrap.py {args} --skip-ignition --skip-dns --skip-argocd"
            f" --csr-timeout {int(csr_timeout_minutes)}",
            # The proof a later run resumes on. The VMs stand either way, so a hub API
            # that stays down does not fail the Job: that run is then refused by prepare.
            "for i in 1 2 3 4 5; do",
            f"  if oc label --overwrite secret {q(secret)} {INSTALLED_LABEL}=true; then exit 0; fi",
            "  sleep 10",
            "done",
            f'echo "WARNING: installed, but Secret {secret} could not be labelled {INSTALLED_LABEL}=true" >&2',
        ]
    return "\n".join(lines) + "\n"


def _labels(cluster: str, step: InstallerStep | None = None) -> dict[str, str]:
    labels = {APP_LABEL: APP_VALUE, CLUSTER_LABEL: cluster}
    if step is not None:
        labels[STEP_LABEL] = step.value
    return labels


def pvc_manifest(cluster: str, *, size: str, storage_class: str) -> dict[str, Any]:
    spec: dict[str, Any] = {"accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": size}}}
    if storage_class:
        spec["storageClassName"] = storage_class
    return {
        "apiVersion": "v1",
        "kind": "PersistentVolumeClaim",
        "metadata": {"name": pvc_name(cluster), "labels": _labels(cluster)},
        "spec": spec,
    }


def config_map_manifest(cluster: str, text: str) -> dict[str, Any]:
    return {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {
            "name": config_map_name(cluster),
            "labels": _labels(cluster),
            "annotations": {"redbull.io/config-digest": config_digest(text)},
        },
        "data": {CLUSTER_FILE: text},
    }


def job_manifest(
    cluster: str,
    step: InstallerStep,
    run_token: str,
    *,
    image: str,
    service_account: str,
    secret_name: str,
    trust_bundle: bool,
    sites_config_map: str,
    active_deadline_seconds: int,
    csr_timeout_minutes: int,
) -> dict[str, Any]:
    """The Job: one attempt (backoffLimit 0 — a retried terraform is the person's call), kept 7 days.

    `trust_bundle`: whether the install Secret has one (see the module doc)."""
    keys = [k for k in _CONFIG_FILES if trust_bundle or k != TRUST_BUNDLE_KEY]
    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {"name": job_name(cluster, step, run_token), "labels": _labels(cluster, step)},
        "spec": {
            "backoffLimit": 0,
            "activeDeadlineSeconds": int(active_deadline_seconds),
            "ttlSecondsAfterFinished": 7 * 24 * 3600,
            "template": {
                "metadata": {"labels": _labels(cluster, step)},
                "spec": {
                    "restartPolicy": "Never",
                    "serviceAccountName": service_account,
                    "containers": [{
                        "name": "bootstrap-installer",
                        "image": image,
                        "workingDir": "/app",
                        "command": ["/bin/sh", "-c"],
                        "args": [job_script(cluster, step, csr_timeout_minutes=csr_timeout_minutes)],
                        "env": [{
                            "name": "VSPHERE_PASSWORD",
                            "valueFrom": {"secretKeyRef": {"name": secret_name, "key": VSPHERE_PASSWORD_KEY}},
                        }],
                        "resources": {
                            "requests": {"cpu": "500m", "memory": "1Gi"},
                            "limits": {"memory": "4Gi"},
                        },
                        "volumeMounts": [
                            {"name": "work", "mountPath": WORK_MOUNT},
                            {"name": "cluster", "mountPath": CLUSTER_MOUNT, "readOnly": True},
                            {"name": "sites", "mountPath": SITES_MOUNT, "readOnly": True},
                            *({"name": "install", "mountPath": f"{CONFIG_DIR}/{_CONFIG_FILES[key]}",
                               "subPath": key, "readOnly": True} for key in keys),
                        ],
                    }],
                    "volumes": [
                        {"name": "work", "persistentVolumeClaim": {"claimName": pvc_name(cluster)}},
                        {"name": "cluster", "configMap": {"name": config_map_name(cluster)}},
                        {"name": "sites", "configMap": {"name": sites_config_map}},
                        {"name": "install", "secret": {"secretName": secret_name}},
                    ],
                },
            },
        },
    }


def job_outcome(job: dict[str, Any]) -> str:
    """`succeeded`, `failed` or `running`, from the Job's conditions and counts."""
    status = job.get("status") or {}
    for condition in status.get("conditions") or []:
        if condition.get("status") == "True" and condition.get("type") in ("Complete", "SuccessCriteriaMet"):
            return "succeeded"
        if condition.get("status") == "True" and condition.get("type") == "Failed":
            return "failed"
    if status.get("succeeded"):
        return "succeeded"
    if status.get("failed"):
        return "failed"
    return "running"


def other_runs_active(jobs: list[dict[str, Any]], run_token: str) -> list[str]:
    """The names of the cluster's Jobs still active that are not this run's."""
    names = [str(j["metadata"]["name"]) for j in jobs if job_outcome(j) == "running"]
    return sorted(name for name in names if not name.endswith(f"-{run_token}"))


def pod_started(pods: list[dict[str, Any]]) -> bool:
    return any((pod.get("status") or {}).get("phase", "Pending") != "Pending" for pod in pods)


def start_problem(pods: list[dict[str, Any]], waited_seconds: float) -> str | None:
    """Why a Job's pod that has not started will not — None while it still may."""
    status = (pods[-1].get("status") or {}) if pods else {}
    waiting = [((c.get("state") or {}).get("waiting") or {}) for c in status.get("containerStatuses") or []]
    unmet = [c for c in status.get("conditions") or [] if c.get("type") == "PodScheduled" and c.get("status") != "True"]
    seen = next((w for w in (*waiting, *unmet) if w.get("reason")), {})
    if seen.get("reason") not in _HOPELESS_WAITS and waited_seconds < POD_START_MINUTES * 60:
        return None
    if not pods:
        return "it has no pod"
    return f"its pod is Pending: {seen.get('reason') or 'no reason given'} {str(seen.get('message') or '')[:300]}".strip()


def bounded_log_tail(text: str) -> str:
    """The last LOG_TAIL_LINES lines, at most LOG_TAIL_CHARS characters, secrets masked."""
    lines = text.splitlines()[-LOG_TAIL_LINES:]
    tail = "\n".join(lines)[-LOG_TAIL_CHARS:]
    return _mask(tail)


_SECRETISH = re.compile(r"(?i)(password|token|secret|pullSecret)(\s*[:=]\s*)(\S+)")


def _mask(text: str) -> str:
    return _SECRETISH.sub(lambda m: f"{m.group(1)}{m.group(2)}***", text)


def site_profile_present(sites: dict[str, str], site: str) -> bool:
    """Whether the sites ConfigMap holds `<site>.yaml` (bootstrap-installer's site profile)."""
    return f"{site}.yaml" in sites


def marked_installed(secret: dict[str, Any] | None) -> bool:
    """Whether an install Job of this cluster finished (it labels the kubeconfig Secret)."""
    return (((secret or {}).get("metadata") or {}).get("labels") or {}).get(INSTALLED_LABEL) == "true"


def outside_segment(ips: list[str], segment: str) -> list[str]:
    """The node IPs that are not in the segment."""
    network = ipaddress.ip_network(segment, strict=False)
    return [ip for ip in ips if ipaddress.ip_address(ip) not in network]


def expected_ips(context_text: str | None) -> list[str]:
    """The node IPs the prepare Job stored (control plane, infra, compute), from cluster-context.yaml."""
    if not context_text:
        return []
    try:
        context = yaml.safe_load(context_text) or {}
    except yaml.YAMLError:
        return []
    if not isinstance(context, dict):
        return []
    ips: list[str] = []
    for key in ("control_plane_ips", "infra_ips", "compute_ips"):
        value = context.get(key) or []
        if isinstance(value, list):
            ips += [str(ip) for ip in value if ip]
    return ips
