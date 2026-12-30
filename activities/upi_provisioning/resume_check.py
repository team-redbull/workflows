"""Whether an install that stopped half way goes on from its work volume. Runs IN the prepare Job.

installer_job.job_script gives this file's source to the Job's python3, so it uses nothing but the
standard library and PyYAML: the image is bootstrap-installer's, not the worker's.

  exit 0        terraform made nothing there: prepare from the start.
  exit RESUME   keep the ignition configs. The install Job's terraform makes what is missing.
  exit REFUSED  neither is safe. The reason is in the log, and the volume is left as it is.

terraform is applied without a person reading its plan. So a setting the ignition configs or the VMs
already carry (FIXED_KEYS) must not have changed since: for some of them terraform would replace the
VMs, the others it would leave out without a word. What may be corrected between two runs is the rest:
the port group, the DNS server, the credentials, the sizes.
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

import yaml

REFUSED = 3
RESUME = 10

FIXED_KEYS = (
    "segment", "gateway", "infra_ips", "control_plane_ips", "bootstrap_ip", "compute_ips", "base_domain",
    "openshift_version", "vm_template", "network_type", "cilium_image_registry", "cilium_values",
    "cluster_network_cidr", "cluster_network_host_prefix", "service_network_cidr", "image_mirrors",
    "dns_servers", "ntp_servers", "node_mtu",
)
FILES = ("cluster-context.yaml", "auth/kubeconfig", "ignition/bootstrap.ign", "ignition/master.ign", "ignition/worker.ign")
# The certificates in the ignition configs live 24 h; Red Hat: use them within 12.
MAX_AGE_HOURS = 12


class Refused(Exception):
    pass


def say(text: str) -> None:
    print(text, file=sys.stderr)  # conventions: allow AC003 — the Job's log: this runs there, not in the worker


def made(tfstate: Path) -> list[str]:
    """The types of what terraform made and still lists. What it only looked up is not among them."""
    if not tfstate.exists() or not tfstate.stat().st_size:
        return []
    try:
        resources = json.loads(tfstate.read_text()).get("resources") or []
        return [str(r["type"]) for r in resources if r.get("mode") != "data"]
    except (ValueError, KeyError, AttributeError, TypeError):
        raise Refused(f"{tfstate} cannot be read, so what terraform made is not known.") from None


def marked_installed(secret: str, label: str) -> bool:
    path = label.replace(".", "\\.")
    result = subprocess.run(["oc", "get", "secret", secret, "--ignore-not-found", "-o", f"jsonpath={{.metadata.labels.{path}}}"],
                            capture_output=True, text=True)
    if result.returncode:
        raise Refused(f"Secret {secret} could not be read: {result.stderr.strip()[-300:]}")
    return result.stdout.strip() == "true"


def configured_now(cluster: str, config: str) -> dict[str, Any]:
    """The cluster's context as bootstrap-installer makes it from today's configuration, beside the volume."""
    with tempfile.TemporaryDirectory() as beside:
        result = subprocess.run([sys.executable, "bootstrap.py", "--config", config, "--work-dir", beside, "--skip-ignition",
                                 "--skip-dns", "--skip-terraform", "--skip-argocd"], capture_output=True, text=True)
        if result.returncode:
            say(result.stdout[-3000:] + result.stderr[-3000:])
            raise Refused("bootstrap-installer refuses today's configuration, for the reason above. Correct it.")
        return yaml.safe_load((Path(beside) / cluster / "cluster-context.yaml").read_text())


def changed(before: dict[str, Any], now: dict[str, Any]) -> list[str]:
    return [key for key in FIXED_KEYS if (before.get(key) or None) != (now.get(key) or None)]


def runs_without_bootstrap(kubeconfig: Path) -> bool:
    """The cluster's own mark that its control plane has taken over: its certificates renew themselves."""
    result = subprocess.run(["oc", f"--kubeconfig={kubeconfig}", "get", "configmap", "bootstrap", "-n", "kube-system",
                             "--request-timeout=20s", "-o", "jsonpath={.data.status}"], capture_output=True, text=True)
    return result.returncode == 0 and result.stdout.strip() == "complete"


def check(work: Path, config: str, secret: str, label: str) -> int:
    types = made(work / "terraform.tfstate")
    if not types:
        return 0
    if marked_installed(secret, label):
        raise Refused("its install finished, but its API does not answer. If the cluster still exists: bring its "
                      "API back and run this again, which then installs nothing.")
    missing = [name for name in FILES if not (work / name).is_file()]
    if missing:
        raise Refused(f"terraform made something for it, but {', '.join(missing)} is not in {work}.")
    fixed = changed(yaml.safe_load((work / "cluster-context.yaml").read_text()), configured_now(work.name, config))
    if fixed:
        raise Refused(f"{', '.join(fixed)} changed since its VMs were prepared, and they cannot take that any more. "
                      "To go on with these VMs, set the old value again.")
    hours = (time.time() - (work / "ignition" / "bootstrap.ign").stat().st_mtime) / 3600
    if hours > MAX_AGE_HOURS and not runs_without_bootstrap(work / "auth" / "kubeconfig"):
        raise Refused(f"its ignition configs are {hours:.0f} hours old and its control plane never took over from the "
                      f"bootstrap: past {MAX_AGE_HOURS} hours their certificates are too old to install with.")
    say(f"RESUME: terraform already made {len(types)} things ({', '.join(sorted(set(types)))}). The ignition configs "
        "stay, and the install step makes what is missing")
    return RESUME


def main() -> int:
    work, config, secret, label = sys.argv[1:]
    try:
        return check(Path(work), config, secret, label)
    except Refused as reason:
        say(f"REFUSED: {reason} To start over instead: destroy it first (bootstrap.py --destroy, on this volume)")
        return REFUSED


if __name__ == "__main__":
    sys.exit(main())
