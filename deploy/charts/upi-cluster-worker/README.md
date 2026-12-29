# upi-cluster-worker

The upi-lifecycle domain's HUB limb: ONE release, on the hub, in the workflows
namespace. It serves `create-upi-cluster` (docs/site/upi-lifecycle/create-upi-cluster.html).
Vendor it into redbull-platform as `gitops/charts/upi-cluster-worker/` with its
`gitops/services/upi-cluster-worker/app.yaml` to deploy it (CLAUDE.md §1).

Before it: the Secret `installer.secretName` (`pull-secret.json`, `ssh.pub`,
`vsphere-password` and, only if the mirror registry or vCenter has a private CA,
`additional-trust-bundle.pem` — vCenter's certificate is then checked against that
file alone, so it must hold vCenter's CA too), and `installer.sites` filled with
bootstrap-installer's site profiles. The Jobs mount the Secret's files one by one at
the fixed paths bootstrap-installer reads (`/app/config/pull-secret.json`,
`ssh-public-key.pub`, `additional-trust-bundle.pem`); a run is refused while a
required key is missing. The site profile alone says which vCenter, which OpenShift
release and which APIs are used, and which mirror `openshift-install` is taken from: a
request cannot, not even with its own `image_mirrors`.

## What it creates, per cluster (in its namespace)

| object | name | lifetime |
|---|---|---|
| PersistentVolumeClaim | `upi-<cluster>-work` | **kept for ever** — terraform's state is on it. Delete it only after `bootstrap.py --destroy`. |
| ConfigMap | `upi-<cluster>-config` | the cluster YAML bootstrap-installer reads |
| Job | `upi-<cluster>-prepare-<token>`, `upi-<cluster>-install-<token>` | 7 days after it ends. Cancelling a run does not stop its Job; the cluster's next run waits for it |
| Secret | `upi-<cluster>-kubeconfig` | the admin kubeconfig and the node IPs (written by the prepare Job); label `redbull.io/upi-installed: "true"` once an install Job finished — a later run of the cluster then skips both Jobs |
| Secret (Argo CD's namespace) | `cluster-<cluster>` | the Argo CD cluster registration |

## RBAC

| who | verbs | resource | used by |
|---|---|---|---|
| worker | get, create | jobs | run_installer_step |
| worker | list | jobs | find_installed_upi_cluster, run_installer_step (is another run's Job of this cluster still active) |
| worker | get, create | persistentvolumeclaims | run_installer_step |
| worker | get, create, update | configmaps | run_installer_step (sites, the cluster YAML) |
| worker | list; get | pods; pods/log | run_installer_step (whether a Job's pod starts, a failed Job's log tail) |
| worker | get | secrets | find_installed_upi_cluster, await_upi_cluster_ready, register_upi_cluster_in_argocd (the kubeconfig); run_installer_step (which keys the install Secret has) |
| worker | get, create, update | secrets in `argocd.namespace` | register_upi_cluster_in_argocd |
| installer Jobs | get, create, patch, update | secrets | the kubeconfig Secret: written by prepare, labelled by install |
