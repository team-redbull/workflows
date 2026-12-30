# upi-cluster-worker

The upi-lifecycle domain's HUB limb: ONE release, on the hub, in the workflows
namespace. It serves `create-upi-cluster` (docs/site/upi-lifecycle/create-upi-cluster.html).
Vendor it into redbull-platform as `gitops/charts/upi-cluster-worker/` with its
`gitops/services/upi-cluster-worker/app.yaml` to deploy it (CLAUDE.md §1).

Before it: the Secret `installer.secretName` (`pull-secret.json`, `ssh.pub`,
`vsphere-password`, `dns-api-token`, `dhcp-api-token` and, only if the mirror registry or vCenter has a private CA,
`additional-trust-bundle.pem` — vCenter's certificate is then checked against that
file alone, so it must hold vCenter's CA too), and `installer.sites` filled with
bootstrap-installer's site profiles. The Jobs mount the Secret's files one by one at
the fixed paths bootstrap-installer reads (`/app/config/pull-secret.json`,
`ssh-public-key.pub`, `additional-trust-bundle.pem`); a run is refused while a
required key is missing. The site profile alone says which vCenter, which OpenShift
release and which APIs are used, and which mirror `openshift-install` is taken from: a
request cannot, not even with its own `image_mirrors`.

## Site profiles

`installer.sites.<site>` is one site's profile; `installer.defaults` holds what every site
shares, once: `image_mirrors`, the APIs, the DNS servers. A site's own key wins whole (a list
or a map is replaced, not merged). Both stand over the image's `config/defaults.yaml`, whose
mirrors are only examples.

```yaml
installer:
  defaults:
    image_mirrors: [...]
    dns_api_url: https://<dns record manager>
    dns_api_token_env: DNS_API_TOKEN       # the Secret's key dns-api-token
    dhcp_api_url: https://<dhcp scope manager>
    dhcp_api_token_env: DHCP_API_TOKEN     # the Secret's key dhcp-api-token
    dhcp_lease_duration_days: 8            # the default
    dhcp_failover: {partnerServer: <dhcp server 2>, mode: HotStandby, reservePercent: 5}   # optional
  sites:
    <site>: {vcenter: ..., base_domain: ...}
```

A `*_token_env` value names a key of the install Secret: small letters, `-` for `_`, as
`VSPHERE_PASSWORD` is `vsphere-password`. The worker reads these two tokens and calls the APIs;
the Jobs do not get them. A run is refused before its first Job while a URL or a token is missing.

## What it creates, per cluster (in its namespace)

| object | name | lifetime |
|---|---|---|
| PersistentVolumeClaim | `upi-<cluster>-work` | **kept for ever** — terraform's state is on it. Delete it only after `bootstrap.py --destroy`. |
| ConfigMap | `upi-<cluster>-config` | the cluster YAML bootstrap-installer reads |
| Job | `upi-<cluster>-prepare-<token>`, `upi-<cluster>-install-<token>` | 7 days after it ends. Cancelling a run does not stop its Job; the cluster's next run waits for it |
| Secret | `upi-<cluster>-kubeconfig` | the admin kubeconfig and the cluster's addresses (written by the prepare Job); label `redbull.io/upi-installed: "true"` once an install Job finished — a later run of the cluster then skips both Jobs |
| Secret (Argo CD's namespace) | `cluster-<cluster>` | the Argo CD cluster registration |

Outside the namespace, through the hub's APIs: the DNS records `avi`, `ingress` and `*.apps` of
`<cluster>.<base_domain>`, and the DHCP scope of the cluster's node network. The worker's pod must
reach both APIs.

## RBAC

| who | verbs | resource | used by |
|---|---|---|---|
| worker | get, create | jobs | run_installer_step |
| worker | list | jobs | find_installed_upi_cluster, run_installer_step (is another run's Job of this cluster still active) |
| worker | get, create | persistentvolumeclaims | run_installer_step |
| worker | get, create, update | configmaps | run_installer_step (sites, the cluster YAML) |
| worker | list; get | pods; pods/log | run_installer_step (whether a Job's pod starts, a failed Job's log tail) |
| worker | get | secrets | find_installed_upi_cluster, await_upi_cluster_ready, register_upi_cluster_in_argocd (the kubeconfig); run_installer_step (which keys the install Secret has); ensure_upi_ingress_dns, ensure_upi_dhcp_scope (its two API tokens) |
| worker | get, create, update | secrets in `argocd.namespace` | register_upi_cluster_in_argocd |
| installer Jobs | get, create, patch, update | secrets | the kubeconfig Secret: written by prepare, labelled by install |
