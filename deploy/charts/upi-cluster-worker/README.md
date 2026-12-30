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
    dns_update_server: <dns server>        # takes the Jobs' own records
  sites:
    <site>:
      vcenter: ...
      base_domain: ...
      openshift_version: "4.22.30"                     # exactly the release in the mirror
      vsphere_insecure_skip_verify: true               # only for a self-signed vCenter
```

- **The port group needs no setting.** The Job asks the site's vCenter for the port group whose name is the
  segment's EPG, or whose path ends in it (`tenant|app|<EPG>`, as Cisco ACI names them). None, or several,
  stops the run at `prepare`, before any VM, with the names it found. For several, set the site's
  `vm_network_template: "tenant|app|{epg_name}"`, with the fields of `vmNetworkTemplate`, or a request's own
  `vm_network`. The search needs an `installer.image` of 2026-12-30 or newer; an older one takes only the
  whole name.
- **`dns_update_server`**: bootstrap-installer adds `api`, `api-int` and the nodes' A and PTR records with
  `nsupdate`. In a pod, `nsupdate` asks the cluster's CoreDNS which server has a zone, and CoreDNS says
  it has every `in-addr.arpa` one itself: the PTR updates go there and fail with `NOTIMP`. With this key
  they go to the server it names, one that takes dynamic updates.
- **`vsphere_insecure_skip_verify: true`**: for a vCenter whose CA is not in `additional-trust-bundle.pem`.
  Without either, the port group is not searched, and must be named whole.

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

## An install that failed half way

Fix the cause and start the cluster again. `prepare` finds what terraform made on the work volume, keeps
the ignition configs, and `install` makes what is missing. It is **refused**, with the reason in the Job's
log, when that is not safe: a setting the VMs already carry changed (addresses, version, template, mirrors,
network, time servers), or the ignition configs are over 12 hours old and the control plane never came up.
Then destroy it first: `bootstrap.py --destroy` on that volume.

## Coming from `upi-provisioning-worker`

That was this chart's name until 2026-12-27. **The old release must go: it polls the same Temporal queue
and takes runs from this one**, with its old code and its own, empty sites. Remove it where it is deployed
from (its Argo CD Application or Helm release). Its objects:

| kind | name |
|---|---|
| Deployment | `upi-provisioning-worker` |
| ConfigMap | `upi-provisioning-config`, `upi-provisioning-sites` |
| ServiceAccount | `upi-provisioning-worker`, `upi-provisioning-installer` |
| Role, RoleBinding | `upi-provisioning-worker`, `upi-provisioning-worker-installer`; in Argo CD's namespace `upi-provisioning-worker-argocd` |

Keep everything named `upi-<cluster>-…`: the clusters' work volumes and kubeconfigs, which this release uses.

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
