# server-lifecycle-worker

The add-server-to-mce activity worker. **One release per MCE cluster, installed
inside that MCE.** It dials out to the hub's Temporal, polls
`server-lifecycle-activity-<mceCluster>`, and creates BareMetalHosts, Secrets
and NMStateConfigs on its own cluster as its own ServiceAccount — no kubeconfig
of any cluster is stored anywhere.

This README covers deploying the worker on remote MCEs that reach the hub's
Temporal **over TLS through an OpenShift Route with HTTP/2 enabled**.

---

## Architecture

```
MCE worker ──TLS + HTTP/2 :443──► hub router (reencrypt, HTTP/2 on) ──TLS + HTTP/2──► temporal-frontend:7233
hub clients ─────────────────────────── TLS ─────────────────────────────────────────► temporal-frontend:7233
```

- Workers only make **outbound** connections to the hub. Nothing on an MCE is
  exposed, and the hub never connects to an MCE.
- Temporal decides which worker gets a task by **task queue name**: a run for
  MCE `X` sends its cluster work to `server-lifecycle-activity-X`, which only
  the worker with `mceCluster: X` polls.
- **One certificate** (signed by a static CA) is used both by Temporal and by
  the Route. Workers and hub clients trust the **CA**, so the certificate
  renewing never requires a change on any client.
- Once Temporal has TLS, port 7233 accepts TLS only, so the clients already on
  the hub switch to TLS in the same window (step 3).

| Component | Changes |
|---|---|
| Hub router (default IngressController) | HTTP/2 enabled (cluster-wide) |
| Temporal | TLS on the frontend |
| Hub clients (orchestrator, API, hub workers, Temporal UI) | CA + two env vars |
| MCEs | This chart, with TLS values |

**Placeholders** used below: `<hub-domain>` (the hub's cluster domain, so the
Route host is `temporal-grpc.apps.<hub-domain>`), `<mce-egress-cidrs>` (the
MCEs' egress IPs, space-separated), `<tag>` (an image tag that includes TLS
support).

---

## Prerequisites

- OpenShift 4.19+ on the hub (for `spec.tls.externalCertificate` on Routes).
- cert-manager on the hub.
- Images built from a commit that includes `shared/temporal_client.py`
  (TLS support). Older images ignore the `TEMPORAL_TLS_*` settings.
- DNS on the MCEs resolves `*.apps.<hub-domain>`.
- Network: MCE nodes (or their EgressIPs) → hub ingress VIP, **TCP 443**,
  return traffic allowed, idle timeout above 30 s (the SDK pings every 30 s).

---

## Step 0 — Deploy images with TLS support (no behaviour change)

Roll the new images out to the hub first. With no `TEMPORAL_TLS_*` values set
they connect exactly as before, so this step is safe on its own.

## Step 1 — CA and certificate (hub, namespace `temporal`)

Create the CA **once**, on a workstation. It lasts 20 years so the 10-year
certificate it signs fits inside it (a certificate can never outlive its CA).

```bash
openssl req -x509 -new -nodes -newkey ec -pkeyopt ec_paramgen_curve:P-256 \
  -keyout ca.key -out ca.crt -days 7300 \
  -subj "/CN=redbull-temporal-ca" \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign"
```

Keep `ca.key` offline and backed up: anyone holding it can mint certificates
the workers will trust. `ca.crt` is public.

```yaml
# The CA. Holds a PRIVATE key → deliver as a SealedSecret / ExternalSecret,
# never as plain YAML in git.
apiVersion: v1
kind: Secret
metadata:
  name: temporal-ca
  namespace: temporal
type: kubernetes.io/tls
data:
  tls.crt: <base64 of ca.crt>
  tls.key: <base64 of ca.key>
---
# cert-manager SIGNS with this CA and never renews it, so the CA the clients
# hold never changes.
apiVersion: cert-manager.io/v1
kind: Issuer
metadata:
  name: temporal-ca
  namespace: temporal
spec:
  ca:
    secretName: temporal-ca
---
# ONE certificate for Temporal and the Route: every name a client dials.
apiVersion: cert-manager.io/v1
kind: Certificate
metadata:
  name: temporal-frontend-tls
  namespace: temporal
spec:
  secretName: temporal-frontend-tls          # tls.crt, tls.key, ca.crt
  dnsNames:
    - temporal-grpc.apps.<hub-domain>        # MCE workers, through the Route
    - temporal-frontend.temporal.svc         # hub clients
    - temporal-frontend.temporal.svc.cluster.local
  duration: 87600h                           # 10 years
  renewBefore: 720h                          # renewed 30 days before expiry
  privateKey:
    algorithm: ECDSA
    size: 256
    rotationPolicy: Always                   # fine: clients trust the CA, not this key
  issuerRef:
    name: temporal-ca
    kind: Issuer
```

Check:

```bash
oc wait certificate/temporal-frontend-tls -n temporal --for=condition=Ready --timeout=120s
```

## Step 2 — TLS on Temporal (Temporal release values)

> **Steps 2 and 3 are one maintenance window.** From the moment Temporal's
> frontend switches to TLS until the hub clients restart with the CA, they
> cannot reach Temporal. Running workflows are safe — their state is in
> Temporal's database — and continue once workers reconnect.

Shape for the official `temporalio/temporal` chart. Other charts use different
keys for the same two things: mount the Secret into **every** Temporal pod, and
put the `tls` block into Temporal's server config under `global`.

```yaml
server:
  additionalVolumes:
    - name: temporal-tls
      secret:
        secretName: temporal-frontend-tls
  additionalVolumeMounts:
    - name: temporal-tls
      mountPath: /certs
      readOnly: true
  config:
    tls:                                 # rendered as global.tls in Temporal's config
      refreshInterval: 1h                # picks up renewals without a restart
      frontend:
        server:
          certFile: /certs/tls.crt
          keyFile: /certs/tls.key
          requireClientAuth: false
        client:                          # Temporal's own services calling the frontend
          serverName: temporal-frontend.temporal.svc
          rootCaFiles:
            - /certs/ca.crt
```

If Temporal runs the `auto-setup` image, check its startup logs after the
switch: it registers the `default` namespace against the frontend and needs
the same CA if that step now fails.

## Step 3 — Hub clients switch to TLS (same window as step 2)

### 3a. The CA in the workflow namespace (public → ConfigMap)

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: temporal-ca
  namespace: redbull-workflows
data:
  ca.crt: |
    -----BEGIN CERTIFICATE-----
    <contents of ca.crt>
    -----END CERTIFICATE-----
```

### 3b. Two keys in the global config every hub client reads

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: workflows-orchestrator-config
  namespace: redbull-workflows
data:
  TEMPORAL_HOST: temporal-frontend.temporal.svc.cluster.local:7233
  TEMPORAL_NAMESPACE: default
  SEGMENTS_MANAGER_URL: http://segments-manager.segments-manager.svc.cluster.local:8000
  TEMPORAL_TLS_CA: /etc/temporal-tls/ca.crt                  # new
  TEMPORAL_TLS_SERVER_NAME: temporal-frontend.temporal.svc   # new
```

### 3c. The CA mounted in each hub Deployment

`workflows-orchestrator`, `workflows-orchestrator-api`,
`segment-lifecycle-worker`, `server-lifecycle-worker` (the hub's own) and
`server-provisioning-worker` — the same patch in each chart:

```yaml
spec:
  template:
    spec:
      volumes:
        - name: temporal-ca
          configMap:
            name: temporal-ca
      containers:
        - name: <container name>
          volumeMounts:
            - name: temporal-ca
              mountPath: /etc/temporal-tls
              readOnly: true
```

### 3d. Temporal UI (namespace `temporal`)

```yaml
spec:
  template:
    spec:
      volumes:
        - name: temporal-tls
          secret:
            secretName: temporal-frontend-tls
            items:
              - {key: ca.crt, path: ca.crt}
      containers:
        - name: ui
          env:
            - {name: TEMPORAL_TLS_CA, value: /certs/ca.crt}
            - {name: TEMPORAL_TLS_SERVER_NAME, value: temporal-frontend.temporal.svc}
            - {name: TEMPORAL_TLS_ENABLE_HOST_VERIFICATION, value: "true"}
          volumeMounts:
            - name: temporal-tls
              mountPath: /certs
              readOnly: true
```

### 3e. Restart and check

```bash
oc rollout restart deploy -n redbull-workflows
oc logs -n redbull-workflows deploy/workflows-orchestrator --tail=20     # no connection errors
oc logs -n temporal deploy/temporal-frontend --tail=50 | grep -i -E 'tls|error'
```

## Step 4 — HTTP/2 on the hub router

Only on the **hub**, and only on the IngressController that serves the
Temporal Route (normally `default`). Nothing is needed on the MCEs.

```yaml
apiVersion: operator.openshift.io/v1
kind: IngressController
metadata:
  name: default
  namespace: openshift-ingress-operator
  annotations:
    ingress.operator.openshift.io/default-enable-http2: "true"
```

Annotate the existing object rather than applying a whole IngressController:

```bash
oc annotate ingresscontroller default -n openshift-ingress-operator \
  ingress.operator.openshift.io/default-enable-http2=true
oc rollout status deploy/router-default -n openshift-ingress
```

The router pods restart once; long-lived connections through the router are
reset at that moment. HTTP/2 is used only for routes with their own
certificate — routes on the default `*.apps` certificate keep HTTP/1.1.

## Step 5 — Reencrypt Route to Temporal (hub, namespace `temporal`)

```yaml
# Lets the router read the certificate Secret (externalCertificate).
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: router-read-temporal-frontend-tls
  namespace: temporal
rules:
  - apiGroups: [""]
    resources: [secrets]
    resourceNames: [temporal-frontend-tls]
    verbs: [get, list, watch]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: router-read-temporal-frontend-tls
  namespace: temporal
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: router-read-temporal-frontend-tls
subjects:
  - kind: ServiceAccount
    name: router
    namespace: openshift-ingress
---
apiVersion: route.openshift.io/v1
kind: Route
metadata:
  name: temporal-frontend-grpc
  namespace: temporal
  annotations:
    # The router parses HTTP in reencrypt mode; its default 30 s server
    # timeout is shorter than a worker's ~70 s long poll.
    haproxy.router.openshift.io/timeout: 5m
    # Temporal has no authentication of its own: admit only the MCEs.
    haproxy.router.openshift.io/ip_whitelist: "<mce-egress-cidrs>"
spec:
  host: temporal-grpc.apps.<hub-domain>
  to:
    kind: Service
    name: temporal-frontend
  port:
    targetPort: 7233              # or the Service port's name, e.g. grpc-rpc
  tls:
    termination: reencrypt
    externalCertificate:
      name: temporal-frontend-tls   # the certificate workers see; renewals picked up automatically
    destinationCACertificate: |     # the router verifies Temporal's certificate with your CA
      -----BEGIN CERTIFICATE-----
      <contents of ca.crt>
      -----END CERTIFICATE-----
    insecureEdgeTerminationPolicy: None
```

## Step 6 — Install this chart on each MCE

The Temporal and TLS values are the **same for every MCE** — put them once in
the chart's `values.yaml`:

```yaml
image:
  tag: <tag>
temporal:
  host: temporal-grpc.apps.<hub-domain>:443
  namespace: default              # the TEMPORAL namespace, must match the hub
  tls:
    enabled: true
    serverName: temporal-grpc.apps.<hub-domain>
    caCert: |
      -----BEGIN CERTIFICATE-----
      <contents of ca.crt>
      -----END CERTIFICATE-----
serverScan:
  url: https://<server-scan-route>/api/v1
```

Per MCE, only what differs (`values-<mce>.yaml`):

```yaml
mceCluster: ocp4-mce-site1-a      # unique per MCE; = the Segments Manager's cluster_name
credentials:
  existingSecret: server-lifecycle-credentials   # from SealedSecret / ExternalSecret
rbac:
  targetNamespaces:
    - <infraenv-namespace>
pxeMap:
  urls:
    site1: http://<pxe-vm-site1>:8080
```

Install with Argo CD (example ApplicationSet in
`deploy/argocd/server-lifecycle-worker-applicationset.yaml`) or by hand:

```bash
helm upgrade --install server-lifecycle-worker deploy/charts/server-lifecycle-worker \
  -n redbull-workflows --create-namespace \
  -f deploy/charts/server-lifecycle-worker/values.yaml \
  -f deploy/charts/server-lifecycle-worker/values-<mce>.yaml
```

The credentials Secret must exist in that namespace first. Its keys:
`SERVER_SCAN_API_TOKEN` (server-scan ADMIN role), `<VENDOR>_BMC_USERNAME` /
`<VENDOR>_BMC_PASSWORD` for HP, DELL, CISCO, INTERSIGHT and KUBEVIRT,
`PXE_MAP_TOKEN`, and `DAY1_GIT_TOKEN` unless `day1.tokenSecret.name` names
another Secret.

### VMs: a KubeVirt InfraEnv (optional)

For an InfraEnv whose `spec.agentLabels` say `redbull.io/size: kv<cpu>`,
add-server-to-mce draws nothing from server-scan: it has **one VM made**
(create-vm, as its child, on a KV cluster of the InfraEnv's zone) and installs
exactly that one. This worker then writes, for the VM:

| object | name | what differs from a bare-metal host |
| --- | --- | --- |
| NMStateConfig | `<vm>` | ONE NIC, `enp1s0`, no bond; the VLAN (`enp1s0.<vlan>`, DHCP) straight on it. Created FIRST |
| Secret | `kubevirt-cred-<vm>` | `KUBEVIRT_BMC_USERNAME` / `KUBEVIRT_BMC_PASSWORD` |
| BareMetalHost | `<vm>` | `bmc.address: redfish-virtualmedia://<host>/redfish/v1/Systems/<vm>`, boot MAC = the VM's |

`<host>` is `kubevirt.bmcHostTemplate` with `{kv_cluster}` replaced by the KV
cluster the VM is on (its day1 file name): the kubevirt-redfish Route of that
cluster. The pattern is `host[:port]` — no scheme, no path — and a value of
another shape stops the worker at start. The system id is the VM's name:
kubevirt-redfish must run `systemIdConvention: legacy` on every KV cluster.

Nothing new in the RBAC (the same three resources) and nothing new on the
network for this worker: it never calls Redfish itself. **Ironic on this MCE
does**, so the MCE must reach each KV cluster's kubevirt-redfish Route, and
kubevirt-redfish must reach this MCE's Ironic for the discovery ISO.

The three values are **optional**: without them a VM install fails at its first
step with `KubevirtBmcNotConfiguredError`, before any VM is made, and every
other workflow is unaffected. Set the two credentials in the Secret before, or
with, the image that reads them.

### STANDALONE servers: one BMC login per server (optional)

A STANDALONE machine (server-scan's standalone Redfish collector) is installed
over IPMI on port 623 and PXE-boots like a UCS blade, so its site needs a
`pxeMap.urls` entry and the MCE must reach its BMC on UDP 623. Its login is its
own, kept in a second Secret, two keys per server, the name lowercased. Either
the chart renders it from values — in git, as `stringData` — one entry per
server:

```yaml
standaloneBmc:
  create: true
  servers:
    ocp-c200-mtl-five-sa0001:
      username: ADMIN
      password: "..."
    ocp-c200-mtl-five-sa0002:
      username: ADMIN
      password: "..."
```

which renders Secret `<release>-standalone-bmc` (`server-lifecycle-worker-standalone-bmc`)
with `ocp-c200-mtl-five-sa0001.username`, `….password`, and so on. A later
server is one more entry. The render fails on an entry without both fields, on
a name that is no server name, and on `create` together with `credentialsSecret`.

Or name a Secret made outside the chart (Sealed Secrets, External Secrets,
Vault, `oc create secret`):

```bash
oc -n redbull-workflows create secret generic standalone-bmc-credentials \
  --from-literal=ocp-c200-mtl-five-sa0001.username=ADMIN \
  --from-literal=ocp-c200-mtl-five-sa0001.password='...'
# a later server: add its two keys (oc patch / your ExternalSecret) — no rollout
```

```yaml
standaloneBmc:
  credentialsSecret: standalone-bmc-credentials
```

Either way the chart mounts it read-only at `/etc/standalone-bmc` (no `subPath`, mode
0400, optional) and sets `STANDALONE_BMC_CREDENTIALS_DIR`. The worker reads it on
every install, so an entry added to the Secret is used once the kubelet syncs the
mount (about a minute). Files and not `envFrom` on purpose: env would be one
variable per server, a rollout for each new server, and every password in the
process environment. A server with no entry fails its run at
`checking-bmc-credentials` with `BmcCredentialsMissingError` naming the two keys,
its lock given back, nothing written on the MCE.

### update-nodepool: day1 and Argo CD (optional)

update-nodepool runs on this worker alone: it reads the cluster's day1 file and
commits its NodePools' `replicas` to day1 `main` (`day1.repoUrl`, the token),
reads the NodePools, and syncs the cluster's Argo CD Application in
`argo.namespace`. The day1 values are **optional**: without them every other
workflow runs as before and update-nodepool fails at once on this MCE with
`Day1NotConfiguredError`. The pods need network access to the day1 git host.

### RBAC: one Role per InfraEnv namespace, plus one ClusterRole for hosted clusters

`rbac.targetNamespaces` gets a Role each: everything add-server-to-mce and
remove-server-from-mce do happens in an InfraEnv namespace — and uninstall-server-from-hc's
`patch` on agents: the Agent provider's own unbind for an Agent whose Machine
or AgentMachine a broken HyperShift deletion left behind (and the
`redbull.io/uninstalling` label a run started 2026-11-12 – 2026-11-17 still writes). uninstall-server-from-hc reaches
further, so `rbac.hostedClusters` (default `true`) adds a **ClusterRole** —
**a widening, and the widest grant in this chart**:

| group / resource | verbs | why |
|---|---|---|
| `cluster.x-k8s.io` machines | get, list, delete, patch | the Machine behind a hosted node's Agent, found by owner, infrastructureRef or providerID; patch removes the Agent provider's pre-terminate hook from one whose AgentMachine is gone (the provider never can). update-nodepool's scale-down lists a NodePool's Machines (by `hypershift.openshift.io/nodePool`) and patches `cluster.x-k8s.io/delete-machine` onto the ones it chose — named in the request or picked by a policy |
| `capi-provider.agent-install.openshift.io` agentmachines | get, list, delete, patch | found by its `status.agentRef` — the only link once the Agent provider starts unbinding; delete one left with no Machine, patch to drop the provider's finalizer from one with no owner Machine at all (the provider keeps it for ever; one whose owner is merely gone it drops itself, and is left to it — re-check on every provider upgrade that this finalizer still guards nothing but the Agent unbind). update-nodepool's scale-down by `server_names` gets each Machine's AgentMachine to reach its Agent (then `get` on that Agent through the InfraEnv namespace's Role) and so the server it is |
| `hypershift.openshift.io` hostedclusters | get, list | found by its control-plane namespace; its `status.kubeconfig` |
| `hypershift.openshift.io` nodepools | get, list | update-nodepool reads a HostedCluster's NodePools: replicas, InfraEnv, scale-down policy. Never written: a replicas change reaches a NodePool as a day1 commit Argo CD applies |
| `""` secrets | get | the HostedCluster's admin kubeconfig — **every Secret on the MCE**; through it update-nodepool's scale-down also reads the hosted cluster's Nodes, Pods and `metrics.k8s.io` NodeMetrics |

With it, a **Role in `argo.namespace`** (default `openshift-gitops`):

| group / resource | verbs | why |
|---|---|---|
| `argoproj.io` applications | get, patch | update-nodepool syncs the cluster's Application to exactly its day1 commit: read it, then patch its `operation` |

Always rendered with `rbac.create` (since 2026-12-14), for add-server-to-mce's
check of the Assisted Installer before anything is allocated
(`check_assisted_service`, phase `checking-assisted-service`) — a ClusterRole
and a Role in `assistedService.namespace` (default `multicluster-engine`):

| group / resource | verbs | why |
|---|---|---|
| `agent-install.openshift.io` agentserviceconfigs, name `agent` only | get | the cluster-scoped config the infrastructure operator deploys the Installer from; absent = the run fails at once |
| `""` pods, in `assistedService.namespace` | list | a Ready pod of `app=assisted-service` and of `app=assisted-image-service`; none = the run waits up to 10 min, then fails |

Ship this chart BEFORE the image: the new image on the old RBAC answers 403
(`BmhPrerequisiteMissingError`), which fails every install at its first step.

They are cluster-wide because a hosted cluster's Machines live in its
control-plane namespace (`<hc-ns>-<hc>`) and its kubeconfig in the
HostedCluster's own, neither of which is an InfraEnv namespace or named in
the request. On an MCE that runs no hosted clusters, set
`rbac.hostedClusters: false`; uninstall-server-from-hc then fails its inspection of
any host with an Agent (a 403 on the AgentMachine list, before anything is
written), so take inventory hosts out there with remove-server-from-mce.

The Node check reaches the hosted API server through its in-cluster Service,
`https://kube-apiserver.<hc-ns>-<hc>.svc:6443`, so this worker's pods need
network access to that Service — check NetworkPolicies on the control-plane
namespaces if `check_hosted_node` keeps retrying `HostedClusterUnreachableError`.

---

## Verify

From an MCE (a node or a pod):

```bash
# The router offers HTTP/2 and presents a certificate your CA signed
openssl s_client -connect temporal-grpc.apps.<hub-domain>:443 \
  -servername temporal-grpc.apps.<hub-domain> -CAfile ca.crt -alpn h2 </dev/null \
  | grep -E 'ALPN protocol|Verify return code'
#   expect: "ALPN protocol: h2" and "Verify return code: 0 (ok)"

# A Temporal call end to end
temporal operator cluster health --address temporal-grpc.apps.<hub-domain>:443 \
  --tls --tls-ca-path ca.crt --tls-server-name temporal-grpc.apps.<hub-domain>
#   expect: SERVING
```

On the hub, each MCE worker polls its own queue:

```bash
temporal task-queue describe \
  --task-queue server-lifecycle-activity-<mceCluster> --task-queue-type activity
```

| Symptom | Likely cause |
|---|---|
| `No ALPN negotiated` / `http/1.1` | HTTP/2 not enabled (step 4), or the Route has no own certificate (step 5) |
| `Verify return code` not 0 | Wrong CA on the client, or the certificate lacks the Route host (step 1) |
| Worker logs TLS / handshake errors | Image without TLS support, or `tls.caCert` missing / wrong |
| Router returns 503 | Router cannot verify Temporal (`destinationCACertificate`), or Temporal TLS not on |
| Workers reconnect every ~30 s | Raise `haproxy.router.openshift.io/timeout`; if it persists, the IngressController `tuningOptions.clientTimeout` |
| A run sits in one phase, `activity_queue` named | No worker polls that MCE's queue — check `mceCluster` and the worker's logs |

---

## Certificate lifetime

| Item | Lifetime | When it changes | Client change needed |
|---|---|---|---|
| CA (`ca.crt` / `ca.key`) | 20 years | Only when you replace it | Yes, once: put old + new CA side by side in `caCert` / the ConfigMap, then switch the Issuer |
| Temporal / Route certificate | 10 years, renewed 30 days before expiry | Automatically, by cert-manager | **None** — Temporal reloads it (`refreshInterval`), the router reads it (`externalCertificate`) |

## Rollback

1. Remove the TLS block from Temporal (step 2) and the two `TEMPORAL_TLS_*`
   keys (step 3b); restart Temporal and `oc rollout restart deploy -n redbull-workflows`.
2. Delete the Route and RBAC (step 5).
3. Optionally remove HTTP/2:
   `oc annotate ingresscontroller default -n openshift-ingress-operator ingress.operator.openshift.io/default-enable-http2-`

## Chart values

| Value | Required | Meaning |
|---|---|---|
| `mceCluster` | yes | The MCE this worker serves; names its queue. Unique per MCE |
| `temporal.host` | yes | `host:port` of Temporal as reachable from this MCE |
| `temporal.namespace` | | Temporal namespace (default `default`) |
| `temporal.tls.enabled` | | TLS to Temporal (required through a Route) |
| `temporal.tls.caCert` | with TLS | PEM of the CA that signed Temporal's / the Route's certificate |
| `temporal.tls.serverName` | | Name verified and sent as SNI; defaults to the host part of `temporal.host` |
| `serverScan.url` | yes | server-scan base URL including `/api/v1` |
| `pxeMap.urls` | | Site → PXE VM base URL, for IPMI (UCS, STANDALONE) servers |
| `credentials.existingSecret` | | Secret with server-scan token, BMC credentials, PXE token, day1 token |
| `standaloneBmc.credentialsSecret` | | A SEPARATE Secret of STANDALONE servers' own BMC logins, `<server>.username` / `<server>.password`, mounted at `/etc/standalone-bmc`; empty (and no `create`) = no STANDALONE install on this MCE |
| `standaloneBmc.create` | `false` | Render that Secret from `standaloneBmc.servers` instead (`<release>-standalone-bmc`, `stringData`, in git); not with `credentialsSecret` |
| `standaloneBmc.servers` | `{}` | With `create`: `<server name>: {username, password}`, one entry per STANDALONE server |
| `day1.repoUrl` | | update-nodepool's day1 repo, `https://`; empty = update-nodepool refused on this MCE |
| `day1.validateCommand` | | Run in the clone before the replicas push |
| `day1.tokenSecret.name` / `.key` | | An existing Secret holding `DAY1_GIT_TOKEN`, instead of the credentials Secret |
| `assistedService.namespace` | | Where assisted-service and assisted-image-service run (`multicluster-engine`): the pods add-server-to-mce checks before it allocates |
| `argo.namespace` / `argo.valuesRef` | | Where the hosted clusters' Applications live (`openshift-gitops`), and their day1 source's `ref` (`values`) |
| `rbac.targetNamespaces` | | InfraEnv namespaces the worker may write to |
| `rbac.hostedClusters` | | The hosted-cluster ClusterRole (Machines, AgentMachines, HostedClusters, NodePools, Secrets get) and the Argo CD Role; default `true` |
| `image.repository` / `image.tag` | | Mirror path and tag in a disconnected environment |
| `replicaCount` | | Pods polling the same queue (load sharing + failover) |

## Powering a removed DELL host on (remove-server-from-mce, 2026-12-27)

remove-server-from-mce ends by powering a **DELL** host back on through its iDRAC, so
the iDRAC learns the host's NICs and the switch port comes up (metal3 left it off).
Unlike everything above, **this worker calls the BMC itself**:

| what | needs |
| --- | --- |
| network | **TCP 443** from this worker's pod to each Dell iDRAC (the BareMetalHost's `spec.bmc.address`; server-scan's BMC host for a host with none). Without it the step times out after 10 min and is reported in `power_on_failed`; the removal still completes |
| credentials | the `DELL_BMC_USERNAME` / `DELL_BMC_PASSWORD` pair the install already uses; no new key |
| RBAC | nothing new (no Kubernetes call) |
| other vendors | skipped; only DELL is powered on |
