# `kubelet-reserved-kv`: system reservation for KubeVirt worker nodepools

| | |
|---|---|
| **What** | A KubeletConfig that reserves CPU and memory for the node's own services, sized by the KubeVirt VM's vCPUs |
| **Applies to** | Hosted-cluster nodepools whose workers are KubeVirt VMs (InfraEnv `<flavor>-kv<cpu>-<zone>`) |
| **Does not apply to** | Bare-metal nodepools: they keep `worker-kubeletconfig-reserved` |
| **OpenShift versions** | 4.16 to 4.22 (the whole fleet) |
| **Code** | day1 `platform-config` (CI, template, size table) and `helm-charts/hostedclusters-setup` (NodePool template) |
| **MRs** | day1: `<link>` · chart: `<link>` · merged on `<date>` |
| **Owner** | `<team / person>` |

---

## 1. In one minute

- A KubeVirt nodepool lists **one config name**: `kubelet-reserved-kv`.
- CI reads the VM size from the nodepool's InfraEnv name (`c200-kv32-az1` → 32 vCPUs) and
  gives the nodepool the matching KubeletConfig, `kubelet-reserved-kv32`.
- The reservation for each size comes from **one table** in day1:

| InfraEnv size | VM (vCPU / memory) | Config the NodePool gets | Reserved CPU | Reserved memory | Ephemeral storage |
|---|---|---|---|---|---|
| `kv8` | 8 / 60 GiB | `kubelet-reserved-kv8` | 500m (6.3%) | 4Gi (6.7%) | 10Gi |
| `kv16` | 16 / 120 GiB | `kubelet-reserved-kv16` | 750m (4.7%) | 5Gi (4.2%) | 10Gi |
| `kv32` | 32 / 240 GiB | `kubelet-reserved-kv32` | 1000m (3.1%) | 6Gi (2.5%) | 10Gi |
| `kv64` | 64 / 480 GiB | `kubelet-reserved-kv64` | 1500m (2.3%) | 8Gi (1.7%) | 10Gi |
| any other | | none: **CI fails** | | | |

VM memory is the platform's rule, 7.5 GiB per vCPU. The percentages are of the VM's size.

- Everything else in the KubeletConfig (image garbage collection) is the same as the
  bare-metal config. No eviction threshold is changed.

---

## 2. Why it exists

### The problem

Until now every nodepool used the same KubeletConfig:

```yaml
systemReserved:
  cpu: 4000m
  memory: 15000Mi
  ephemeral-storage: 10Gi
```

Those numbers were sized for 128-core bare-metal workers, where 4 cores is about 3% of the
node. On an 8-vCPU KubeVirt VM the same reservation takes **half the CPU** and about a
quarter of the memory away from the scheduler.

That caused a real incident. A pool of seven 8-vCPU workers had CPU requests at 99-100%
of allocatable on every node and a large Pending backlog, while the nodes' real CPU use
was 5-9%.

### What a reservation does

The kubelet reports each node's **allocatable** resources to the scheduler:

```
allocatable = capacity - systemReserved - eviction threshold
```

The scheduler places pods by their **requests** against allocatable. A reservation that is
too high wastes capacity that pods could use. One that is too low lets pods crowd out the
node's own services (kubelet, CRI-O, OVN, systemd), which makes nodes unstable.

### Why the values are what they are

Measurements across about 30 hosted clusters (kubelet Summary API) showed:

- **System cost depends on pod density and churn, not node size.** The kubelet used
  42-96m CPU on lightly used 8-vCPU VMs, 360-600m on dense 128-core nodes, and up to about
  2 cores on clusters with very high churn.
- **System memory is mostly fixed**: about 4.2 GiB working set on an 8-vCPU VM (kubelet,
  CRI-O, kernel, OVN, systemd), of which about 0.9 GiB is RSS and the rest mostly
  reclaimable page cache.

So the reservation is a **small stepped table**:

- **CPU** sits above Red Hat's floor (60m + 12m per core, minimum 500m) and is about twice
  the highest system usage measured for each size.
- **Memory** covers the measured working set on the smallest VM (4Gi for kv8) and grows
  slowly with size.

A flat percentage was rejected because it over-reserves on large VMs. A fixed value was
rejected because it is the incident.

---

## 3. How to use it

### Put a KubeVirt nodepool on it

In the cluster file in day1, replace the bare-metal kubelet config with
`kubelet-reserved-kv` in the nodepool's `configs`:

```yaml
nodepool:
  - infraEnvName: c200-kv32-az1          # or agentLabelSelector.nodeLabelValue
    replicas: 3
    configs:
      - name: nm-conf
      - name: kubelet-reserved-kv        # was: worker-kubeletconfig-reserved
      - name: nic-ring-buffer
      - name: worker-ntp-configuration
```

Rules:

- **Never list both** `kubelet-reserved-kv` and another KubeletConfig in one nodepool.
- **The InfraEnv name must carry the size**: `<flavor>-kv<cpu>-<zone>`, the zone part
  optional (`c200-kv32-az1` and `c200-kv32` both work). The InfraEnv is taken from
  `infraEnvName`, or from `agentLabelSelector.nodeLabelValue` when `infraEnvName` is not
  set.
- **Write the generic name only.** Writing `kubelet-reserved-kv32` yourself is refused:
  it would skip the size check.
- `<If your cluster files write mcFiles by hand: also add kubelet-reserved-kv to mcFiles.
  Confirm after the MRs merge and delete whichever sentence does not apply.>`

### What happens when you switch

**Changing a nodepool's KubeletConfig rolls its nodes.** HyperShift replaces or reboots
every node, depending on the NodePool's upgrade type (`Replace` or `InPlace`). So:

- Switch **one cluster at a time**, in a quiet window.
- For a `Replace` NodePool, make sure the InfraEnv has a spare free Agent (a VM) for the
  extra node the rollout adds.
- Take extra care with pools that host many control-plane pods (management and hub
  clusters). Earlier rollouts there caused API storms.

---

## 4. How it works, end to end

```
cluster file (day1)            day1 CI                         Argo CD + chart                HyperShift / node
─────────────────────          ─────────────────────           ─────────────────────          ─────────────────────
nodepool c200-kv32-az1   ──►   expand the name:          ──►   NodePool.spec.config:    ──►   KubeletConfig into the
configs:                       kubelet-reserved-kv32           kubelet-reserved-kv32          NodePool's ignition;
  - kubelet-reserved-kv        render it from the              (same regex, from the          nodes roll; kubelet
                               template + size table           InfraEnv name)                 starts with the new
                               write it into mcConfigMap                                      system-reserved
```

### Step by step

1. **A person edits the cluster file** and opens an MR in day1 `platform-config`.

2. **day1 CI expands the name.** Wherever CI reads the list of configs a cluster needs, the
   generic `kubelet-reserved-kv` is replaced by `kubelet-reserved-kv<cpu>`, one for each
   size the cluster's nodepools use. A cluster with a kv8 and a kv32 nodepool gets two
   entries; two kv32 nodepools share one. After that, every existing CI step works by
   name, as it does for any other config.

3. **day1 CI generates the KubeletConfig.** The generator renders
   `kubelet-reserved-kv<cpu>` from
   `mc-files/templates/kubelet-reserved-kv-template`, filling in the size's row of
   `mc-files/templates/kubelet-reserved-kv-sizes.yaml`. The output is
   `mc-files/<cluster>/kubelet-reserved-kv<cpu>`. It is a plain KubeletConfig, not a
   butane file.

4. **day1 CI writes it into the cluster file's `mcConfigMap`** under that name, like every
   other config, and commits the result to the MR branch ("CI: Update mcConfigMap …").

5. **The MR is merged.** Argo CD renders the `hostedclusters-setup` chart for the cluster.
   - Each `mcConfigMap` entry becomes the ConfigMap that a NodePool references by name.
   - In the NodePool's `spec.config`, the chart writes `kubelet-reserved-kv<cpu>` where the
     nodepool wrote `kubelet-reserved-kv`. It reads the size from the InfraEnv name with
     **the same regex** as CI. If the InfraEnv name has no `kv<cpu>`, the render fails and
     names the nodepool.

6. **HyperShift puts the KubeletConfig into the NodePool's node configuration** and rolls
   the nodes.

7. **On the node**, the Machine Config Operator's templates write the reservation to
   `/etc/node-sizing.env` (`SYSTEM_RESERVED_CPU`, `SYSTEM_RESERVED_MEMORY`,
   `SYSTEM_RESERVED_ES`). The kubelet starts with `--system-reserved` from that file. This
   is the same on every release from 4.16 to 4.22.

### Where things live

| What | Where |
|---|---|
| The KubeletConfig template | day1 `mc-files/templates/kubelet-reserved-kv-template` |
| **The size table (the only place the values live)** | day1 `mc-files/templates/kubelet-reserved-kv-sizes.yaml` |
| Name expansion, generation, refusals | day1 `scripts/generate_from_template.py` (the `kubelet-reserved-kv` block) |
| Tests | day1 `tests/test_kubelet_reserved_kv.py` |
| NodePool name rewrite | chart `templates/nodepool.yaml` |
| The bare-metal config (unchanged) | day1 `mc-files/…/worker-kubeletconfig-reserved` |

The template:

```yaml
apiVersion: machineconfiguration.openshift.io/v1
kind: KubeletConfig
metadata:
  name: kubelet-reserved-kv{KV_CPU}
spec:
  kubeletConfig:
    imageGCHighThresholdPercent: 70
    imageGCLowThresholdPercent: 60
    imageMinimumGCAge: 5m30s
    systemReserved:
      cpu: {RESERVED_CPU}
      ephemeral-storage: 10Gi
      memory: {RESERVED_MEMORY}
```

The size table:

```yaml
8:  {cpu: 500m,  memory: 4Gi}
16: {cpu: 750m,  memory: 5Gi}
32: {cpu: 1000m, memory: 6Gi}
64: {cpu: 1500m, memory: 8Gi}
```

The InfraEnv regex, **identical in both repos**:

```
^[a-z][0-9a-z]*-kv([1-9][0-9]*)(-az[1-9][0-9]*)?$
```

---

## 5. What CI refuses, and why

Each refusal fails the day1 pipeline with a message naming the cluster and nodepool. A
refused cluster file is left exactly as it was.

| Refused | Why |
|---|---|
| The InfraEnv name has no `kv<cpu>` (bare metal, or an old-style name like `kubevirt-site-a-32c-256gb`) | There is no size to read. Rename the InfraEnv to the convention, or keep the bare-metal config. |
| A size with no row in the table (for example `kv24`) | No values exist for it. Add a row first (section 6). |
| `kubelet-reserved-kv<N>` written directly in a nodepool | It would skip the size check: a kv8 nodepool could get kv64's reservation. |
| `kubelet-reserved-kv` next to another KubeletConfig in one nodepool | Two KubeletConfigs on one nodepool do not add up; one silently wins. |
| `kubelet-reserved-kv` in a hand-written `mcFiles` that no nodepool lists, or a nodepool listing it that `mcFiles` leaves out | The two lists must agree, or a NodePool references a ConfigMap that does not exist. |

The chart refuses the same bad InfraEnv names at render time, as a second line of
defence.

---

## 6. Changing it in the future

### Change a value for one size

1. Edit the row in `mc-files/templates/kubelet-reserved-kv-sizes.yaml`.
2. Open an MR. Say why, with the measurements behind it (section 8).
3. **Existing clusters:** `<confirm after the MRs merge: does a table edit alone regenerate
   existing clusters' mcConfigMap, or only when each cluster file changes next? Is a
   frozen filter involved?>`
4. Every nodepool of that size whose config is regenerated **rolls its nodes**. Plan the
   rollout as in section 3.

### Add a new VM size

Add a row, for example `24: {cpu: 750m, memory: 5Gi}`. Nothing else changes; the next
nodepool with a `kv24` InfraEnv can use it.

How to choose the values:

- **CPU:** at least Red Hat's floor, `max(500m, 60m + 12m × vCPUs)`, and in line with the
  rows around it (about twice the measured system peak).
- **Memory:** at least about 4Gi (the measured system working set), growing slowly with
  size. Do not scale it linearly with the VM.
- VM sizes follow the platform naming convention (an even vCPU count, 7.5 GiB per vCPU).

### Change something for every KubeVirt size

Image garbage collection or ephemeral storage, for example: edit the **template**. Every
size changes, so **every KubeVirt nodepool using the config rolls**.

### Change the InfraEnv naming rule

Change the regex in **both** repos, in MRs merged together. If they disagree, CI
generates one name and the NodePool references another.

### A nodepool that needs a different reservation

The generic name gives every VM of a size the same values. For a single exception, add a
separate static KubeletConfig file with its own name and list it **instead of**
`kubelet-reserved-kv`, after team review. Prefer changing the table if the need is
general.

### Move a nodepool back to the bare-metal config

Replace `kubelet-reserved-kv` with `worker-kubeletconfig-reserved`. Its nodes roll.

---

## 7. Verifying and troubleshooting

### Check a node

Run these against the **hosted cluster's** API:

```bash
# the reservation the kubelet was started with (kv32 example)
oc debug node/<node> -- chroot /host cat /etc/node-sizing.env
#   SYSTEM_RESERVED_CPU=1000m
#   SYSTEM_RESERVED_MEMORY=6Gi
#   SYSTEM_RESERVED_ES=10Gi

# the kubelet's live configuration
oc get --raw /api/v1/nodes/<node>/proxy/configz | jq .kubeletconfig.systemReserved

# what the scheduler sees
oc get node <node> -o jsonpath='{.status.capacity}{"\n"}{.status.allocatable}{"\n"}'
```

Expected for kv32: allocatable CPU is `31` (32 minus 1000m). Allocatable memory is capacity
minus 6Gi minus the 100Mi eviction threshold.

### Common problems

| Symptom | Likely cause | Fix |
|---|---|---|
| day1 pipeline fails with a `kubelet-reserved-kv` message | One of the refusals in section 5 | Read the message; it names the nodepool and the reason |
| Argo CD sync fails: "kubelet-reserved-kv needs an InfraEnv named …" | The chart could not read a size from the InfraEnv name | Fix the InfraEnv name, or use the bare-metal config |
| NodePool reports a missing config / ConfigMap | The cluster file's `mcConfigMap` has no `kubelet-reserved-kv<cpu>` (CI did not run on the change, or the MR merged before CI finished) | Re-run the day1 pipeline for the cluster file |
| Node shows the old 4000m / 15000Mi | The nodepool still lists the bare-metal config, or the rollout has not reached that node | Check the cluster file and the NodePool's rollout status |
| Pods Pending although nodes look idle | Requests against allocatable, not real usage | Compare requests with `.status.allocatable`; the reservation is one input |

---

## 8. Background: decisions and the reasons behind them

### Explicit values, not OpenShift's `autoSizingReserved`

OpenShift can compute the reservation per node (`autoSizingReserved: true`). It is not
used because **the fleet runs 4.16 to 4.22**, and the computed values differ by release,
by patch level, and even by a node's history:

- 4.16 knows only the older CPU formula.
- From 4.17 a newer CPU formula is the default, but a node that started on the old one
  keeps it.
- The memory formula changed in 4.21.
- A 0.5-core minimum arrived through a bug fix at specific patch levels (4.17.36, 4.18.20,
  4.19.3, 4.20.0).

The same VM size could therefore get different reservations on different clusters.
OpenShift also refuses `autoSizingReserved` and `systemReserved` together.

### Only `systemReserved`

`kubeReserved` is not supported in OpenShift. The single `systemReserved` value covers
the kubelet, CRI-O and the other system services.

### What the reservation does on each release

- **4.16 to 4.21:** the reservation only lowers allocatable. Nothing stops system services
  from using more, or pods from using the reserved part when it is idle.
- **4.22:** the worker template also enforces the **CPU** reservation as a guaranteed
  share for system services when the node is short of CPU. Memory is still accounting
  only. This is one reason the CPU values sit above Red Hat's floor: on 4.22 the value is
  also what system services are guaranteed under pressure.

### No eviction change

The kubelet's default memory eviction threshold (`memory.available<100Mi`) stays. A
KubeletConfig that sets one `evictionHard` key **replaces the whole set**, which zeroes the
others (disk and inode thresholds) unless every key is listed. No OpenShift release's
worker template sets `evictionHard`, so changing it here would be a separate decision with
its own risks.

### KubeVirt only

Bare-metal workers (128 cores, 1-1.5 TiB) are well served by the existing 4000m / 15000Mi
(about 3% CPU, about 1% memory). Only the VM workers were over-reserved.

### One name sized by the InfraEnv

The alternative was one config name per size, chosen by hand per nodepool. That is easy to
get wrong: a kv8 pool could get kv64's reservation and nothing would notice. Reading the
size from the InfraEnv name (which already carries it by convention) removes the choice.

---

## 9. Known limits

- **KubeVirt nodepools whose InfraEnv is named the old way** (without `kv<cpu>`) cannot use
  it until the InfraEnv follows the convention.
- **A new VM size needs a table row** before any nodepool of that size can use it.
- **Pathological usage is not a sizing input.** A kubelet seen holding about 27 GiB, or
  burning 4+ cores, is a bug to fix, not a reason to raise the table.
- **Revisit the table** if `maxPods` or pod density rises significantly (CPU), or if log or
  image-cache churn changes (memory).

---

## 10. To confirm once the MRs are merged

This page was written before the change reached the real repos. Check these and edit the
page:

- [ ] MR links and merge date (top table).
- [ ] Whether cluster files must also list `kubelet-reserved-kv` in `mcFiles` (section 3).
- [ ] What a table edit does to existing clusters (section 6).
- [ ] The real path of the bare-metal config file (section 4).
- [ ] Whether day1 CI runs the tests on every MR.
- [ ] Which KubeVirt InfraEnvs in use are still named the old way (from the
      implementation MR's survey).
