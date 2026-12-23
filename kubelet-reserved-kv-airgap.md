# Implement `kubelet-reserved-kv`: a KubeletConfig sized by the KubeVirt nodepool's InfraEnv

You are a Claude Code session in an air-gapped environment. This file is your whole
brief: nobody will explain more unless you ask. Read it to the end before you change
anything, then work through the parts in order. Each part ends with a **gate**: do not
start the next part until its gate passes.

You will change two repositories and open one merge request in each. **You never merge.**
The user reviews and merges both by hand.

---

## 1. What you are doing and why

### The problem

Every hosted-cluster nodepool lists one KubeletConfig today. Its source is a static file
in the day1 repo's `mc-files/` (expected name `worker-kubeletconfig-reserved`), holding:

```yaml
kind: KubeletConfig
spec:
  kubeletConfig:
    imageGCHighThresholdPercent: 70
    imageGCLowThresholdPercent: 60
    imageMinimumGCAge: 5m30s
    systemReserved:
      cpu: 4000m
      ephemeral-storage: 10Gi
      memory: 15000Mi
```

Those numbers were sized for 128-core bare-metal workers. KubeVirt VM workers are 8 to
64 vCPUs; on an 8-vCPU VM the same reservation takes half the CPU away from the
scheduler. That caused a real incident: a pool of 8-vCPU workers was full by requests
while using 5-9% of its CPU, with a Pending backlog.

### The decision (already made by the user; do not revisit it)

A KubeVirt nodepool lists **one config name, `kubelet-reserved-kv`**. Its size is read
from the nodepool's InfraEnv name, which follows the platform convention
`<flavor>-kv<cpu>-<zone>` (for example `c200-kv32-az1`; the zone part is optional). The
nodepool then gets the KubeletConfig `kubelet-reserved-kv<cpu>`, generated from one
template and one size table:

| InfraEnv size | Config the NodePool gets | `systemReserved.cpu` | `systemReserved.memory` | `ephemeral-storage` |
|---|---|---|---|---|
| `kv8` | `kubelet-reserved-kv8` | 500m | 4Gi | 10Gi |
| `kv16` | `kubelet-reserved-kv16` | 750m | 5Gi | 10Gi |
| `kv32` | `kubelet-reserved-kv32` | 1000m | 6Gi | 10Gi |
| `kv64` | `kubelet-reserved-kv64` | 1500m | 8Gi | 10Gi |
| any other | none: CI fails, naming the nodepool | | | |

Everything else in the KubeletConfig (image GC) stays exactly as in today's file. No
eviction threshold is added or changed. Bare-metal nodepools keep today's config,
untouched.

Explicit values are used, not OpenShift's `autoSizingReserved`, because the fleet runs
OpenShift 4.16 to 4.22 and auto-sizing computes different values across those releases
and patch levels. Do not switch to it.

### How the one name becomes a size: two repos

1. **day1 `platform-config`** (Part A). Its CI already turns each config name a cluster
   uses into an entry of the cluster file's `mcConfigMap`. You teach it to expand
   `kubelet-reserved-kv` into `kubelet-reserved-kv<cpu>`, one per size the cluster's
   nodepools use, and to generate each from the template and table. After the expansion
   every existing step (generate, inject, frozen filter, payload checks) works by name,
   as for any config. A cluster with a kv8 and a kv32 nodepool gets two entries.
2. **`helm-charts/hostedclusters-setup`** (Part B). Its NodePool template copies each
   nodepool's config names into the NodePool's `spec.config`. You make it write
   `kubelet-reserved-kv<cpu>` where the nodepool wrote `kubelet-reserved-kv`. Without
   this the NodePool would point at a ConfigMap that never exists.

**The same regex in both repos**, applied to the InfraEnv, which is `infraEnvName`, else
`agentLabelSelector.nodeLabelValue`:

```
^[a-z][0-9a-z]*-kv([1-9][0-9]*)(-az[1-9][0-9]*)?$
```

**The size table lives in day1 only.** The chart only needs the name.

### Merge order

Either MR may merge first: nothing references `kubelet-reserved-kv` until a person puts
it in a nodepool. **No nodepool may use it until both MRs are merged.** Neither MR edits
a cluster file.

---

## 2. Rules for this session

- **Never** merge an MR, push to a default branch, force-push, rewrite published history,
  or delete a branch you did not create.
- **Never** edit any cluster file (`sites/**`) or any existing config file under
  `mc-files/`, in either MR.
- Work on a new branch `feat/kubelet-reserved-kv` in each repo, from the up-to-date
  default branch. If that branch already exists on the remote, stop and ask the user.
- Stage files by explicit path, never `git add -A` or `git add .`: running Python and
  pytest leaves `__pycache__/` behind, and a repo may have no `.gitignore`.
- **The real repos are the truth.** This guide was written against MOCKS of these repos
  (the real ones were not reachable). Wherever a real file differs from what this guide
  expects, follow the real file, keep the behaviour this guide asks for, and record the
  difference for the final report.
- Reuse the repo's own helpers and style (logging, error handling, test layout) rather
  than the reference code's, where they differ.
- **Stop and report to the user**, changing nothing more, when:
  - the day1 pipeline does not build `mcConfigMap` from config files looked up by name;
  - the chart's NodePool template does not list the nodepool's config names in
    `spec.config` (or you cannot find where it does);
  - you cannot find today's KubeletConfig source file in `mc-files/`;
  - a gate fails and you cannot tell why after a reasonable investigation.
- Ask the user when a decision is genuinely theirs. Do not ask about things this guide
  already decides.

---

## 3. Preflight (read only; changes nothing)

### 3.1 Find the two repositories

Look for local clones of the day1 values repo (path ends in `platform-config`; its
GitLab project is under the day1 group) and of `hostedclusters-setup` (a Helm chart:
`Chart.yaml`, `templates/nodepool.yaml`). Search the working directory and its parents.
If you find neither or more than one candidate for either, ask the user for the paths.

For each repo:

```bash
git -C <repo> status --short          # must be clean (ignore __pycache__/); otherwise stop and ask
git -C <repo> remote -v
git -C <repo> fetch origin
git -C <repo> symbolic-ref refs/remotes/origin/HEAD   # the default branch
```

### 3.2 Read day1

From the `platform-config` root, read in full:

- `scripts/generate_from_template.py`, `scripts/inject_configs.py`,
  `scripts/process_mc_files.sh`, and, if present, `scripts/filter_frozen.py`,
  `scripts/verify_missing_configs.py`, `scripts/validate_all_clusters.py`,
  `scripts/get_changed_clusters.py`;
- the CI definition (`.gitlab-ci.yml` and anything it includes);
- `tests/`, the README, and `mc-files/` (list it; read `mc-files/templates/`).

Then find **every place the list of config names (`mcFiles`) is read**:

```bash
grep -rn "mcFiles\|resolve_mc_files\|mc_files" scripts/ .gitlab-ci.yml tests/
```

Record for the report:

1. **Is there a `resolve_mc_files(data)` function?** (It exists if the "hosted-cluster
   defaults" change was applied: `mcFiles` written, else derived from every nodepool's
   `configs`.) Which scripts call it, and which read `mcFiles` another way (for example
   `yq eval '.mcFiles[]?'` in Python or shell)?
2. **How does a static, non-butane file reach `mcConfigMap`?** Expected: the generator
   copies `mc-files/<name>` into `mc-files/<cluster>/`, `process_mc_files.sh` copies
   non-`.bu` files into `NON_BUTANE_DIR`, and `inject_configs.py` finds them by name.
3. **Does `process_mc_files.sh` skip every path under `mc-files/templates/`?** (Expected:
   yes, `*templates*`.) The new template and table rely on it.
4. **Which mastertag forms does the generator accept?** (Some versions require
   `X.Y.Z-ARCH`.) It matters for test fixtures.
5. **How does the frozen filter decide** whether to regenerate a cluster that already
   has `mcConfigMap` entries, in particular when a config name is NEW for that cluster?
6. **Today's KubeletConfig source:** the name nodepools list for it (expected
   `worker-kubeletconfig-reserved`), its path, and its exact content. Note whether it
   has a proper `metadata:` block (a copy seen by the user may have `name:` directly
   under `kind:`).

### 3.3 Read the chart

From the `hostedclusters-setup` root, read `Chart.yaml`, `values.yaml`, every file in
`templates/` (above all `nodepool.yaml`), `tests/` and the README. Record:

1. Where the NodePool's `spec.config` list is rendered, and its exact form (expected: a
   `range` over `.configs` writing `- name: {{ .name }}`).
2. Whether the template already defines the InfraEnv in a variable (expected `$infraEnv`,
   `infraEnvName | default` the selector's `nodeLabelValue`) and the NodePool's name (for
   example `$name`) before the config list.
3. How the ConfigMaps for `mcConfigMap` entries are rendered (expected: one per entry,
   named after it). You do not change that.
4. How the chart is versioned and released (does `Chart.yaml`'s `version` change on
   every change? tags? a CHANGELOG?) and how the Argo CD ApplicationSet references it
   (`targetRevision`). Follow that convention in Part B.

### 3.4 Baselines

Run, from each repo root, and save the output (you compare against it in the gates):

```bash
export PYTHONDONTWRITEBYTECODE=1     # keep __pycache__ out of the working tree
# day1
python3 -m pytest tests/ -q -p no:cacheprovider 2>&1 | tail -30
python3 scripts/validate_all_clusters.py 2>&1 | tail -30     # if the script exists
# chart
python3 -m pytest tests/ -q -p no:cacheprovider 2>&1 | tail -30   # if it has pytest tests
helm lint .
```

Pre-existing failures are not yours to fix; record them, and make sure you add none.
Also record whether the repo's CI runs the tests at all (a test job in `.gitlab-ci.yml`):
the MR text must say so.

### 3.5 Check the KubeVirt InfraEnv names in use

```bash
# from platform-config: every nodepool InfraEnv that names a kv size, and every one that does not
python3 - <<'EOF'
import glob, re, yaml
rx = re.compile(r'^[a-z][0-9a-z]*-kv([1-9][0-9]*)(-az[1-9][0-9]*)?$')
seen = {}
for path in glob.glob('sites/*/mces/*/hostedClusters/*.yaml'):
    data = yaml.safe_load(open(path)) or {}
    for np in data.get('nodepool') or []:
        ie = (np or {}).get('infraEnvName') or ((np or {}).get('agentLabelSelector') or {}).get('nodeLabelValue')
        key = str(ie) if ie else f"(no InfraEnv; platform {data.get('platform') or 'agent'})"
        seen[key] = seen.get(key, 0) + 1
for ie, n in sorted(seen.items()):
    m = rx.match(ie)
    print(f"{'kv'+m.group(1) if m else '-':>6}  {n:3}  {ie}")
EOF
```

This changes nothing. It tells the user which existing pools can use the new config
(those with a `kvN` in the first column) and which cannot: KubeVirt pools named the old
way (such as `kubevirt-site-a-32c-256gb`), and nodepools with no InfraEnv at all (a
`platform: kubevirt` pool, which the chart builds without an InfraEnv, cannot use it
either).

**Tell the user the result now, before writing any code**, in a few lines: how many
nodepools name a `kvN` InfraEnv (by size), and which KubeVirt-looking InfraEnvs do not
follow the convention. If NO nodepool names a `kvN` InfraEnv, the config could not be
used by any existing pool: ask the user whether to continue. Otherwise continue, and
repeat the summary in the final report.

Before Part A, create the branches:

```bash
# --no-track: otherwise the branch tracks origin/<default>, and a bare `git push` could target it
git -C <day1> switch --no-track -c feat/kubelet-reserved-kv origin/<default>
git -C <chart> switch --no-track -c feat/kubelet-reserved-kv origin/<default>
```

---

## 4. Part A: day1 `platform-config`

### A.1 The template

Create `mc-files/templates/kubelet-reserved-kv-template` (no extension: it is a plain
KubeletConfig, not a butane file, and must not be matched by the `nm-conf-template*.bu`
discovery). Start from **today's KubeletConfig file** (preflight 3.2 item 6). If you did
not find it, that is a stop condition (section 2): ask the user where it is. If they tell
you to go on without it, use the "Expected result" below verbatim, and record that
today's file was not seen. Otherwise copy today's file, then change exactly three things
and nothing else:

- `metadata.name` becomes `kubelet-reserved-kv{KV_CPU}` (add a `metadata:` block if
  today's file lacks one, and record that);
- `systemReserved.cpu` becomes `{RESERVED_CPU}`;
- `systemReserved.memory` becomes `{RESERVED_MEMORY}`.

`ephemeral-storage` and every other field stay as they are. Expected result:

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

### A.2 The size table

Create `mc-files/templates/kubelet-reserved-kv-sizes.yaml`, exactly:

```yaml
# systemReserved for a KubeVirt worker, by its vCPUs: the kv<cpu> of the nodepool's
# InfraEnv name (<flavor>-kv<cpu>-<zone>). Used through the config name
# kubelet-reserved-kv; a size with no row is refused by CI.
8:  {cpu: 500m,  memory: 4Gi}
16: {cpu: 750m,  memory: 5Gi}
32: {cpu: 1000m, memory: 6Gi}
64: {cpu: 1500m, memory: 8Gi}
```

It sits in `templates/` on purpose: the staged copies the frozen filter and
`validate_all_clusters.py` make include `mc-files/templates/`, so generation works there
too, and `process_mc_files.sh` never treats it as a config.

### A.3 The code

All of it goes in `scripts/generate_from_template.py`, next to its other shared helpers,
so every script that imports from it gets one definition.

**1. The block.** Add this reference implementation, tested against the mock. It needs
`re`, `yaml` and `Path` imported, and the module's `TEMPLATES_DIR` and `MC_FILES_DIR`
constants (rename to the real module's names if they differ):

```python
# --- kubelet-reserved-kv --------------------------------------------------------
# A KubeVirt nodepool lists ONE config name, kubelet-reserved-kv. Its size is the
# kv<cpu> in the nodepool's InfraEnv name (<flavor>-kv<cpu>[-az<N>]); the name is
# expanded here to kubelet-reserved-kv<cpu>, and that name is generated from
# mc-files/templates/kubelet-reserved-kv-template with the size's row of
# mc-files/templates/kubelet-reserved-kv-sizes.yaml. The hostedclusters-setup
# chart resolves the NodePool's config reference with the same regex.

KUBELET_RESERVED_GENERIC = 'kubelet-reserved-kv'
KUBELET_RESERVED_NAME = re.compile(r'^kubelet-reserved-kv([1-9][0-9]*)$')
# Keep identical to the chart's regex in templates/nodepool.yaml.
KUBEVIRT_INFRAENV = re.compile(r'^[a-z][0-9a-z]*-kv([1-9][0-9]*)(-az[1-9][0-9]*)?$')
KUBELET_RESERVED_TEMPLATE = 'kubelet-reserved-kv-template'
KUBELET_RESERVED_SIZES = 'kubelet-reserved-kv-sizes.yaml'


class KubeletReservedError(ValueError):
    """A cluster file uses kubelet-reserved-kv in a way CI refuses."""


def load_kubelet_reserved_sizes(templates_dir=None):
    """The size table: {vCPUs: {'cpu': str, 'memory': str}}, checked."""
    path = Path(templates_dir or TEMPLATES_DIR) / KUBELET_RESERVED_SIZES
    try:
        with open(path) as f:
            table = yaml.safe_load(f)
    except FileNotFoundError:
        raise KubeletReservedError(
            f"size table {path} not found (cwd {Path.cwd()}); scripts must run from the repo root")
    if not isinstance(table, dict) or not table:
        raise KubeletReservedError(f"{path}: expected a mapping of vCPUs to reservations")
    sizes = {}
    for cpus, row in table.items():
        if not isinstance(cpus, int) or isinstance(cpus, bool) or cpus < 1:
            raise KubeletReservedError(f"{path}: key {cpus!r} must be a vCPU count")
        if (not isinstance(row, dict) or set(row) != {'cpu', 'memory'}
                or not all(isinstance(v, str) and v for v in row.values())):
            raise KubeletReservedError(
                f"{path}: row {cpus} must be {{cpu: <quantity>, memory: <quantity>}}")
        sizes[cpus] = row
    return sizes


def _nodepool_label(nodepool, index):
    return f"nodepool[{index}] ({nodepool.get('name') or _nodepool_infra_env(nodepool) or 'unnamed'})"


def _nodepool_infra_env(nodepool):
    # The chart's rule: infraEnvName, else agentLabelSelector.nodeLabelValue.
    return nodepool.get('infraEnvName') or (nodepool.get('agentLabelSelector') or {}).get('nodeLabelValue')


def _config_names(nodepool):
    return [c.get('name') for c in (nodepool.get('configs') or []) if isinstance(c, dict)]


def _static_config_path(name):
    """mc-files/<name>, else the first mc-files/**/<name> outside templates/: where a
    static config may be kept. None when there is none."""
    root = Path(MC_FILES_DIR)
    if (root / str(name)).is_file():
        return root / str(name)
    for path in sorted(root.rglob(str(name))) if root.is_dir() else []:
        if path.is_file() and 'templates' not in path.relative_to(root).parts:
            return path
    return None


def _is_kubelet_config(name):
    """True when the static config <name> holds a KubeletConfig."""
    path = _static_config_path(name)
    if path is None:
        return False
    try:
        with open(path) as f:
            return any(isinstance(doc, dict) and doc.get('kind') == 'KubeletConfig'
                       for doc in yaml.safe_load_all(f))
    except yaml.YAMLError:
        return False


def kubelet_reserved_name(nodepool, index, sizes):
    """The resolved config name for a nodepool listing kubelet-reserved-kv."""
    label = _nodepool_label(nodepool, index)
    infra_env = _nodepool_infra_env(nodepool)
    match = KUBEVIRT_INFRAENV.match(str(infra_env or ''))
    if not match:
        raise KubeletReservedError(
            f"{label}: {KUBELET_RESERVED_GENERIC} needs an InfraEnv named "
            f"<flavor>-kv<cpu>[-az<N>], got {infra_env!r}")
    cpus = int(match.group(1))
    if cpus not in sizes:
        raise KubeletReservedError(
            f"{label}: no reservation for kv{cpus} in {KUBELET_RESERVED_SIZES} "
            f"(sizes: {', '.join(f'kv{c}' for c in sorted(sizes))}); add a row first")
    return f"{KUBELET_RESERVED_GENERIC}{cpus}"


def expand_kubelet_reserved(data, names, sizes=None):
    """names with kubelet-reserved-kv replaced by kubelet-reserved-kv<cpu>, one per
    size the cluster's nodepools use, first-seen order. Idempotent: a resolved name
    some nodepool resolves to is kept as it is. Raises KubeletReservedError naming
    every problem at once."""
    nodepools = [np for np in (data.get('nodepool') or []) if isinstance(np, dict)]
    users = [(i, np) for i, np in enumerate(nodepools)
             if KUBELET_RESERVED_GENERIC in _config_names(np)]
    errors = []
    for i, np in enumerate(nodepools):
        for name in _config_names(np):
            if KUBELET_RESERVED_NAME.match(str(name)):
                errors.append(f"{_nodepool_label(np, i)}: writes {name}; write "
                              f"{KUBELET_RESERVED_GENERIC}, the size comes from the InfraEnv")
    if not users and not any(n == KUBELET_RESERVED_GENERIC or KUBELET_RESERVED_NAME.match(str(n))
                             for n in names):
        if errors:
            raise KubeletReservedError('; '.join(errors))
        return list(names)

    if sizes is None:
        sizes = load_kubelet_reserved_sizes()
    resolved = []
    for i, np in users:
        others = [n for n in _config_names(np) if n != KUBELET_RESERVED_GENERIC and _is_kubelet_config(n)]
        if others:
            errors.append(f"{_nodepool_label(np, i)}: lists {KUBELET_RESERVED_GENERIC} with the "
                          f"KubeletConfig {', '.join(others)}; a nodepool takes one KubeletConfig")
        try:
            name = kubelet_reserved_name(np, i, sizes)
        except KubeletReservedError as err:
            errors.append(str(err))
            continue
        if name not in resolved:
            resolved.append(name)

    out = []
    for name in names:
        if name == KUBELET_RESERVED_GENERIC:
            if not users:
                errors.append(f"mcFiles lists {KUBELET_RESERVED_GENERIC} but no nodepool's configs do")
            out.extend(r for r in resolved if r not in out)
        elif KUBELET_RESERVED_NAME.match(str(name)):
            if name not in resolved:
                errors.append(f"mcFiles lists {name}, which no nodepool resolves to; write "
                              f"{KUBELET_RESERVED_GENERIC} in the nodepool's configs")
            elif name not in out:
                out.append(name)
        else:
            out.append(name)
    missing = [r for r in resolved if r not in out]
    if missing:
        errors.append(f"a nodepool lists {KUBELET_RESERVED_GENERIC} but mcFiles does not "
                      f"(it would need {', '.join(missing)}); add {KUBELET_RESERVED_GENERIC} to mcFiles")
    if errors:
        raise KubeletReservedError('; '.join(errors))
    return out


def render_kubelet_reserved(mc_file_name, output_dir, templates_dir=None):
    """Write output_dir/kubelet-reserved-kv<cpu> from the template and the size table."""
    match = KUBELET_RESERVED_NAME.match(mc_file_name)
    if not match:
        raise KubeletReservedError(f"{mc_file_name!r} is not a kubelet-reserved-kv<cpu> name")
    templates_dir = Path(templates_dir or TEMPLATES_DIR)
    cpus = int(match.group(1))
    sizes = load_kubelet_reserved_sizes(templates_dir)
    if cpus not in sizes:
        raise KubeletReservedError(f"no reservation for kv{cpus} in {KUBELET_RESERVED_SIZES}")
    content = (templates_dir / KUBELET_RESERVED_TEMPLATE).read_text()
    for placeholder, value in (('{KV_CPU}', str(cpus)),
                               ('{RESERVED_CPU}', sizes[cpus]['cpu']),
                               ('{RESERVED_MEMORY}', sizes[cpus]['memory'])):
        if placeholder not in content:
            raise KubeletReservedError(f"{KUBELET_RESERVED_TEMPLATE} lacks {placeholder}")
        content = content.replace(placeholder, value)
    doc = yaml.safe_load(content)
    if not (isinstance(doc, dict) and doc.get('kind') == 'KubeletConfig'
            and (doc.get('metadata') or {}).get('name') == mc_file_name):
        raise KubeletReservedError(
            f"{KUBELET_RESERVED_TEMPLATE} must render one KubeletConfig named {mc_file_name}")
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    out = output_dir / mc_file_name
    out.write_text(content.rstrip('\n') + '\n')
    return out
```

`_is_kubelet_config` looks for a static file at the `mc-files/` root only. If the real
repo also keeps shared static files in subfolders (look at how `inject_configs.py` finds
files), use the repo's own lookup there instead.

**2. Hook the expansion into the one reader of `mcFiles`.** Every script must see the
EXPANDED names, never the generic one.

- **If `resolve_mc_files(data)` exists:** return `expand_kubelet_reserved(data, <its
  current result>)` from it, on both its paths (written `mcFiles` and derived). Change
  nothing else in it.
- **If it does not exist:** add one that returns
  `expand_kubelet_reserved(data, list(data.get('mcFiles') or []))`. Do NOT add derivation
  from the nodepools: that is a separate change. Then make every reader found in
  preflight (3.2 item 1) call it instead of reading `mcFiles` itself, including any
  `yq '.mcFiles[]?'` read in Python (replace it with `yaml.safe_load` of the file, a
  non-mapping document giving `[]`). A shell or CI-YAML read of `mcFiles` needs the same:
  if one exists, replace it with a call to a small Python entry point that prints
  `resolve_mc_files(data)`. Record each one you changed. **In this case `mcFiles` must be
  written by hand**, so users must add `kubelet-reserved-kv` to `mcFiles` as well as to
  the nodepool's `configs` (the code refuses the file otherwise): say so in the README
  (A.5) and in the MR's rollout line (section 6).

`resolve_mc_files` used to be pure; now it reads `mc-files/templates/` (the size table)
and `mc-files/<name>` (the other-KubeletConfig check), relative to the current
directory, as the module's existing `TEMPLATES_DIR` / `MC_FILES_DIR` already are. Check
the working directory of EVERY caller, including in-process callers in the frozen filter,
the payload check and `validate_all_clusters.py`, and any staged copy they work in. A
missing table raises a named `KubeletReservedError` (never a bare traceback). The
other-KubeletConfig check returns "not a KubeletConfig" when it cannot find the file,
so it is enforced only where `mc-files/` holds the static files: confirm that the
pipeline's own generate step runs from the repo root (GitLab jobs start in
`$CI_PROJECT_DIR`, the root, unless the job `cd`s elsewhere), so the check runs there,
and record where it cannot run.

A `KubeletReservedError` must fail the CI job with its message, and must never change
the refused file. Per script:

- **The generator:** catch it where the script already handles per-file errors (in the
  mock, `process_yaml_file`: log it with the file name and return `False`, which the
  script turns into a non-zero exit).
- **inject** (and any script that rewrites `mcConfigMap`): it may have no per-file error
  handling at all. Skip a refused file with its `mcConfigMap` untouched, print the
  error, and exit 1 after the loop over files. **A refusal must never reach a "no mcFiles
  found, clearing mcConfigMap" path**: a plain `try/except` that falls through to it
  would erase the file's configs.
- Check that each changed script really exits non-zero on a refusal: run it on a refused
  fixture and look at `$?`, also through the CI job's real entry point (for example a
  wrapper shell script). The mock generator returns
`True` for an unknown config name ("Do not fail, just warn"), which is why the guard
below matters.

**3. The generator branch.** In `generate_from_template(...)`, before it looks up a
template for the name, add:

```python
    if mc_file_name == KUBELET_RESERVED_GENERIC:
        logger.error(f"{KUBELET_RESERVED_GENERIC} reached the generator unexpanded; read mcFiles through resolve_mc_files")
        return False
    if KUBELET_RESERVED_NAME.match(mc_file_name):
        try:
            out = render_kubelet_reserved(mc_file_name, output_dir)
        except KubeletReservedError as err:
            logger.error(f"{cluster_name}: {err}")
            return False
        logger.info(f"Generated: {out}")
        return True
```

It writes `mc-files/<cluster>/kubelet-reserved-kv<cpu>` without an extension, so
`process_mc_files.sh` copies it as a non-butane file and `inject_configs.py` finds it by
name in the cluster folder, the way a static config is found today. If the real
generator validates the mastertag before this point, keep that order.

**4. The frozen filter and payload checks** (if present). Do not change their logic. Read
them and confirm that, with the expansion in `resolve_mc_files`:

- they compare `kubelet-reserved-kv<cpu>` entries by name like any other entry;
- their staged copy can generate those entries (the template and table are under
  `mc-files/templates/`);
- a cluster that switches a nodepool to `kubelet-reserved-kv` gets the same verdict as a
  cluster that adds any new static config today.

If any of them reads `mcFiles` without `resolve_mc_files`, route it through
`resolve_mc_files` (step 2). Write a test for the third bullet in the repo's own style.

**If the repo has no frozen filter**, find out instead from the CI rules what really
happens: which file changes start the generate and inject jobs (`rules:changes`), which
cluster files they process (`TARGET_YAML_FILES` or similar), and whether an edit to
`mc-files/` alone (a table row) starts anything. Record it for the README and the report.
Do not change the CI rules.

### A.4 Tests

Add `tests/test_kubelet_reserved_kv.py`. The reference below passed 33 tests on the
mock, run from the repo root and from another directory. Adapt the imports, fixtures and the generator's call signature to the real repo.
Keep every case. Add cases for whatever the real repo has and the mock had not (frozen
filter, payload check, `validate_all_clusters.py`).

```python
"""kubelet-reserved-kv: one config name, sized from the nodepool's InfraEnv name."""
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import generate_from_template as gft  # noqa: E402
from generate_from_template import (  # noqa: E402
    KubeletReservedError,
    expand_kubelet_reserved,
    load_kubelet_reserved_sizes,
    render_kubelet_reserved,
)

TEMPLATES = ROOT / "mc-files" / "templates"
SIZES = {8: {"cpu": "500m", "memory": "4Gi"}, 16: {"cpu": "750m", "memory": "5Gi"},
         32: {"cpu": "1000m", "memory": "6Gi"}, 64: {"cpu": "1500m", "memory": "8Gi"}}
KUBELET_CONFIG = ("apiVersion: machineconfiguration.openshift.io/v1\nkind: KubeletConfig\n"
                  "metadata:\n  name: worker-kubeletconfig\n")


def pool(infra_env, *configs, **extra):
    return {"infraEnvName": infra_env, "configs": [{"name": c} for c in configs], **extra}


def derived(data):
    """The expansion of the nodepools' config names (first-seen, each once), the
    list resolve_mc_files would derive; independent of whether the repo derives
    mcFiles or requires it written."""
    names = []
    for nodepool in data.get("nodepool") or []:
        for config in nodepool.get("configs") or []:
            if config["name"] not in names:
                names.append(config["name"])
    return expand_kubelet_reserved(data, data.get("mcFiles", names))


@pytest.fixture
def mc_files(tmp_path, monkeypatch):
    """An mc-files root holding one static KubeletConfig and one other static file."""
    (tmp_path / "worker-kubeletconfig-reserved").write_text(KUBELET_CONFIG)
    (tmp_path / "workers-chrony-configuration").write_text("kind: ConfigMap\n")
    monkeypatch.setattr(gft, "MC_FILES_DIR", tmp_path)
    # absolute, so the tests pass from any working directory
    monkeypatch.setattr(gft, "TEMPLATES_DIR", TEMPLATES)
    return tmp_path


class TestTheSizeTable:
    def test_the_committed_table_is_the_agreed_one(self):
        assert load_kubelet_reserved_sizes(TEMPLATES) == SIZES

    @pytest.mark.parametrize("cpus", sorted(SIZES))
    def test_every_size_renders_its_row(self, cpus, tmp_path):
        out = render_kubelet_reserved(f"kubelet-reserved-kv{cpus}", tmp_path, TEMPLATES)
        doc = yaml.safe_load(out.read_text())
        assert doc["kind"] == "KubeletConfig"
        assert doc["metadata"]["name"] == f"kubelet-reserved-kv{cpus}"
        reserved = doc["spec"]["kubeletConfig"]["systemReserved"]
        assert reserved == {**SIZES[cpus], "ephemeral-storage": "10Gi"}

    def test_the_rest_of_the_config_is_the_current_one(self, tmp_path):
        doc = yaml.safe_load(render_kubelet_reserved("kubelet-reserved-kv8", tmp_path, TEMPLATES).read_text())
        kc = doc["spec"]["kubeletConfig"]
        assert (kc["imageGCHighThresholdPercent"], kc["imageGCLowThresholdPercent"],
                kc["imageMinimumGCAge"]) == (70, 60, "5m30s")

    def test_a_size_with_no_row_is_not_rendered(self, tmp_path):
        with pytest.raises(KubeletReservedError, match="kv12"):
            render_kubelet_reserved("kubelet-reserved-kv12", tmp_path, TEMPLATES)


class TestExpansion:
    @pytest.mark.parametrize("infra_env, name", [
        ("c200-kv8-az1", "kubelet-reserved-kv8"),
        ("c200-kv16", "kubelet-reserved-kv16"),          # no zone
        ("c300a-kv32-az2", "kubelet-reserved-kv32"),     # flavor with a variant letter
        ("c200-kv64-az3", "kubelet-reserved-kv64"),
    ])
    def test_the_size_comes_from_the_infraenv_name(self, infra_env, name, mc_files):
        assert derived({"nodepool": [pool(infra_env, "kubelet-reserved-kv")]}) == [name]

    def test_the_selector_form_is_read_like_the_chart_reads_it(self, mc_files):
        nodepool = {"agentLabelSelector": {"nodeLabelValue": "c200-kv16-az1"},
                    "configs": [{"name": "kubelet-reserved-kv"}]}
        assert derived({"nodepool": [nodepool]}) == ["kubelet-reserved-kv16"]

    def test_two_sizes_give_two_entries_and_one_size_one(self, mc_files):
        data = {"nodepool": [
            pool("c200-kv8-az1", "kubelet-reserved-kv", "workers-chrony-configuration"),
            pool("c200-kv32-az1", "kubelet-reserved-kv"),
            pool("c300-kv32-az2", "kubelet-reserved-kv"),
        ]}
        assert derived(data) == ["kubelet-reserved-kv8", "kubelet-reserved-kv32",
                                 "workers-chrony-configuration"]

    def test_a_cluster_without_it_is_unchanged(self, mc_files):
        data = {"nodepool": [pool("dell-r660-site1-128c-1024gb", "worker-kubeletconfig-reserved")]}
        assert derived(data) == ["worker-kubeletconfig-reserved"]

    def test_expansion_is_idempotent(self, mc_files):
        data = {"nodepool": [pool("c200-kv8-az1", "kubelet-reserved-kv")]}
        once = derived(data)
        assert expand_kubelet_reserved(data, once) == once

    def test_a_written_mcfiles_is_expanded_in_place(self, mc_files):
        data = {"mcFiles": ["workers-chrony-configuration", "kubelet-reserved-kv"],
                "nodepool": [pool("c200-kv8-az1", "kubelet-reserved-kv"),
                             pool("c200-kv16-az1", "kubelet-reserved-kv")]}
        assert derived(data) == ["workers-chrony-configuration", "kubelet-reserved-kv8",
                                 "kubelet-reserved-kv16"]


class TestRefusals:
    @pytest.mark.parametrize("infra_env", [
        "dell-r660-site1-128c-1024gb",   # bare metal, old style
        "kubevirt-site-a-32c-256gb",     # KubeVirt, named before the convention
        "c200-mtl-az1",                  # bare metal, convention
        "c200-kv32-five-az1",            # the draft's name with a site
        None,
    ])
    def test_an_infraenv_without_kv_cpu(self, infra_env, mc_files):
        with pytest.raises(KubeletReservedError, match="<flavor>-kv<cpu>"):
            derived({"nodepool": [pool(infra_env, "kubelet-reserved-kv")]})

    def test_a_size_with_no_row(self, mc_files):
        with pytest.raises(KubeletReservedError, match="kv12.*add a row"):
            derived({"nodepool": [pool("c200-kv12-az1", "kubelet-reserved-kv")]})

    def test_a_resolved_name_written_in_a_nodepool(self, mc_files):
        with pytest.raises(KubeletReservedError, match="writes kubelet-reserved-kv32"):
            derived({"nodepool": [pool("c200-kv8-az1", "kubelet-reserved-kv32")]})

    def test_with_another_kubeletconfig_in_the_same_nodepool(self, mc_files):
        data = {"nodepool": [pool("c200-kv8-az1", "kubelet-reserved-kv", "worker-kubeletconfig-reserved")]}
        with pytest.raises(KubeletReservedError, match="one KubeletConfig"):
            derived(data)

    def test_another_kubeletconfig_kept_in_a_subfolder_is_seen(self, mc_files):
        (mc_files / "shared").mkdir()
        (mc_files / "shared" / "kubelet-tuned").write_text(KUBELET_CONFIG)
        data = {"nodepool": [pool("c200-kv8-az1", "kubelet-reserved-kv", "kubelet-tuned")]}
        with pytest.raises(KubeletReservedError, match="one KubeletConfig"):
            derived(data)

    def test_a_file_under_templates_is_not_a_config(self, mc_files):
        (mc_files / "templates").mkdir()
        (mc_files / "templates" / "kubelet-tuned").write_text(KUBELET_CONFIG)
        data = {"nodepool": [pool("c200-kv8-az1", "kubelet-reserved-kv", "kubelet-tuned")]}
        assert derived(data) == ["kubelet-reserved-kv8", "kubelet-tuned"]

    def test_a_non_kubeletconfig_beside_it_is_fine(self, mc_files):
        data = {"nodepool": [pool("c200-kv8-az1", "kubelet-reserved-kv", "workers-chrony-configuration")]}
        assert derived(data) == ["kubelet-reserved-kv8", "workers-chrony-configuration"]

    def test_mcfiles_lists_it_but_no_nodepool_does(self, mc_files):
        data = {"mcFiles": ["kubelet-reserved-kv"], "nodepool": [pool("c200-kv8-az1", "workers-chrony-configuration")]}
        with pytest.raises(KubeletReservedError, match="no nodepool's configs do"):
            derived(data)

    def test_a_nodepool_lists_it_but_a_written_mcfiles_does_not(self, mc_files):
        data = {"mcFiles": ["workers-chrony-configuration"], "nodepool": [pool("c200-kv8-az1", "kubelet-reserved-kv")]}
        with pytest.raises(KubeletReservedError, match="mcFiles does not"):
            derived(data)

    def test_every_problem_is_named_at_once(self, mc_files):
        data = {"nodepool": [pool("c200-kv12-az1", "kubelet-reserved-kv"),
                             pool("dell-r660", "kubelet-reserved-kv")]}
        with pytest.raises(KubeletReservedError) as err:
            derived(data)
        assert "kv12" in str(err.value) and "dell-r660" in str(err.value)


def test_every_reader_of_mcfiles_gets_the_expanded_list(mc_files):
    """resolve_mc_files is the one reader of mcFiles: it returns resolved names."""
    data = {"mcFiles": ["kubelet-reserved-kv", "workers-chrony-configuration"],
            "nodepool": [pool("c200-kv32-az1", "kubelet-reserved-kv", "workers-chrony-configuration")]}
    assert gft.resolve_mc_files(data) == ["kubelet-reserved-kv32", "workers-chrony-configuration"]


def test_the_generator_refuses_the_unexpanded_name(tmp_path):
    assert gft.generate_from_template("ocp4-x", 1, "4.22.20-x86_64", "kubelet-reserved-kv", tmp_path) is False


def test_a_missing_size_table_is_a_named_failure(tmp_path):
    with pytest.raises(KubeletReservedError, match="size table .* not found"):
        load_kubelet_reserved_sizes(tmp_path)
```

Also add an end-to-end test, in the style of the repo's existing inject tests if it has
any, otherwise anyway (nothing else covers the reader you changed in inject). Build a
small repo tree in `tmp_path` (`mc-files/templates/` with the two new files, the static
configs the fixture lists, `scripts/` copied) and run the scripts as subprocesses with
`cwd` set to it, because their paths are relative. Leave `nm-conf` entries out: they
need `butane`. Also test that inject exits 1 on a refused file and leaves its
`mcConfigMap` as it was. The fixture: a cluster file with a kv8 nodepool, two kv32 nodepools and a bare-metal nodepool on
today's config, run through generate, the non-butane copy and inject. Expected
`mcConfigMap`: one `kubelet-reserved-kv8` (500m / 4Gi), one `kubelet-reserved-kv32`
(1000m / 6Gi), the bare-metal config unchanged, and nothing named `kubelet-reserved-kv`.
This exact run passed on the mock.

### A.5 README

Add a section to the repo's README (where configs and `mcFiles` are documented). Plain
language, for the people who write cluster files:

- **What it is:** a KubeletConfig for KubeVirt worker nodepools, reserving CPU and
  memory for the node's system services according to the VM's size. Use it instead of
  the bare-metal kubelet config on every KubeVirt nodepool.
- **How to use it:** list `- name: kubelet-reserved-kv` in the nodepool's `configs`,
  instead of the bare-metal kubelet config (never both). If cluster files must write
  `mcFiles` (no derivation in this repo, A.3 step 2), add it there too. The nodepool's
  InfraEnv must be named `<flavor>-kv<cpu>-<zone>`. Show a short example.
- **The table** (from section 1 above) and where it lives
  (`mc-files/templates/kubelet-reserved-kv-sizes.yaml`).
- **What CI refuses**, with the reason for each: an InfraEnv name without `kv<cpu>`; a
  size with no row; `kubelet-reserved-kv<N>` written directly; the generic name next to
  another KubeletConfig in one nodepool; the generic name in a written `mcFiles` that no
  nodepool lists, or a nodepool listing it that a written `mcFiles` omits.
- **Adding a size:** add a row to the table. Nothing else.
- **Changing a value:** edit the row. Write here what ACTUALLY happens to existing
  clusters: with a frozen filter, what it does with an entry that no longer matches the
  table (regenerated, kept with the old values, or flagged); without one, what the CI
  rules start on a table edit (A.3 step 4). Test it if you are unsure. Either way, a
  nodepool whose config changes rolls its nodes.
- **Switching an existing nodepool rolls its nodes** (HyperShift replaces or reboots
  them, per the NodePool's upgrade type). Do it cluster by cluster, in a quiet window.
- **The hostedclusters-setup chart resolves the NodePool's reference** with the same
  regex. Change the regex in both or neither.

### A.6 Gate A

All must hold:

1. `python3 -m pytest tests/ -q`: the new tests pass, and there are no failures
   beyond the baseline (3.4).
2. `python3 scripts/validate_all_clusters.py` (if present): no result worse than its
   baseline.
3. Stage your files by path, then `git diff --cached --stat origin/<default>` shows only
   `scripts/`, `tests/`, `mc-files/templates/` and the README. **Nothing under
   `sites/`**, and no existing file under `mc-files/` changed. After committing, check
   again with `git diff --stat origin/<default>...`.
4. **Parity on real cluster files.** Run the pipeline's own steps (generate, the
   non-butane copy, inject) on 2-3 real cluster files that do NOT use the new name, from
   different MCEs, in a scratch copy of the repo (never the checkout), once on
   `origin/<default>` and once on your tree: the generated `mc-files/<cluster>/` and the
   injected cluster files must be byte-identical.
   - It needs `bash` (the scripts may not be executable; call them with `bash`), the
     tools the pipeline uses (`yq`, `butane`), and the variables the CI job sets (in the
     mock: `TARGET_YAML_FILES`, `MC_FILES_DIR`, `CONVERTED_BUTANE_DIR`,
     `NON_BUTANE_DIR`; take them from `.gitlab-ci.yml`).
   - If `yq` or `butane` is missing, ask the user. Stand-ins do not test the real `yq`
     read you may have replaced; if you use them anyway, say so.
   - If no real cluster file can be generated (for example none has `vlanId` and
     `mcFiles` yet), add those to COPIES of 2-3 real files, and say so in the report.

Commit (one or a few commits, the repo's message style), for example
`feat(mc-files): kubelet-reserved-kv, a KubeletConfig sized by the KubeVirt InfraEnv`.

---

## 5. Part B: `helm-charts/hostedclusters-setup`

### B.1 The template change

**Look for a precedent first.** Nodepools list the short name `nm-conf` while day1's CI
names its `mcConfigMap` entry `nm-conf-<clusterName>`, so the real template very likely
already rewrites a config name when it writes `spec.config` (search `nodepool.yaml` and
`_helpers.tpl` for `nm-conf`). If it does, add the `kubelet-reserved-kv` case beside
that rewrite, in the same style, and keep its behaviour unchanged. The "before" block
below is a guess at the shape, not the real file.

In `templates/nodepool.yaml`, inside the loop over nodepools:

**1.** After the InfraEnv and the NodePool name are known, and before the NodePool is
written, compute the resolved name. If the template has no InfraEnv variable yet, define
it first with the same rule (`infraEnvName`, else `agentLabelSelector.nodeLabelValue`):

```yaml
{{- /* kubelet-reserved-kv: the nodepool lists one name; its KubeletConfig is the one
       for its size, kubelet-reserved-kv<cpu>, the <cpu> read from the InfraEnv name
       <flavor>-kv<cpu>[-az<N>]. day1's CI generates that config into mcConfigMap
       with the same regex; the size table lives there only. */}}
{{- $kvRegex := "^[a-z][0-9a-z]*-kv([1-9][0-9]*)(-az[1-9][0-9]*)?$" }}
{{- $kubeletReservedKv := "" }}
{{- if regexMatch $kvRegex (toString $infraEnv) }}
{{- $kubeletReservedKv = regexReplaceAll $kvRegex (toString $infraEnv) "kubelet-reserved-kv${1}" }}
{{- end }}
```

**2.** In the `spec.config` list, write the resolved name for the generic one, and fail
the render (naming the nodepool) when the InfraEnv has no `kv<cpu>`. Expected list
before:

```yaml
  {{- if .configs }}
  config:
  {{- range .configs }}
    - name: {{ .name }}
  {{- end }}
  {{- end }}
```

After (variables `$name`, `$infraEnv` as the real template calls them; keep its
indentation):

```yaml
  {{- if .configs }}
  config:
  {{- range .configs }}
  {{- if eq .name "kubelet-reserved-kv" }}
  {{- if not $kubeletReservedKv }}
  {{- fail (printf "nodepool %q: kubelet-reserved-kv needs an InfraEnv named <flavor>-kv<cpu>[-az<N>], got %q" $name (toString $infraEnv)) }}
  {{- end }}
    - name: {{ $kubeletReservedKv }}
  {{- else }}
    - name: {{ .name }}
  {{- end }}
  {{- end }}
  {{- end }}
```

Inside `range .configs`, `.` is the config entry. That is why the resolved name is
computed BEFORE the inner `range`.

Tested on a minimal chart with Helm v4:

- a kv8, a kv32 without a zone, and a kv64 given through `agentLabelSelector` rendered
  `kubelet-reserved-kv8`, `-kv32` and `-kv64`;
- `dell-r660-site1-128c-1024gb`, `kubevirt-site-a-32c-256gb` and `c200-kv32-five-az1`
  failed with
  `nodepool "demo-kubevirt-site-a-32c-256gb": kubelet-reserved-kv needs an InfraEnv named <flavor>-kv<cpu>[-az<N>], got "kubevirt-site-a-32c-256gb"`;
- nodepools without the generic name rendered byte-identical to the template without
  the change.

### B.2 Tests

In the chart's test style (the repo may have pytest tests that run `helm template`),
add:

- a kv8 and a kv32 nodepool listing `kubelet-reserved-kv`: the NodePool's
  `spec.config` holds `kubelet-reserved-kv8` / `-kv32` in the position the generic name
  had, other entries unchanged;
- the selector form (`agentLabelSelector.nodeLabelValue: c200-kv64-az2`) resolves to
  `-kv64`;
- `kubevirt-site-a-32c-256gb` and a bare-metal InfraEnv listing it: the render fails
  with the nodepool's name in the message;
- a nodepool that does not list it renders exactly as before.

### B.3 Parity on the real cluster files

This proves the MR changes nothing live. Merging the chart re-renders every
hosted-cluster Application. Render every real cluster file with the chart on the
default branch and on your branch; the outputs must be identical, because no cluster
file uses the new name yet.

Read the ApplicationSet (the `hcAppset.yaml` in day1's `argocd-platform`, if reachable)
for the value files and parameters it passes. Expected: value files
`sites/configValues.yaml`, `sites/<site>/values.yaml`, then the cluster file, and
`clusterName` as a parameter (the file's own `clusterName`, else the file name without
`.yaml` and `ocp4-`). Then:

Helm is required. If `helm` is not installed, stop and ask the user. Do not skip this
step.

```bash
CHART=<chart repo>; DAY1=<platform-config repo>; OUT=$(mktemp -d)
# a render error names a template line; the change moves lines, so compare errors without them
norm() { sed -E 's#\(([^():]+\.(yaml|tpl)):[0-9]+(:[0-9]+)?\)#(\1)#g'; }
git -C "$CHART" worktree add "$OUT/base" origin/<default>
for f in "$DAY1"/sites/*/mces/*/hostedClusters/*.yaml; do
  site=$(echo "$f" | sed -E 's#.*/sites/([^/]+)/mces/.*#\1#')
  stem=$(basename "$f" .yaml); cn=$(python3 -c "import sys,yaml;d=yaml.safe_load(open(sys.argv[1])) or {};print(d.get('clusterName') or sys.argv[2].removeprefix('ocp4-'))" "$f" "$stem")
  args=(-f "$DAY1/sites/configValues.yaml" -f "$DAY1/sites/$site/values.yaml" -f "$f" --set-string clusterName="$cn")
  # add here any other parameter the ApplicationSet passes
  helm template "$stem" "$OUT/base" "${args[@]}" 2>&1 | norm > "$OUT/$stem.before"
  helm template "$stem" "$CHART"    "${args[@]}" 2>&1 | norm > "$OUT/$stem.after"
  cmp -s "$OUT/$stem.before" "$OUT/$stem.after" || echo "DIFF: $f"
done
git -C "$CHART" worktree remove "$OUT/base"
```

Expected: no `DIFF` line. A file that fails to render on the default branch must fail
with the same message on yours: an error is part of the output (its template line
numbers are dropped by `norm`, since your change moves lines). Any `DIFF` must be explained, and
almost certainly fixed, before you push.

### B.4 Gate B

1. The chart's tests pass with no failures beyond the baseline; `helm lint .` is no
   worse.
2. The parity run (B.3) prints no `DIFF`.
3. `git diff --stat origin/<default>...` shows only `templates/nodepool.yaml`, tests,
   the README (one short section: what the generic name does, the regex, that day1
   generates the config) and, if the convention asks, `Chart.yaml`'s version.

Commit, for example
`feat(nodepool): resolve kubelet-reserved-kv to the KubeVirt InfraEnv's size`.

---

## 6. Push and open the merge requests

For each repo, in turn:

```bash
git push -u origin feat/kubelet-reserved-kv
```

Open the MR, in this order of preference:

1. `glab mr create --source-branch feat/kubelet-reserved-kv --target-branch <default> --title "<title>" --description "$(cat <file>)"`,
   if `glab` is installed and authenticated (`glab auth status`);
2. the GitLab API, if a token is available in the environment (`GITLAB_TOKEN` or
   similar; never print it):
   `POST <gitlab>/api/v4/projects/<url-encoded project path>/merge_requests` with
   `source_branch`, `target_branch`, `title` and `description`;
3. GitLab push options, which need no tool or token (the description must be one line
   here, so put the full text in the report for the user to paste):
   `git push -o merge_request.create -o merge_request.target=<default> -o merge_request.title="<title>" origin feat/kubelet-reserved-kv`
   (a remote that answers "does not support push options" pushed nothing; go to option 4);
4. otherwise report the branch and the text, so the user opens the MR.

Do not enable auto-merge or "merge when pipeline succeeds". Do not approve.

**After pushing, watch the branch's pipeline** (`glab ci status`, the API, or ask the
user to look). Your day1 change edits scripts that the generate job's `rules:changes`
may watch, so the push can run the whole chain on your branch. The chain can push its
own commit (for example "CI: Update mcConfigMap from mc-files [skip ci]") that touches
`sites/**`, or fail on something unrelated to your change. If either happens, do not
revert or fix it yourself: report it to the user, with the commit or the failing job.

**MR description (day1)**. Write it from what you actually did; it must cover:

- What and why: one config name for KubeVirt nodepools, sized by the InfraEnv's
  `kv<cpu>`, the table, the incident it fixes.
- How: the template, the table, the expansion in `resolve_mc_files`, the generator
  branch, each reader of `mcFiles` you changed.
- What CI refuses, each with its reason.
- Tests: the counts before and after; the parity check of A.6 item 4; whether the
  repo's CI runs the tests (if it does not, say so plainly).
- **Merge order:** with the hostedclusters-setup MR (link it once both exist), either
  first. No nodepool may list `kubelet-reserved-kv` until both are merged.
- **Rollout, after both are merged:** in a cluster file, replace the bare-metal kubelet
  config with `kubelet-reserved-kv` on a KubeVirt nodepool (and add it to `mcFiles` if
  the file writes `mcFiles`). Its nodes roll. One cluster at a time, in a quiet window.
- **Verify on a node** (against the hosted cluster's API):
  `oc debug node/<node> -- chroot /host cat /etc/node-sizing.env` shows
  `SYSTEM_RESERVED_CPU` / `SYSTEM_RESERVED_MEMORY` equal to the table's row (the kubelet
  reads its reservation from there on 4.16-4.22), and
  `oc get node <node> -o jsonpath='{.status.allocatable}'` shows the node's capacity
  minus the reservation (memory also minus the 100Mi eviction threshold).
- **Known limits:** a KubeVirt nodepool whose InfraEnv is named the old way cannot use
  it (list them from 3.5); a new VM size needs a table row first; on OpenShift 4.22 the
  reserved CPU is also the share system services get when a node is short of CPU (on
  4.16-4.21 it only lowers allocatable), and the values are sized for that.

**MR description (chart):** what and why; the template change; that the size table is
day1's; the parity result (how many cluster files rendered, zero differences); the same
merge order and rollout lines.

---

## 7. Final report to the user

End with a short report:

1. Both MR links (or branches, with the text to paste).
2. Test results before and after, per repo; the parity results (A.6 item 4, B.3); the
   post-push pipeline of each branch.
3. **Every place the real repos differed from this guide**, and what you did about it.
4. The InfraEnv survey from 3.5: which existing nodepools could use the config, and
   which KubeVirt pools are named the old way.
5. Anything you were unsure of, or left for the user to decide.
