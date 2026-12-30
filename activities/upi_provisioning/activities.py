"""UPI-provisioning activities — the hub limb of the upi-lifecycle domain (`upi-cluster-worker`). Thin.

Settings, `activity.logger`, and calls into installer_job.py (the Jobs, pure),
hub_api.py (the hub's API), spoke_api.py (the installed cluster's API, as its
admin), network_services.py (the DNS and DHCP APIs), cluster_ready.py and
cluster_network.py (the rules, pure).

Budgets, under the workflow's timeouts (workflow_domains/upi_lifecycle/create_upi_cluster.py):
  * find_installed_upi_cluster: a few hub reads, then at most three tries of the
    cluster's API.
  * run_installer_step: one heartbeating activity per Job, polling every 15 s; the
    Job's own activeDeadlineSeconds (INSTALLER_ACTIVE_DEADLINE_SECONDS) ends a hung
    installer, below the workflow's start_to_close.
  * ensure_upi_ingress_dns: three calls; ensure_upi_dhcp_scope: at most three, each
    within network_services.py's own timeout.
  * await_upi_cluster_ready: one heartbeating activity polling every 20 s, its
    clock (started_at) in the heartbeat details so a retry resumes the wait.
  * register_upi_cluster_in_argocd: a handful of calls on each side.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime

from temporalio import activity

from activities.upi_provisioning import (
    cluster_network,
    cluster_ready,
    hub_api,
    installer_job,
    network_services,
    spoke_api,
)
from shared.exceptions import (
    ArgoClusterSecretConflictError,
    DhcpApiError,
    HubApiError,
    InstallerConfigRejectedError,
    InstallerJobFailedError,
    UpiClusterAccessError,
    UpiClusterApiError,
    UpiClusterNotReadyError,
)
from shared.models.upi_lifecycle import (
    ArgoRegistration,
    ArgoRegistrationRequest,
    ClusterReadyRequest,
    InstalledCluster,
    InstalledClusterRequest,
    InstallerStep,
    InstallerStepRequest,
    InstallerStepResult,
    UpiClusterStatus,
    UpiDhcpScope,
    UpiIngressDns,
    UpiNetworkRequest,
)
from shared.settings.upi_provisioning import UpiProvisioningActivitySettings

_settings = UpiProvisioningActivitySettings()

_JOB_POLL_SECONDS = 15
_READY_POLL_SECONDS = 20
# An installed cluster's API is asked this often before it counts as not answering.
_API_TRIES = 3
_API_RETRY_SECONDS = 15


def _parse_time(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value.replace("Z", "+00:00")) if value else None


def _job_times(job: dict) -> tuple[datetime | None, datetime | None]:
    status = job.get("status") or {}
    return _parse_time(status.get("startTime")), _parse_time(status.get("completionTime"))


def _seconds_since_created(job: dict) -> float:
    created = _parse_time(job["metadata"].get("creationTimestamp"))
    return (datetime.now(UTC) - created).total_seconds() if created else 0.0


async def _refuse_while_another_run_works(cluster: str, run_token: str) -> None:
    """A cancelled run leaves its Job going, on the same work volume: wait for it (retried)."""
    jobs = await hub_api.list_jobs(_settings.namespace, f"{installer_job.CLUSTER_LABEL}={cluster}")
    active = installer_job.other_runs_active(jobs, run_token)
    if active:
        raise HubApiError(
            f"Job {', '.join(active)} of an earlier run of {cluster} is still active in {_settings.namespace}: "
            "this run waits until it ends, or a person deletes it"
        )


async def _start_job(request: InstallerStepRequest, name: str) -> dict:
    """The step's Job, with the volume and the cluster YAML it needs."""
    namespace, secret_name = _settings.namespace, _settings.installer_secret_name
    await _refuse_while_another_run_works(request.cluster, request.run_token)
    sites = await hub_api.read_config_map_data(namespace, _settings.installer_sites_configmap) or {}
    if not installer_job.site_profile_present(sites, request.site):
        raise InstallerConfigRejectedError(
            f"site {request.site!r} has no bootstrap-installer profile: ConfigMap "
            f"{_settings.installer_sites_configmap} holds {', '.join(sorted(sites)) or 'no keys'}, "
            f"not {request.site}.yaml"
        )
    keys = await hub_api.secret_keys(namespace, secret_name)
    missing = [key for key in installer_job.REQUIRED_SECRET_KEYS if key not in keys]
    if missing:
        raise InstallerConfigRejectedError(
            f"the install Secret {namespace}/{secret_name} is missing, or has no {', '.join(missing)}"
        )
    profile = cluster_network.site_profile(sites, request.site)
    if request.step == InstallerStep.PREPARE:  # refused now, not after the Job
        for service in ("dns", "dhcp"):
            cluster_network.service(profile, service, site=request.site, secret_name=secret_name, secret_keys=keys)
    template = str(profile.get("vm_network_template") or _settings.vm_network_template)
    vm_network = installer_job.vm_network_for(template, request=request)
    text = installer_job.cluster_yaml(request, vm_network=vm_network)
    if await hub_api.ensure_pvc(namespace, installer_job.pvc_manifest(
        request.cluster, size=_settings.work_volume_size, storage_class=_settings.work_storage_class
    )):
        activity.logger.info("created work volume %s", installer_job.pvc_name(request.cluster))
    if await hub_api.ensure_config_map(namespace, installer_job.config_map_manifest(request.cluster, text)):
        activity.logger.info("wrote %s (vm_network %s)", installer_job.config_map_name(request.cluster), vm_network)
    job = await hub_api.create_job(namespace, installer_job.job_manifest(
        request.cluster, request.step, request.run_token,
        image=_settings.installer_image,
        service_account=_settings.installer_service_account,
        secret_name=secret_name,
        trust_bundle=installer_job.TRUST_BUNDLE_KEY in keys,
        sites_config_map=_settings.installer_sites_configmap,
        active_deadline_seconds=_settings.installer_active_deadline_seconds,
        csr_timeout_minutes=_settings.installer_csr_timeout_minutes,
    ))
    activity.logger.info("started Job %s (%s of %s)", name, request.step.value, request.cluster)
    return job


@activity.defn
async def run_installer_step(request: InstallerStepRequest) -> InstallerStepResult:
    namespace = _settings.namespace
    name = installer_job.job_name(request.cluster, request.step, request.run_token)
    deleted = InstallerJobFailedError(
        f"bootstrap-installer {request.step.value} Job {name} disappeared from {namespace} before it ended: "
        "a person deleted it. It is not started again: look at what it left first"
    )
    job = await hub_api.get_job(namespace, name)
    if job is not None:
        activity.logger.info("attached to Job %s", name)
    elif activity.info().heartbeat_details:  # an earlier attempt watched it
        raise deleted
    else:
        job = await _start_job(request, name)

    started = False
    while installer_job.job_outcome(job) == "running":
        activity.heartbeat(name)
        if not started:
            pods = await hub_api.job_pods(namespace, name)
            started = installer_job.pod_started(pods)
            problem = None if started else installer_job.start_problem(pods, _seconds_since_created(job))
            if problem:
                raise InstallerJobFailedError(
                    f"bootstrap-installer {request.step.value} Job {name} did not start for {request.cluster}: "
                    f"{problem}. See `oc -n {namespace} describe pod -l job-name={name}`, fix it and delete the "
                    "Job: until then it may still start by itself, and another run waits for it"
                )
        await asyncio.sleep(_JOB_POLL_SECONDS)
        job = await hub_api.get_job(namespace, name)
        if job is None:
            raise deleted

    tail = installer_job.bounded_log_tail(
        await hub_api.job_log_tail(namespace, name, installer_job.LOG_TAIL_LINES)
    )
    if installer_job.job_outcome(job) == "failed":
        raise InstallerJobFailedError(
            f"bootstrap-installer {request.step.value} Job {name} failed for {request.cluster}. "
            f"Last lines of its log:\n{tail or '(no log could be read)'}"
        )
    started_at, completed_at = _job_times(job)
    return InstallerStepResult(
        step=request.step, job_name=name, started_at=started_at, completed_at=completed_at, log_tail=tail
    )


async def _cluster_network(request: UpiNetworkRequest, name: str) -> tuple[network_services.Service, dict, dict]:
    """The site's `name` API with its token, the site profile, and what the prepare Job recorded."""
    namespace, secret_name = _settings.namespace, _settings.installer_secret_name
    sites = await hub_api.read_config_map_data(namespace, _settings.installer_sites_configmap) or {}
    secret = await hub_api.read_secret(namespace, secret_name) or {}
    stored = await hub_api.read_secret(namespace, installer_job.kubeconfig_secret_name(request.cluster)) or {}
    profile = cluster_network.site_profile(sites, request.site)
    url, key = cluster_network.service(profile, name, site=request.site, secret_name=secret_name,
                                       secret_keys=[key for key, value in secret.items() if value.strip()])
    service = network_services.Service(url, secret[key].strip(), f"{key} of the install Secret {secret_name}")
    return service, profile, cluster_network.recorded(stored.get(installer_job.NODES_KEY))


@activity.defn
async def ensure_upi_ingress_dns(request: UpiNetworkRequest) -> UpiIngressDns:
    dns, profile, nodes = await _cluster_network(request, "dns")
    domain = cluster_network.cluster_domain(request.cluster, profile, nodes, site=request.site)
    records = cluster_network.ingress_records(domain, nodes, segment=request.segment)
    for name, specs in records.items():
        await network_services.put_records(dns, name, specs)
        activity.logger.info("DNS %s: %s", name, ", ".join(spec.get("address") or spec["alias"] for spec in specs))
    return UpiIngressDns(names=list(records), addresses=list(nodes["infra_ips"]))


@activity.defn
async def ensure_upi_dhcp_scope(request: UpiNetworkRequest) -> UpiDhcpScope:
    dhcp, profile, nodes = await _cluster_network(request, "dhcp")
    domain = cluster_network.cluster_domain(request.cluster, profile, nodes, site=request.site)
    wanted = cluster_network.scope_request(request.cluster, domain, nodes, profile, segment=request.segment)
    if wanted is None:
        return UpiDhcpScope(note=f"{request.cluster} was prepared before this step existed: its scope is made by hand")
    network = request.segment.partition("/")[0]
    found = await network_services.read_scope(dhcp, network)
    added: list[str] = []
    if found is None:
        await network_services.create_scope(dhcp, network, wanted)
    else:
        added = cluster_network.still_given_out(found, wanted)
        if added:
            await network_services.replace_scope(dhcp, network, cluster_network.with_exclusions(found, wanted))
    scope = found if found is not None and not added else await network_services.read_scope(dhcp, network)
    missing = [network] if scope is None else cluster_network.still_given_out(scope, wanted)
    if missing:
        raise DhcpApiError(f"DHCP scope {network} did not read back as written, without {', '.join(missing)}; retrying")
    note = "; ".join(cluster_network.differences(scope, wanted)) or None
    activity.logger.info("DHCP scope %s: %s, excluded %s, %s", network, "created" if found is None else "found",
                         ", ".join(added) or "nothing more", note or "as expected")
    return UpiDhcpScope(network=network, created=found is None, excluded=added, note=note)


async def _cluster_credentials(cluster: str) -> tuple[spoke_api.Credentials, list[str]]:
    secret_name = installer_job.kubeconfig_secret_name(cluster)
    data = await hub_api.read_secret(_settings.namespace, secret_name)
    if not data or not data.get(installer_job.KUBECONFIG_KEY):
        raise UpiClusterAccessError(
            f"no admin kubeconfig for {cluster}: Secret {secret_name} is missing or empty in "
            f"{_settings.namespace} (the prepare Job writes it)"
        )
    creds = spoke_api.Credentials(data[installer_job.KUBECONFIG_KEY], cluster)
    return creds, installer_job.expected_ips(data.get(installer_job.NODES_KEY))


async def _read_cluster_version(creds: spoke_api.Credentials, cluster: str) -> dict | None:
    """ClusterVersion, asked for _API_TRIES times before the last failure is raised."""
    for attempt in range(1, _API_TRIES + 1):
        try:
            return await spoke_api.call(creds, cluster, "a read of ClusterVersion", spoke_api.read_cluster_version)
        except UpiClusterApiError:
            if attempt == _API_TRIES:
                raise
        await asyncio.sleep(_API_RETRY_SECONDS)
    return None


@activity.defn
async def find_installed_upi_cluster(request: InstalledClusterRequest) -> InstalledCluster:
    cluster = request.cluster
    await _refuse_while_another_run_works(cluster, request.run_token)
    secret_name = installer_job.kubeconfig_secret_name(cluster)
    if not installer_job.marked_installed(await hub_api.read_secret_object(_settings.namespace, secret_name)):
        return InstalledCluster(installed=False, detail=f"no Secret {secret_name} says an install Job finished")
    try:
        creds, expected = await _cluster_credentials(cluster)
        if await _read_cluster_version(creds, cluster) is None:
            raise UpiClusterApiError(f"{cluster}'s API has no ClusterVersion")
    except (UpiClusterAccessError, UpiClusterApiError) as err:
        # No proof (down, destroyed, or another cluster at its address): the prepare
        # Job's own look at the work volume decides (resume_check.py).
        return InstalledCluster(installed=False, detail=f"an install Job finished, but {err}")
    outside = installer_job.outside_segment(expected, request.segment)
    if outside:
        raise InstallerConfigRejectedError(
            f"{cluster} is already installed, with nodes at {', '.join(outside)}, outside this run's segment "
            f"{request.segment}: it was built with another kind or site than this request's"
        )
    activity.logger.info("%s is already installed (%s): both Jobs are skipped", cluster, creds.server)
    return InstalledCluster(installed=True, detail=f"its install Job finished and {creds.server} answers")


@activity.defn
async def await_upi_cluster_ready(request: ClusterReadyRequest) -> UpiClusterStatus:
    cluster = request.cluster
    creds, expected = await _cluster_credentials(cluster)
    details = activity.info().heartbeat_details
    started_at = datetime.fromisoformat(details[0]) if details else datetime.now(UTC)
    approved: list[str] = list(details[1]) if details and len(details) > 1 else []
    last = "the cluster's API has not answered yet"

    while True:
        try:
            csrs = await spoke_api.call(creds, cluster, "a list of CSRs", spoke_api.list_csrs) or []
            for csr in cluster_ready.to_approve(csrs):
                await spoke_api.call(creds, cluster, "a CSR approval", lambda api, c=csr: spoke_api.approve_csr(
                    api, c, "UpiClusterApprove", "approved by create-upi-cluster for a new node"))
                approved.append(csr["metadata"]["name"])
                activity.logger.info("approved CSR %s (%s)", csr["metadata"]["name"], csr["spec"].get("username"))
            nodes = [cluster_ready.node_view(n) for n in
                     await spoke_api.call(creds, cluster, "a list of Nodes", spoke_api.list_nodes) or []]
            available, version = cluster_ready.cluster_version(
                await spoke_api.call(creds, cluster, "a read of ClusterVersion", spoke_api.read_cluster_version))
            problems = cluster_ready.missing(nodes, expected, available, version)
            if not problems:
                return UpiClusterStatus(api_url=creds.server, version=version, nodes=nodes,
                                        expected_ips=expected, csrs_approved=approved)
            last = "; ".join(problems)
        except UpiClusterApiError as err:
            last = str(err)
        waited = (datetime.now(UTC) - started_at).total_seconds()
        if waited > request.timeout_seconds:
            raise UpiClusterNotReadyError(
                f"{cluster} did not serve within {request.timeout_seconds // 60} min: {last[:600]}. "
                "Look at it with `oc get nodes,co,csr` (its admin kubeconfig is in Secret "
                f"{installer_job.kubeconfig_secret_name(cluster)}). Once its API answers, running it again "
                "installs nothing and resumes at this check"
            )
        activity.heartbeat(started_at.isoformat(), approved[-200:])
        await asyncio.sleep(_READY_POLL_SECONDS)


@activity.defn
async def register_upi_cluster_in_argocd(request: ArgoRegistrationRequest) -> ArgoRegistration:
    cluster = request.cluster
    creds, _ = await _cluster_credentials(cluster)
    token = None
    for _ in range(10):
        token = await spoke_api.call(creds, cluster, "the argocd-manager objects", spoke_api.ensure_argocd_manager)
        if token:
            break
        await asyncio.sleep(3)
    if not token:
        raise UpiClusterApiError(f"{cluster}'s token controller has not populated argocd-manager-token yet")

    namespace = _settings.argocd_namespace
    wanted = cluster_ready.argocd_cluster_secret(
        cluster=cluster, kind=request.kind.value, server=creds.server, token=token, ca_b64=creds.ca_b64
    )
    name = wanted["metadata"]["name"]
    found = await hub_api.read_secret_object(namespace, name)
    changed = False
    if found is None:
        await hub_api.create_secret(namespace, wanted)
        changed = True
    else:
        present_server = cluster_ready.secret_string(found, "server")
        if present_server and present_server != creds.server:
            raise ArgoClusterSecretConflictError(
                f"Argo CD Secret {namespace}/{name} already points at {present_server}, not {creds.server}: "
                "another cluster of that name is registered — this workflow never overwrites it"
            )
        if not cluster_ready.same_registration(found, wanted):
            await hub_api.replace_secret(namespace, wanted, found["metadata"]["resourceVersion"])
            changed = True

    read_back = await hub_api.read_secret_object(namespace, name)
    if read_back is None or not cluster_ready.same_registration(read_back, wanted):
        raise UpiClusterApiError(f"Argo CD Secret {namespace}/{name} did not read back as written; retrying")
    activity.logger.info("%s Argo CD cluster %s (%s)", "registered" if changed else "found", cluster, creds.server)
    return ArgoRegistration(secret_name=name, namespace=namespace, name=cluster, server=creds.server, changed=changed)
