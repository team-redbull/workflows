"""Server-lifecycle activity worker — the `server-lifecycle-worker` deployment.

ONE DEPLOYMENT PER MCE CLUSTER, running INSIDE that MCE. Its queue is scoped to
the MCE it serves (`server-lifecycle-activity-<MCE_CLUSTER>`), so the brain on
the hub picks the target cluster purely by which queue it dispatches to.

That is what lets a hub-side workflow create resources on a dozen other API
servers without holding a single cross-cluster credential: this worker talks to
its OWN API server as its own ServiceAccount, and reaches Temporal by dialling
OUT. The hub never needs inbound access to an MCE.

A separate deployment from the segment-lifecycle limb because the driver for
one is the dependency + credential set, and this one's is entirely different: a
Kubernetes client with RBAC to create BareMetalHosts, Secrets and
NMStateConfigs (and read InfraEnvs) in the target namespace — and, for
uninstall-server-from-hc, to read AgentMachines, HostedClusters and their admin
kubeconfig Secrets and delete CAPI Machines cluster-wide — plus per-vendor BMC
credentials, a server-scan token and, for IPMI servers, the site PXE map's.

add-server-to-mce's VLAN lookup is deliberately NOT registered here: it reads the
Segments Manager, whose credential lives on the segment-lifecycle limb, so the
workflow routes that one activity to that queue instead of this deployment
holding a second copy of the token.

update-nodepool runs on this worker ALONE (the operator, 2026-11-08): its day1
read and replicas commit are this limb's own activities, with this limb's
OPTIONAL DAY1_* settings, and its NodePool read and Argo CD sync are the
cluster-upgrade limb's `read_hosted_cluster` / `sync_argo_application`,
registered here too (CLAUDE.md §2: an activity re-registered on another queue,
its code not moved). Those two read ClusterUpgradeActivitySettings — MCE_CLUSTER,
which this worker already has, and ARGO_NAMESPACE / ARGO_VALUES_REF, defaulted.

Connects with the Pydantic data converter so that Pydantic models serialize
correctly across the workflow boundary.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import timedelta

from temporalio.worker import Worker

# update-nodepool's NodePool read and Argo CD sync: the cluster-upgrade limb's
# activities, re-registered on this queue (see the module docstring).
from activities.cluster_upgrade.activities import read_hosted_cluster, sync_argo_application
from activities.server_lifecycle.activities import (
    acquire_servers,
    allocate_server,
    check_assisted_service,
    check_bmc_credentials,
    check_hosted_node,
    check_infra_env,
    clean_up_agent_machines,
    commit_day1_replicas,
    create_baremetal_host,
    create_bmc_secret,
    create_nmstate_config,
    delete_agents,
    delete_bmc_secret,
    delete_host_resources,
    delete_hosted_node,
    drain_hosted_node,
    ensure_machine_deleting,
    find_agent_for_host,
    find_hosted_nodes,
    get_agent_binding,
    get_agent_machine_state,
    get_baremetal_host,
    get_machine_state,
    inspect_bound_host,
    inspect_inventory_host,
    lookup_install_candidate,
    lookup_server_membership,
    mark_agents_uninstalling,
    mark_machines_for_deletion,
    power_on_server,
    publish_infra_env_boot,
    put_server_in_maintenance,
    read_day1_nodepools,
    read_scale_down_candidates,
    register_pxe_boot,
    release_agent,
    release_machine_hook,
    release_server,
    remove_host_pxe_entries,
    replace_conflicting_nmstate_config,
    reserve_server,
    set_host_online,
    teardown_bmh_resources,
    unmark_machines,
    read_kubevirt_bmc_config,
    unregister_pxe_boot,
    watch_marked_machines,
)
from shared.consts import server_lifecycle_activity_queue
from shared.logging_config import configure_logging
from shared.settings.server_lifecycle import ServerLifecycleActivitySettings
from shared.settings.temporal import TemporalSettings
from shared.shutdown import install_shutdown_handler
from shared.temporal_client import connect_temporal

_settings = TemporalSettings()
_activity_settings = ServerLifecycleActivitySettings()
_TASK_QUEUE = server_lifecycle_activity_queue(_activity_settings.mce_cluster)


async def main() -> None:
    configure_logging()
    logger = logging.getLogger(__name__)
    client = await connect_temporal(_settings)
    worker = Worker(
        client,
        task_queue=_TASK_QUEUE,
        activities=[
            # add-server-to-mce (acquire_servers: runs recorded before allocate_server)
            check_assisted_service,
            check_infra_env,
            allocate_server,
            acquire_servers,
            lookup_install_candidate,
            register_pxe_boot,
            publish_infra_env_boot,
            read_kubevirt_bmc_config,
            unregister_pxe_boot,
            check_bmc_credentials,
            create_bmc_secret,
            create_baremetal_host,
            create_nmstate_config,
            replace_conflicting_nmstate_config,
            find_agent_for_host,
            get_baremetal_host,
            reserve_server,
            release_server,
            put_server_in_maintenance,
            teardown_bmh_resources,
            # remove-server-from-mce (set_host_online and teardown_bmh_resources:
            # runs recorded before remove-server-delete-without-power-off)
            inspect_inventory_host,
            delete_host_resources,
            delete_bmc_secret,
            set_host_online,
            delete_agents,
            power_on_server,
            remove_host_pxe_entries,
            # uninstall-server-from-hc (plus reserve_server and get_baremetal_host above)
            lookup_server_membership,
            inspect_bound_host,
            ensure_machine_deleting,
            get_machine_state,
            get_agent_machine_state,
            get_agent_binding,
            check_hosted_node,
            mark_agents_uninstalling,
            # uninstall-server-from-hc: what a broken HyperShift deletion left behind
            find_hosted_nodes,
            drain_hosted_node,
            delete_hosted_node,
            release_agent,
            release_machine_hook,
            clean_up_agent_machines,
            # update-nodepool and its two children: day1, the NodePools, Argo CD
            read_day1_nodepools,
            commit_day1_replicas,
            read_hosted_cluster,
            sync_argo_application,
            # scale-down-nodepool
            read_scale_down_candidates,
            mark_machines_for_deletion,
            unmark_machines,
            watch_marked_machines,
        ],
        # In-flight activities get this long to finish after shutdown starts
        # before being cancelled — keep it below the pod's
        # terminationGracePeriodSeconds (K8s default 30s).
        graceful_shutdown_timeout=timedelta(seconds=20),
    )

    # Graceful rollout: on SIGTERM/SIGINT stop polling, let in-flight
    # activities finish, then exit — instead of dying mid-activity.
    stop = install_shutdown_handler()

    logger.info(
        "Activity worker polling queue=%s on %s",
        _TASK_QUEUE,
        _settings.temporal_host,
    )
    async with worker:
        await stop.wait()
    logger.info("Activity worker shut down gracefully")


if __name__ == "__main__":
    asyncio.run(main())
