"""Workflow worker — the lightweight "brain" deployment.

ONE deployment, ONE process, but one Worker PER WORKFLOW: each workflow has its
own task queue (see shared/consts.py), and a Temporal Worker polls exactly one
queue. Every workflow of every domain registers below and is polled
concurrently from this same process — the queue split buys per-workflow
concurrency limits, drain/pause and backlog metrics, not extra deployments.

Activities are NOT registered here: they run in their own per-domain deployment
on a separate queue (see activities/segment_lifecycle/worker_init.py).

Connects with the Pydantic data converter so that Pydantic models
(InitializeSegmentInput, InitializeSegmentResult, ...) serialize correctly across the
workflow boundary.
"""

from __future__ import annotations

import asyncio
import logging
from contextlib import AsyncExitStack

from temporalio.worker import Worker

from shared.consts import (
    ADD_SERVER_TO_MCE_WORKFLOW_QUEUE,
    ADD_SERVER_TO_UPI_WORKFLOW_QUEUE,
    ALLOCATE_PFLEX_SEGMENT_WORKFLOW_QUEUE,
    ALLOCATE_SEGMENT_WORKFLOW_QUEUE,
    BOOT_FROM_ISO_WORKFLOW_QUEUE,
    CREATE_UPI_CLUSTER_WORKFLOW_QUEUE,
    CREATE_VM_WORKFLOW_QUEUE,
    DELETE_STRAY_VM_WORKFLOW_QUEUE,
    DELETE_VM_WORKFLOW_QUEUE,
    INITIALIZE_SEGMENT_WORKFLOW_QUEUE,
    KV_ZONE_LOCK_WORKFLOW_QUEUE,
    LEGACY_INSTALL_SERVER_WORKFLOW_QUEUE,
    LEGACY_PUBLISH_INFRAENV_BOOT_WORKFLOW_QUEUE,
    LEGACY_REMOVE_SERVER_WORKFLOW_QUEUE,
    LEGACY_UNINSTALL_SERVER_WORKFLOW_QUEUE,
    PROVISION_CLUSTER_WORKFLOW_QUEUE,
    PROVISION_DELL_SERVER_WORKFLOW_QUEUE,
    PUBLISH_INFRAENV_TO_PXE_SERVER_WORKFLOW_QUEUE,
    RELEASE_PFLEX_SEGMENT_WORKFLOW_QUEUE,
    RELEASE_SEGMENT_WORKFLOW_QUEUE,
    REMOVE_SERVER_FROM_MCE_WORKFLOW_QUEUE,
    SCALE_DOWN_NODEPOOL_WORKFLOW_QUEUE,
    SCALE_UP_NODEPOOL_WORKFLOW_QUEUE,
    UNINSTALL_SERVER_FROM_HC_WORKFLOW_QUEUE,
    UPDATE_NODEPOOL_WORKFLOW_QUEUE,
    UPGRADE_CLUSTER_WORKFLOW_QUEUE,
    UPGRADE_CONTROL_PLANE_WORKFLOW_QUEUE,
    UPGRADE_TARGETS_WORKFLOW_QUEUE,
)
from shared.logging_config import configure_logging
from shared.settings.temporal import TemporalSettings
from shared.shutdown import install_shutdown_handler
from shared.temporal_client import connect_temporal
from workflow_domains.cluster_lifecycle.provision_cluster import ProvisionClusterWorkflow
from workflow_domains.cluster_upgrade.upgrade_cluster import UpgradeClusterWorkflow
from workflow_domains.cluster_upgrade.upgrade_control_plane import (
    UpgradeControlPlaneWorkflow,
)
from workflow_domains.cluster_upgrade.upgrade_targets import UpgradeTargetsWorkflow
from workflow_domains.segment_lifecycle.allocate_pflex_segment import (
    AllocatePflexSegmentWorkflow,
)
from workflow_domains.segment_lifecycle.allocate_segment import (
    AllocateSegmentWorkflow,
)
from workflow_domains.segment_lifecycle.initialize_segment import (
    InitializeSegmentWorkflow,
)
from workflow_domains.segment_lifecycle.release_pflex_segment import (
    ReleasePflexSegmentWorkflow,
)
from workflow_domains.segment_lifecycle.release_segment import (
    ReleaseSegmentWorkflow,
)
from workflow_domains.server_lifecycle.add_server_to_mce import (
    AddServerToMceWorkflow,
    InstallServerWorkflow,
)
from workflow_domains.server_lifecycle.publish_infraenv_to_pxe_server import (
    PublishInfraEnvBootWorkflow,
    PublishInfraEnvToPxeServerWorkflow,
)
from workflow_domains.server_lifecycle.remove_server_from_mce import (
    RemoveServerFromMceWorkflow,
    RemoveServerWorkflow,
)
from workflow_domains.server_lifecycle.scale_down_nodepool import ScaleDownNodePoolWorkflow
from workflow_domains.server_lifecycle.scale_up_nodepool import ScaleUpNodePoolWorkflow
from workflow_domains.server_lifecycle.uninstall_server_from_hc import (
    UninstallServerFromHcWorkflow,
    UninstallServerWorkflow,
)
from workflow_domains.server_lifecycle.update_nodepool import UpdateNodePoolWorkflow
from workflow_domains.server_provisioning.provision_dell_server import (
    ProvisionDellServerWorkflow,
)
from workflow_domains.upi_lifecycle.add_server_to_upi import AddServerToUpiWorkflow
from workflow_domains.upi_lifecycle.boot_from_iso import BootFromIsoWorkflow
from workflow_domains.upi_lifecycle.create_upi_cluster import CreateUpiClusterWorkflow
from workflow_domains.vm_lifecycle.create_vm import CreateVmWorkflow
from workflow_domains.vm_lifecycle.delete_stray_vm import DeleteStrayVmWorkflow
from workflow_domains.vm_lifecycle.delete_vm import DeleteVmWorkflow
from workflow_domains.vm_lifecycle.kv_zone_lock import KvZoneLockWorkflow

_settings = TemporalSettings()

# The brain's registry: (task queue, workflows polled on it). Adding a workflow
# — in this domain or a brand-new one — is one entry here plus its queue name in
# shared/consts.py; no new deployment, image or chart. Alphabetical by queue:
# the order is only the order the Workers start in.
_WORKER_SPECS: list[tuple[str, list[type]]] = [
    (ADD_SERVER_TO_MCE_WORKFLOW_QUEUE, [AddServerToMceWorkflow]),
    (ADD_SERVER_TO_UPI_WORKFLOW_QUEUE, [AddServerToUpiWorkflow]),
    (ALLOCATE_PFLEX_SEGMENT_WORKFLOW_QUEUE, [AllocatePflexSegmentWorkflow]),
    (ALLOCATE_SEGMENT_WORKFLOW_QUEUE, [AllocateSegmentWorkflow]),
    (BOOT_FROM_ISO_WORKFLOW_QUEUE, [BootFromIsoWorkflow]),
    (CREATE_UPI_CLUSTER_WORKFLOW_QUEUE, [CreateUpiClusterWorkflow]),
    (CREATE_VM_WORKFLOW_QUEUE, [CreateVmWorkflow]),
    (DELETE_STRAY_VM_WORKFLOW_QUEUE, [DeleteStrayVmWorkflow]),
    (DELETE_VM_WORKFLOW_QUEUE, [DeleteVmWorkflow]),
    (INITIALIZE_SEGMENT_WORKFLOW_QUEUE, [InitializeSegmentWorkflow]),
    (KV_ZONE_LOCK_WORKFLOW_QUEUE, [KvZoneLockWorkflow]),
    (PROVISION_CLUSTER_WORKFLOW_QUEUE, [ProvisionClusterWorkflow]),
    (PROVISION_DELL_SERVER_WORKFLOW_QUEUE, [ProvisionDellServerWorkflow]),
    (PUBLISH_INFRAENV_TO_PXE_SERVER_WORKFLOW_QUEUE, [PublishInfraEnvToPxeServerWorkflow]),
    (RELEASE_PFLEX_SEGMENT_WORKFLOW_QUEUE, [ReleasePflexSegmentWorkflow]),
    (RELEASE_SEGMENT_WORKFLOW_QUEUE, [ReleaseSegmentWorkflow]),
    (REMOVE_SERVER_FROM_MCE_WORKFLOW_QUEUE, [RemoveServerFromMceWorkflow]),
    (SCALE_DOWN_NODEPOOL_WORKFLOW_QUEUE, [ScaleDownNodePoolWorkflow]),
    (SCALE_UP_NODEPOOL_WORKFLOW_QUEUE, [ScaleUpNodePoolWorkflow]),
    (UNINSTALL_SERVER_FROM_HC_WORKFLOW_QUEUE, [UninstallServerFromHcWorkflow]),
    (UPDATE_NODEPOOL_WORKFLOW_QUEUE, [UpdateNodePoolWorkflow]),
    (UPGRADE_CLUSTER_WORKFLOW_QUEUE, [UpgradeClusterWorkflow]),
    (UPGRADE_CONTROL_PLANE_WORKFLOW_QUEUE, [UpgradeControlPlaneWorkflow]),
    (UPGRADE_TARGETS_WORKFLOW_QUEUE, [UpgradeTargetsWorkflow]),
    # The server-lifecycle workflows under their names before 2026-11-01: runs
    # started then replay only as their old type on their old queue. Each goes
    # with its class once no run of it is open (see the class).
    (LEGACY_INSTALL_SERVER_WORKFLOW_QUEUE, [InstallServerWorkflow]),
    (LEGACY_PUBLISH_INFRAENV_BOOT_WORKFLOW_QUEUE, [PublishInfraEnvBootWorkflow]),
    (LEGACY_REMOVE_SERVER_WORKFLOW_QUEUE, [RemoveServerWorkflow]),
    (LEGACY_UNINSTALL_SERVER_WORKFLOW_QUEUE, [UninstallServerWorkflow]),
]


async def main() -> None:
    configure_logging()
    logger = logging.getLogger(__name__)
    client = await connect_temporal(_settings)

    # Graceful rollout: on SIGTERM/SIGINT finish the workflow tasks in hand,
    # then exit — instead of dying mid-task.
    stop = install_shutdown_handler()

    # Every Worker runs for as long as the stack is open; leaving it shuts them
    # all down (in reverse order), so one signal drains the whole brain.
    async with AsyncExitStack() as stack:
        for task_queue, workflows in _WORKER_SPECS:
            await stack.enter_async_context(
                Worker(client, task_queue=task_queue, workflows=workflows)
            )

        logger.info(
            "Workflow worker polling queues=%s on %s",
            ", ".join(task_queue for task_queue, _ in _WORKER_SPECS),
            _settings.temporal_host,
        )

        await stop.wait()

    logger.info("Workflow worker shut down gracefully")


if __name__ == "__main__":
    asyncio.run(main())
