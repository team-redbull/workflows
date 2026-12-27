"""UPI-server activity worker — the `upi-server-worker` deployment, ONE PER UPI CLUSTER, inside it.

Its queue is `upi-server-activity-<UPI_CLUSTER>`, so the brain on the hub picks the
target cluster purely by which queue it dispatches to (the per-MCE
server-lifecycle pattern). It acts on its OWN cluster's API as its own
ServiceAccount, dials OUT to the hub's Temporal (gRPC, TLS through the hub's
Route), drives BMCs over Redfish with its own credentials, and builds the ISOs an
nginx sidecar of the same pod serves to them. Nothing on the hub holds a
credential for this cluster (CLAUDE.md §2: credentials never cross clusters).

It also boots a UCS-managed Cisco server over its KVM (boot-from-iso's UCS path):
with the chart's `ucs.enabled`, a headless Chromium runs as a SIDECAR of this pod,
reached on loopback only (its debugging protocol has no authentication), mounting
the ISO volume at the same path. That needs reach to UCS Central and the domains'
UCS Managers (HTTPS) and, from the browser, every CIMC's KVM service (:2068). A
rollout kills the KVM sessions in flight: their runs fail KvmSessionLostError.

`UPI_CLUSTER` is EXACTLY the name create-upi-cluster was given.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import timedelta

from temporalio.worker import Worker

from activities.upi_server.activities import (
    allocate_upi_server,
    await_node_joined,
    boot_from_virtual_media,
    boot_ucs_iso_over_kvm,
    build_node_iso,
    eject_virtual_media,
    extend_upi_server_lock,
    finish_upi_node,
    inspect_upi_node,
    prepare_ucs_iso,
    release_upi_server,
    resolve_ucs_kvm_target,
)
from shared.consts import upi_server_activity_queue
from shared.logging_config import configure_logging
from shared.settings.temporal import TemporalSettings
from shared.settings.upi_server import UpiServerActivitySettings
from shared.shutdown import install_shutdown_handler
from shared.temporal_client import connect_temporal

_settings = TemporalSettings()
_activity_settings = UpiServerActivitySettings()
_TASK_QUEUE = upi_server_activity_queue(_activity_settings.upi_cluster)


async def main() -> None:
    configure_logging()
    logger = logging.getLogger(__name__)
    client = await connect_temporal(_settings)
    worker = Worker(
        client,
        task_queue=_TASK_QUEUE,
        activities=[
            allocate_upi_server, extend_upi_server_lock, release_upi_server, inspect_upi_node,
            build_node_iso, boot_from_virtual_media, eject_virtual_media, await_node_joined, finish_upi_node,
            # boot-from-iso's UCS path
            resolve_ucs_kvm_target, prepare_ucs_iso, boot_ucs_iso_over_kvm,
        ],
        # boot-from-iso's release reaches a KVM session as the answer to its next
        # heartbeat, and the SDK sends one at most every min(0.8 x heartbeat
        # timeout, this): 10 s, not the default minute, so the ISO unmaps in seconds.
        max_heartbeat_throttle_interval=timedelta(seconds=10),
        # A node-image build or a join wait cut off by shutdown is retried: the build
        # finds its finished ISO by hash or starts again, the wait resumes its clock
        # from the heartbeat. Keep it below the pod's grace period.
        graceful_shutdown_timeout=timedelta(seconds=20),
    )
    stop = install_shutdown_handler()
    logger.info("Activity worker polling queue=%s on %s (UPI cluster %s)", _TASK_QUEUE, _settings.temporal_host,
                _activity_settings.upi_cluster)
    async with worker:
        await stop.wait()
    logger.info("Activity worker shut down gracefully")


if __name__ == "__main__":
    asyncio.run(main())
