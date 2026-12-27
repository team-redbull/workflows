"""Segment-lifecycle activity worker — the `segment-lifecycle-worker` deployment.

Registers the segment-lifecycle activities and polls the segment-lifecycle activity
queue. The deployment carries the `-worker` suffix because it is a process; the
queue it polls does not, because that queue belongs to the DOMAIN and is shared by
every workflow in it. Workflows are NOT registered here: the brain runs in its own
deployment on a separate queue (see workflow_domains/main_worker_init.py).

Connects with the Pydantic data converter so that Pydantic models serialize
correctly across the workflow boundary.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import timedelta

from temporalio.worker import Worker

from activities.segment_lifecycle.activities import (
    allocate_layer2_segments,
    allocate_segment,
    create_segment,
    get_inventory_segment,
    delete_dhcp_scope,
    find_cluster_allocation,
    find_layer2_allocation,
    get_dhcp_scope,
    get_layer2_array,
    get_segment,
    get_valid_sites,
    release_layer2_segments,
    release_segment,
)
from shared.consts import SEGMENT_LIFECYCLE_ACTIVITY_QUEUE
from shared.logging_config import configure_logging
from shared.settings.temporal import TemporalSettings
from shared.shutdown import install_shutdown_handler
from shared.temporal_client import connect_temporal

_settings = TemporalSettings()


async def main() -> None:
    configure_logging()
    logger = logging.getLogger(__name__)
    client = await connect_temporal(_settings)
    worker = Worker(
        client,
        task_queue=SEGMENT_LIFECYCLE_ACTIVITY_QUEUE,
        activities=[
            # initialize-segment
            create_segment,
            # allocate-segment (get_segment is release-segment's read-back too)
            get_valid_sites,
            allocate_segment,
            get_segment,
            # add-server-to-mce (server-lifecycle domain) — routed to THIS queue
            # because the Segments Manager credential lives on this limb only.
            get_inventory_segment,
            # release-segment
            find_cluster_allocation,
            get_dhcp_scope,
            delete_dhcp_scope,
            release_segment,
            # allocate-pflex-segment (it also calls find_cluster_allocation above,
            # for the cluster's layer 3 segment)
            get_layer2_array,
            allocate_layer2_segments,
            find_layer2_allocation,
            # release-pflex-segment (it also calls find_layer2_allocation above,
            # before and after)
            release_layer2_segments,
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
        SEGMENT_LIFECYCLE_ACTIVITY_QUEUE,
        _settings.temporal_host,
    )
    async with worker:
        await stop.wait()
    logger.info("Activity worker shut down gracefully")


if __name__ == "__main__":
    asyncio.run(main())
