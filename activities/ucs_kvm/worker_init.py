"""ucs-kvm activity worker — the `ucs-kvm-worker` deployment.

ONE deployment for the whole estate, on the hub, polling UCS_KVM_ACTIVITY_QUEUE.
A limb of its own because its dependency and credential set is its own: the
UCS Central and UCS Manager accounts, and a headless Chromium running as a
SIDECAR in the same pod, reached on loopback only (its debugging protocol has
no authentication). The two containers share the ISO volume at the same path:
the KVM page is handed the ISO by path, and the browser resolves it.

It needs network reach to UCS Central and every domain's UCS Manager
(HTTPS/443), every CIMC's out-of-band KVM service (:2068, from the browser),
and the ISO URLs it downloads. No Kubernetes RBAC: it writes to no cluster.

ONE REPLICA: a KVM session lives in this pod's browser, so a second pod would
change nothing a session needs — and a rollout kills the sessions in flight
(their runs fail KvmSessionLostError and are started again).
"""

from __future__ import annotations

import asyncio
import logging
from datetime import timedelta

from temporalio.worker import Worker

from activities.ucs_kvm.activities import boot_ucs_iso_over_kvm, prepare_ucs_iso, resolve_ucs_kvm_target
from shared.consts import UCS_KVM_ACTIVITY_QUEUE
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
        task_queue=UCS_KVM_ACTIVITY_QUEUE,
        activities=[
            # boot-from-iso's UCS path (add-server-to-upi)
            resolve_ucs_kvm_target,
            prepare_ucs_iso,
            boot_ucs_iso_over_kvm,
        ],
        # The run's eject reaches a session as the answer to its next heartbeat,
        # and the SDK sends one at most every min(0.8 x heartbeat timeout, this):
        # 10 s, not the default minute, so an eject unmaps within seconds.
        max_heartbeat_throttle_interval=timedelta(seconds=10),
        # Below the pod's terminationGracePeriodSeconds (K8s default 30s).
        graceful_shutdown_timeout=timedelta(seconds=20),
    )

    stop = install_shutdown_handler()
    logger.info("Activity worker polling queue=%s on %s", UCS_KVM_ACTIVITY_QUEUE, _settings.temporal_host)
    async with worker:
        await stop.wait()
    logger.info("Activity worker shut down gracefully")


if __name__ == "__main__":
    asyncio.run(main())
