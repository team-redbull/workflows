"""Is the Assisted Installer on this MCE up — the rule, on plain dicts.

add-server-to-mce asks before it allocates a server or makes a VM: with no
AgentServiceConfig `agent` nothing deploys the Assisted Installer, and without
a Ready assisted-service (registers the Agent) and assisted-image-service
(serves the discovery image every host boots) a host would boot into nothing
and the run would wait its whole hour for an Agent.

Pure: the pods come in as the API's JSON (cluster_api.list_pods), the verdict
goes out as text lines. No kubernetes import, no settings, no Temporal.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

# agent-install.openshift.io/v1beta1 AgentServiceConfig: cluster-scoped, and the
# infrastructure operator reconciles only the one named `agent`.
AGENT_SERVICE_CONFIG_GROUP = "agent-install.openshift.io"
AGENT_SERVICE_CONFIG_VERSION = "v1beta1"
AGENT_SERVICE_CONFIG_PLURAL = "agentserviceconfigs"
AGENT_SERVICE_CONFIG_KIND = "AgentServiceConfig"
AGENT_SERVICE_CONFIG_NAME = "agent"

# The components a host needs, by the `app` label the operator puts on their
# pods: assisted-service (a Deployment) and assisted-image-service (a StatefulSet).
COMPONENTS: tuple[str, ...] = ("assisted-service", "assisted-image-service")


def label_selector(component: str) -> str:
    """The selector that lists one component's pods."""
    return f"app={component}"


def pod_state(pod: Mapping[str, Any]) -> tuple[bool, str]:
    """(Ready, what it is doing) for one pod.

    Ready = phase Running, the `Ready` condition True and not being deleted —
    what a Service sends traffic to. Otherwise the most telling reason: a
    container's waiting reason (CrashLoopBackOff, ImagePullBackOff), else the
    phase, else "not ready".
    """
    metadata = pod.get("metadata") or {}
    status = pod.get("status") or {}
    phase = str(status.get("phase") or "Unknown")
    if metadata.get("deletionTimestamp"):
        return False, f"{phase}, terminating"
    ready = any(
        condition.get("type") == "Ready" and condition.get("status") == "True"
        for condition in status.get("conditions") or []
    )
    if phase == "Running" and ready:
        return True, "Running, Ready"
    for container in status.get("containerStatuses") or []:
        waiting = (container.get("state") or {}).get("waiting") or {}
        if waiting.get("reason"):
            return False, f"{phase}, {waiting['reason']}"
    return False, phase if phase != "Running" else "Running, not Ready"


def component_verdict(
    component: str, pods: Sequence[Mapping[str, Any]]
) -> tuple[list[str], str | None]:
    """(Ready pods' names, the line saying why none is ready — None when one is)."""
    ready: list[str] = []
    others: list[str] = []
    for pod in pods:
        name = str((pod.get("metadata") or {}).get("name") or "?")
        is_ready, state = pod_state(pod)
        if is_ready:
            ready.append(name)
        else:
            others.append(f"{name}: {state}")
    if ready:
        return ready, None
    if not others:
        return [], f"{component}: no pod"
    return [], f"{component}: no Ready pod ({'; '.join(others)})"
