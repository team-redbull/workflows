"""check_assisted_service: the AgentServiceConfig and a Ready pod of each Installer component.

The rule (activities/server_lifecycle/assisted_service.py) on plain pod JSON,
and the activity over a faked cluster API: what it reads, where, and that it
reports instead of raising.
"""

from __future__ import annotations

from typing import Any

import pytest
from kubernetes import client as k8s_client

from activities.server_lifecycle import activities, assisted_service, cluster_api
from shared.exceptions import BmhPrerequisiteMissingError
from shared.models.server_lifecycle import AssistedServiceCheckRequest


def _pod(
    name: str,
    *,
    phase: str = "Running",
    ready: bool = True,
    waiting: str | None = None,
    deleting: bool = False,
) -> dict[str, Any]:
    metadata: dict[str, Any] = {"name": name}
    if deleting:
        metadata["deletionTimestamp"] = "2026-12-14T10:00:00Z"
    container: dict[str, Any] = {"name": "c", "state": {"running": {}}}
    if waiting:
        container["state"] = {"waiting": {"reason": waiting}}
    return {
        "metadata": metadata,
        "status": {
            "phase": phase,
            "conditions": [{"type": "Ready", "status": "True" if ready else "False"}],
            "containerStatuses": [container],
        },
    }


class TestPodState:
    def test_running_and_ready_is_ready(self):
        assert assisted_service.pod_state(_pod("a")) == (True, "Running, Ready")

    @pytest.mark.parametrize(
        ("pod", "state"),
        [
            (_pod("a", ready=False), "Running, not Ready"),
            (_pod("a", ready=False, waiting="CrashLoopBackOff"), "Running, CrashLoopBackOff"),
            (_pod("a", phase="Pending", ready=False, waiting="ImagePullBackOff"), "Pending, ImagePullBackOff"),
            (_pod("a", phase="Pending", ready=False), "Pending"),
            (_pod("a", deleting=True), "Running, terminating"),
        ],
    )
    def test_anything_else_is_not_and_says_why(self, pod, state):
        assert assisted_service.pod_state(pod) == (False, state)


class TestComponentVerdict:
    def test_one_ready_pod_is_enough(self):
        ready, problem = assisted_service.component_verdict(
            "assisted-service", [_pod("old", deleting=True), _pod("new")]
        )
        assert (ready, problem) == (["new"], None)

    def test_no_pod_at_all(self):
        assert assisted_service.component_verdict("assisted-service", []) == (
            [],
            "assisted-service: no pod",
        )

    def test_every_pod_not_ready_is_named_with_its_state(self):
        _, problem = assisted_service.component_verdict(
            "assisted-image-service",
            [_pod("assisted-image-service-0", phase="Pending", ready=False, waiting="ImagePullBackOff")],
        )
        assert problem == (
            "assisted-image-service: no Ready pod "
            "(assisted-image-service-0: Pending, ImagePullBackOff)"
        )


class _FakeMce:
    def __init__(self, *, config: bool, pods: dict[str, list[dict[str, Any]]]):
        self.config = config
        self.pods = pods
        self.config_reads: list[dict[str, Any]] = []
        self.pod_lists: list[tuple[str, str]] = []

    async def read_cluster_custom_object(self, **kwargs: Any) -> dict[str, Any] | None:
        self.config_reads.append(kwargs)
        return {"metadata": {"name": "agent"}} if self.config else None

    async def list_pods(self, namespace: str, label_selector: str) -> list[dict[str, Any]]:
        self.pod_lists.append((namespace, label_selector))
        return self.pods.get(label_selector.removeprefix("app="), [])


_REQUEST = AssistedServiceCheckRequest(infra_env="c200-mtl-az1", namespace="inventory")


def _install(monkeypatch: pytest.MonkeyPatch, mce: _FakeMce) -> None:
    monkeypatch.setattr(cluster_api, "read_cluster_custom_object", mce.read_cluster_custom_object)
    monkeypatch.setattr(cluster_api, "list_pods", mce.list_pods)


class TestTheActivity:
    async def test_both_components_ready(self, monkeypatch):
        mce = _FakeMce(
            config=True,
            pods={
                "assisted-service": [_pod("assisted-service-7d9f-abcde")],
                "assisted-image-service": [_pod("assisted-image-service-0")],
            },
        )
        _install(monkeypatch, mce)

        state = await activities.check_assisted_service(_REQUEST)

        assert state.agent_service_config is True
        assert state.not_ready == []
        assert state.ready == [
            "assisted-service: assisted-service-7d9f-abcde",
            "assisted-image-service: assisted-image-service-0",
        ]
        # The one name the infrastructure operator reconciles, cluster-scoped.
        [read] = mce.config_reads
        assert (read["group"], read["version"], read["plural"], read["name"]) == (
            "agent-install.openshift.io", "v1beta1", "agentserviceconfigs", "agent",
        )
        # Its pods by `app` label, in the configured namespace only.
        namespace = activities._settings.assisted_service_namespace
        assert state.pods_namespace == namespace
        assert mce.pod_lists == [
            (namespace, "app=assisted-service"),
            (namespace, "app=assisted-image-service"),
        ]

    async def test_what_is_missing_is_reported_not_raised(self, monkeypatch):
        mce = _FakeMce(
            config=False,
            pods={"assisted-service": [_pod("assisted-service-x", ready=False, waiting="CrashLoopBackOff")]},
        )
        _install(monkeypatch, mce)

        state = await activities.check_assisted_service(_REQUEST)

        assert state.agent_service_config is False
        assert state.not_ready == [
            "assisted-service: no Ready pod (assisted-service-x: Running, CrashLoopBackOff)",
            "assisted-image-service: no pod",
        ]
        assert state.ready == []


class TestTheClusterReads:
    """cluster_api's two new reads: absence is an answer, 403 stays classified."""

    async def test_a_missing_agentserviceconfig_or_crd_reads_as_none(self, monkeypatch):
        monkeypatch.setattr(cluster_api, "_load_kube", lambda: None)

        class _Api:
            def get_cluster_custom_object(self, **_):
                raise k8s_client.ApiException(status=404, reason="Not Found")

        monkeypatch.setattr(k8s_client, "CustomObjectsApi", _Api)

        assert await cluster_api.read_cluster_custom_object(
            group="g", version="v", plural="p", kind="K", name="agent"
        ) is None

    async def test_a_forbidden_pod_list_is_a_classified_prerequisite_gap(self, monkeypatch):
        monkeypatch.setattr(cluster_api, "_load_kube", lambda: None)

        class _Core:
            def list_namespaced_pod(self, **_):
                raise k8s_client.ApiException(status=403, reason="Forbidden")

        monkeypatch.setattr(k8s_client, "CoreV1Api", _Core)

        with pytest.raises(BmhPrerequisiteMissingError, match="not authorized"):
            await cluster_api.list_pods("multicluster-engine", "app=assisted-service")
