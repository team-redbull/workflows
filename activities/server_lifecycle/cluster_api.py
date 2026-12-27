"""The target cluster's Kubernetes API — every call this limb makes to it.

Split out of activities.py for the reason values_repo.py is: it owns ONE
technology end to end, takes plain parameters, and holds no settings and no
Temporal — the @activity.defn wrappers in activities.py own both. So this module
is the only place that imports the kubernetes client, and the only place that has
to know it is SYNCHRONOUS: every public function here is async and runs the
blocking SDK in `asyncio.to_thread`, because calling it on the event loop
directly would stall every other activity on this worker's queue.

Two rules shape the rest of it.

IDEMPOTENCY. A create treats ALREADY EXISTS as success, which is what makes a
re-run converge instead of failing. It is not an upsert: the existing object is
left exactly as it is, so a BMC credential or a bond an operator corrected by
hand survives. `differences` is what keeps that from becoming a lie — reporting
success for an object that names a different BMC, boot MAC, InfraEnv or VLAN
would describe an installation that is not the one on the cluster.

CLASSIFICATION. Anything left as BmhResourceError retries every minute forever
with the run sitting RUNNING rather than FAILED, so every status a retry cannot
fix is named in `_classify` rather than defaulted.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from typing import Any

from kubernetes import client as k8s_client
from kubernetes import config as k8s_config

from shared.exceptions import (
    BmhConflictError,
    BmhPrerequisiteMissingError,
    BmhRequestInvalidError,
    BmhResourceError,
)
from shared.models.server_lifecycle import CreatedResource

_NOT_FOUND = 404
_FORBIDDEN = 403
_ALREADY_EXISTS = 409
_CONFLICT = 409  # also how a delete's failed UID precondition answers
_INVALID = (400, 422)

# Which fields of an object already on the cluster disagree with the one we
# would have created. Pure: the builders in bmh_resources.py supply it.
Differences = Callable[[dict[str, Any], dict[str, Any]], list[str]]

_MAX_BODY_CHARS = 500

# (connect, read) seconds on EVERY call: the SDK's own default is no timeout at
# all, and a hung read would hold its activity — a heartbeating watch included
# — until Temporal reaps it. Generous, since every call here is one object or
# one list; a hung one raises urllib3's timeout error, which the activity's
# retry treats like a connection failure.
_REQUEST_TIMEOUT = (10, 60)


def _load_kube() -> None:
    """Load in-cluster config, falling back to a kubeconfig for local runs.

    Called at the start of every operation rather than once at import: the
    kubernetes client's global configuration is process-wide and idempotent to
    set, and doing it here means no operation can depend on another having run
    first.
    """
    try:
        k8s_config.load_incluster_config()
    except Exception:  # noqa: BLE001 — any failure here means "not in a pod"
        k8s_config.load_kube_config()


def _detail(exc: k8s_client.ApiException) -> str:
    """The API server's own message, not just the HTTP status phrase.

    `exc.reason` is "Unprocessable Entity" and says nothing. The sentence an
    operator acts on is in the Status body — a rejected resource name comes back
    as "a lowercase RFC 1123 subdomain must consist of lower case alphanumeric
    characters...", which is the entire diagnosis. That was found the hard way:
    a live 422 on a Secret named after an uppercase vendor serial was unreadable
    from `reason` alone.

    Safe to put in an error message, and that matters because activity errors
    are recorded verbatim in Temporal history: a Status body describes the
    REQUEST's faults (message, reason, details), never the request body, so a
    rejected Secret cannot leak its credentials through here.
    """
    body = getattr(exc, "body", None)
    if not body:
        return str(exc.reason)
    try:
        status = json.loads(body)
    except (TypeError, ValueError):
        return str(body)[:_MAX_BODY_CHARS]
    if isinstance(status, dict) and status.get("message"):
        return str(status["message"])
    return str(exc.reason)


def _classify(
    exc: k8s_client.ApiException, verb: str, kind: str, name: str
) -> Exception:
    """One ApiException as a classified domain error.

    401 is deliberately NOT named permanent: a projected ServiceAccount token is
    rotated under the pod, so a rejected one is the transient case and retrying
    is the correct response. 403 is the opposite — RBAC is a deployment gap.
    """
    detail = _detail(exc)
    if exc.status == _NOT_FOUND:
        # Either the resource TYPE or the NAMESPACE is absent, and a namespaced
        # request cannot tell them apart. Both are deployment gaps.
        return BmhPrerequisiteMissingError(
            f"Cannot {verb} {kind} {name}: the target cluster has no such "
            f"resource type, or no namespace for it — Metal3 / the Assisted "
            f"Installer is not installed, or the InfraEnv namespace is missing "
            f"({detail})"
        )
    if exc.status == _FORBIDDEN:
        return BmhPrerequisiteMissingError(
            f"Cannot {verb} {kind} {name}: this worker's ServiceAccount is not "
            f"authorized for it ({detail}). RBAC is a deployment gap, not a "
            "transient failure"
        )
    if exc.status in _INVALID:
        return BmhRequestInvalidError(
            f"The API server rejected {kind} {name} as invalid "
            f"({exc.status}): {detail}. The body is identical on every attempt, "
            "so this cannot clear"
        )
    return BmhResourceError(
        f"Failed to {verb} {kind} {name}: {exc.status} {detail}"
    )


def _create_if_absent(
    create: Callable[[], None],
    kind: str,
    name: str,
    on_exists: Callable[[], list[str]] | None = None,
) -> CreatedResource:
    """Run one create, treating ALREADY EXISTS as success once it MATCHES.

    `on_exists` reads the existing object back and returns the fields that
    disagree with the one we would have created. `None` means an existing object
    is accepted unconditionally — the Secret's case on purpose: the only way to
    compare one is to read a credential back out of the cluster, and the design
    never rotates a credential an operator may have corrected, so there is
    nothing a comparison could act on.
    """
    _load_kube()
    try:
        create()
    except k8s_client.ApiException as exc:
        if exc.status != _ALREADY_EXISTS:
            raise _classify(exc, "create", kind, name) from exc
        if on_exists is None:
            return CreatedResource(kind=kind, name=name, changed=False)
        try:
            mismatches = on_exists()
        except k8s_client.ApiException as read_exc:
            # It answered 409 and then would not be read — most likely deleted
            # in between, or a read this ServiceAccount is not allowed.
            # Classified rather than left as a raw ApiException, which would
            # carry the client's whole response body into Temporal history and
            # retry forever as an unrecognised error type.
            raise _classify(read_exc, "read back", kind, name) from read_exc
        if mismatches:
            raise BmhConflictError(
                f"{kind} {name} already exists and does not match this request: "
                + "; ".join(mismatches)
                + ". Nothing was overwritten — reconcile the existing resource "
                "or install a different server"
            ) from exc
        return CreatedResource(kind=kind, name=name, changed=False)
    return CreatedResource(kind=kind, name=name, changed=True)


async def create_secret_if_absent(
    namespace: str, body: dict[str, Any]
) -> CreatedResource:
    """Create one Secret, accepting an existing one of the same name."""
    name = body["metadata"]["name"]

    def _create() -> None:
        k8s_client.CoreV1Api().create_namespaced_secret(
            namespace=namespace, body=body, _request_timeout=_REQUEST_TIMEOUT
        )

    return await asyncio.to_thread(_create_if_absent, _create, "Secret", name)


async def create_custom_object_if_absent(
    *,
    group: str,
    version: str,
    plural: str,
    kind: str,
    namespace: str,
    body: dict[str, Any],
    differences: Differences,
) -> CreatedResource:
    """Create one namespaced custom resource, converging on an existing match."""
    name = body["metadata"]["name"]

    def _create() -> None:
        k8s_client.CustomObjectsApi().create_namespaced_custom_object(
            group=group, version=version, namespace=namespace, plural=plural, body=body,
            _request_timeout=_REQUEST_TIMEOUT,
        )

    def _on_exists() -> list[str]:
        existing = k8s_client.CustomObjectsApi().get_namespaced_custom_object(
            group=group, version=version, namespace=namespace, plural=plural, name=name,
            _request_timeout=_REQUEST_TIMEOUT,
        )
        return differences(body, existing)

    return await asyncio.to_thread(
        _create_if_absent, _create, kind, name, _on_exists
    )


async def read_custom_object(
    *,
    group: str,
    version: str,
    plural: str,
    kind: str,
    namespace: str,
    name: str,
) -> dict[str, Any] | None:
    """One namespaced custom resource, or None when it does not exist.

    A 404 is NOT an error here: it is the normal answer both while Ironic has
    not picked a host up yet and when probing whether a candidate is already
    installed. Every other status is classified — notably 403, so a missing
    `get` verb in this worker's RBAC fails the run instead of being retried
    forever as a transient read failure.
    """

    def _read() -> dict[str, Any] | None:
        _load_kube()
        try:
            return k8s_client.CustomObjectsApi().get_namespaced_custom_object(
                group=group,
                version=version,
                namespace=namespace,
                plural=plural,
                name=name,
                _request_timeout=_REQUEST_TIMEOUT,
            )
        except k8s_client.ApiException as exc:
            if exc.status == _NOT_FOUND:
                return None
            raise _classify(exc, "read", kind, name) from exc

    return await asyncio.to_thread(_read)


async def list_custom_objects(
    *,
    group: str,
    version: str,
    plural: str,
    kind: str,
    namespace: str,
    label_selector: str | None = None,
) -> list[dict[str, Any]]:
    """Every namespaced custom resource of one kind (with `label_selector`, those it matches), or [] when none.

    A 404 is an EMPTY LIST, not an error, for one specific reason: the Agent CRD
    is installed by the Assisted Installer, and a namespace that has never had
    an Agent in it answers the same way as one whose CRD is missing. Treating
    that as a failure would turn "no host has booted yet" — the normal answer
    for most of an hour-long wait — into a retrying activity.
    """

    def _list() -> list[dict[str, Any]]:
        _load_kube()
        try:
            response = k8s_client.CustomObjectsApi().list_namespaced_custom_object(
                group=group, version=version, namespace=namespace, plural=plural,
                _request_timeout=_REQUEST_TIMEOUT,
                **({"label_selector": label_selector} if label_selector else {}),
            )
        except k8s_client.ApiException as exc:
            if exc.status == _NOT_FOUND:
                return []
            raise _classify(exc, "list", kind, namespace) from exc
        items = response.get("items") if isinstance(response, dict) else None
        return list(items or [])

    return await asyncio.to_thread(_list)


async def annotate_custom_object(
    *,
    group: str,
    version: str,
    plural: str,
    kind: str,
    namespace: str,
    name: str,
    annotations: dict[str, str],
) -> bool:
    """Merge-patch annotations onto one custom resource; False when it is gone.

    A 404 is success-shaped: the caller is annotating a host it is about to
    delete, so one that has already gone needs nothing done to it.
    """

    def _patch() -> bool:
        _load_kube()
        try:
            k8s_client.CustomObjectsApi().patch_namespaced_custom_object(
                group=group,
                version=version,
                namespace=namespace,
                plural=plural,
                name=name,
                body={"metadata": {"annotations": annotations}},
                _request_timeout=_REQUEST_TIMEOUT,
            )
        except k8s_client.ApiException as exc:
            if exc.status == _NOT_FOUND:
                return False
            raise _classify(exc, "annotate", kind, name) from exc
        return True

    return await asyncio.to_thread(_patch)


async def patch_custom_object(
    *,
    group: str,
    version: str,
    plural: str,
    kind: str,
    namespace: str,
    name: str,
    body: dict[str, Any],
) -> bool:
    """Merge-patch one custom resource. False when it does not exist.

    Idempotent by nature — a merge patch of a value already set changes
    nothing — so a Temporal retry is harmless.
    """

    def _patch() -> bool:
        _load_kube()
        try:
            k8s_client.CustomObjectsApi().patch_namespaced_custom_object(
                group=group,
                version=version,
                namespace=namespace,
                plural=plural,
                name=name,
                body=body,
                _request_timeout=_REQUEST_TIMEOUT,
            )
        except k8s_client.ApiException as exc:
            if exc.status == _NOT_FOUND:
                return False
            raise _classify(exc, "patch", kind, name) from exc
        return True

    return await asyncio.to_thread(_patch)


async def delete_custom_object(
    *,
    group: str,
    version: str,
    plural: str,
    kind: str,
    namespace: str,
    name: str,
) -> bool:
    """Delete one custom resource. False when it was already absent.

    Returning rather than raising on 404 is the delete half of this module's
    idempotency rule: "already gone" is the outcome the caller wanted. Note what
    a successful return does NOT mean — the object may still exist with a
    `deletionTimestamp` and a finalizer held by a controller. Confirming it is
    really gone is the caller's job.
    """

    def _delete() -> bool:
        _load_kube()
        try:
            k8s_client.CustomObjectsApi().delete_namespaced_custom_object(
                group=group, version=version, namespace=namespace, plural=plural, name=name,
                _request_timeout=_REQUEST_TIMEOUT,
            )
        except k8s_client.ApiException as exc:
            if exc.status == _NOT_FOUND:
                return False
            raise _classify(exc, "delete", kind, name) from exc
        return True

    return await asyncio.to_thread(_delete)


async def delete_custom_object_exactly(
    *,
    group: str,
    version: str,
    plural: str,
    kind: str,
    namespace: str,
    name: str,
    uid: str,
    resource_version: str,
) -> bool:
    """Delete ONE version of one custom resource: the object read, not whatever has the name now.

    Preconditions on both the UID and the resourceVersion, so a delete that
    follows a comparison removes exactly what was compared — an object edited
    or recreated in between answers 409, which is raised as the TRANSIENT
    BmhResourceError: the activity's retry reads it again and decides again.
    False when it is already gone.
    """

    def _delete() -> bool:
        _load_kube()
        options = k8s_client.V1DeleteOptions(
            preconditions=k8s_client.V1Preconditions(uid=uid, resource_version=resource_version)
        )
        try:
            k8s_client.CustomObjectsApi().delete_namespaced_custom_object(
                group=group, version=version, namespace=namespace, plural=plural, name=name,
                body=options,
                _request_timeout=_REQUEST_TIMEOUT,
            )
        except k8s_client.ApiException as exc:
            if exc.status == _NOT_FOUND:
                return False
            if exc.status == _CONFLICT:
                raise BmhResourceError(
                    f"{kind} {namespace}/{name} changed between its read and its delete "
                    f"({_detail(exc)}); it is read and compared again"
                ) from None
            raise _classify(exc, "delete", kind, name) from exc
        return True

    return await asyncio.to_thread(_delete)


async def clear_custom_object_finalizers(
    *,
    group: str,
    version: str,
    plural: str,
    kind: str,
    namespace: str,
    name: str,
    finalizers: frozenset[str],
) -> bool:
    """Drop only the NAMED finalizers from one resource. False when it is gone.

    The LAST RESORT of a teardown, and narrow on purpose: it removes the
    finalizers it was given and leaves every other one in place, so a controller
    that still has legitimate cleanup to do is not robbed of it. Clearing the
    whole list — the obvious shortcut — would orphan whatever those other
    controllers own.

    Read-modify-write rather than a blind patch, because the set on the object
    is what decides whether anything needs doing at all: a host whose finalizer
    has just cleared on its own must not be patched back into existence.
    """

    def _clear() -> bool:
        _load_kube()
        api = k8s_client.CustomObjectsApi()
        try:
            existing = api.get_namespaced_custom_object(
                group=group, version=version, namespace=namespace, plural=plural, name=name,
                _request_timeout=_REQUEST_TIMEOUT,
            )
        except k8s_client.ApiException as exc:
            if exc.status == _NOT_FOUND:
                return False
            raise _classify(exc, "read finalizers of", kind, name) from exc

        current = list((existing.get("metadata") or {}).get("finalizers") or [])
        remaining = [f for f in current if f not in finalizers]
        if remaining == current:
            return False

        try:
            api.patch_namespaced_custom_object(
                group=group,
                version=version,
                namespace=namespace,
                plural=plural,
                name=name,
                body={"metadata": {"finalizers": remaining}},
                _request_timeout=_REQUEST_TIMEOUT,
            )
        except k8s_client.ApiException as exc:
            if exc.status == _NOT_FOUND:
                return False
            raise _classify(exc, "clear finalizers of", kind, name) from exc
        return True

    return await asyncio.to_thread(_clear)


async def secret_exists(namespace: str, name: str) -> bool:
    """Whether one Secret is still on the cluster."""

    def _read() -> bool:
        _load_kube()
        try:
            k8s_client.CoreV1Api().read_namespaced_secret(
                name=name, namespace=namespace, _request_timeout=_REQUEST_TIMEOUT
            )
        except k8s_client.ApiException as exc:
            if exc.status == _NOT_FOUND:
                return False
            raise _classify(exc, "read", "Secret", name) from exc
        return True

    return await asyncio.to_thread(_read)


async def delete_secret_if_present(namespace: str, name: str) -> bool:
    """Delete one Secret. False when it was already absent.

    Normally a no-op on teardown: the Secret has an ownerReference to the
    BareMetalHost, so the garbage collector removes it once the host is really
    gone. Kept anyway, because the alternative when that does not happen is a
    BMC credential left on the cluster after every rollback.
    """

    def _delete() -> bool:
        _load_kube()
        try:
            k8s_client.CoreV1Api().delete_namespaced_secret(
                name=name, namespace=namespace, _request_timeout=_REQUEST_TIMEOUT
            )
        except k8s_client.ApiException as exc:
            if exc.status == _NOT_FOUND:
                return False
            raise _classify(exc, "delete", "Secret", name) from exc
        return True

    return await asyncio.to_thread(_delete)


async def list_cluster_custom_objects(
    *,
    group: str,
    version: str,
    plural: str,
    kind: str,
) -> list[dict[str, Any]]:
    """Every custom resource of one kind across ALL namespaces, or [] when there are none.

    uninstall-server-from-hc's reads of AgentMachines and HostedClusters: they live in
    hosted control-plane namespaces the request does not name, so they are
    found by listing. A 404 is an empty list for the reason
    list_custom_objects gives — an MCE without HyperShift has no such type,
    and that means no hosted cluster, not a failure. 403 stays classified:
    a missing `list` in the worker's ClusterRole fails the run.
    """

    def _list() -> list[dict[str, Any]]:
        _load_kube()
        try:
            response = k8s_client.CustomObjectsApi().list_cluster_custom_object(
                group=group, version=version, plural=plural,
                _request_timeout=_REQUEST_TIMEOUT,
            )
        except k8s_client.ApiException as exc:
            if exc.status == _NOT_FOUND:
                return []
            raise _classify(exc, "list", kind, "in any namespace") from exc
        items = response.get("items") if isinstance(response, dict) else None
        return list(items or [])

    return await asyncio.to_thread(_list)


async def read_cluster_custom_object(
    *, group: str, version: str, plural: str, kind: str, name: str
) -> dict[str, Any] | None:
    """One CLUSTER-scoped custom resource, or None when it — or its type — does not exist.

    The AgentServiceConfig check: a 404 is the answer "not there" whether the
    object or the whole CRD (the Assisted Installer never installed) is missing,
    and both mean the same to the caller. 403 stays classified.
    """

    def _read() -> dict[str, Any] | None:
        _load_kube()
        try:
            return k8s_client.CustomObjectsApi().get_cluster_custom_object(
                group=group, version=version, plural=plural, name=name,
                _request_timeout=_REQUEST_TIMEOUT,
            )
        except k8s_client.ApiException as exc:
            if exc.status == _NOT_FOUND:
                return None
            raise _classify(exc, "read", kind, name) from None

    return await asyncio.to_thread(_read)


async def list_pods(namespace: str, label_selector: str) -> list[dict[str, Any]]:
    """The Pods of one namespace matching `label_selector`, as plain JSON dicts.

    A namespace that does not exist lists nothing (the API answers 200 with no
    items), which the caller reads as "no pod". 403 stays classified.
    """

    def _list() -> list[dict[str, Any]]:
        _load_kube()
        try:
            response = k8s_client.CoreV1Api().list_namespaced_pod(
                namespace=namespace, label_selector=label_selector,
                _request_timeout=_REQUEST_TIMEOUT,
            )
        except k8s_client.ApiException as exc:
            if exc.status == _NOT_FOUND:
                return []
            raise _classify(exc, "list", "Pod", f"{namespace} ({label_selector})") from None
        sanitized = k8s_client.ApiClient().sanitize_for_serialization(response)
        return list(sanitized.get("items") or []) if isinstance(sanitized, dict) else []

    return await asyncio.to_thread(_list)


async def read_secret_data(namespace: str, name: str) -> dict[str, str] | None:
    """One Secret's `data` (base64 values, as the API returns them), or None when absent.

    The caller owns what it decodes. Nothing here logs or raises with the
    contents: an error names the Secret, never a value in it.
    """

    def _read() -> dict[str, str] | None:
        _load_kube()
        try:
            secret = k8s_client.CoreV1Api().read_namespaced_secret(
                name=name, namespace=namespace, _request_timeout=_REQUEST_TIMEOUT
            )
        except k8s_client.ApiException as exc:
            if exc.status == _NOT_FOUND:
                return None
            raise _classify(exc, "read", "Secret", f"{namespace}/{name}") from None
        return dict(secret.data or {})

    return await asyncio.to_thread(_read)


async def read_config_map_data(namespace: str, name: str) -> dict[str, str] | None:
    """One ConfigMap's `data`, or None when it does not exist.

    The cluster-upgrade limb's read of `hypershift/supported-versions` (it reuses
    this module for the MCE's own API, as it reuses hosted_cluster_api.py).
    """

    def _read() -> dict[str, str] | None:
        _load_kube()
        try:
            config_map = k8s_client.CoreV1Api().read_namespaced_config_map(
                name=name, namespace=namespace, _request_timeout=_REQUEST_TIMEOUT
            )
        except k8s_client.ApiException as exc:
            if exc.status == _NOT_FOUND:
                return None
            raise _classify(exc, "read", "ConfigMap", f"{namespace}/{name}") from None
        return dict(config_map.data or {})

    return await asyncio.to_thread(_read)


async def delete_pod(namespace: str, name: str, uid: str | None) -> str:
    """Delete one Pod on the MCE: "deleted", "gone" (absent already) or "replaced" (its UID is not `uid`).

    The cluster-upgrade limb's tier-2 `delete_hcp_pod` (DESIGN §8.3), which its
    catalog has already checked.
    """

    def _delete() -> str:
        _load_kube()
        body = k8s_client.V1DeleteOptions(preconditions=k8s_client.V1Preconditions(uid=uid)) if uid else None
        try:
            k8s_client.CoreV1Api().delete_namespaced_pod(
                name=name, namespace=namespace, body=body, _request_timeout=_REQUEST_TIMEOUT
            )
        except k8s_client.ApiException as exc:
            if exc.status == _NOT_FOUND:
                return "gone"
            if exc.status == _CONFLICT and uid:
                return "replaced"
            raise _classify(exc, "delete", "Pod", f"{namespace}/{name}") from None
        return "deleted"

    return await asyncio.to_thread(_delete)

