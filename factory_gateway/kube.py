"""The API calls, as kubectl makes them. No kubectl binary: the gateway calls the API.

- `rollout restart`: a strategic merge patch that sets the pod template's
  `kubectl.kubernetes.io/restartedAt` annotation to now (kubectl's objectrestarter).
- `create job`: read the CronJob, then create a Job from its `jobTemplate`, owned by the
  CronJob (controller, no blockOwnerDeletion) and annotated
  `cronjob.kubernetes.io/instantiate: manual` (kubectl's `create job --from`).
- `annotate`: a JSON merge patch that sets `argocd.argoproj.io/refresh` on the Application.

Each makes one write and none is retried: a second `create job` would run the work twice.

Three more replace one value of a spec, for a run only, and can put it back (homelab#4545).
Each is a JSON merge patch of that value alone:

- `scale to zero`: `spec.replicas` of a Deployment's or StatefulSet's scale subresource, the
  one place where gateway-guard admits a change of it.
- `suspend cronjob`: a CronJob's `spec.suspend`.
- `pause sync`: an Application's `spec.syncPolicy.automated`, taken off.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import httpx

from factory_gateway.actions import (
    Action,
    Annotate,
    Change,
    CreateJob,
    PauseSync,
    RolloutRestart,
    ScaleToZero,
    SuspendCronJob,
)

RESTARTED_AT = "kubectl.kubernetes.io/restartedAt"
INSTANTIATE = "cronjob.kubernetes.io/instantiate"
REFRESH = "argocd.argoproj.io/refresh"
STRATEGIC = "application/strategic-merge-patch+json"
MERGE = "application/merge-patch+json"
_PLURAL = {"deployment": "deployments", "statefulset": "statefulsets", "daemonset": "daemonsets"}
# The board's limit on record_grant's undo (factory-board, GrantUndo).
MAX_UNDO = 300


class ApiError(Exception):
    """The API answered with an error: the line says what it was. `status` is its HTTP status,
    or None for an answer that is no error but can't be used."""

    def __init__(self, line: str, status: int | None = None) -> None:
        super().__init__(line)
        self.line = line
        self.status = status

    @property
    def refused(self) -> bool:
        """The API turned the call down, so it took no effect. After any other error it may
        have."""
        return self.status is not None and 400 <= self.status < 500


class Kube:
    """The API, as the gateway's ServiceAccount. The token is read for every call: the
    kubelet rotates the projected token in place."""

    def __init__(
        self,
        client: httpx.AsyncClient,
        token: Callable[[], str],
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._client = client
        self._token = token
        self._now = now

    async def execute(self, action: Action) -> str:
        """Make the action's call; the line it answers with is kubectl's."""
        match action:
            case RolloutRestart():
                return await self._restart(action)
            case CreateJob():
                return await self._create_job(action)
            case Annotate():
                return await self._annotate(action)

    async def _restart(self, action: RolloutRestart) -> str:
        stamp = self._now().astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        body = {"spec": {"template": {"metadata": {"annotations": {RESTARTED_AT: stamp}}}}}
        path = (
            f"/apis/apps/v1/namespaces/{action.namespace}/{_PLURAL[action.resource]}/{action.name}"
        )
        await self._call("PATCH", path, body, STRATEGIC)
        return f"{action.resource}.apps/{action.name} restarted"

    async def _create_job(self, action: CreateJob) -> str:
        base = f"/apis/batch/v1/namespaces/{action.namespace}"
        cronjob = await self._call("GET", f"{base}/cronjobs/{action.cronjob}")
        await self._call("POST", f"{base}/jobs", job_from(cronjob, action))
        return f"job.batch/{action.job} created"

    async def _annotate(self, action: Annotate) -> str:
        body = {"metadata": {"annotations": {REFRESH: "hard" if action.hard else "normal"}}}
        path = (
            f"/apis/argoproj.io/v1alpha1/namespaces/{action.namespace}/"
            f"applications/{action.application}"
        )
        await self._call("PATCH", path, body, MERGE)
        return f"application.argoproj.io/{action.application} annotated"

    async def read(self, change: Change) -> dict[str, Any]:
        """The part of the spec that the change is about, whole, as it is now."""
        path, kind = _object_of(change)
        answer = await self._call("GET", path)
        spec = _object(answer.get("spec"))
        found: dict[str, Any]
        match change:
            case ScaleToZero():
                # A Scale leaves its count out when it is 0.
                found = {"replicas": spec.get("replicas", 0)}
                known = type(found["replicas"]) is int
            case SuspendCronJob():
                found = {"suspend": spec.get("suspend", False)}
                known = isinstance(found["suspend"], bool)
            case PauseSync():
                found = {"syncPolicy": spec.get("syncPolicy")}
                known = found["syncPolicy"] is None or isinstance(found["syncPolicy"], dict)
        if answer.get("kind") != kind or not known:
            raise ApiError(f"GET: the API answered with no {kind} the gateway can read")
        return found

    async def change(self, change: Change) -> str:
        """Make the change; the line it answers with is kubectl's."""
        path, _ = _object_of(change)
        match change:
            case ScaleToZero():
                spec, line = {"replicas": 0}, f"{change.resource}.apps/{change.name} scaled"
            case SuspendCronJob():
                spec, line = {"suspend": True}, f"cronjob.batch/{change.cronjob} patched"
            case PauseSync():
                spec = {"syncPolicy": {"automated": None}}
                line = f"application.argoproj.io/{change.application} patched"
        await self._call("PATCH", path, {"spec": spec}, MERGE)
        return line

    async def restore(self, change: Change, before: dict[str, Any]) -> bool:
        """Put back what `read` answered before the change, and nothing else. False when there
        is nothing to put back: it was so before, the object is gone, or something else has
        replaced the gateway's value since, which then stays."""
        try:
            now = await self.read(change)
        except ApiError as error:
            if error.status == 404:
                return False
            raise
        if _stands(change, before) or not _stands(change, now):
            return False
        spec = before
        if isinstance(change, PauseSync):
            # The rest of the policy was never changed.
            spec = {"syncPolicy": {"automated": before["syncPolicy"]["automated"]}}
        path, _ = _object_of(change)
        await self._call("PATCH", path, {"spec": spec}, MERGE)
        return True

    async def _call(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        content_type: str = "application/json",
    ) -> dict[str, Any]:
        headers = {"Authorization": f"Bearer {self._token()}", "Accept": "application/json"}
        if body is not None:
            headers["Content-Type"] = content_type
        response = await self._client.request(method, path, json=body, headers=headers)
        if response.is_error:
            raise ApiError(_error_line(method, response), response.status_code)
        answer = response.json()
        if not isinstance(answer, dict):
            raise ApiError(f"{method} {response.status_code}: the API answered with no object")
        return answer  # pyright: ignore[reportUnknownVariableType]


def undo_line(change: Change, before: dict[str, Any]) -> str:
    """What undoing the change puts back, in one line that the board takes."""
    match change:
        case ScaleToZero():
            line = f"spec.replicas back to {before['replicas']}"
        case SuspendCronJob():
            line = f"spec.suspend back to {json.dumps(before['suspend'])}"
        case PauseSync():
            automated = _object(before["syncPolicy"]).get("automated")
            shown = "unset, as it was" if automated is None else json.dumps(automated)
            line = f"spec.syncPolicy.automated back to {shown}"
    return line if len(line) <= MAX_UNDO else line[: MAX_UNDO - 1] + "…"


def _object_of(change: Change) -> tuple[str, str]:
    """The path of what the change is made on, and the kind the API answers there."""
    match change:
        case ScaleToZero():
            workloads = f"/apis/apps/v1/namespaces/{change.namespace}/{_PLURAL[change.resource]}"
            return f"{workloads}/{change.name}/scale", "Scale"
        case SuspendCronJob():
            base = f"/apis/batch/v1/namespaces/{change.namespace}"
            return f"{base}/cronjobs/{change.cronjob}", "CronJob"
        case PauseSync():
            base = f"/apis/argoproj.io/v1alpha1/namespaces/{change.namespace}"
            return f"{base}/applications/{change.application}", "Application"


def _stands(change: Change, spec: dict[str, Any]) -> bool:
    """Whether this part of a spec, as `read` answers it, is what the change makes of it."""
    match change:
        case ScaleToZero():
            return spec["replicas"] == 0
        case SuspendCronJob():
            return spec["suspend"] is True
        case PauseSync():
            return _object(spec["syncPolicy"]).get("automated") is None


def job_from(cronjob: dict[str, Any], action: CreateJob) -> dict[str, Any]:
    """The Job `kubectl create job --from=cronjob/<name>` makes."""
    metadata = _object(cronjob.get("metadata"))
    template = _object(_object(cronjob.get("spec")).get("jobTemplate"))
    template_metadata = _object(template.get("metadata"))
    uid = metadata.get("uid")
    if cronjob.get("kind") != "CronJob" or not isinstance(uid, str) or "spec" not in template:
        raise ApiError(f"cronjob/{action.cronjob} is not a CronJob with a job template")
    # kubectl lets the template's annotations override `instantiate`; here it is set last,
    # since gateway-guard admits a Job of the gateway's only with it.
    annotations = {**_object(template_metadata.get("annotations")), INSTANTIATE: "manual"}
    job: dict[str, Any] = {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "name": action.job,
            "namespace": action.namespace,
            "annotations": annotations,
            "ownerReferences": [
                {
                    "apiVersion": "batch/v1",
                    "kind": "CronJob",
                    "name": action.cronjob,
                    "uid": uid,
                    "controller": True,
                }
            ],
        },
        "spec": template["spec"],
    }
    if template_metadata.get("labels"):
        job["metadata"]["labels"] = template_metadata["labels"]
    return job


def _object(value: Any) -> dict[str, Any]:
    """A JSON object from the API, or an empty one for anything else."""
    return value if isinstance(value, dict) else {}  # pyright: ignore[reportUnknownVariableType]


def _error_line(method: str, response: httpx.Response) -> str:
    """The API's own message (a Status object's), as kubectl shows it."""
    message = ""
    try:
        status = response.json()
    except ValueError:
        status = None
    message = str(_object(status).get("message") or "")
    if not message:
        message = response.reason_phrase or "no message"
    return f"{method} {response.status_code}: {message}"
