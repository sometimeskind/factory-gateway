"""The three API calls, as kubectl makes them. No kubectl binary: the gateway calls the API.

- `rollout restart`: a strategic merge patch that sets the pod template's
  `kubectl.kubernetes.io/restartedAt` annotation to now (kubectl's objectrestarter).
- `create job`: read the CronJob, then create a Job from its `jobTemplate`, owned by the
  CronJob (controller, no blockOwnerDeletion) and annotated
  `cronjob.kubernetes.io/instantiate: manual` (kubectl's `create job --from`).
- `annotate`: a JSON merge patch that sets `argocd.argoproj.io/refresh` on the Application.

Each makes one write and none is retried: a second `create job` would run the work twice.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import httpx

from factory_gateway.actions import Action, Annotate, CreateJob, RolloutRestart

RESTARTED_AT = "kubectl.kubernetes.io/restartedAt"
INSTANTIATE = "cronjob.kubernetes.io/instantiate"
REFRESH = "argocd.argoproj.io/refresh"
STRATEGIC = "application/strategic-merge-patch+json"
MERGE = "application/merge-patch+json"
_PLURAL = {"deployment": "deployments", "statefulset": "statefulsets", "daemonset": "daemonsets"}


class ApiError(Exception):
    """The API answered with an error: the line says what it was."""

    def __init__(self, line: str) -> None:
        super().__init__(line)
        self.line = line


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
            raise ApiError(_error_line(method, response))
        answer = response.json()
        if not isinstance(answer, dict):
            raise ApiError(f"{method} {response.status_code}: the API answered with no object")
        return answer  # pyright: ignore[reportUnknownVariableType]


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
