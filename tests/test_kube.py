from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest

from factory_gateway.actions import (
    Annotate,
    Change,
    CreateJob,
    PauseSync,
    RolloutRestart,
    ScaleToZero,
    SuspendCronJob,
)
from factory_gateway.kube import ApiError, Kube, undo_line

NOW = datetime(2026, 12, 10, 16, 0, 0, tzinfo=UTC)
CRONJOB: dict[str, Any] = {
    "apiVersion": "batch/v1",
    "kind": "CronJob",
    "metadata": {"name": "nightly", "namespace": "widgets", "uid": "1f0c-uid"},
    "spec": {
        "schedule": "0 3 * * *",
        "jobTemplate": {
            "metadata": {"labels": {"app": "nightly"}, "annotations": {"team": "widgets"}},
            "spec": {"template": {"spec": {"containers": [{"name": "run", "image": "x"}]}}},
        },
    },
}

Handler = Callable[[httpx.Request], httpx.Response]


class Api:
    """A fake API server: answers each request with the next response, and keeps them."""

    def __init__(self, *responses: httpx.Response) -> None:
        self.requests: list[httpx.Request] = []
        self._responses = list(responses)
        self.tokens = iter(["token-1", "token-2", "token-3"])

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return self._responses.pop(0)

    def kube(self) -> Kube:
        client = httpx.AsyncClient(
            transport=httpx.MockTransport(self.handle), base_url="https://10.96.0.1:443"
        )
        return Kube(client, lambda: next(self.tokens), now=lambda: NOW)


def body(request: httpx.Request) -> Any:
    return json.loads(request.content)


async def test_a_restart_patches_the_pod_template_s_restartedat() -> None:
    api = Api(httpx.Response(200, json={"kind": "Deployment"}))
    line = await api.kube().execute(
        RolloutRestart(
            verb="rollout restart", namespace="widgets", resource="deployment", name="press"
        )
    )
    assert line == "deployment.apps/press restarted"
    [request] = api.requests
    assert request.method == "PATCH"
    assert request.url.path == "/apis/apps/v1/namespaces/widgets/deployments/press"
    assert request.headers["content-type"] == "application/strategic-merge-patch+json"
    assert request.headers["authorization"] == "Bearer token-1"
    assert body(request) == {
        "spec": {
            "template": {
                "metadata": {
                    "annotations": {"kubectl.kubernetes.io/restartedAt": "2026-12-10T16:00:00Z"}
                }
            }
        }
    }


@pytest.mark.parametrize(
    ("resource", "plural"), [("statefulset", "statefulsets"), ("daemonset", "daemonsets")]
)
async def test_a_restart_names_the_workload_s_resource(resource: str, plural: str) -> None:
    api = Api(httpx.Response(200, json={}))
    await api.kube().execute(
        RolloutRestart(verb="rollout restart", namespace="widgets", resource=resource, name="press")  # pyright: ignore[reportArgumentType]
    )
    assert api.requests[0].url.path == f"/apis/apps/v1/namespaces/widgets/{plural}/press"


async def test_a_job_is_made_from_the_cronjob_s_template_as_kubectl_makes_it() -> None:
    api = Api(httpx.Response(200, json=CRONJOB), httpx.Response(201, json={"kind": "Job"}))
    line = await api.kube().execute(
        CreateJob(verb="create job", namespace="widgets", cronjob="nightly", job="nightly-manual-1")
    )
    assert line == "job.batch/nightly-manual-1 created"
    read, create = api.requests
    assert (read.method, read.url.path) == (
        "GET",
        "/apis/batch/v1/namespaces/widgets/cronjobs/nightly",
    )
    assert (create.method, create.url.path) == ("POST", "/apis/batch/v1/namespaces/widgets/jobs")
    assert create.headers["authorization"] == "Bearer token-2"
    assert body(create) == {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "name": "nightly-manual-1",
            "namespace": "widgets",
            "labels": {"app": "nightly"},
            "annotations": {"team": "widgets", "cronjob.kubernetes.io/instantiate": "manual"},
            "ownerReferences": [
                {
                    "apiVersion": "batch/v1",
                    "kind": "CronJob",
                    "name": "nightly",
                    "uid": "1f0c-uid",
                    "controller": True,
                }
            ],
        },
        "spec": CRONJOB["spec"]["jobTemplate"]["spec"],
    }


async def test_a_template_cannot_take_the_instantiate_annotation_away() -> None:
    cronjob = json.loads(json.dumps(CRONJOB))
    cronjob["spec"]["jobTemplate"]["metadata"]["annotations"][
        "cronjob.kubernetes.io/instantiate"
    ] = "x"
    api = Api(httpx.Response(200, json=cronjob), httpx.Response(201, json={}))
    await api.kube().execute(
        CreateJob(verb="create job", namespace="widgets", cronjob="nightly", job="nightly-manual-1")
    )
    annotations = body(api.requests[1])["metadata"]["annotations"]
    assert annotations["cronjob.kubernetes.io/instantiate"] == "manual"


NOT_A_CRONJOB: list[dict[str, Any]] = [
    CRONJOB | {"kind": "Deployment"},
    CRONJOB | {"metadata": {"name": "nightly"}},
    CRONJOB | {"spec": {"jobTemplate": {}}},
]


@pytest.mark.parametrize("answer", NOT_A_CRONJOB)
async def test_no_job_is_created_from_something_that_is_not_a_cronjob(
    answer: dict[str, Any],
) -> None:
    api = Api(httpx.Response(200, json=answer))
    with pytest.raises(ApiError, match="not a CronJob"):
        await api.kube().execute(
            CreateJob(verb="create job", namespace="widgets", cronjob="nightly", job="n-1")
        )
    assert [r.method for r in api.requests] == ["GET"]


@pytest.mark.parametrize(("hard", "value"), [(False, "normal"), (True, "hard")])
async def test_a_refresh_merge_patches_the_one_annotation(hard: bool, value: str) -> None:
    api = Api(httpx.Response(200, json={}))
    line = await api.kube().execute(
        Annotate(verb="annotate", namespace="argocd", application="widgets", hard=hard)
    )
    assert line == "application.argoproj.io/widgets annotated"
    [request] = api.requests
    assert request.method == "PATCH"
    assert request.url.path == "/apis/argoproj.io/v1alpha1/namespaces/argocd/applications/widgets"
    assert request.headers["content-type"] == "application/merge-patch+json"
    assert body(request) == {"metadata": {"annotations": {"argocd.argoproj.io/refresh": value}}}


# ---- the changes that can be put back; tests/test_changes.py has them end to end ----

SCALE = ScaleToZero(verb="scale to zero", namespace="widgets", resource="statefulset", name="vat")
SUSPEND = SuspendCronJob(verb="suspend cronjob", namespace="widgets", cronjob="nightly")
PAUSE = PauseSync(verb="pause sync", namespace="argocd", application="widgets")
AUTOMATED: dict[str, Any] = {"automated": {}, "retry": {"limit": 2}}


@pytest.mark.parametrize(
    ("change", "kind", "spec", "read", "undo"),
    [
        (SCALE, "Scale", {"replicas": 2}, {"replicas": 2}, "spec.replicas back to 2"),
        # The API leaves out a count of 0.
        (SCALE, "Scale", {}, {"replicas": 0}, "spec.replicas back to 0"),
        (SUSPEND, "CronJob", {"suspend": True}, {"suspend": True}, "spec.suspend back to true"),
        (SUSPEND, "CronJob", {}, {"suspend": False}, "spec.suspend back to false"),
        (
            PAUSE,
            "Application",
            {"syncPolicy": AUTOMATED},
            {"syncPolicy": AUTOMATED},
            "spec.syncPolicy.automated back to {}",
        ),
        (
            PAUSE,
            "Application",
            {"project": "default"},
            {"syncPolicy": None},
            "spec.syncPolicy.automated back to unset, as it was",
        ),
    ],
)
async def test_the_earlier_value_is_read_whole_and_told_in_one_line(
    change: Change, kind: str, spec: dict[str, Any], read: dict[str, Any], undo: str
) -> None:
    api = Api(httpx.Response(200, json={"kind": kind, "spec": spec}))
    assert await api.kube().read(change) == read
    assert [request.method for request in api.requests] == ["GET"]
    assert undo_line(change, read) == undo


@pytest.mark.parametrize(
    ("change", "answer"),
    [
        (SCALE, {"kind": "StatefulSet", "spec": {"replicas": 2}}),
        (SCALE, {"kind": "Scale", "spec": {"replicas": "2"}}),
        (SCALE, {"kind": "Scale", "spec": {"replicas": True}}),
        (SUSPEND, {"kind": "CronJob", "spec": {"suspend": "no"}}),
        (PAUSE, {"kind": "Application", "spec": {"syncPolicy": []}}),
        (PAUSE, {}),
    ],
)
async def test_an_earlier_value_the_gateway_does_not_know_is_an_error(
    change: Change, answer: dict[str, Any]
) -> None:
    api = Api(httpx.Response(200, json=answer))
    with pytest.raises(ApiError, match="the gateway can read") as error:
        await api.kube().read(change)
    assert error.value.refused is False


def test_an_undo_is_one_line_within_the_board_s_bound() -> None:
    odd = {"syncPolicy": {"automated": {"note": "two\nlines\u2028" + "x" * 400}}}
    line = undo_line(PAUSE, odd)
    assert len(line) == 300 and line.endswith("…")
    assert "\n" not in line and "\u2028" not in line


async def test_only_what_was_changed_of_a_sync_policy_is_put_back() -> None:
    paused = {"kind": "Application", "spec": {"syncPolicy": {"retry": {"limit": 5}}}}
    api = Api(httpx.Response(200, json=paused), httpx.Response(200, json={}))
    assert await api.kube().restore(PAUSE, {"syncPolicy": AUTOMATED}) is True
    assert body(api.requests[1]) == {"spec": {"syncPolicy": {"automated": {}}}}


async def test_an_api_error_carries_the_status_message() -> None:
    status = {"kind": "Status", "message": 'deployments.apps "press" not found', "code": 404}
    api = Api(httpx.Response(404, json=status))
    with pytest.raises(ApiError) as error:
        await api.kube().execute(
            RolloutRestart(
                verb="rollout restart", namespace="widgets", resource="deployment", name="press"
            )
        )
    assert error.value.line == 'PATCH 404: deployments.apps "press" not found'


async def test_an_error_with_no_status_object_says_the_reason() -> None:
    api = Api(httpx.Response(503, text="upstream down"))
    with pytest.raises(ApiError, match="PATCH 503: Service Unavailable"):
        await api.kube().execute(
            Annotate(verb="annotate", namespace="argocd", application="widgets")
        )


async def test_a_failed_cronjob_read_creates_nothing() -> None:
    api = Api(httpx.Response(403, json={"kind": "Status", "message": "forbidden"}))
    with pytest.raises(ApiError, match="GET 403: forbidden"):
        await api.kube().execute(
            CreateJob(verb="create job", namespace="widgets", cronjob="nightly", job="n-1")
        )
    assert len(api.requests) == 1
