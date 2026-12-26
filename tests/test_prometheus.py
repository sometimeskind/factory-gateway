"""The gateway's own reads of Prometheus: which queries it makes, what it makes of the answers,
and the gauge that says whether the last read worked."""

from __future__ import annotations

import asyncio
import re

import httpx
import pytest
from prometheus_client import CollectorRegistry

from factory_gateway.actions import requested
from factory_gateway.prometheus import CHECK, Prometheus, queries_for
from tests.test_grants import sample

GAUGE = "factory_gateway_prometheus_last_read_ok"
FIRING = 'ALERTS{namespace="widgets",alertstate="firing"}'
RESTARTS = 'kube_pod_container_status_restarts_total{namespace="widgets"}'
IN_WIDGETS = {
    "namespace_alerts_firing": f"count({FIRING}) or vector(0)",
    "namespace_container_restarts_last_hour": f"sum(increase({RESTARTS}[1h]))",
}


class Reads:
    def __init__(self, answer: httpx.Response | Exception) -> None:
        self.answer = answer
        self.asked: list[str] = []
        self.registry = CollectorRegistry()
        client = httpx.AsyncClient(
            transport=httpx.MockTransport(self._handle), base_url="http://prometheus.example:9090"
        )
        self.prometheus = Prometheus(client, self.registry)

    async def _handle(self, request: httpx.Request) -> httpx.Response:
        assert (request.method, request.url.path) == ("GET", "/api/v1/query")
        self.asked.append(request.url.params["query"])
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer

    def gauge(self) -> float | None:
        return self.registry.get_sample_value(GAUGE)


@pytest.mark.parametrize("capability", ["rollout-restart", "scale-to-zero"])
@pytest.mark.parametrize(
    ("resource", "wanted", "available"),
    [
        (
            "deployment",
            "kube_deployment_spec_replicas",
            "kube_deployment_status_replicas_available",
        ),
        ("statefulset", "kube_statefulset_replicas", "kube_statefulset_status_replicas_ready"),
    ],
)
def test_a_workload_s_queries_name_the_workload(
    capability: str, resource: str, wanted: str, available: str
) -> None:
    where = f'{{namespace="widgets",{resource}="press"}}'
    assert queries_for(requested(capability, f"widgets/{resource}/press")) == {
        "replicas_wanted": f"max({wanted}{where})",
        "replicas_available": f"max({available}{where})",
        **IN_WIDGETS,
    }


@pytest.mark.parametrize(
    ("capability", "target"),
    [("create-job", "widgets/nightly/nightly-manual-1"), ("suspend-cronjob", "widgets/nightly")],
)
def test_a_cronjob_s_queries_name_the_cronjob(capability: str, target: str) -> None:
    where = '{namespace="widgets",cronjob="nightly"}'
    last = f"max(kube_cronjob_status_last_successful_time{where})"
    assert queries_for(requested(capability, target)) == {
        "cronjob_suspended": f"max(kube_cronjob_spec_suspend{where})",
        "cronjob_jobs_running": f"max(kube_cronjob_status_active{where})",
        "cronjob_seconds_since_last_success": f"time() - {last}",
        **IN_WIDGETS,
    }


@pytest.mark.parametrize("capability", ["annotate", "pause-sync"])
def test_an_application_s_queries_name_the_application(capability: str) -> None:
    known = 'sum(argocd_app_info{name="widgets"})'
    synced = 'sum(argocd_app_info{name="widgets",sync_status="Synced"})'
    healthy = 'sum(argocd_app_info{name="widgets",health_status="Healthy"})'
    autosync = 'sum(argocd_app_info{name="widgets",autosync_enabled="true"})'
    assert queries_for(requested(capability, "argocd/widgets")) == {
        "application_synced": f"{synced} or 0 * {known}",
        "application_healthy": f"{healthy} or 0 * {known}",
        "application_autosync": f"{autosync} or 0 * {known}",
    }


async def test_nothing_is_read_about_a_url() -> None:
    reads = Reads(sample("3"))
    page = requested("web-fetch", "https://example.com/press")
    assert await reads.prometheus.values(page) == {}
    assert reads.asked == []


async def test_each_value_is_the_one_number_its_query_answers_with() -> None:
    reads = Reads(sample("2.0049"))
    restart = requested("rollout-restart", "widgets/daemonset/press")
    assert await reads.prometheus.values(restart) == dict.fromkeys(queries_for(restart), 2.0)
    assert sorted(reads.asked) == sorted(queries_for(restart).values())
    assert reads.gauge() == 1.0


@pytest.mark.parametrize(
    ("answer", "worked"),
    [
        # Prometheus answered, and has no one number for it.
        (sample(), 1.0),
        (sample("1", "2"), 1.0),
        (sample("NaN"), 1.0),
        (sample("+Inf"), 1.0),
        # It did not answer, or not as Prometheus does.
        (httpx.ConnectError("no route"), 0.0),
        (httpx.ReadTimeout("timed out"), 0.0),
        (httpx.Response(503, text="starting"), 0.0),
        (httpx.Response(302, headers={"location": "http://elsewhere.example"}), 0.0),
        (httpx.Response(200, text="<html>"), 0.0),
        (httpx.Response(200, json=[]), 0.0),
        (httpx.Response(200, json={"status": "error", "error": "no"}), 0.0),
        (httpx.Response(200, json={"status": "success", "data": {"resultType": "scalar"}}), 0.0),
        (sample("three"), 0.0),
    ],
)
async def test_a_value_that_can_t_be_read_is_unknown(
    answer: httpx.Response | Exception, worked: float, caplog: pytest.LogCaptureFixture
) -> None:
    reads = Reads(answer)
    restart = requested("rollout-restart", "widgets/deployment/press")
    values = await reads.prometheus.values(restart)
    assert values == dict.fromkeys(queries_for(restart), "unknown")
    assert reads.gauge() == worked
    assert ("Prometheus could not be read" in caplog.text) is (worked == 0.0)


async def test_the_gauge_says_whether_the_last_read_worked() -> None:
    # The name the live check of homelab#4558 looks for.
    assert re.fullmatch(r"factory_gateway_.*prometheus.*(up|ok|success|succeeded|worked)", GAUGE)
    reads = Reads(sample("40"))
    assert reads.gauge() == 0.0
    await reads.prometheus.check()
    assert (reads.gauge(), reads.asked) == (1.0, [CHECK])
    reads.answer = httpx.ConnectError("no route")
    await reads.prometheus.check()
    assert reads.gauge() == 0.0
    reads.answer = sample("40")
    await reads.prometheus.check()
    assert reads.gauge() == 1.0


async def test_the_gateway_reads_at_its_start_and_a_failure_does_not_stop_it() -> None:
    reads = Reads(httpx.ConnectError("no route"))
    watching = asyncio.create_task(reads.prometheus.watch())
    await asyncio.sleep(0.05)
    assert reads.asked == [CHECK]
    assert not watching.done()
    watching.cancel()
    with pytest.raises(asyncio.CancelledError):
        await watching
