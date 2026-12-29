"""The metric values an approver run sees, read by the gateway itself (homelab#4558).

The queries are the ones below and no other, chosen by the capability. The only part of a
request in them is its target, once `actions.py` has checked it: Kubernetes names, which hold no
character that means anything in a query. No run supplies a query, and nothing of a query's
answer but one number a query is used.

A read that fails stops nothing: the value is then unknown. A gauge says whether the last read
worked. The gateway also reads once a minute whether or not anything is pending, so that the
gauge is about now.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math

import httpx
from prometheus_client import CollectorRegistry, Gauge

from factory_gateway.actions import (
    Annotate,
    CreateJob,
    DatabaseMetadata,
    PauseSync,
    Requested,
    RolloutRestart,
    ScaleToZero,
    SuspendCronJob,
    WebFetch,
    WebSearch,
)

log = logging.getLogger(__name__)

UNKNOWN = "unknown"
CHECK = "count(up)"
CHECK_SECONDS = 60.0
# By a workload's kind: kube-state-metrics' names for the pods it should have and has.
_REPLICAS = {
    "deployment": ("kube_deployment_spec_replicas", "kube_deployment_status_replicas_available"),
    "statefulset": ("kube_statefulset_replicas", "kube_statefulset_status_replicas_ready"),
    "daemonset": (
        "kube_daemonset_status_desired_number_scheduled",
        "kube_daemonset_status_number_available",
    ),
}


class Prometheus:
    """`client` has Prometheus's address as its base URL, and a short timeout."""

    def __init__(self, client: httpx.AsyncClient, registry: CollectorRegistry) -> None:
        self._client = client
        self._last_read_ok = Gauge(
            "factory_gateway_prometheus_last_read_ok",
            "Whether the gateway's last read of Prometheus worked: 1 or 0.",
            registry=registry,
        )

    async def watch(self) -> None:
        """Read now and once a minute, until cancelled."""
        while True:
            await self.check()
            await asyncio.sleep(CHECK_SECONDS)

    async def check(self) -> None:
        await self._read(CHECK)

    async def values(self, action: Requested) -> dict[str, float | str]:
        """What Prometheus says about the action's target, by name: a number, or `unknown` for
        one that can't be read. Empty for an action that no query is about."""
        queries = queries_for(action)
        found = await asyncio.gather(*(self._read(query) for query in queries.values()))
        return {
            name: UNKNOWN if value is None else value
            for name, value in zip(queries, found, strict=True)
        }

    async def _read(self, query: str) -> float | None:
        """The one number the query answers with; None when there is none, or no answer."""
        try:
            response = await self._client.get("/api/v1/query", params={"query": query})
            response.raise_for_status()
            answer = response.json()
            if answer["status"] != "success" or answer["data"]["resultType"] != "vector":
                raise ValueError("not an instant vector")
            samples = answer["data"]["result"]
            value = float(samples[0]["value"][1]) if len(samples) == 1 else math.nan
        except Exception as error:
            # The kind of failure only.
            log.warning("[GATEWAY] Prometheus could not be read: %s", type(error).__name__)
            self._last_read_ok.set(0)
            return None
        self._last_read_ok.set(1)
        return round(value, 2) if math.isfinite(value) else None


def queries_for(action: Requested) -> dict[str, str]:
    """The fixed queries for this action, by the name the approver sees the value under."""
    match action:
        case RolloutRestart() | ScaleToZero():
            wanted, available = _REPLICAS[action.resource]
            workload = _where(namespace=action.namespace, **{action.resource: action.name})
            return {
                "replicas_wanted": f"max({wanted}{workload})",
                "replicas_available": f"max({available}{workload})",
                **_in_namespace(action.namespace),
            }
        case CreateJob() | SuspendCronJob():
            cronjob = _where(namespace=action.namespace, cronjob=action.cronjob)
            last = f"max(kube_cronjob_status_last_successful_time{cronjob})"
            return {
                "cronjob_suspended": f"max(kube_cronjob_spec_suspend{cronjob})",
                "cronjob_jobs_running": f"max(kube_cronjob_status_active{cronjob})",
                "cronjob_seconds_since_last_success": f"time() - {last}",
                **_in_namespace(action.namespace),
            }
        case Annotate() | PauseSync():
            name = action.application
            return {
                "application_synced": _application_is(name, sync_status="Synced"),
                "application_healthy": _application_is(name, health_status="Healthy"),
                "application_autosync": _application_is(name, autosync_enabled="true"),
            }
        case WebFetch() | WebSearch():
            # Their target is the requester's own text, and no metric is about it.
            return {}
        case DatabaseMetadata():
            # A read, which no metric speaks for or against.
            return {}


def _in_namespace(namespace: str) -> dict[str, str]:
    firing = _where(namespace=namespace, alertstate="firing")
    restarts = f"kube_pod_container_status_restarts_total{_where(namespace=namespace)}"
    return {
        "namespace_alerts_firing": f"count(ALERTS{firing}) or vector(0)",
        "namespace_container_restarts_last_hour": f"sum(increase({restarts}[1h]))",
    }


def _application_is(name: str, **state: str) -> str:
    """1 when the Application is in this state, 0 when it is in another, and nothing when Argo CD
    has no such Application."""
    is_so = _where(name=name, **state)
    return f"sum(argocd_app_info{is_so}) or 0 * sum(argocd_app_info{_where(name=name)})"


def _where(**labels: str) -> str:
    return "{" + ",".join(f"{name}={json.dumps(value)}" for name, value in labels.items()) + "}"
