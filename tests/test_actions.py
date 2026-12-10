from __future__ import annotations

from typing import Any

import pytest

from factory_gateway.actions import (
    PROTECTED_NAMESPACES,
    Annotate,
    CreateJob,
    Refused,
    RolloutRestart,
    parse,
)

RESTART: dict[str, Any] = {
    "verb": "rollout restart",
    "namespace": "widgets",
    "resource": "deployment",
    "name": "press",
}
CREATE_JOB: dict[str, Any] = {
    "verb": "create job",
    "namespace": "widgets",
    "cronjob": "nightly",
    "job": "nightly-manual-1",
}
ANNOTATE: dict[str, Any] = {
    "verb": "annotate",
    "namespace": "argocd",
    "application": "widgets",
    "hard": False,
}


def item(action: Any, **overrides: Any) -> dict[str, Any]:
    """A kubectl item's fields as the board holds them, with the keys parse() ignores."""
    fields: dict[str, Any] = {
        "kind": "kubectl",
        "action": action,
        "break_glass": False,
        "break_glass_reason": None,
        "summary": "Restart the press after the config change.",
        "ticket": {"repo": "sometimeskind/homelab", "number": 101},
    }
    return fields | overrides


def test_each_verb_parses_into_its_action() -> None:
    assert parse(item(RESTART)) == RolloutRestart.model_validate(RESTART)
    assert parse(item(CREATE_JOB)) == CreateJob.model_validate(CREATE_JOB)
    assert parse(item(ANNOTATE | {"hard": True})) == Annotate.model_validate(
        ANNOTATE | {"hard": True}
    )


@pytest.mark.parametrize("resource", ["deployment", "statefulset", "daemonset"])
def test_each_workload_restarts(resource: str) -> None:
    assert parse(item(RESTART | {"resource": resource})).target == f"{resource}/press"


@pytest.mark.parametrize(
    ("fields", "says"),
    [
        (None, "not an object"),
        (["kubectl"], "not an object"),
        (item(RESTART, kind="manual"), "kubectl items only"),
        (item(RESTART, break_glass=True), "break-glass"),
        ({k: v for k, v in item(RESTART).items() if k != "break_glass"}, "break-glass"),
        (item(RESTART, break_glass="false"), "break-glass"),
        (item(None), "no action"),
        (item("kubectl rollout restart deployment/press"), "no action"),
    ],
)
def test_an_item_that_is_not_a_plain_kubectl_item_is_refused(fields: Any, says: str) -> None:
    with pytest.raises(Refused, match=says):
        parse(fields)


@pytest.mark.parametrize(
    "action",
    [
        {"verb": "delete", "namespace": "widgets", "resource": "pod", "name": "press-0"},
        {"verb": "scale", "namespace": "widgets"},
        {"verb": "exec"},
        {"namespace": "widgets"},
        {"verb": 7},
    ],
)
def test_a_verb_other_than_the_three_is_refused(action: dict[str, Any]) -> None:
    with pytest.raises(Refused, match="only rollout restart, create job and annotate"):
        parse(item(action))


def test_a_long_verb_is_not_repeated_in_the_refusal() -> None:
    with pytest.raises(Refused) as refused:
        parse(item({"verb": "x" * 500}))
    assert "x" * 41 not in refused.value.reason


OFF_THE_RULES: list[dict[str, Any]] = [
    RESTART | {"resource": "pod"},
    RESTART | {"resource": "cronjob"},
    RESTART | {"name": "Press"},
    RESTART | {"name": "press/../../secrets"},
    RESTART | {"namespace": "wid.gets"},
    RESTART | {"namespace": "a" * 64},
    RESTART | {"replicas": 0},
    {k: v for k, v in RESTART.items() if k != "name"},
    CREATE_JOB | {"job": "a" * 64},
    CREATE_JOB | {"job": "nightly?x=1"},
    CREATE_JOB | {"template": {"spec": {}}},
    ANNOTATE | {"hard": "true"},
    ANNOTATE | {"key": "argocd.argoproj.io/refresh"},
    ANNOTATE | {"application": "widgets%2F..%2Fsecrets"},
]


@pytest.mark.parametrize("action", OFF_THE_RULES)
def test_fields_off_the_gateway_s_own_rules_are_refused(action: dict[str, Any]) -> None:
    with pytest.raises(Refused, match="fails the gateway's check"):
        parse(item(action))


def test_a_refusal_names_the_field_and_never_its_value() -> None:
    with pytest.raises(Refused) as refused:
        parse(item(RESTART | {"name": "SECRET-LOOKING-VALUE"}))
    assert "name" in refused.value.reason
    assert "SECRET-LOOKING-VALUE" not in refused.value.reason


@pytest.mark.parametrize("namespace", sorted(PROTECTED_NAMESPACES))
@pytest.mark.parametrize("action", [RESTART, CREATE_JOB])
def test_no_restart_or_job_in_a_protected_namespace(action: dict[str, Any], namespace: str) -> None:
    with pytest.raises(Refused, match="protected namespace"):
        parse(item(action | {"namespace": namespace}))


def test_the_protected_namespaces_are_gateway_guard_s() -> None:
    # homelab#3712's list; change both or neither.
    assert {
        "factory-gateway",
        "kube-system",
        "factory-board",
        "sealed-secrets",
        "monitoring",
        "cnpg-system",
        "postgres",
        "velero",
        "pocket-id",
        "argocd",
    } == PROTECTED_NAMESPACES


def test_a_refresh_is_in_argocd_only() -> None:
    with pytest.raises(Refused, match="argocd only"):
        parse(item(ANNOTATE | {"namespace": "widgets"}))
