from __future__ import annotations

from typing import Any

import pytest

from factory_gateway.actions import (
    PROTECTED_NAMESPACES,
    Annotate,
    Change,
    CreateJob,
    DatabaseMetadata,
    PauseSync,
    Refused,
    RolloutRestart,
    ScaleToZero,
    SuspendCronJob,
    WebFetch,
    WebSearch,
    called,
    parse,
    requested,
    target_of,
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
SCALE: dict[str, Any] = RESTART | {"verb": "scale to zero"}
SUSPEND: dict[str, Any] = {
    "verb": "suspend cronjob",
    "namespace": "widgets",
    "cronjob": "nightly",
}
PAUSE: dict[str, Any] = {"verb": "pause sync", "namespace": "argocd", "application": "widgets"}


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
        # A run's own, under a grant: the operator's `run` has none of them.
        SCALE,
        SUSPEND,
        PAUSE,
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


# ---- what a run asks for, by capability and target ----


@pytest.mark.parametrize(
    ("capability", "target", "action"),
    [
        ("rollout-restart", "widgets/deployment/press", RESTART),
        ("create-job", "widgets/nightly/nightly-manual-1", CREATE_JOB),
        ("annotate", "argocd/widgets", ANNOTATE),
        ("annotate", "argocd/widgets/hard", ANNOTATE | {"hard": True}),
        ("annotate", "argocd/hard", ANNOTATE | {"application": "hard"}),
    ],
)
def test_a_target_names_the_same_action_as_an_item(
    capability: str, target: str, action: dict[str, Any]
) -> None:
    assert requested(capability, target) == parse(item(action))
    # And back: a grant's target is found again from an action tool's arguments.
    arguments = {name: value for name, value in action.items() if name != "verb"}
    assert called(capability, arguments) == requested(capability, target)
    assert target_of(capability, called(capability, arguments)) == target


@pytest.mark.parametrize(
    ("capability", "target", "action"),
    [
        ("scale-to-zero", "widgets/deployment/press", ScaleToZero.model_validate(SCALE)),
        ("suspend-cronjob", "widgets/nightly", SuspendCronJob.model_validate(SUSPEND)),
        ("pause-sync", "argocd/widgets", PauseSync.model_validate(PAUSE)),
    ],
)
def test_a_target_names_a_change_as_its_tool_s_arguments_do(
    capability: str, target: str, action: Change
) -> None:
    assert requested(capability, target) == action
    assert called(capability, action.model_dump(exclude={"verb"})) == action
    assert target_of(capability, action) == target


def test_a_tool_s_argument_can_t_hold_another_part_of_the_target() -> None:
    with pytest.raises(Refused, match="fails the gateway's check"):
        called("annotate", {"namespace": "argocd", "application": "widgets/hard"})
    with pytest.raises(Refused, match="fails the gateway's check"):
        called("rollout-restart", {"namespace": "widgets", "resource": "deployment/press"})


@pytest.mark.parametrize("capability", ["delete", "scale", "rollout restart", ""])
def test_a_capability_the_gateway_does_not_have_is_refused(capability: str) -> None:
    with pytest.raises(Refused, match=r"only rollout-restart, create-job, .* and web-search$"):
        requested(capability, "widgets/deployment/press")


@pytest.mark.parametrize(
    ("capability", "target"),
    [
        ("rollout-restart", "press"),
        ("rollout-restart", "widgets/deployment/press/hard"),
        ("rollout-restart", "widgets/deployment/"),
        ("rollout-restart", "widgets/pod/press"),
        ("rollout-restart", "widgets/deployment/PRESS"),
        ("create-job", "widgets/nightly"),
        ("create-job", "widgets/nightly/" + "a" * 64),
        ("annotate", "argocd/widgets/soft"),
        ("annotate", "argocd/widgets/hard/hard"),
        ("scale-to-zero", "widgets/daemonset/press"),
        ("scale-to-zero", "widgets/press"),
        ("suspend-cronjob", "widgets/cronjob/nightly"),
        ("pause-sync", "argocd/widgets/hard"),
    ],
)
def test_a_target_off_the_rules_is_refused_and_not_quoted(capability: str, target: str) -> None:
    with pytest.raises(Refused, match="fails the gateway's check") as refused:
        requested(capability, target)
    assert target not in refused.value.reason


@pytest.mark.parametrize("namespace", sorted(PROTECTED_NAMESPACES))
def test_a_run_s_target_is_not_in_a_protected_namespace(namespace: str) -> None:
    with pytest.raises(Refused, match="protected namespace"):
        requested("rollout-restart", f"{namespace}/deployment/press")
    with pytest.raises(Refused, match="protected namespace"):
        requested("create-job", f"{namespace}/nightly/nightly-manual-1")
    for resource in ("deployment", "statefulset"):
        with pytest.raises(Refused, match="protected namespace"):
            requested("scale-to-zero", f"{namespace}/{resource}/press")
    with pytest.raises(Refused, match="protected namespace"):
        requested("suspend-cronjob", f"{namespace}/nightly")


@pytest.mark.parametrize("capability", ["annotate", "pause-sync"])
@pytest.mark.parametrize("namespace", ["widgets", "monitoring"])
def test_a_run_s_application_is_in_argocd_only(capability: str, namespace: str) -> None:
    with pytest.raises(Refused, match="argocd only"):
        requested(capability, f"{namespace}/press")


# ---- a database's metadata ----


@pytest.mark.parametrize("database", ["widgets", "press_v1", "a" * 63, "postgres"])
def test_a_database_is_a_target_of_its_own(database: str) -> None:
    # `postgres` is a protected namespace too: this is no write there.
    action = requested("database-metadata", database)
    assert action == DatabaseMetadata(verb="database metadata", database=database)
    assert target_of("database-metadata", action) == database


@pytest.mark.parametrize(
    "database", ["", "Widgets", "widgets/press", "widgets;", "wid gets", 'widgets"', "a" * 64]
)
def test_a_database_off_the_rules_is_refused_and_not_quoted(database: str) -> None:
    with pytest.raises(Refused, match="fails the gateway's check: database") as refused:
        requested("database-metadata", database)
    assert not database or database not in refused.value.reason


# ---- what a run asks of the web ----


@pytest.mark.parametrize(
    "url",
    [
        "https://example.com",
        "http://example.com/",
        "HTTPS://Example.com:8443/a/b/hard?q=c/d&at=e@f#g/h",
        "https://[2001:db8::1]/a",
        # Whether an address is public is the fetch tool's to check.
        "http://192.0.2.1/a",
        "https://example.com/" + "a" * 1980,
    ],
)
def test_a_url_is_taken_whole(url: str) -> None:
    assert requested("web-fetch", url) == WebFetch(verb="web fetch", url=url)


@pytest.mark.parametrize("query", ["press", "widgets/deployment/press at 100% \\o/", "a" * 2000])
def test_a_query_is_taken_whole(query: str) -> None:
    assert requested("web-search", query) == WebSearch(verb="web search", query=query)


@pytest.mark.parametrize(
    ("url", "says"),
    [
        ("ftp://example.com/press", "absolute http or https"),
        ("file:///etc/press", "absolute http or https"),
        ("javascript:press()", "absolute http or https"),
        ("example.com/press", "absolute http or https"),
        ("//example.com/press", "absolute http or https"),
        ("/press", "absolute http or https"),
        ("https:///press", "must have a host"),
        ("https:/example.com/press", "must have a host"),
        ("https:example.com", "must have a host"),
        ("https://:443/press", "must have a host"),
        ("https://?q=press", "must have a host"),
        ("https://user@example.com/press", "no user or password"),
        ("https://user:word@example.com/press", "no user or password"),
        ("https://:word@example.com/press", "no user or password"),
        ("https://@example.com/press", "no user or password"),
        ("https://example.com:port/press", "readable host and port"),
        ("https://example.com:65536/press", "readable host and port"),
        ("https://[2001:db8::1/press", "readable host and port"),
        ("https://example.com/the press", "no space"),
        (" https://example.com/press", "no space"),
        ("https://example.com/press https://example.org", "no space"),
        ("https://example.com\\@example.org/press", "no space, backslash"),
        ("https://exam\tple.com/press", "control character"),
        ("https://example.com/press\n", "no space"),
        ("https://exam\u200bple.com/press", "control character"),
        ("https://example.com/" + "a" * 1981, "at most 2000 characters"),
        ("", "absolute http or https"),
    ],
)
def test_a_url_off_the_rules_is_refused_and_not_quoted(url: str, says: str) -> None:
    with pytest.raises(Refused, match="fails the gateway's check") as refused:
        requested("web-fetch", url)
    assert says in refused.value.reason
    assert "example" not in refused.value.reason
    assert "word@" not in refused.value.reason


@pytest.mark.parametrize("query", ["", "a" * 2001])
def test_a_query_off_its_bounds_is_refused(query: str) -> None:
    with pytest.raises(Refused, match="fails the gateway's check"):
        requested("web-search", query)
