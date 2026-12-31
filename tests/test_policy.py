"""The policy table: what ships, what is refused when it is loaded, and what a row decides."""

from __future__ import annotations

import pytest

from factory_gateway.actions import CAPABILITIES, requested
from factory_gateway.policy import PolicyError, Row, load, shipped

RESTART = requested("rollout-restart", "widgets/deployment/press")
NEVER = "the policy table never allows"


def test_every_shipped_row_is_never_but_the_two_of_the_drill() -> None:
    rows = shipped().rows
    # Each stage of the factory has a row for each capability, so the table says it all.
    assert set(rows) == {
        "assess",
        "incident",
        "plan",
        "work",
        "review",
        "deploy-check",
        "retro",
        "health",
        "digest",
    }
    assert all(set(capabilities) == set(CAPABILITIES) for capabilities in rows.values())
    named = {"web-fetch", "web-search", "database-metadata"}
    assert all(named <= set(capabilities) for capabilities in rows.values())
    allowing = {
        (stage, capability): row
        for stage, capabilities in rows.items()
        for capability, row in capabilities.items()
        if row.decision != "never"
    }
    # Temporary, for one drill (homelab#4808). After it no row is here.
    assert allowing == {
        ("deploy-check", "pause-sync"): Row(
            decision="auto", max_minutes=15, arguments={"application": ["wallabag"]}
        ),
        ("deploy-check", "scale-to-zero"): Row(
            decision="auto", max_minutes=15, arguments={"namespace": ["wallabag"]}
        ),
    }


@pytest.mark.parametrize(
    ("capability", "target", "other"),
    [
        ("pause-sync", "argocd/wallabag", "argocd/widgets"),
        ("scale-to-zero", "wallabag/deployment/redis", "widgets/deployment/redis"),
    ],
)
def test_the_drill_s_rows_allow_deploy_check_one_app_for_15_minutes(
    capability: str, target: str, other: str
) -> None:
    table = shipped()
    action = requested(capability, target)
    assert table.refusal("deploy-check", capability, action, 15) is None
    assert table.needs_approver("deploy-check", capability) is False
    assert "at most 15 minutes" in str(table.refusal("deploy-check", capability, action, 16))
    elsewhere = requested(capability, other)
    assert "does not allow this" in str(table.refusal("deploy-check", capability, elsewhere, 15))
    assert NEVER in str(table.refusal("incident", capability, action, 15))


ROW = 'decision = "auto", max_minutes = 10'


@pytest.mark.parametrize(
    "text",
    [
        '[work]\nrollout-restart = { decision = "approver" }',
        '[work]\nrollout-restart = { decision = "approver", max_minutes = 241 }',
        '[work]\nrollout-restart = { decision = "Approver", max_minutes = 10 }',
        '[work]\nrollout-restart = { decision = "always", max_minutes = 10 }',
        '[work]\nrollout-restart = { decision = "Never", max_minutes = 10 }',
        "[work]\nrollout-restart = { decision = true, max_minutes = 10 }",
        "[work]\nrollout-restart = { max_minutes = 10 }",
        '[work]\nrollout-restart = { decision = "never" }',
        '[work]\nrollout-restart = { decision = "never", max_minutes = 0 }',
        '[work]\nrollout-restart = { decision = "never", max_minutes = 241 }',
        '[work]\nrollout-restart = { decision = "never", max_minutes = "10" }',
        '[work]\nrollout-restart = "never"',
        f"[work]\nrollout-restart = {{ {ROW}, namespaces = ['widgets'] }}",
        f"[work]\nrollout-restart = {{ {ROW}, arguments = {{ cronjob = ['nightly'] }} }}",
        f"[work]\nrollout-restart = {{ {ROW}, arguments = {{ hard = [true] }} }}",
        f"[work]\nrollout-restart = {{ {ROW}, arguments = {{ namespace = [] }} }}",
        f"[work]\nrollout-restart = {{ {ROW}, arguments = {{ namespace = 'widgets' }} }}",
        f"[work]\ndelete = {{ {ROW} }}",
        f"[Work]\nrollout-restart = {{ {ROW} }}",
        "[work",
    ],
)
def test_a_table_the_gateway_does_not_know_in_full_is_refused(text: str) -> None:
    with pytest.raises(PolicyError, match="the policy table"):
        load(text)


def test_a_web_search_row_can_only_be_never() -> None:
    with pytest.raises(PolicyError, match=r"work\.web-search can only be never"):
        load(f"[work]\nweb-search = {{ {ROW} }}")
    with pytest.raises(PolicyError, match=r"work\.web-search can only be never"):
        load('[work]\nweb-search = { decision = "approver", max_minutes = 10 }')
    table = load('[work]\nweb-search = { decision = "never", max_minutes = 10 }')
    query = requested("web-search", "how to oil a press")
    assert NEVER in str(table.refusal("work", "web-search", query, 10))


def test_a_web_fetch_row_may_be_auto() -> None:
    page = requested("web-fetch", "https://example.com/press")
    table = load(f"[work]\nweb-fetch = {{ {ROW} }}")
    assert table.refusal("work", "web-fetch", page, 10) is None
    # Its one argument is the whole URL.
    rules = "{ url = ['https://example.com/mill'] }"
    table = load(f"[work]\nweb-fetch = {{ {ROW}, arguments = {rules} }}")
    assert "does not allow this url" in str(table.refusal("work", "web-fetch", page, 10))


def test_a_database_metadata_row_can_limit_the_database_and_nothing_else() -> None:
    rules = "{ database = ['widgets'] }"
    table = load(f"[work]\ndatabase-metadata = {{ {ROW}, arguments = {rules} }}")
    for database, says in (("widgets", None), ("gears", "does not allow this database")):
        action = requested("database-metadata", database)
        refusal = table.refusal("work", "database-metadata", action, 10)
        assert refusal is None if says is None else says in str(refusal)
    with pytest.raises(PolicyError, match="has no argument reading"):
        load(f"[work]\ndatabase-metadata = {{ {ROW}, arguments = {{ reading = ['x'] }} }}")


def test_a_stage_or_capability_with_no_row_is_never() -> None:
    table = load(f"[incident]\nrollout-restart = {{ {ROW} }}")
    assert table.refusal("incident", "rollout-restart", RESTART, 10) is None
    assert NEVER in str(table.refusal("work", "rollout-restart", RESTART, 10))
    job = requested("create-job", "widgets/nightly/nightly-manual-1")
    assert NEVER in str(table.refusal("incident", "create-job", job, 10))
    assert NEVER in str(load("").refusal("incident", "rollout-restart", RESTART, 10))


def test_a_never_row_allows_nothing() -> None:
    table = load('[incident]\nrollout-restart = { decision = "never", max_minutes = 10 }')
    assert NEVER in str(table.refusal("incident", "rollout-restart", RESTART, 1))


def test_an_approver_row_has_the_limits_of_an_auto_one_and_needs_an_approver() -> None:
    rules = "{ namespace = ['widgets'] }"
    row = f'decision = "approver", max_minutes = 10, arguments = {rules}'
    table = load(f"[work]\nrollout-restart = {{ {row} }}\ncreate-job = {{ {ROW} }}")
    assert table.refusal("work", "rollout-restart", RESTART, 10) is None
    assert "at most 10 minutes" in str(table.refusal("work", "rollout-restart", RESTART, 11))
    other = requested("rollout-restart", "gears/deployment/press")
    assert "this namespace" in str(table.refusal("work", "rollout-restart", other, 10))
    assert table.needs_approver("work", "rollout-restart") is True
    # An `auto` row, and one that is not there.
    assert table.needs_approver("work", "create-job") is False
    assert table.needs_approver("incident", "rollout-restart") is False


def test_a_row_bounds_the_time_limit() -> None:
    table = load(f"[incident]\nrollout-restart = {{ {ROW} }}")
    refusal = table.refusal("incident", "rollout-restart", RESTART, 11)
    assert "at most 10 minutes" in str(refusal)


def test_a_row_s_argument_rules_are_the_only_values_allowed() -> None:
    rules = "{ namespace = ['widgets', 'gears'], resource = ['deployment'] }"
    table = load(f"[incident]\nrollout-restart = {{ {ROW}, arguments = {rules} }}")
    for target, says in (
        ("widgets/deployment/press", None),
        ("gears/deployment/any-name", None),
        ("springs/deployment/press", "does not allow this namespace"),
        ("widgets/daemonset/press", "does not allow this resource"),
    ):
        action = requested("rollout-restart", target)
        refusal = table.refusal("incident", "rollout-restart", action, 10)
        assert refusal is None if says is None else says in str(refusal)


def test_a_rule_can_keep_a_refresh_from_being_hard() -> None:
    table = load(f"[incident]\nannotate = {{ {ROW}, arguments = {{ hard = [false] }} }}")
    plain, hard = (requested("annotate", f"argocd/widgets{end}") for end in ("", "/hard"))
    assert table.refusal("incident", "annotate", plain, 10) is None
    assert "does not allow this hard" in str(table.refusal("incident", "annotate", hard, 10))
