"""The three changes that have an undo (homelab#4545), end to end: a run scales a workload to 0,
suspends a CronJob or pauses an Application's sync under a grant, and the gateway puts back what
was there. The API server here keeps its objects and merges each patch into them. Every name is
invented."""

from __future__ import annotations

import asyncio
import copy
import json
import logging
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest

from factory_gateway.actions import PROTECTED_NAMESPACES
from factory_gateway.board import BoardError
from factory_gateway.policy import load, shipped
from factory_gateway.store import Grant, Store, StoreError
from tests.test_grants import OTHER_TOKEN, World, asked, events
from tests.test_identity import ENDED, TOKEN
from tests.test_server import RUN

SCALE = "/apis/apps/v1/namespaces/widgets/deployments/press/scale"
STATEFUL = "/apis/apps/v1/namespaces/widgets/statefulsets/vat/scale"
CRONJOB = "/apis/batch/v1/namespaces/widgets/cronjobs/nightly"
APPLICATION = "/apis/argoproj.io/v1alpha1/namespaces/argocd/applications/widgets"
POLICY: dict[str, Any] = {
    "automated": {"prune": True, "selfHeal": True},
    "syncOptions": ["CreateNamespace=true"],
}
OBJECTS: dict[str, dict[str, Any]] = {
    SCALE: {"kind": "Scale", "spec": {"replicas": 3}},
    STATEFUL: {"kind": "Scale", "spec": {"replicas": 1}},
    CRONJOB: {"kind": "CronJob", "spec": {"schedule": "0 3 * * *", "suspend": False}},
    APPLICATION: {"kind": "Application", "spec": {"project": "default", "syncPolicy": POLICY}},
}

PRESS = "widgets/deployment/press"
PRESS_ARGUMENTS = {"namespace": "widgets", "resource": "deployment", "name": "press"}
VAT_ARGUMENTS = {"namespace": "widgets", "resource": "statefulset", "name": "vat"}
# Each tool: its grant's target, its arguments, the object it changes, the spec that object then
# has, what the store keeps and the undo the board gets.
CHANGES: list[tuple[str, str, dict[str, Any], str, dict[str, Any], dict[str, Any], str]] = [
    (
        "scale-to-zero",
        PRESS,
        PRESS_ARGUMENTS,
        SCALE,
        {"replicas": 0},
        {"replicas": 3},
        "spec.replicas back to 3",
    ),
    (
        "scale-to-zero",
        "widgets/statefulset/vat",
        VAT_ARGUMENTS,
        STATEFUL,
        {"replicas": 0},
        {"replicas": 1},
        "spec.replicas back to 1",
    ),
    (
        "suspend-cronjob",
        "widgets/nightly",
        {"namespace": "widgets", "cronjob": "nightly"},
        CRONJOB,
        {"schedule": "0 3 * * *", "suspend": True},
        {"suspend": False},
        "spec.suspend back to false",
    ),
    (
        "pause-sync",
        "argocd/widgets",
        {"application": "widgets"},
        APPLICATION,
        {"project": "default", "syncPolicy": {"syncOptions": ["CreateNamespace=true"]}},
        {"syncPolicy": POLICY},
        'spec.syncPolicy.automated back to {"prune": true, "selfHeal": true}',
    ),
]
each_change = pytest.mark.parametrize(
    ("tool", "target", "arguments", "path", "changed", "before", "undo"), CHANGES
)
each_tool = pytest.mark.parametrize(
    ("tool", "target", "arguments", "path"), [change[:4] for change in CHANGES]
)
each_end = pytest.mark.parametrize("why", ["expired", "revoked", "closed"])
# How the grant itself ends then.
ENDS = {"expired": "expired", "revoked": "revoked", "closed": "claim-ended"}


def merged(target: Any, patch: Any) -> Any:
    """A JSON merge patch (RFC 7386), as the API server applies it."""
    if not isinstance(patch, dict):
        return patch
    fields: dict[str, Any] = patch  # pyright: ignore[reportUnknownVariableType]
    result: dict[str, Any] = dict(target) if isinstance(target, dict) else {}  # pyright: ignore[reportUnknownArgumentType, reportUnknownVariableType]
    for name, value in fields.items():
        if value is None:
            result.pop(name, None)
        else:
            result[name] = merged(result.get(name), value)
    return result


class Cluster(World):
    """A gateway beside an API server that holds OBJECTS."""

    def __init__(self, directory: Path) -> None:
        self.objects = copy.deepcopy(OBJECTS)
        # By method: the status or the error that the API answers with instead.
        self.fails: dict[str, int | Exception] = {}
        # What the store on disk held as the earlier value, at each write to the cluster.
        self.stored: list[list[dict[str, Any] | None]] = []
        # Done once, while the API works on the next call of that method.
        self.during: dict[str, Callable[[], Awaitable[None]]] = {}
        super().__init__(directory)

    async def _api(self, request: httpx.Request) -> httpx.Response:
        method, path = request.method, request.url.path
        self.calls.append(f"{method} {path}")
        if method in self.during:
            await self.during.pop(method)()
        failure = self.fails.get(method)
        if isinstance(failure, Exception):
            raise failure
        if failure is not None or path not in self.objects:
            return httpx.Response(failure or 404, json={"message": "the API says no"})
        if method == "PATCH":
            assert request.headers["content-type"] == "application/merge-patch+json"
            self.stored.append([grant.before for grant in self.all_held()])
            self.objects[path] = merged(self.objects[path], json.loads(request.content))
        return httpx.Response(200, json=self.objects[path])

    def all_held(self) -> list[Grant]:
        return sorted(Store(self.directory).load(), key=lambda grant: grant.granted_at)

    async def scale(self, minutes: int = 10) -> str:
        """A grant for the press, and the press scaled to 0 under it."""
        grant = (await self.ask("scale-to-zero", PRESS, minutes))["grant"]
        await self.call("scale-to-zero", PRESS_ARGUMENTS)
        return grant

    def end(self, grant: str, why: str) -> None:
        """What makes the grant's change due: the clock, the operator or the item's close."""
        if why == "expired":
            self.now = datetime(2026, 12, 22, 10, 10, 0, tzinfo=UTC)
        elif why == "revoked":
            self.board.revoked = [grant]
        else:
            self.board.closed = [grant]

    def replicas(self) -> int:
        return self.objects[SCALE]["spec"]["replicas"]

    def patches(self) -> int:
        return len([call for call in self.calls if call.startswith("PATCH ")])


@pytest.fixture
def cluster(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> Cluster:
    caplog.set_level(logging.INFO)
    return Cluster(tmp_path)


# ---- the three tools, under a grant only ----


@each_change
async def test_each_tool_makes_its_change_under_its_grant(
    tool: str,
    target: str,
    arguments: dict[str, Any],
    path: str,
    changed: dict[str, Any],
    before: dict[str, Any],
    undo: str,
    cluster: Cluster,
    caplog: pytest.LogCaptureFixture,
) -> None:
    grant = (await cluster.ask(tool, target))["grant"]
    assert cluster.calls == []
    answer = await cluster.call(tool, arguments)
    assert (answer["grant"], answer["outcome"]) == (grant, "succeeded")
    assert (answer["undo"], answer["undone_at"]) == (undo, "2026-12-22T10:10:00+00:00")
    assert cluster.calls == [f"GET {path}", f"PATCH {path}"]
    assert cluster.objects == OBJECTS | {path: OBJECTS[path] | {"spec": changed}}
    # The earlier value was on disk before the cluster changed.
    assert cluster.stored == [[before]]
    assert (cluster.held().before, cluster.held().undo) == (before, undo)
    event = events(caplog)[-1]
    assert (event["event"], event["capability"], event["target"]) == ("action", tool, target)
    assert (event["grant"], event["outcome"]) == (grant, "succeeded")


@each_tool
async def test_no_change_is_made_without_a_grant(
    tool: str, target: str, arguments: dict[str, Any], path: str, cluster: Cluster
) -> None:
    assert "no grant for this capability and target" in await cluster.refused(tool, arguments)
    # Nor under one that has expired, or one the shipped table no longer allows.
    await cluster.ask(tool, target)
    cluster.start(shipped())
    assert f"never allows {tool}" in await cluster.refused(tool, arguments)
    cluster.start()
    cluster.now += timedelta(minutes=10)
    assert "the grant has expired" in await cluster.refused(tool, arguments)
    assert cluster.calls == []


@pytest.mark.parametrize("namespace", sorted(PROTECTED_NAMESPACES))
@pytest.mark.parametrize(
    ("tool", "target", "arguments"),
    [
        ("scale-to-zero", "deployment/press", PRESS_ARGUMENTS),
        ("scale-to-zero", "statefulset/vat", VAT_ARGUMENTS),
        ("suspend-cronjob", "nightly", {"cronjob": "nightly"}),
    ],
)
async def test_nothing_is_scaled_or_suspended_in_a_protected_namespace(
    tool: str, target: str, arguments: dict[str, Any], namespace: str, cluster: Cluster
) -> None:
    """The table here allows a work run all of it (`auto`)."""
    told = await cluster.refused("request_action", asked(tool, f"{namespace}/{target}"))
    assert "a protected namespace" in told
    told = await cluster.refused(tool, arguments | {"namespace": namespace})
    assert "a protected namespace" in told
    assert (cluster.board.grants, cluster.calls) == ([], [])


async def test_the_sync_of_an_application_in_argocd_only_is_paused(cluster: Cluster) -> None:
    told = await cluster.refused("request_action", asked("pause-sync", "widgets/widgets"))
    assert "in argocd only" in told
    # The tool takes no namespace.
    await cluster.refused("pause-sync", {"application": "widgets", "namespace": "widgets"})
    assert (cluster.board.grants, cluster.calls) == ([], [])


async def test_the_new_tools_grant_nothing_to_each_other(cluster: Cluster) -> None:
    await cluster.ask("rollout-restart", PRESS)
    assert "no grant for this" in await cluster.refused("scale-to-zero", PRESS_ARGUMENTS)
    assert cluster.calls == []


# ---- the earlier value ----


@pytest.mark.parametrize("failure", [403, 500, httpx.ReadTimeout("timed out")])
async def test_what_can_t_be_read_is_not_changed(
    failure: int | Exception, cluster: Cluster, caplog: pytest.LogCaptureFixture
) -> None:
    await cluster.ask("scale-to-zero", PRESS)
    cluster.fails["GET"] = failure
    told = await cluster.refused("scale-to-zero", PRESS_ARGUMENTS)
    assert told.startswith("refused: ") and "nothing was changed" in told
    assert cluster.calls == [f"GET {SCALE}"]
    assert events(caplog)[-1]["outcome"] == "refused"
    # The grant is as it was, once the API answers again.
    cluster.fails.clear()
    await cluster.call("scale-to-zero", PRESS_ARGUMENTS)
    assert cluster.held().before == {"replicas": 3}


async def test_what_can_t_be_stored_is_not_changed(
    cluster: Cluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    await cluster.ask("scale-to-zero", PRESS)

    def full(self: Store, grant: Grant) -> None:
        raise StoreError("OSError")

    with monkeypatch.context() as patched:
        patched.setattr(Store, "save", full)
        told = await cluster.refused("scale-to-zero", PRESS_ARGUMENTS)
    assert told.startswith("refused: ") and "could not be stored" in told
    assert cluster.calls == [f"GET {SCALE}"]


async def test_a_grant_that_ends_during_the_read_changes_nothing(cluster: Cluster) -> None:
    await cluster.ask("scale-to-zero", PRESS)

    async def expire() -> None:
        cluster.now += timedelta(minutes=10)

    cluster.during["GET"] = expire
    assert "the grant has expired" in await cluster.refused("scale-to-zero", PRESS_ARGUMENTS)
    assert cluster.calls == [f"GET {SCALE}"]
    assert cluster.held().undo is None


async def test_the_board_gets_the_undo_once(cluster: Cluster) -> None:
    grant = await cluster.scale()
    for _ in range(3):
        await cluster.grants.tick()
    assert [(sent.id, sent.undo) for sent in cluster.board.grants] == [
        (grant, None),
        (grant, "spec.replicas back to 3"),
    ]
    assert cluster.replicas() == 0


async def test_an_undo_the_board_did_not_get_is_sent_by_the_next_process(cluster: Cluster) -> None:
    await cluster.scale()
    cluster.board.state = BoardError("record_grant: no route")
    await cluster.grants.tick()
    cluster.board.state = "live"
    cluster.start()
    for _ in range(2):
        await cluster.grants.tick()
    undo = "spec.replicas back to 3"
    assert [sent.undo for sent in cluster.board.grants] == [None, undo, undo]


@each_change
async def test_a_second_call_does_not_replace_the_earlier_value(
    tool: str,
    target: str,
    arguments: dict[str, Any],
    path: str,
    changed: dict[str, Any],
    before: dict[str, Any],
    undo: str,
    cluster: Cluster,
) -> None:
    await cluster.ask(tool, target)
    await cluster.call(tool, arguments)
    await cluster.call(tool, arguments)
    # By another process, and then by another run under a grant of its own.
    cluster.start()
    await cluster.call(tool, arguments)
    cluster.token = OTHER_TOKEN
    await cluster.ask(tool, target)
    await cluster.call(tool, arguments)
    assert cluster.objects[path]["spec"] == changed
    assert [(grant.before, grant.undo) for grant in cluster.all_held()] == [(before, undo)] * 2


async def test_a_target_is_put_back_once_no_grant_holds_its_change(cluster: Cluster) -> None:
    await cluster.scale(minutes=10)
    cluster.token = OTHER_TOKEN
    cluster.now += timedelta(seconds=1)
    await cluster.scale(minutes=30)
    cluster.now += timedelta(minutes=10)
    await cluster.grants.tick()
    assert cluster.replicas() == 0
    assert [(grant.ended, grant.outcome) for grant in cluster.all_held()] == [
        ("expired", None),
        (None, None),
    ]
    cluster.now += timedelta(minutes=20)
    await cluster.grants.tick()
    assert cluster.replicas() == 3
    assert [grant.outcome for grant in cluster.all_held()] == ["undone", "undone"]
    # Two changes and one undo.
    assert cluster.patches() == 3


async def test_a_revoke_does_not_wait_for_another_grant(cluster: Cluster) -> None:
    revoked = await cluster.scale()
    cluster.token = OTHER_TOKEN
    cluster.now += timedelta(seconds=1)
    await cluster.scale(minutes=30)
    cluster.end(revoked, "revoked")
    await cluster.grants.tick()
    assert cluster.replicas() == 3
    assert [grant.outcome for grant in cluster.all_held()] == ["undone", "undone"]
    # The other grant's change is gone too, and it makes no second one that nothing would undo.
    told = await cluster.refused("scale-to-zero", PRESS_ARGUMENTS)
    assert "was undone: ask for a new grant" in told
    assert cluster.replicas() == 3


# ---- the undo ----


@each_end
@each_tool
async def test_a_change_is_undone_when_its_grant_is_over(
    tool: str,
    target: str,
    arguments: dict[str, Any],
    path: str,
    why: str,
    cluster: Cluster,
    caplog: pytest.LogCaptureFixture,
) -> None:
    grant = (await cluster.ask(tool, target))["grant"]
    await cluster.call(tool, arguments)
    await cluster.grants.tick()
    assert cluster.objects != OBJECTS
    cluster.end(grant, why)
    await cluster.grants.tick()
    assert cluster.objects == OBJECTS
    assert cluster.calls == [f"GET {path}", f"PATCH {path}"] * 2
    held = cluster.held()
    assert (held.ended, held.outcome) == (ENDS[why], "undone")
    last = cluster.board.grants[-1]
    assert (last.id, last.ended, last.outcome) == (grant, ENDS[why], "undone")
    assert events(caplog)[-1] == {
        "event": "undo",
        "run": RUN,
        "stage": "work",
        "item": "abcdefgh",
        "capability": tool,
        "target": target,
        "grant": grant,
        "why": why,
        "outcome": "restored",
    }
    # Once: nothing is called, sent or asked after that.
    done = (len(cluster.calls), len(cluster.board.grants), cluster.board.revokes_read)
    for _ in range(3):
        await cluster.grants.tick()
    cluster.start()
    await cluster.grants.tick()
    assert (len(cluster.calls), len(cluster.board.grants), cluster.board.revokes_read) == done


async def test_the_claim_s_end_alone_undoes_nothing(cluster: Cluster) -> None:
    grant = await cluster.scale()
    cluster.board.answers[TOKEN] = ENDED
    assert "the claim may have ended" in await cluster.refused("scale-to-zero", PRESS_ARGUMENTS)
    for _ in range(3):
        await cluster.grants.tick()
    assert cluster.replicas() == 0
    assert cluster.ends_sent() == [(grant, "claim-ended")]
    assert cluster.board.grants[-1].outcome is None
    # Its expiry does, though the grant has long ended.
    cluster.end(grant, "expired")
    await cluster.grants.tick()
    assert cluster.replicas() == 3
    last = cluster.board.grants[-1]
    assert (last.ended, last.outcome) == ("claim-ended", "undone")


@pytest.mark.parametrize("why", ["revoked", "closed"])
async def test_a_change_whose_claim_has_ended_is_still_undone_sooner(
    why: str, cluster: Cluster
) -> None:
    grant = await cluster.scale()
    cluster.board.answers[TOKEN] = ENDED
    await cluster.refused("scale-to-zero", PRESS_ARGUMENTS)
    await cluster.grants.tick()
    cluster.end(grant, why)
    await cluster.grants.tick()
    assert cluster.replicas() == 3
    assert (cluster.held().ended, cluster.held().outcome) == ("claim-ended", "undone")


@each_end
@pytest.mark.parametrize("method", ["GET", "PATCH"])
@pytest.mark.parametrize("failure", [403, 503, httpx.ConnectError("no route")])
async def test_an_undo_that_fails_is_tried_again_also_after_a_restart(
    failure: int | Exception, method: str, why: str, cluster: Cluster
) -> None:
    grant = await cluster.scale()
    cluster.end(grant, why)
    cluster.fails[method] = failure
    for _ in range(2):
        await cluster.grants.tick()
    assert cluster.replicas() == 0
    assert cluster.held().outcome is None
    assert cluster.board.grants[-1].outcome is None
    # The next process knows that it is due, though it can't ask the board.
    cluster.fails.clear()
    cluster.board.revoked = BoardError("no route")
    cluster.start()
    await cluster.grants.tick()
    assert cluster.replicas() == 3
    assert cluster.held().outcome == "undone"
    # And the board is told once it answers.
    assert cluster.board.grants[-1].outcome is None
    cluster.board.revoked = []
    # A grant with nothing left to undo reads no revokes, so the end is all there is to send.
    await cluster.grants.tick()
    last = cluster.board.grants[-1]
    assert (last.ended, last.outcome) == (ENDS[why], "undone")


async def test_an_undo_does_not_wait_for_the_store(
    cluster: Cluster, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    grant = await cluster.scale()
    cluster.end(grant, "expired")

    def full(self: Store, grant: Grant) -> None:
        raise StoreError("OSError")

    with monkeypatch.context() as patched:
        patched.setattr(Store, "save", full)
        await cluster.grants.tick()
    assert cluster.replicas() == 3
    assert events(caplog)[-1]["outcome"] == "restored"
    # The store catches up, and the count is not written again.
    await cluster.grants.tick()
    assert cluster.held().outcome == "undone"
    assert cluster.patches() == 2


async def test_a_change_the_api_turned_down_leaves_nothing_to_undo(cluster: Cluster) -> None:
    grant = (await cluster.ask("scale-to-zero", PRESS))["grant"]
    cluster.fails["PATCH"] = 403
    assert (await cluster.refused("scale-to-zero", PRESS_ARGUMENTS)).startswith("failed: ")
    assert cluster.held().undo is None
    cluster.fails.clear()
    cluster.end(grant, "expired")
    await cluster.grants.tick()
    assert cluster.patches() == 1
    assert [sent.undo for sent in cluster.board.grants] == [None, None]


async def test_a_second_call_the_api_turned_down_keeps_the_first_one_s_undo(
    cluster: Cluster,
) -> None:
    grant = await cluster.scale()
    cluster.fails["PATCH"] = 403
    assert (await cluster.refused("scale-to-zero", PRESS_ARGUMENTS)).startswith("failed: ")
    cluster.fails.clear()
    cluster.end(grant, "expired")
    await cluster.grants.tick()
    assert cluster.replicas() == 3


@pytest.mark.parametrize("effect", [True, False])
async def test_a_change_that_may_have_taken_effect_is_undone_if_it_did(
    effect: bool, cluster: Cluster, caplog: pytest.LogCaptureFixture
) -> None:
    grant = (await cluster.ask("scale-to-zero", PRESS))["grant"]
    cluster.fails["PATCH"] = httpx.ReadTimeout("timed out")
    assert "may have taken effect" in await cluster.refused("scale-to-zero", PRESS_ARGUMENTS)
    cluster.fails.clear()
    if effect:
        cluster.objects[SCALE] = {"kind": "Scale", "spec": {}}
    cluster.end(grant, "expired")
    await cluster.grants.tick()
    assert cluster.replicas() == 3
    assert cluster.patches() == (2 if effect else 1)
    assert events(caplog)[-1]["outcome"] == ("restored" if effect else "not-needed")
    assert cluster.board.grants[-1].outcome == "undone"


@pytest.mark.parametrize("found", ["replaced", "gone"])
async def test_an_undo_leaves_what_something_else_has_put_there_since(
    found: str, cluster: Cluster, caplog: pytest.LogCaptureFixture
) -> None:
    grant = await cluster.scale()
    if found == "gone":
        del cluster.objects[SCALE]
    else:
        cluster.objects[SCALE] = {"kind": "Scale", "spec": {"replicas": 5}}
    left = copy.deepcopy(cluster.objects)
    cluster.end(grant, "expired")
    await cluster.grants.tick()
    assert cluster.objects == left
    assert cluster.patches() == 1
    assert events(caplog)[-1]["outcome"] == "not-needed"
    assert cluster.board.grants[-1].outcome == "undone"


async def test_what_was_so_before_stays_so(cluster: Cluster) -> None:
    # A Scale leaves its count out when it is 0.
    cluster.objects[SCALE] = {"kind": "Scale", "spec": {}}
    grant = await cluster.scale()
    assert cluster.held().undo == "spec.replicas back to 0"
    cluster.end(grant, "expired")
    await cluster.grants.tick()
    assert (cluster.replicas(), cluster.patches()) == (0, 1)
    assert cluster.held().outcome == "undone"


async def test_no_undo_runs_while_a_change_is_being_made(cluster: Cluster) -> None:
    grant = (await cluster.ask("scale-to-zero", PRESS))["grant"]
    ticks: list[asyncio.Task[None]] = []

    async def tick_meanwhile() -> None:
        cluster.end(grant, "expired")
        ticks.append(asyncio.create_task(cluster.grants.tick()))
        for _ in range(20):
            await asyncio.sleep(0)
        # It waits: what it would read now is not yet what the change makes of it.
        assert cluster.calls == [f"GET {SCALE}", f"PATCH {SCALE}"]

    cluster.during["PATCH"] = tick_meanwhile
    await cluster.call("scale-to-zero", PRESS_ARGUMENTS)
    await ticks[0]
    assert cluster.calls == [f"GET {SCALE}", f"PATCH {SCALE}"] * 2
    assert cluster.replicas() == 3
    assert cluster.held().outcome == "undone"


async def test_an_undo_the_api_may_still_turn_down_is_not_sent(cluster: Cluster) -> None:
    await cluster.ask("scale-to-zero", PRESS)
    cluster.during["PATCH"] = cluster.grants.tick
    cluster.fails["PATCH"] = 403
    await cluster.refused("scale-to-zero", PRESS_ARGUMENTS)
    await cluster.grants.tick()
    assert [sent.undo for sent in cluster.board.grants] == [None]


# ---- undone sooner, or marked to stay ----

each_settle = pytest.mark.parametrize("settle", ["undo_change", "keep_change"])


async def two_scales(cluster: Cluster) -> tuple[str, str]:
    """The press scaled to 0 by a run, until 10:10, and by another run, until 10:30. The next
    call is the other run's."""
    first = await cluster.scale(minutes=10)
    cluster.token = OTHER_TOKEN
    cluster.now += timedelta(seconds=1)
    return first, await cluster.scale(minutes=30)


@each_tool
async def test_a_run_has_its_change_undone_sooner(
    tool: str,
    target: str,
    arguments: dict[str, Any],
    path: str,
    cluster: Cluster,
    caplog: pytest.LogCaptureFixture,
) -> None:
    grant = (await cluster.ask(tool, target))["grant"]
    undo = (await cluster.call(tool, arguments))["undo"]
    answer = await cluster.call("undo_change", {"grant": grant})
    assert answer == {"grant": grant, "undo": undo, "outcome": "undone"}
    # At once, without a tick.
    assert cluster.objects == OBJECTS
    assert cluster.calls == [f"GET {path}", f"PATCH {path}"] * 2
    about = {
        "run": RUN,
        "stage": "work",
        "item": "abcdefgh",
        "capability": tool,
        "target": target,
        "grant": grant,
    }
    assert events(caplog)[-2:] == [
        {"event": "undo", **about, "why": "asked", "outcome": "restored"},
        {"event": "undo_change", **about, "outcome": "undone"},
    ]
    await cluster.grants.tick()
    assert (cluster.board.grants[-1].undo, cluster.board.grants[-1].outcome) == (undo, "undone")
    # The grant has had its one change.
    assert "ask for a new grant" in await cluster.refused(tool, arguments)
    assert "undone already" in await cluster.refused("undo_change", {"grant": grant})
    assert cluster.objects == OBJECTS


async def test_an_undo_that_was_asked_for_and_fails_is_tried_again(
    cluster: Cluster, caplog: pytest.LogCaptureFixture
) -> None:
    grant = await cluster.scale()
    cluster.fails["PATCH"] = 503
    told = await cluster.refused("undo_change", {"grant": grant})
    assert told.startswith("failed: ") and "tries again" in told
    assert (events(caplog)[-1]["event"], events(caplog)[-1]["outcome"]) == ("undo_change", "failed")
    assert (cluster.held().due, cluster.held().outcome) == ("asked", None)
    cluster.fails.clear()
    # It is on its way out: neither made again nor kept.
    assert "asked for the grant's change" in await cluster.refused("scale-to-zero", PRESS_ARGUMENTS)
    assert "asked for the grant's change" in await cluster.refused("keep_change", {"grant": grant})
    cluster.start()
    await cluster.grants.tick()
    assert cluster.replicas() == 3
    assert cluster.board.grants[-1].outcome == "undone"


@each_tool
async def test_a_kept_change_stays_until_the_operator_revokes_it(
    tool: str,
    target: str,
    arguments: dict[str, Any],
    path: str,
    cluster: Cluster,
    caplog: pytest.LogCaptureFixture,
) -> None:
    grant = (await cluster.ask(tool, target))["grant"]
    undo = (await cluster.call(tool, arguments))["undo"]
    answer = await cluster.call("keep_change", {"grant": grant})
    assert answer == {"grant": grant, "undo": undo, "outcome": "kept"}
    assert (events(caplog)[-1]["event"], events(caplog)[-1]["outcome"]) == ("keep_change", "kept")
    changed = copy.deepcopy(cluster.objects)
    await cluster.grants.tick()
    assert (cluster.board.grants[-1].undo, cluster.board.grants[-1].outcome) == (undo, "kept")
    # Neither its expiry nor the item's close undoes it, also in another process.
    cluster.end(grant, "expired")
    await cluster.grants.tick()
    cluster.end(grant, "closed")
    cluster.start()
    for _ in range(3):
        await cluster.grants.tick()
    assert cluster.objects == changed != OBJECTS
    last = cluster.board.grants[-1]
    assert (last.ended, last.outcome) == ("expired", "kept")
    # The board was told of the outcome and of the end once each.
    assert [sent.outcome for sent in cluster.board.grants] == [None, "kept", "kept"]
    cluster.board.closed = []
    cluster.end(grant, "revoked")
    await cluster.grants.tick()
    assert cluster.objects == OBJECTS
    assert (cluster.held().outcome, cluster.board.grants[-1].outcome) == ("undone", "undone")
    assert (events(caplog)[-1]["why"], events(caplog)[-1]["outcome"]) == ("revoked", "restored")


async def test_a_change_kept_when_the_item_closes_stays(cluster: Cluster) -> None:
    grant = await cluster.scale()
    await cluster.call("keep_change", {"grant": grant})
    cluster.end(grant, "closed")
    for _ in range(2):
        await cluster.grants.tick()
    assert cluster.replicas() == 0
    last = cluster.board.grants[-1]
    assert (last.ended, last.outcome) == ("claim-ended", "kept")


async def test_a_run_may_undo_what_it_kept(cluster: Cluster) -> None:
    grant = await cluster.scale()
    await cluster.call("keep_change", {"grant": grant})
    # A second call under the grant says that no undo is due.
    assert (await cluster.call("scale-to-zero", PRESS_ARGUMENTS))["undone_at"] is None
    # Marked twice is marked once.
    assert (await cluster.call("keep_change", {"grant": grant}))["outcome"] == "kept"
    cluster.end(grant, "expired")
    await cluster.grants.tick()
    assert (await cluster.call("undo_change", {"grant": grant}))["outcome"] == "undone"
    assert cluster.replicas() == 3
    await cluster.grants.tick()
    assert cluster.board.grants[-1].outcome == "undone"


@each_end
async def test_a_change_that_is_due_is_not_kept(why: str, cluster: Cluster) -> None:
    grant = await cluster.scale()
    # No tick between the end and the call: the call reads the clock and the board itself.
    cluster.end(grant, why)
    told = await cluster.refused("keep_change", {"grant": grant})
    assert told.startswith("refused: ")
    assert cluster.held().outcome is None
    await cluster.grants.tick()
    assert cluster.replicas() == 3


async def test_a_change_is_not_kept_while_the_board_or_the_table_does_not_allow_it(
    cluster: Cluster,
) -> None:
    grant = await cluster.scale()
    cluster.board.revoked = BoardError("no route")
    told = await cluster.refused("keep_change", {"grant": grant})
    assert "could not be asked for the revokes" in told
    cluster.board.revoked = []
    cluster.start(shipped())
    assert "never allows scale-to-zero" in await cluster.refused("keep_change", {"grant": grant})
    assert cluster.held().outcome is None
    # The table does not stop an undo.
    assert (await cluster.call("undo_change", {"grant": grant}))["outcome"] == "undone"


async def test_a_grant_no_approver_made_keeps_nothing_once_the_row_needs_one(
    cluster: Cluster,
) -> None:
    grant = await cluster.scale()
    cluster.start(load('[work]\nscale-to-zero = { decision = "approver", max_minutes = 60 }\n'))
    told = await cluster.refused("keep_change", {"grant": grant})
    assert "now leaves scale-to-zero to an approver" in told
    assert cluster.held().outcome is None
    # An approver's grant does, under the same row.
    store = Store(cluster.directory)
    store.save(cluster.held().model_copy(update={"granted_by": "approver 20261222-approver-01"}))
    cluster.start(load('[work]\nscale-to-zero = { decision = "approver", max_minutes = 60 }\n'))
    assert (await cluster.call("keep_change", {"grant": grant}))["outcome"] == "kept"


@each_settle
async def test_a_run_settles_its_own_changes_only(
    settle: str, cluster: Cluster, caplog: pytest.LogCaptureFixture
) -> None:
    grant = await cluster.scale()
    cluster.token = OTHER_TOKEN
    for asked_for in (grant, "never-a-grant"):
        told = await cluster.refused(settle, {"grant": asked_for})
        assert "your run has no grant with this ID" in told
        event = events(caplog)[-1]
        assert (event["event"], event["grant"], event["outcome"]) == (settle, None, "refused")
    # Nor once its claim has ended.
    cluster.token = TOKEN
    cluster.board.answers[TOKEN] = ENDED
    assert "the claim may have ended" in await cluster.refused(settle, {"grant": grant})
    assert (events(caplog)[-1]["run"], events(caplog)[-1]["outcome"]) == (RUN, "refused")
    assert (cluster.replicas(), cluster.held().due, cluster.held().outcome) == (0, None, None)


@each_settle
async def test_a_grant_with_no_change_has_nothing_to_settle(settle: str, cluster: Cluster) -> None:
    unused = (await cluster.ask("scale-to-zero", PRESS))["grant"]
    assert "nothing that has an undo" in await cluster.refused(settle, {"grant": unused})
    restart = (await cluster.ask("rollout-restart", PRESS))["grant"]
    assert "nothing that has an undo" in await cluster.refused(settle, {"grant": restart})
    assert cluster.calls == []


@each_settle
async def test_what_the_store_does_not_take_is_not_settled(
    settle: str, cluster: Cluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    grant = await cluster.scale()

    def full(self: Store, grant: Grant) -> None:
        raise StoreError("OSError")

    with monkeypatch.context() as patched:
        patched.setattr(Store, "save", full)
        told = await cluster.refused(settle, {"grant": grant})
    assert told.startswith("refused: ") and "could not be stored" in told
    assert (cluster.replicas(), cluster.held().due, cluster.held().outcome) == (0, None, None)


async def test_a_sooner_undo_waits_for_another_grant(cluster: Cluster) -> None:
    first, _ = await two_scales(cluster)
    cluster.token = TOKEN
    assert (await cluster.call("undo_change", {"grant": first}))["outcome"] == "waiting"
    await cluster.grants.tick()
    assert cluster.replicas() == 0
    assert "asked for the grant's change" in await cluster.refused("scale-to-zero", PRESS_ARGUMENTS)
    cluster.now += timedelta(minutes=30)
    await cluster.grants.tick()
    assert cluster.replicas() == 3
    assert [grant.outcome for grant in cluster.all_held()] == ["undone", "undone"]


async def test_a_change_one_grant_keeps_stays_for_every_grant_that_made_it(
    cluster: Cluster,
) -> None:
    first, second = await two_scales(cluster)
    await cluster.call("keep_change", {"grant": second})
    await cluster.grants.tick()
    assert [grant.outcome for grant in cluster.all_held()] == [None, "kept"]
    # The first is due, and the target is not put back under the second. The board gets an
    # outcome for it, or it would list it as closed for ever.
    cluster.end(first, "closed")
    for _ in range(3):
        await cluster.grants.tick()
    assert cluster.replicas() == 0
    assert [grant.outcome for grant in cluster.all_held()] == ["kept", "kept"]
    assert [sent.outcome for sent in cluster.board.grants if sent.id == first][-1] == "kept"
    assert len([sent for sent in cluster.board.grants if sent.outcome]) == 2
    # It stayed by the second one's word, so it goes with that.
    cluster.board.closed = []
    assert (await cluster.call("undo_change", {"grant": second}))["outcome"] == "undone"
    assert cluster.replicas() == 3
    assert [grant.outcome for grant in cluster.all_held()] == ["undone", "undone"]


@pytest.mark.parametrize("which", [0, 1])
async def test_a_revoke_of_any_of_its_grants_undoes_a_kept_change(
    which: int, cluster: Cluster
) -> None:
    grants = await two_scales(cluster)
    await cluster.call("keep_change", {"grant": grants[1]})
    cluster.now += timedelta(minutes=30)
    await cluster.grants.tick()
    assert (cluster.replicas(), [each.outcome for each in cluster.all_held()]) == (0, ["kept"] * 2)
    cluster.board.revoked = [grants[which]]
    await cluster.grants.tick()
    assert cluster.replicas() == 3
    assert [each.outcome for each in cluster.all_held()] == ["undone", "undone"]


async def test_a_kept_change_that_was_replaced_since_does_not_hold_a_later_one(
    cluster: Cluster, caplog: pytest.LogCaptureFixture
) -> None:
    kept = await cluster.scale()
    await cluster.call("keep_change", {"grant": kept})
    cluster.now += timedelta(minutes=20)
    await cluster.grants.tick()
    # Someone scaled the press up again.
    cluster.objects[SCALE] = {"kind": "Scale", "spec": {"replicas": 5}}
    cluster.token = OTHER_TOKEN
    later = await cluster.scale()
    replaced = events(caplog)[-2]
    assert (replaced["event"], replaced["grant"]) == ("undo", kept)
    assert (replaced["why"], replaced["outcome"]) == ("replaced", "not-needed")
    assert [grant.before for grant in cluster.all_held()] == [{"replicas": 3}, {"replicas": 5}]
    cluster.now += timedelta(minutes=10)
    await cluster.grants.tick()
    assert cluster.replicas() == 5
    assert {sent.id: sent.outcome for sent in cluster.board.grants} == {
        kept: "undone",
        later: "undone",
    }


async def test_a_later_change_of_a_target_that_is_kept_leaves_it_so(cluster: Cluster) -> None:
    kept = await cluster.scale()
    await cluster.call("keep_change", {"grant": kept})
    cluster.now += timedelta(minutes=20)
    await cluster.grants.tick()
    cluster.token = OTHER_TOKEN
    await cluster.scale()
    assert [grant.before for grant in cluster.all_held()] == [{"replicas": 3}] * 2
    cluster.now += timedelta(minutes=10)
    await cluster.grants.tick()
    assert cluster.replicas() == 0
    assert [grant.outcome for grant in cluster.all_held()] == ["kept", "kept"]
