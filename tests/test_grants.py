"""Grants, end to end: a run asks through the MCP, an action tool calls the API under the
grant, and the board, the clock, the store and the table each take it away again. Every name
here is invented."""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from prometheus_client import CollectorRegistry

from factory_gateway.approver import Approvals
from factory_gateway.board import BoardError, BoardRefused, TokenAnswer
from factory_gateway.grants import Grants
from factory_gateway.identity import Identities
from factory_gateway.kube import Kube
from factory_gateway.policy import Policy, load, shipped
from factory_gateway.prometheus import Prometheus
from factory_gateway.server import build_server
from factory_gateway.store import Grant, Store, StoreError
from tests.test_identity import CLAIMED, ENDED, TOKEN, FakeBoard
from tests.test_kube import CRONJOB
from tests.test_server import AUTO, NO_DATABASE, NO_WEB, RUN, WHY

NOW = datetime(2026, 12, 22, 10, 0, 0, 700_000, tzinfo=UTC)
OTHER_TOKEN = "gateway-token-of-another-run-0123456789abcd"
OTHER = TokenAnswer("claimed", "gateway", "20261222-work-02", "work", "bcdefghi")
PRESS = "widgets/deployment/press"
RESTART = {"namespace": "widgets", "resource": "deployment", "name": "press"}
RESTARTED = "PATCH /apis/apps/v1/namespaces/widgets/deployments/press"

# Each action tool: the target it is granted for, its arguments and the calls it makes.
ACTIONS: list[tuple[str, str, dict[str, Any], list[str]]] = [
    ("rollout-restart", PRESS, RESTART, [RESTARTED]),
    (
        "create-job",
        "widgets/nightly/nightly-manual-1",
        {"namespace": "widgets", "cronjob": "nightly", "job": "nightly-manual-1"},
        [
            "GET /apis/batch/v1/namespaces/widgets/cronjobs/nightly",
            "POST /apis/batch/v1/namespaces/widgets/jobs",
        ],
    ),
    (
        "annotate",
        "argocd/widgets",
        {"application": "widgets"},
        ["PATCH /apis/argoproj.io/v1alpha1/namespaces/argocd/applications/widgets"],
    ),
    (
        "annotate",
        "argocd/widgets/hard",
        {"application": "widgets", "hard": True},
        ["PATCH /apis/argoproj.io/v1alpha1/namespaces/argocd/applications/widgets"],
    ),
]
each_action = pytest.mark.parametrize(("tool", "target", "arguments", "calls"), ACTIONS)


def sample(*values: str) -> httpx.Response:
    """Prometheus's answer to an instant query, with one sample per value."""
    result: list[dict[str, Any]] = [
        {"metric": {}, "value": [1798279936.1, value]} for value in values
    ]
    data: dict[str, Any] = {"resultType": "vector", "result": result}
    return httpx.Response(200, json={"status": "success", "data": data})


class World:
    """A gateway on one store, with a board, a clock and an API server of its own."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory
        self.board = FakeBoard()
        self.board.answers = {TOKEN: CLAIMED, OTHER_TOKEN: OTHER}
        self.token = TOKEN
        self.now = NOW
        self.calls: list[str] = []
        self.api_answer: httpx.Response | Exception | None = None
        self.queries: list[str] = []
        self.metrics_answer: httpx.Response | Exception = sample("3")
        self.fetcher = NO_WEB
        self.databases = NO_DATABASE
        self.start()

    def start(self, policy: Policy = AUTO) -> None:
        """The gateway's process starts, on what the store holds."""
        api = httpx.AsyncClient(
            transport=httpx.MockTransport(self._api), base_url="https://10.96.0.1:443"
        )
        kube = Kube(api, lambda: "token")
        store = Store(self.directory)
        self.grants = Grants(store, self.board, kube, lambda: self.now)
        metrics_api = httpx.AsyncClient(
            transport=httpx.MockTransport(self._metrics), base_url="http://prometheus.example:9090"
        )
        self.registry = CollectorRegistry()
        self.prometheus = Prometheus(metrics_api, self.registry)
        self.approvals = Approvals(
            store, self.board, self.grants, policy, self.prometheus, lambda: self.now
        )
        identities = Identities(self.board, self.registry, claim_ended=self._claim_ended)
        self.server = build_server(
            identities,
            self.board,
            policy,
            self.grants,
            self.approvals,
            kube,
            self.fetcher,
            self.databases,
            bearer=lambda: self.token,
        )

    def _claim_ended(self, run: str) -> None:
        """As __main__.py wires it."""
        self.grants.claim_ended(run)
        self.approvals.claim_ended(run)

    async def _metrics(self, request: httpx.Request) -> httpx.Response:
        """Prometheus, which answers every query with the same number."""
        self.queries.append(request.url.params["query"])
        if isinstance(self.metrics_answer, Exception):
            raise self.metrics_answer
        return self.metrics_answer

    async def _api(self, request: httpx.Request) -> httpx.Response:
        self.calls.append(f"{request.method} {request.url.path}")
        if isinstance(self.api_answer, Exception):
            raise self.api_answer
        if self.api_answer is not None:
            return self.api_answer
        return httpx.Response(200, json=CRONJOB if request.method == "GET" else {})

    async def call(self, tool: str, arguments: dict[str, Any]) -> dict[str, Any]:
        async with Client(self.server) as client:
            result = await client.call_tool(tool, arguments)
        answer: dict[str, Any] | None = result.structured_content
        assert answer is not None
        return answer

    async def refused(self, tool: str, arguments: dict[str, Any]) -> str:
        with pytest.raises(ToolError) as raised:
            await self.call(tool, arguments)
        return str(raised.value)

    async def ask(
        self, capability: str = "rollout-restart", target: str = PRESS, minutes: int = 10
    ) -> dict[str, Any]:
        return await self.call("request_action", asked(capability, target, minutes))

    def held(self) -> Grant:
        """The one grant the store holds, as it is on disk."""
        [grant] = Store(self.directory).load()
        return grant

    def ends_sent(self) -> list[tuple[str, str | None]]:
        return [(grant.id, grant.ended) for grant in self.board.grants if grant.ended]


def asked(capability: str, target: str, minutes: int = 10) -> dict[str, Any]:
    return {
        "capability": capability,
        "target": target,
        "justification": WHY,
        "time_limit_minutes": minutes,
    }


@pytest.fixture
def world(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> World:
    caplog.set_level(logging.INFO)
    return World(tmp_path)


def events(caplog: pytest.LogCaptureFixture) -> list[dict[str, Any]]:
    return [
        json.loads(record.getMessage())
        for record in caplog.records
        if record.name == "factory_gateway.events"
    ]


# ---- a grant is made ----


async def test_an_allowed_request_gets_a_stored_grant_that_the_board_has(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    answer = await world.ask(minutes=60)
    grant = world.held()
    assert answer == {
        "grant": grant.id,
        "capability": "rollout-restart",
        "target": PRESS,
        "expires": "2026-12-22T11:00:00+00:00",
        "recorded": True,
    }
    assert grant.expires <= NOW + timedelta(minutes=60)
    assert grant == Grant(
        id=grant.id,
        run=RUN,
        stage="work",
        item="abcdefgh",
        capability="rollout-restart",
        target=PRESS,
        justification=WHY,
        granted_by="policy work.rollout-restart",
        granted_at=NOW,
        minutes=60,
        expires=datetime(2026, 12, 22, 11, 0, 0, tzinfo=UTC),
        undo=None,
        recorded=True,
    )
    # Sent once, and not recorded as wanted.
    assert world.board.grants == [grant.model_copy(update={"recorded": False})]
    assert world.board.refusals == []
    assert world.calls == []
    assert events(caplog) == [
        {
            "event": "request_action",
            "run": RUN,
            "stage": "work",
            "item": "abcdefgh",
            "capability": "rollout-restart",
            "target": PRESS,
            "grant": grant.id,
            "outcome": "granted",
            "recorded": True,
        }
    ]
    assert WHY not in caplog.text


@pytest.mark.parametrize(
    "url",
    ["https://example.com/press/manual?page=2/3#oil", "https://example.com/" + "a" * 1980],
    ids=["url", "longest-url"],
)
async def test_an_allowed_web_fetch_gets_a_grant_that_holds_the_whole_url(
    url: str, world: World, caplog: pytest.LogCaptureFixture
) -> None:
    answer = await world.ask("web-fetch", url)
    grant = world.held()
    assert (grant.capability, grant.target) == ("web-fetch", url)
    assert (grant.granted_by, grant.recorded) == ("policy work.web-fetch", True)
    assert (answer["grant"], answer["target"], answer["recorded"]) == (grant.id, url, True)
    assert [(sent.id, sent.target) for sent in world.board.grants] == [(grant.id, url)]
    assert world.board.refusals == []
    [event] = events(caplog)
    assert (event["outcome"], event["grant"], event["target"]) == ("granted", grant.id, url)
    # The grant ends as any does, with nothing to undo.
    world.now += timedelta(minutes=10)
    await world.grants.tick()
    assert world.ends_sent() == [(grant.id, "expired")]
    assert world.calls == []


async def test_a_longer_time_limit_than_the_row_s_is_refused(world: World) -> None:
    told = await world.refused("request_action", asked("rollout-restart", PRESS, 61))
    assert "for at most 60 minutes" in told
    assert Store(world.directory).load() == []
    assert world.board.grants == []
    assert world.board.refusals == [(RUN, "rollout-restart", WHY, PRESS)]


async def test_a_grant_the_store_does_not_take_is_not_made(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    def full(self: Store, grant: Grant) -> None:
        raise StoreError("OSError")

    monkeypatch.setattr(Store, "save", full)
    told = await world.refused("request_action", asked("rollout-restart", PRESS))
    assert "could not store the grant" in told
    assert world.board.grants == []
    assert "no grant for this capability" in await world.refused("rollout-restart", RESTART)
    assert world.calls == []


async def test_a_grant_the_board_refuses_is_not_made(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    world.board.state = BoardRefused(f"record_grant: input_value='{WHY}'")
    told = await world.refused("request_action", asked("rollout-restart", PRESS))
    assert "the board did not take the grant" in told
    world.board.state = "live"
    assert "did not take the grant" in await world.refused("rollout-restart", RESTART)
    # It is not sent again, by this process or by the next.
    await world.grants.tick()
    world.start()
    await world.grants.tick()
    assert len(world.board.grants) == 1
    assert world.calls == []
    assert WHY not in caplog.text


async def test_a_grant_the_board_does_not_have_yet_works_once_it_does(world: World) -> None:
    world.board.state = BoardError("record_grant: no route")
    answer = await world.ask()
    assert answer["recorded"] is False
    assert "has not recorded the grant yet" in await world.refused("rollout-restart", RESTART)
    await world.grants.tick()
    assert "has not recorded the grant yet" in await world.refused("rollout-restart", RESTART)
    assert world.calls == []
    world.board.state = "live"
    await world.grants.tick()
    assert (await world.call("rollout-restart", RESTART))["grant"] == answer["grant"]
    assert world.calls == [RESTARTED]
    # The board has it now, so it is not sent again.
    sent = len(world.board.grants)
    await world.grants.tick()
    assert len(world.board.grants) == sent


async def test_a_grant_that_was_revoked_before_the_board_answered_is_not_made(
    world: World,
) -> None:
    world.board.state = "revoked"
    told = await world.refused("request_action", asked("rollout-restart", PRESS))
    assert "the board did not take the grant" in told
    await world.grants.tick()
    assert world.ends_sent() == [(world.held().id, "revoked")]


# ---- an action tool, under a grant ----


@each_action
async def test_each_action_tool_makes_its_call_under_its_grant(
    tool: str,
    target: str,
    arguments: dict[str, Any],
    calls: list[str],
    world: World,
    caplog: pytest.LogCaptureFixture,
) -> None:
    grant = (await world.ask(tool, target))["grant"]
    answer = await world.call(tool, arguments)
    assert (answer["grant"], answer["outcome"]) == (grant, "succeeded")
    assert world.calls == calls
    event = events(caplog)[-1]
    assert event == {
        "event": "action",
        "call": event["call"],
        "run": RUN,
        "stage": "work",
        "item": "abcdefgh",
        "capability": tool,
        "target": target,
        "grant": grant,
        "granted_by": f"policy work.{tool}",
        "outcome": "succeeded",
    }
    assert WHY not in caplog.text


@pytest.mark.parametrize(
    ("answer", "says"),
    [
        (httpx.Response(403, json={"message": "denied by gateway-guard"}), "denied by"),
        (httpx.ReadTimeout("timed out"), "may have taken effect"),
    ],
)
async def test_a_call_the_api_does_not_answer_well_has_failed_and_is_made_once(
    answer: httpx.Response | Exception, says: str, world: World, caplog: pytest.LogCaptureFixture
) -> None:
    await world.ask()
    world.api_answer = answer
    told = await world.refused("rollout-restart", RESTART)
    assert told.startswith("failed: ") and says in told
    assert world.calls == [RESTARTED]
    assert events(caplog)[-1]["outcome"] == "failed"


# ---- an action tool, without one ----


@each_action
async def test_no_action_tool_calls_anything_without_a_grant(
    tool: str,
    target: str,
    arguments: dict[str, Any],
    calls: list[str],
    world: World,
    caplog: pytest.LogCaptureFixture,
) -> None:
    assert "no grant for this capability and target" in await world.refused(tool, arguments)
    assert world.calls == []
    [event] = events(caplog)
    assert event == {
        "event": "action",
        "call": event["call"],
        "run": RUN,
        "stage": "work",
        "item": "abcdefgh",
        "capability": tool,
        "target": target,
        "grant": None,
        "granted_by": None,
        "outcome": "refused",
    }


@pytest.mark.parametrize(
    ("tool", "arguments"),
    [
        # Another workload, another kind of it, another namespace.
        ("rollout-restart", RESTART | {"name": "mill"}),
        ("rollout-restart", RESTART | {"resource": "statefulset"}),
        ("rollout-restart", RESTART | {"namespace": "gears"}),
        # Another capability, on names that look like the target's.
        ("create-job", {"namespace": "widgets", "cronjob": "deployment", "job": "press"}),
        ("annotate", {"application": "press"}),
    ],
)
async def test_a_grant_is_for_its_own_capability_and_target_only(
    tool: str, arguments: dict[str, Any], world: World
) -> None:
    await world.ask()
    assert "no grant for this" in await world.refused(tool, arguments)
    assert world.calls == []


async def test_a_plain_refresh_s_grant_is_not_one_for_a_hard_refresh(world: World) -> None:
    await world.ask("annotate", "argocd/widgets")
    hard = {"application": "widgets", "hard": True}
    assert "no grant for this" in await world.refused("annotate", hard)
    assert world.calls == []


async def test_a_grant_is_for_its_own_run_only(world: World) -> None:
    await world.ask()
    world.token = OTHER_TOKEN
    assert "no grant for this" in await world.refused("rollout-restart", RESTART)
    assert world.calls == []


@pytest.mark.parametrize(
    ("tool", "target", "arguments"),
    [
        ("rollout-restart", "monitoring/deployment/press", RESTART | {"namespace": "monitoring"}),
        (
            "create-job",
            "velero/nightly/nightly-manual-1",
            {"namespace": "velero", "cronjob": "nightly", "job": "nightly-manual-1"},
        ),
    ],
)
async def test_a_protected_namespace_is_refused_to_a_request_and_to_a_call(
    tool: str,
    target: str,
    arguments: dict[str, Any],
    world: World,
    caplog: pytest.LogCaptureFixture,
) -> None:
    assert "a protected namespace" in await world.refused("request_action", asked(tool, target))
    assert world.board.grants == []
    # Even with a grant in the store that should never have been there.
    await world.ask()
    Store(world.directory).save(
        world.held().model_copy(update={"id": "planted", "capability": tool, "target": target})
    )
    world.start()
    assert "a protected namespace" in await world.refused(tool, arguments)
    assert world.calls == []
    # What fails its check is not logged.
    assert events(caplog)[-1]["target"] is None


async def test_a_bad_argument_is_a_refused_call_and_is_not_quoted(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    told = await world.refused("rollout-restart", RESTART | {"name": "The Press"})
    assert "fails the gateway's check" in told
    [event] = events(caplog)
    assert (event["outcome"], event["target"]) == ("refused", None)
    assert "The Press" not in caplog.text


@pytest.mark.parametrize(
    ("policy", "says"),
    [
        (shipped(), "never allows rollout-restart"),
        (load('[work]\nrollout-restart = { decision = "auto", max_minutes = 9 }'), "at most 9"),
        (
            load(
                '[work]\nrollout-restart = { decision = "auto", max_minutes = 60, '
                'arguments = { namespace = ["gears"] } }'
            ),
            "does not allow this namespace",
        ),
    ],
)
async def test_the_current_table_decides_about_a_grant_made_before(
    policy: Policy, says: str, world: World, caplog: pytest.LogCaptureFixture
) -> None:
    grant = (await world.ask())["grant"]
    world.start(policy)
    assert says in await world.refused("rollout-restart", RESTART)
    assert world.calls == []
    event = events(caplog)[-1]
    assert (event["grant"], event["outcome"]) == (grant, "refused")


# ---- how a grant ends ----


async def test_an_expired_grant_calls_nothing_and_its_end_is_sent_once(world: World) -> None:
    grant = (await world.ask(minutes=10))["grant"]
    world.now = datetime(2026, 12, 22, 10, 9, 59, tzinfo=UTC)
    await world.call("rollout-restart", RESTART)
    await world.grants.tick()
    assert world.ends_sent() == []
    world.now = datetime(2026, 12, 22, 10, 10, 0, tzinfo=UTC)
    assert "the grant has expired" in await world.refused("rollout-restart", RESTART)
    for _ in range(3):
        await world.grants.tick()
    assert world.ends_sent() == [(grant, "expired")]
    assert "the grant has expired" in await world.refused("rollout-restart", RESTART)
    assert world.calls == [RESTARTED]


async def test_a_revoke_stops_the_next_call_and_its_end_is_sent_once(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    grant = (await world.ask())["grant"]
    # No tick between the revoke and the call: the call reads the revokes itself.
    world.board.revoked = [grant, "a-grant-the-store-does-not-hold"]
    assert "the operator revoked the grant" in await world.refused("rollout-restart", RESTART)
    event = events(caplog)[-1]
    assert (event["grant"], event["outcome"]) == (grant, "refused")
    for _ in range(3):
        await world.grants.tick()
    assert world.ends_sent() == [(grant, "revoked")]
    # The board lists it no more, and it stays revoked.
    world.board.revoked = []
    assert "the operator revoked the grant" in await world.refused("rollout-restart", RESTART)
    assert world.calls == []


async def test_a_revoke_counts_when_the_store_can_t_take_it(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    grant = (await world.ask())["grant"]
    world.board.revoked = [grant]

    def full(self: Store, grant: Grant) -> None:
        raise StoreError("OSError")

    with monkeypatch.context() as patched:
        patched.setattr(Store, "save", full)
        assert "revoked the grant" in await world.refused("rollout-restart", RESTART)
        # The board is not told of an end the store does not have, so it lists it still.
        await world.grants.tick()
    assert world.calls == []
    assert world.ends_sent() == []
    await world.grants.tick()
    assert world.ends_sent() == [(grant, "revoked")]


async def test_a_tick_reads_a_revoke_without_a_call(world: World) -> None:
    grant = (await world.ask())["grant"]
    world.board.revoked = [grant]
    await world.grants.tick()
    assert world.ends_sent() == [(grant, "revoked")]
    assert world.held().ended == "revoked"


async def test_the_claim_s_end_ends_the_grant(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    grant = (await world.ask())["grant"]
    world.board.answers[TOKEN] = ENDED
    assert "the claim may have ended" in await world.refused("rollout-restart", RESTART)
    # The board still says whose token it is, so the event does too.
    event = events(caplog)[-1]
    assert (event["run"], event["item"], event["outcome"]) == (RUN, "abcdefgh", "refused")
    await world.grants.tick()
    assert world.ends_sent() == [(grant, "claim-ended")]
    assert world.calls == []


async def test_the_item_s_close_ends_the_grant_without_a_call(world: World) -> None:
    grant = (await world.ask())["grant"]
    world.board.closed = [grant]
    for _ in range(3):
        await world.grants.tick()
    assert world.ends_sent() == [(grant, "claim-ended")]
    assert world.calls == []


@pytest.mark.parametrize("unasked", ["whose_token", "list_revokes"])
async def test_a_call_is_refused_while_the_board_can_t_be_asked(
    unasked: str, world: World, caplog: pytest.LogCaptureFixture
) -> None:
    grant = (await world.ask())["grant"]
    down = BoardError("no route")
    if unasked == "whose_token":
        world.board.answers[TOKEN] = down
    else:
        world.board.revoked = down
    assert (await world.refused("rollout-restart", RESTART)).startswith("refused: ")
    assert world.calls == []
    # Without the board the gateway does not know which run called.
    known = unasked == "list_revokes"
    event = events(caplog)[-1]
    assert (event["run"], event["grant"]) == ((RUN, grant) if known else (None, None))
    assert event["outcome"] == "refused"
    # The grant is as it was once the board answers again.
    world.board.answers[TOKEN] = CLAIMED
    world.board.revoked = []
    await world.call("rollout-restart", RESTART)
    assert world.calls == [RESTARTED]


async def test_an_end_the_board_did_not_take_is_sent_again(world: World) -> None:
    grant = (await world.ask())["grant"]
    world.now += timedelta(minutes=10)
    world.board.state = BoardError("record_grant: no route")
    await world.grants.tick()
    await world.grants.tick()
    assert world.ends_sent() == [(grant, "expired")] * 2
    # Another process sends it too, since the store knows that it is owed.
    world.board.state = "live"
    world.start()
    await world.grants.tick()
    await world.grants.tick()
    assert world.ends_sent() == [(grant, "expired")] * 3


async def test_a_gateway_with_no_grant_asks_the_board_nothing(world: World) -> None:
    await world.grants.tick()
    assert (world.board.revokes_read, world.board.grants) == (0, [])


# ---- the store ----


async def test_a_grant_and_a_revoke_survive_a_restart(world: World) -> None:
    kept = (await world.ask())["grant"]
    await world.ask("annotate", "argocd/widgets")
    world.board.revoked = [world.board.grants[-1].id]
    await world.grants.tick()
    # The board has the revoked one's end, so it does not list it to the new process.
    world.board.revoked = []
    world.start()
    assert (await world.call("rollout-restart", RESTART))["grant"] == kept
    told = await world.refused("annotate", {"application": "widgets"})
    assert "the operator revoked the grant" in told
    assert world.calls == [RESTARTED]


async def test_a_stored_grant_that_can_t_be_read_is_not_honoured(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    grant = (await world.ask())["grant"]
    (world.directory / "grants" / f"{grant}.json").write_text('{"id": "half')
    world.start()
    assert "no grant for this" in await world.refused("rollout-restart", RESTART)
    assert f"the stored grant {grant}.json can't be read" in caplog.text


async def test_the_store_keeps_each_event_and_no_token(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    await world.ask()
    await world.call("rollout-restart", RESTART)
    await world.refused("annotate", {"application": "widgets"})
    lines = (world.directory / "events.jsonl").read_text().splitlines()
    kept = [json.loads(line) for line in lines]
    assert [event.pop("at") for event in kept] == [NOW.isoformat()] * 3
    assert kept == events(caplog)
    for path in world.directory.rglob("*"):
        if path.is_file():
            assert TOKEN not in path.read_text()
    assert WHY not in "".join(lines)
