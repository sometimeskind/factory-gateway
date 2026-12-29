"""The runs' MCP: who gets past its sign-in over HTTP, and what each tool answers."""

from __future__ import annotations

import json
import logging
import tempfile
from collections.abc import AsyncGenerator, Generator
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from prometheus_client import CollectorRegistry

from factory_gateway.actions import Annotate
from factory_gateway.approver import Approvals
from factory_gateway.board import BoardError, BoardRefused, TokenAnswer
from factory_gateway.database import Connection, Databases
from factory_gateway.grants import Grants
from factory_gateway.identity import Identities
from factory_gateway.kube import Kube
from factory_gateway.policy import Policy, load, shipped
from factory_gateway.prometheus import Prometheus
from factory_gateway.server import RunTokens, build_server
from factory_gateway.store import Store
from factory_gateway.web import Fetcher
from tests.test_identity import BOARD_TOKEN, CLAIMED, ENDED, TOKEN, FakeBoard

BASE = "http://gateway.test"
ACCEPT = {"Accept": "application/json, text/event-stream", "Content-Type": "application/json"}
INIT: dict[str, Any] = {
    "jsonrpc": "2.0",
    "id": 1,
    "method": "initialize",
    "params": {
        "protocolVersion": "2025-06-18",
        "capabilities": {},
        "clientInfo": {"name": "test", "version": "0"},
    },
}
WHOAMI: dict[str, Any] = {
    "jsonrpc": "2.0",
    "id": 2,
    "method": "tools/call",
    "params": {"name": "whoami", "arguments": {}},
}


def bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def no_connection() -> httpx.AsyncBaseTransport:
    raise AssertionError("a test has no internet")


# For a server whose web-fetch is not what is tested. test_web.py has its own.
NO_WEB = Fetcher(no_connection)


def no_database(database: str) -> Connection:
    raise AssertionError("a test has no Postgres")


# Likewise for database-metadata, which test_database.py tests. The names are its own.
NO_DATABASE = Databases(no_database, ("gears", "widgets"))


def built(identities: Identities, board: FakeBoard, policy: Policy, **options: Any) -> Any:
    """The server on an empty store. Its way to the cluster is a real client's, which the
    `http_calls` fixture sees."""
    kube = Kube(httpx.AsyncClient(base_url="https://10.96.0.1:443"), lambda: "token")
    store = Store(Path(tempfile.mkdtemp()))
    grants = Grants(store, board, kube)
    prometheus = Prometheus(
        httpx.AsyncClient(base_url="http://prometheus.example:9090"), CollectorRegistry()
    )
    approvals = Approvals(store, board, grants, policy, prometheus)
    return build_server(
        identities, board, policy, grants, approvals, kube, NO_WEB, NO_DATABASE, **options
    )


@asynccontextmanager
async def served(keep: float = 5.0) -> AsyncGenerator[tuple[httpx.AsyncClient, FakeBoard]]:
    board = FakeBoard()
    board.answers[TOKEN] = CLAIMED
    board.answers[BOARD_TOKEN] = TokenAnswer("refused", "board")
    identities = Identities(board, CollectorRegistry(), keep)
    server = built(identities, board, shipped(), auth=RunTokens(identities))
    asgi = server.http_app(path="/mcp")
    async with (
        asgi.router.lifespan_context(asgi),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=asgi), base_url=BASE) as client,
    ):
        yield client, board


def rpc(response: httpx.Response) -> dict[str, Any]:
    if response.headers.get("content-type", "").startswith("text/event-stream"):
        data = [line[5:].strip() for line in response.text.splitlines() if line.startswith("data:")]
        return json.loads(data[-1])
    return response.json()


async def session(client: httpx.AsyncClient, token: str) -> dict[str, str]:
    response = await client.post("/mcp", json=INIT, headers=ACCEPT | bearer(token))
    assert response.status_code == 200, response.text
    headers = {"mcp-session-id": response.headers["mcp-session-id"]} | ACCEPT | bearer(token)
    await client.post(
        "/mcp", json={"jsonrpc": "2.0", "method": "notifications/initialized"}, headers=headers
    )
    return headers


async def test_a_run_asks_who_it_is(caplog: pytest.LogCaptureFixture) -> None:
    async with served() as (client, _):
        headers = await session(client, TOKEN)
        with caplog.at_level(logging.INFO, logger="factory_gateway.events"):
            response = await client.post("/mcp", json=WHOAMI, headers=headers)
        result = rpc(response)["result"]
    assert not result.get("isError"), result
    assert json.loads(result["content"][0]["text"]) == {
        "run": "20261222-work-01",
        "stage": "work",
        "item": "abcdefgh",
    }
    event = json.loads(caplog.records[-1].getMessage())
    assert event == {
        "event": "whoami",
        "run": "20261222-work-01",
        "stage": "work",
        "item": "abcdefgh",
    }
    assert TOKEN not in caplog.text


@pytest.mark.parametrize("token", [BOARD_TOKEN, "never-minted-by-the-board", ""])
async def test_any_other_token_gets_no_session(
    token: str, caplog: pytest.LogCaptureFixture
) -> None:
    async with served() as (client, _):
        with caplog.at_level(logging.WARNING):
            response = await client.post("/mcp", json=INIT, headers=ACCEPT | bearer(token))
    assert response.status_code == 401
    if token:
        assert token not in caplog.text
        assert token not in response.text


async def test_no_token_gets_no_session() -> None:
    async with served() as (client, _):
        response = await client.post("/mcp", json=INIT, headers=ACCEPT)
    assert response.status_code == 401


async def test_the_token_is_refused_once_the_claim_has_ended() -> None:
    async with served() as (client, board):
        headers = await session(client, TOKEN)
        assert not rpc(await client.post("/mcp", json=WHOAMI, headers=headers))["result"].get(
            "isError"
        )
        # close_my_item: the board now answers `ended`, and the HTTP layer may still hold
        # its `claimed` answer.
        board.answers[TOKEN] = ENDED
        response = await client.post("/mcp", json=WHOAMI, headers=headers)
        # Refused by the tool's own check, or already at the HTTP layer once it asked again.
        if response.status_code == 200:
            result = rpc(response)["result"]
            assert result["isError"] is True
            assert "claim may have ended" in result["content"][0]["text"]
        else:
            assert response.status_code == 401
        # From then on nothing is kept: the sign-in itself is refused.
        again = await client.post("/mcp", json=INIT, headers=ACCEPT | bearer(TOKEN))
        assert again.status_code == 401


async def test_the_tool_checks_for_itself_whatever_the_http_layer_let_through() -> None:
    board = FakeBoard()
    identities = Identities(board, CollectorRegistry())
    server = built(identities, board, shipped(), bearer=lambda: BOARD_TOKEN)
    async with Client(server) as client:
        with pytest.raises(ToolError, match="not a running run's gateway token"):
            await client.call_tool("whoami", {})
    server = built(identities, board, shipped(), bearer=lambda: None)
    async with Client(server) as client:
        with pytest.raises(ToolError, match="not signed in"):
            await client.call_tool("whoami", {})


async def test_the_tools_and_which_of_them_only_read() -> None:
    board = FakeBoard()
    server = built(Identities(board, CollectorRegistry()), board, shipped())
    async with Client(server) as client:
        tools = await client.list_tools()
    assert {tool.name: tool.annotations and tool.annotations.read_only_hint for tool in tools} == {
        "whoami": True,
        "factory_history": True,
        "request_action": False,
        "request_outcome": False,
        "approval_request": True,
        "approval_verdict": False,
        "rollout-restart": False,
        "create-job": False,
        "annotate": False,
        "scale-to-zero": False,
        "suspend-cronjob": False,
        "pause-sync": False,
        "web-fetch": True,
        "database-metadata": True,
        "undo_change": False,
        "keep_change": False,
    }


# ---- factory_history ----

ASSESS = TokenAnswer("claimed", "gateway", "20261222-assess-01", "assess", "hgfedcba")
SINCE = "2026-12-20T00:00:00+00:00"
HISTORY: dict[str, Any] = {
    "claims": [{"run": "20261221-work-03", "record": {"outcome": "closed"}}],
    "claims_more": False,
    "items": [{"id": "bcdefghi", "result": {"summary": "the press was oiled"}}] * 2,
    "items_more": True,
}
ASKED_BY = {
    "event": "factory_history",
    "run": "20261222-assess-01",
    "stage": "assess",
    "item": "hgfedcba",
}


def history_server(answer: TokenAnswer = ASSESS) -> tuple[Any, FakeBoard]:
    board = FakeBoard()
    board.answers[TOKEN] = answer
    board.history = HISTORY
    identities = Identities(board, CollectorRegistry())
    return built(identities, board, shipped(), bearer=lambda: TOKEN), board


@contextmanager
def every_log_line(caplog: pytest.LogCaptureFixture) -> Generator[None]:
    """FastMCP's lines too: its logger does not propagate, so caplog misses them."""
    fastmcp_log = logging.getLogger("fastmcp")
    fastmcp_log.addHandler(caplog.handler)
    try:
        with caplog.at_level(logging.INFO):
            yield
    finally:
        fastmcp_log.removeHandler(caplog.handler)


def history_events(caplog: pytest.LogCaptureFixture) -> list[dict[str, Any]]:
    return [
        json.loads(record.getMessage())
        for record in caplog.records
        if record.name == "factory_gateway.events"
    ]


async def test_an_assess_run_reads_the_history_as_itself(caplog: pytest.LogCaptureFixture) -> None:
    server, board = history_server()
    asked = {"since": SINCE, "repo": "example/widgets", "issue": 101, "kind": "review"}
    async with Client(server) as client:
        with every_log_line(caplog):
            result = await client.call_tool("factory_history", asked)
    assert result.structured_content == HISTORY
    # The run is the token's, and a filter left out is not sent.
    assert board.history_asked == [("20261222-assess-01", asked)]
    assert history_events(caplog) == [ASKED_BY | {"outcome": "answered", "claims": 1, "items": 2}]
    assert "oiled" not in caplog.text
    assert "example/widgets" not in caplog.text


async def test_a_caller_can_t_name_another_run() -> None:
    server, board = history_server()
    async with Client(server) as client:
        with pytest.raises(ToolError):
            await client.call_tool("factory_history", {"since": SINCE, "run": "20261222-assess-09"})
    assert board.history_asked == []


@pytest.mark.parametrize("answer", [CLAIMED, ENDED, TokenAnswer("refused", "board")])
async def test_no_other_caller_reads_the_history(
    answer: TokenAnswer, caplog: pytest.LogCaptureFixture
) -> None:
    """A run of another stage, a run whose claim ended, a token minted for the board. The
    first is a call by a run the board knows, so it is logged as one; the other two are
    refused tokens, which identity.py logs."""
    server, board = history_server(answer)
    async with Client(server) as client:
        with (
            every_log_line(caplog),
            pytest.raises(ToolError, match=r"for an assess run|not a running run's"),
        ):
            await client.call_tool("factory_history", {"since": SINCE})
    assert board.history_asked == []
    who = {"run": "20261222-work-01", "stage": "work", "item": "abcdefgh"}
    refused = {"event": "factory_history", **who, "outcome": "refused"}
    assert history_events(caplog) == ([refused] if answer is CLAIMED else [])
    assert ("token refused" in caplog.text) is (answer is not CLAIMED)
    assert SINCE not in caplog.text


@pytest.mark.parametrize(
    ("failure", "told", "outcome"),
    [
        (BoardRefused("factory_history: at most 30 days"), "at most 30 days", "refused"),
        (BoardError("factory_history: no route"), "could not be asked: try again", "failed"),
    ],
)
async def test_a_failed_read_says_what_the_run_can_do_and_is_logged_without_its_content(
    failure: BoardError, told: str, outcome: str, caplog: pytest.LogCaptureFixture
) -> None:
    server, board = history_server()
    board.history = failure
    async with Client(server) as client:
        with every_log_line(caplog), pytest.raises(ToolError, match=told) as raised:
            await client.call_tool("factory_history", {"since": SINCE, "repo": "example/widgets"})
    assert "no route" not in str(raised.value)
    assert history_events(caplog) == [ASKED_BY | {"outcome": outcome}]
    # FastMCP logs the failed call by the tool's name: the capture holds its line too.
    assert "Error calling tool 'factory_history'" in caplog.text
    for content in (SINCE, "example/widgets", "30 days", "no route"):
        assert content not in caplog.text


async def test_arguments_that_do_not_fit_are_not_quoted_in_a_log(
    caplog: pytest.LogCaptureFixture,
) -> None:
    server, board = history_server()
    async with Client(server) as client:
        with every_log_line(caplog), pytest.raises(ToolError):
            await client.call_tool("factory_history", {"since": SINCE, "issue": "the-widget-press"})
    assert board.history_asked == []
    assert "Invalid arguments for tool 'factory_history'" in caplog.text
    assert "the-widget-press" not in caplog.text


# ---- request_action ----

RUN = "20261222-work-01"
WHY = "The press holds a stale config."
REQUEST: dict[str, Any] = {
    "capability": "rollout-restart",
    "target": "widgets/deployment/press",
    "justification": WHY,
    "time_limit_minutes": 10,
}
REQUESTED: dict[str, Any] = {
    "event": "request_action",
    "run": RUN,
    "stage": "work",
    "item": "abcdefgh",
    "capability": "rollout-restart",
    "target": "widgets/deployment/press",
    "grant": None,
    "outcome": "refused",
    "recorded": True,
}
# A table of a test's own, which allows a work run every capability but web-search, whose row
# can't.
AUTO = load(
    "[work]\n"
    'rollout-restart = { decision = "auto", max_minutes = 60 }\n'
    'create-job = { decision = "auto", max_minutes = 60 }\n'
    'annotate = { decision = "auto", max_minutes = 60 }\n'
    'scale-to-zero = { decision = "auto", max_minutes = 60 }\n'
    'suspend-cronjob = { decision = "auto", max_minutes = 60 }\n'
    'pause-sync = { decision = "auto", max_minutes = 60 }\n'
    'web-fetch = { decision = "auto", max_minutes = 60 }\n'
    'database-metadata = { decision = "auto", max_minutes = 60 }\n'
)


@pytest.fixture
def http_calls(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Every request any httpx client in the process sends: kube.py has no other way to the
    cluster. The tests' own MCP client is in memory and sends none."""
    sent: list[str] = []

    async def send(_: httpx.AsyncClient, request: httpx.Request, **options: Any) -> httpx.Response:
        sent.append(f"{request.method} {request.url}")
        raise httpx.ConnectError("a test has no cluster")

    monkeypatch.setattr(httpx.AsyncClient, "send", send)
    return sent


def request_server(
    policy: Policy, answer: TokenAnswer | BoardError = CLAIMED
) -> tuple[Any, FakeBoard]:
    board = FakeBoard()
    board.answers[TOKEN] = answer
    identities = Identities(board, CollectorRegistry())
    return built(identities, board, policy, bearer=lambda: TOKEN), board


async def refused(server: Any, caplog: pytest.LogCaptureFixture, **change: Any) -> str:
    """What the run is told: the call is an error, whatever was asked."""
    async with Client(server) as client:
        with every_log_line(caplog), pytest.raises(ToolError) as raised:
            await client.call_tool("request_action", REQUEST | change)
    return str(raised.value)


async def test_the_http_fixture_sees_a_call_to_the_cluster(http_calls: list[str]) -> None:
    async with httpx.AsyncClient(base_url="https://10.96.0.1:443") as api:
        refresh = Annotate(verb="annotate", namespace="argocd", application="widgets")
        with pytest.raises(httpx.ConnectError):
            await Kube(api, lambda: "token").execute(refresh)
    assert len(http_calls) == 1


async def test_a_request_against_a_never_row_is_refused_and_recorded(
    http_calls: list[str], caplog: pytest.LogCaptureFixture
) -> None:
    server, board = request_server(shipped())
    told = await refused(server, caplog)
    assert "the policy table never allows rollout-restart to the stage work" in told
    assert "recorded on the board as wanted" in told
    assert board.refusals == [(RUN, "rollout-restart", WHY, "widgets/deployment/press")]
    assert http_calls == []
    assert history_events(caplog) == [REQUESTED]
    assert WHY not in caplog.text


@pytest.mark.parametrize("policy", [shipped(), AUTO], ids=["shipped", "auto"])
@pytest.mark.parametrize("capability", ["delete", "scale"])
async def test_a_capability_the_gateway_does_not_have_is_refused_and_recorded(
    capability: str, policy: Policy, http_calls: list[str], caplog: pytest.LogCaptureFixture
) -> None:
    server, board = request_server(policy)
    told = await refused(server, caplog, capability=capability, target="widgets/pvc/press-data")
    assert f"the gateway has no capability '{capability}'" in told
    assert board.refusals == [(RUN, capability, WHY, "widgets/pvc/press-data")]
    assert http_calls == []
    # Nothing checked the target, so it is not logged.
    assert history_events(caplog) == [REQUESTED | {"capability": capability, "target": None}]
    assert "press-data" not in caplog.text


@pytest.mark.parametrize(
    ("capability", "target"),
    [
        ("rollout-restart", "monitoring/deployment/press"),
        ("rollout-restart", "argocd/deployment/press"),
        ("create-job", "velero/nightly/nightly-manual-1"),
        ("scale-to-zero", "postgres/statefulset/press"),
        ("suspend-cronjob", "velero/nightly"),
    ],
)
async def test_a_protected_namespace_is_refused_whatever_the_table_says(
    capability: str, target: str, http_calls: list[str], caplog: pytest.LogCaptureFixture
) -> None:
    server, board = request_server(AUTO)
    told = await refused(server, caplog, capability=capability, target=target)
    assert "a protected namespace" in told
    assert board.refusals == [(RUN, capability, WHY, target)]
    assert http_calls == []
    assert history_events(caplog) == [REQUESTED | {"capability": capability, "target": None}]


async def test_a_target_that_fails_its_check_is_recorded_and_not_logged(
    http_calls: list[str], caplog: pytest.LogCaptureFixture
) -> None:
    server, board = request_server(AUTO)
    told = await refused(server, caplog, target="widgets/deployment/The Press")
    assert "fails the gateway's check" in told
    assert board.refusals == [(RUN, "rollout-restart", WHY, "widgets/deployment/The Press")]
    assert http_calls == []
    assert history_events(caplog) == [REQUESTED | {"target": None}]
    assert "The Press" not in caplog.text


@pytest.mark.parametrize(
    "keeps",
    [
        False,
        BoardError("record_refusal: no route"),
        BoardRefused(f"record_refusal: input_value='{WHY}'"),
    ],
    ids=["full", "unreachable", "refused"],
)
async def test_a_request_the_board_does_not_record_stays_refused(
    keeps: bool | BoardError, http_calls: list[str], caplog: pytest.LogCaptureFixture
) -> None:
    server, board = request_server(shipped())
    board.keeps = keeps
    told = await refused(server, caplog)
    assert "never allows" in told
    assert "the board did not record it" in told
    assert len(board.refusals) == 1
    assert http_calls == []
    assert history_events(caplog) == [REQUESTED | {"recorded": False}]
    assert WHY not in caplog.text


@pytest.mark.parametrize(
    "answer",
    [ENDED, TokenAnswer("refused", "board"), TokenAnswer("unknown"), BoardError("no route")],
    ids=["ended", "board-token", "unknown", "unverified"],
)
async def test_a_caller_without_a_running_claim_asks_for_nothing(
    answer: TokenAnswer | BoardError, http_calls: list[str], caplog: pytest.LogCaptureFixture
) -> None:
    server, board = request_server(AUTO, answer)
    assert "not a running run's gateway token" in await refused(server, caplog)
    assert board.refusals == []
    assert http_calls == []
    # identity.py logs the refused token; there is no run to write an event for.
    assert history_events(caplog) == []
    assert "token refused" in caplog.text


@pytest.mark.parametrize(
    "change",
    [
        {"run": "20261222-work-09"},
        {"stage": "incident"},
        {"capability": "rollout restart"},
        {"capability": "a" * 41},
        {"target": ""},
        {"capability": "web-fetch", "target": "https://example.com/" + "a" * 1981},
        {"capability": "web-fetch", "target": "https://example.com/press\n"},
        {"capability": "web-search", "target": "a" * 2001},
        {"capability": "web-search", "target": "the press\nthe mill"},
        {"capability": "web-search", "target": " "},
        {"target": "widgets/deployment/press\n"},
        {"justification": "  "},
        {"justification": "b" * 301},
        {"justification": f"{WHY}\nAnd more."},
        {"justification": f"{WHY}\u2028And more."},
        {"time_limit_minutes": 0},
        {"time_limit_minutes": 241},
        {"time_limit_minutes": "soon"},
    ],
)
async def test_a_request_that_is_not_typed_and_bounded_is_refused_and_not_quoted(
    change: dict[str, Any], http_calls: list[str], caplog: pytest.LogCaptureFixture
) -> None:
    server, board = request_server(AUTO)
    await refused(server, caplog, **change)
    assert board.refusals == []
    assert http_calls == []
    assert history_events(caplog) == []
    assert "Invalid arguments for tool 'request_action'" in caplog.text
    assert WHY not in caplog.text


# A field whose text nothing but its own check would refuse, with that text to fill in.
FREE_TEXT = pytest.mark.parametrize(
    ("field", "capability"),
    [("target", "web-search"), ("justification", "rollout-restart")],
    ids=["target", "justification"],
)


@FREE_TEXT
@pytest.mark.parametrize(
    ("text", "says"),
    [
        (" press manual", "must not start or end with whitespace"),
        ("press manual ", "must not start or end with whitespace"),
        ("press manual\u00a0", "must not start or end with whitespace"),
        ("press manual\n", "must not start or end with whitespace"),
        ("press\tmanual", "no control or format character: it has U+0009"),
        ("press\u200bmanual", "no control or format character: it has U+200B"),
        ("\ufeffpress manual", "no control or format character: it has U+FEFF"),
        ("press \u202emanual", "no control or format character: it has U+202E"),
        ("press\u2029manual", "no control or format character: it has U+2029"),
    ],
    ids=["lead", "trail", "nbsp", "newline", "tab", "zero-width", "bom", "bidi", "paragraph"],
)
async def test_a_text_the_board_would_refuse_is_a_field_error_that_says_why(
    field: str,
    capability: str,
    text: str,
    says: str,
    http_calls: list[str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    server, board = request_server(AUTO)
    told = await refused(server, caplog, **{"capability": capability, field: text})
    assert says in told
    assert board.grants == []
    assert board.refusals == []
    assert http_calls == []
    assert history_events(caplog) == []
    assert "Invalid arguments for tool 'request_action'" in caplog.text
    assert text not in caplog.text


@FREE_TEXT
async def test_a_lone_surrogate_never_becomes_a_request(
    field: str, capability: str, caplog: pytest.LogCaptureFixture
) -> None:
    """Over HTTP, where JSON can carry one as an escape. The same call without it is recorded."""

    async def ask(text: str) -> dict[str, Any]:
        arguments = REQUEST | {"capability": capability, field: text}
        call = {
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {"name": "request_action", "arguments": arguments},
        }
        return rpc(await client.post("/mcp", content=json.dumps(call), headers=headers))

    async with served() as (client, board):
        headers = await session(client, TOKEN)
        with every_log_line(caplog):
            answer = await ask("press \ud800 manual")
            assert "error" in answer or answer["result"]["isError"] is True
            assert board.refusals == []
            assert history_events(caplog) == []
            await ask("press manual")
    assert len(board.refusals) == 1
    assert board.grants == []


async def test_the_longest_texts_the_board_takes_are_accepted(
    caplog: pytest.LogCaptureFixture,
) -> None:
    server, board = request_server(shipped())
    longest = {"capability": "a" * 40, "target": "b" * 200, "justification": "c" * 300}
    await refused(server, caplog, **longest, time_limit_minutes=240)
    assert board.refusals == [(RUN, "a" * 40, "c" * 300, "b" * 200)]


@pytest.mark.parametrize("capability", ["rollout-restart", "annotate", "pause-sync", "delete"])
async def test_a_target_not_of_the_web_keeps_its_own_bound(
    capability: str, http_calls: list[str], caplog: pytest.LogCaptureFixture
) -> None:
    server, board = request_server(AUTO)
    told = await refused(server, caplog, capability=capability, target="a" * 201)
    assert f"the target of {capability} has at most 200 characters" in told
    # As any field that does not fit: it never became a request.
    assert board.refusals == []
    assert http_calls == []
    assert history_events(caplog) == []
    assert "a" * 201 not in caplog.text


# ---- request_action, for the web ----


@pytest.mark.parametrize(
    ("capability", "target"),
    [
        ("web-fetch", "https://example.com/press/manual?page=2/3#oil"),
        ("web-fetch", "https://example.com/" + "a" * 1980),
        ("web-search", "press manual: oil/grease, which?"),
        ("web-search", "b" * 2000),
    ],
    ids=["url", "longest-url", "query", "longest-query"],
)
async def test_the_shipped_table_refuses_the_web_and_the_board_has_what_was_wanted(
    capability: str, target: str, http_calls: list[str], caplog: pytest.LogCaptureFixture
) -> None:
    server, board = request_server(shipped())
    told = await refused(server, caplog, capability=capability, target=target)
    assert f"the policy table never allows {capability} to the stage work" in told
    assert "recorded on the board as wanted" in told
    assert board.refusals == [(RUN, capability, WHY, target)]
    assert board.grants == []
    assert http_calls == []
    assert history_events(caplog) == [REQUESTED | {"capability": capability, "target": target}]
    assert WHY not in caplog.text


@pytest.mark.parametrize(
    ("url", "says"),
    [
        ("ftp://example.com/press", "must be an absolute http or https URL"),
        ("https:///press", "must have a host"),
        ("https://user@example.com/press", "must hold no user or password"),
        ("https://user:word@example.com/press", "must hold no user or password"),
    ],
)
async def test_a_url_off_the_rules_is_refused_whatever_the_table_says(
    url: str, says: str, http_calls: list[str], caplog: pytest.LogCaptureFixture
) -> None:
    server, board = request_server(AUTO)
    told = await refused(server, caplog, capability="web-fetch", target=url)
    assert says in told
    assert board.grants == []
    assert board.refusals == [(RUN, "web-fetch", WHY, url)]
    assert http_calls == []
    assert history_events(caplog) == [REQUESTED | {"capability": "web-fetch", "target": None}]
    assert url not in caplog.text
