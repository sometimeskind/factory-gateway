"""The runs' MCP over HTTP: who gets past its sign-in, and what whoami answers."""

from __future__ import annotations

import json
import logging
from collections.abc import AsyncGenerator, Generator
from contextlib import asynccontextmanager, contextmanager
from typing import Any

import httpx
import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from prometheus_client import CollectorRegistry

from factory_gateway.board import BoardError, BoardRefused, TokenAnswer
from factory_gateway.identity import Identities
from factory_gateway.server import RunTokens, build_server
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


@asynccontextmanager
async def served(keep: float = 5.0) -> AsyncGenerator[tuple[httpx.AsyncClient, FakeBoard]]:
    board = FakeBoard()
    board.answers[TOKEN] = CLAIMED
    board.answers[BOARD_TOKEN] = TokenAnswer("refused", "board")
    identities = Identities(board, CollectorRegistry(), keep)
    asgi = build_server(identities, board, auth=RunTokens(identities)).http_app(path="/mcp")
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
    server = build_server(identities, board, bearer=lambda: BOARD_TOKEN)
    async with Client(server) as client:
        with pytest.raises(ToolError, match="not a running run's gateway token"):
            await client.call_tool("whoami", {})
    server = build_server(identities, board, bearer=lambda: None)
    async with Client(server) as client:
        with pytest.raises(ToolError, match="not signed in"):
            await client.call_tool("whoami", {})


async def test_the_tools_are_whoami_and_the_history_and_both_only_read() -> None:
    board = FakeBoard()
    server = build_server(Identities(board, CollectorRegistry()), board)
    async with Client(server) as client:
        tools = await client.list_tools()
    assert {tool.name for tool in tools} == {"whoami", "factory_history"}
    assert all(tool.annotations and tool.annotations.read_only_hint for tool in tools)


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
    return build_server(identities, board, bearer=lambda: TOKEN), board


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
