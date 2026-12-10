"""The MCP client against a FastMCP server in memory, with the board's two tools' shapes."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

import pytest
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError

from factory_gateway.board import BoardError, BoardRefused, McpBoard, Run


def board_server(runs: list[Any], recorded: list[dict[str, Any]]) -> FastMCP[Any]:
    server: FastMCP[Any] = FastMCP("board")

    @server.tool
    async def list_runs() -> dict[str, Any]:  # pyright: ignore[reportUnusedFunction]
        return {"runs": runs}

    @server.tool
    async def record_run(item_id: str, exit_status: int, output: list[str]) -> dict[str, Any]:  # pyright: ignore[reportUnusedFunction]
        if item_id == "zzzzzzzz":
            raise ToolError("item zzzzzzzz has no run that the gateway took and has not recorded")
        recorded.append({"item_id": item_id, "exit_status": exit_status, "output": output})
        return {"status": "closed" if exit_status == 0 else "failed", "confirmation": {}}

    return server


def mcp_board(server: FastMCP[Any]) -> McpBoard:
    @asynccontextmanager
    async def client() -> AsyncGenerator[Client[Any]]:
        async with Client(server) as connected:
            yield connected

    return McpBoard(client)


RUN = {
    "item": "abcdefgh",
    "fields": {"kind": "kubectl", "action": {"verb": "annotate"}},
    "requested_at": "2026-12-10T15:59:00+00:00",
    "requested_by": "human:tom",
}


async def test_list_runs_reads_each_run() -> None:
    board = mcp_board(board_server([RUN], []))
    assert await board.list_runs() == [
        Run("abcdefgh", RUN["fields"], "2026-12-10T15:59:00+00:00", "human:tom")
    ]


async def test_a_run_with_no_readable_id_is_left_out_and_the_rest_are_kept(
    caplog: pytest.LogCaptureFixture,
) -> None:
    runs = [RUN | {"item": "ABC"}, "not a run", RUN | {"item": "bbbbbbbb"}]
    board = mcp_board(board_server(runs, []))
    assert [run.item for run in await board.list_runs()] == ["bbbbbbbb"]
    assert "2 run(s) with no readable item ID" in caplog.text


async def test_record_run_sends_the_status_and_output() -> None:
    recorded: list[dict[str, Any]] = []
    board = mcp_board(board_server([], recorded))
    assert await board.record_run("abcdefgh", 1, ["PATCH 404: not found"]) == "failed"
    assert recorded == [
        {"item_id": "abcdefgh", "exit_status": 1, "output": ["PATCH 404: not found"]}
    ]


async def test_an_error_answer_is_a_refusal() -> None:
    board = mcp_board(board_server([], []))
    with pytest.raises(BoardRefused, match="has no run that the gateway took"):
        await board.record_run("zzzzzzzz", 0, [])


async def test_an_unreachable_board_is_an_error_worth_trying_again() -> None:
    @asynccontextmanager
    async def down() -> AsyncGenerator[Client[Any]]:
        raise ConnectionError("board-ext.prins.id: connection refused")
        yield  # pyright: ignore[reportUnreachable]

    board = McpBoard(down)
    with pytest.raises(BoardError) as error:
        await board.list_runs()
    assert not isinstance(error.value, BoardRefused)


async def test_an_answer_with_no_runs_list_is_an_error() -> None:
    server: FastMCP[Any] = FastMCP("board")

    @server.tool
    async def list_runs() -> dict[str, Any]:  # pyright: ignore[reportUnusedFunction]
        return {"items": []}

    with pytest.raises(BoardError, match="no runs list"):
        await mcp_board(server).list_runs()
