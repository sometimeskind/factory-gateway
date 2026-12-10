"""The board, as the gateway sees it: two MCP tools, as `process:gateway`.

`list_runs` hands out the runs the operator asked for and marks each running as it does:
a run listed once is never listed again. `record_run` records how one ended. The gateway
reaches the board through the private gateway's hostname, which sets the route header the
board needs before it accepts a static token (factory-board README, "Callers").
"""

from __future__ import annotations

import logging
import re
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from typing import Any, Protocol

from fastmcp import Client
from fastmcp.exceptions import ToolError

ITEM_ID = re.compile(r"^[a-z0-9]{8}$")
log = logging.getLogger(__name__)


class BoardError(Exception):
    """The board could not be reached, or its answer could not be read: worth trying again."""


class BoardRefused(BoardError):
    """The board answered the call with an error: trying again gets the same answer."""


@dataclass(frozen=True)
class Run:
    item: str
    # As the item holds them; parse() checks them before anything is called.
    fields: Any
    requested_at: str
    requested_by: str


class Board(Protocol):
    async def list_runs(self) -> list[Run]: ...

    async def record_run(self, item: str, exit_status: int, output: list[str]) -> str: ...


class McpBoard:
    """One MCP session per call: the gateway polls every few seconds, and a session kept
    open would have to notice and survive the board's restarts."""

    def __init__(self, client: Callable[[], AbstractAsyncContextManager[Client[Any]]]) -> None:
        self._client = client

    async def list_runs(self) -> list[Run]:
        answer = await self._call("list_runs", {})
        runs = answer.get("runs")
        if not isinstance(runs, list):
            raise BoardError("list_runs answered with no runs list")
        read = [_run(each) for each in runs]  # pyright: ignore[reportUnknownVariableType]
        if None in read:
            # The board marked it running and its ID is unreadable, so it can't be recorded:
            # it stays running on the board, the operator's to close.
            log.error(
                "[GATEWAY] list_runs listed %d run(s) with no readable item ID", read.count(None)
            )
        return [run for run in read if run is not None]

    async def record_run(self, item: str, exit_status: int, output: list[str]) -> str:
        answer = await self._call(
            "record_run", {"item_id": item, "exit_status": exit_status, "output": output}
        )
        return str(answer.get("status", ""))

    async def _call(self, tool: str, arguments: dict[str, Any]) -> dict[str, Any]:
        try:
            async with self._client() as client:
                result = await client.call_tool(tool, arguments)
        except ToolError as error:
            raise BoardRefused(f"{tool}: {error}") from error
        except Exception as error:
            raise BoardError(f"{tool}: {type(error).__name__}: {error}") from error
        answer = result.structured_content
        if not isinstance(answer, dict):
            raise BoardError(f"{tool} answered with no object")
        return answer


def _run(each: Any) -> Run | None:
    """A run as list_runs lists it, or None when its item ID is unreadable. Its fields are
    not read here: parse() refuses bad ones, and the refusal is recorded on the item."""
    if not isinstance(each, dict):
        return None
    entry: dict[str, Any] = each  # pyright: ignore[reportUnknownVariableType]
    item = entry.get("item")
    if not isinstance(item, str) or not ITEM_ID.match(item):
        return None
    return Run(
        item=item,
        fields=entry.get("fields"),
        requested_at=str(entry.get("requested_at", "")),
        requested_by=str(entry.get("requested_by", "")),
    )
