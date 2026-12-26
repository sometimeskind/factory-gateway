"""The board, as the gateway sees it: nine MCP tools, as `process:gateway`.

`list_runs` hands out the runs the operator asked for and marks each running as it does:
a run listed once is never listed again. `record_run` records how one ended. `whose_token`
says whose token a caller of the gateway's own MCP sent (homelab#3991).
`factory_history` reads the factory's history for an assess run (homelab#3540).
`record_refusal` keeps a request of a run that the gateway refused (homelab#4470).
`record_grant` keeps the board's copy of a grant, of its end and of the undo of the change made
under it, and `list_revokes` answers which grants the operator revoked and which belong to an
item that has closed (homelab#4504, homelab#4545). `open_approver` opens the item that an
approver run is started on for one pending request, and `withdraw_approver` closes it
(homelab#4558). The board never learns the verdict. The gateway reaches the board through the
private gateway's hostname, which sets the route header the board needs before it accepts a
static token (factory-board README, "Callers").
"""

from __future__ import annotations

import logging
import re
from collections.abc import Callable, Collection
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from typing import Any, Protocol

from fastmcp import Client
from fastmcp.exceptions import ToolError

from factory_gateway.store import Grant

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


# What whose_token may answer for a token, as the gateway reads it.
CLAIMED, ENDED, WRONG_AUDIENCE, UNKNOWN = "claimed", "ended", "refused", "unknown"
RUN_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")
STAGE = re.compile(r"^[a-z][a-z0-9-]{0,39}$")
AUDIENCE = re.compile(r"^[a-z][a-z0-9-]{0,19}$")

# What record_grant may answer for a grant's state.
LIVE = "live"
GRANT_STATES = (LIVE, "expired", "revoked", "claim-ended")


@dataclass(frozen=True)
class TokenAnswer:
    """The board's answer about one token. `run`, `stage` and `item` are set for a run's
    gateway token (`claimed` or `ended`); `audience` is `gateway` for those and the other
    service's name for a token minted for it."""

    status: str
    audience: str | None = None
    run: str | None = None
    stage: str | None = None
    item: str | None = None


@dataclass(frozen=True)
class Revokes:
    """What the board has for the gateway to settle, as grant IDs. Each is listed until its end
    was sent and, for a grant with an undo, the outcome: `undone`, or `kept` until a revoke."""

    # The operator revoked it.
    revoked: Collection[str] = ()
    # The item its run held has closed.
    closed: Collection[str] = ()


# What open_approver may answer, and the only labels of the alert that the gateway takes from it.
OPENED, ALREADY_OPEN, ITEM_CLOSED = "opened", "already open", "closed"
ALERT_LABELS = ("alertname", "namespace", "severity")
_LABEL = re.compile(r"[^\x00-\x1f\x7f-\x9f\u2028\u2029]{1,200}")


@dataclass(frozen=True)
class Opened:
    """The `approver` item of one request."""

    item: str
    # False when the item has closed: the board opens no second one for a request.
    is_open: bool
    # The alert labels of the incident the asking run holds, and none when it holds no incident.
    # None when they can't be read.
    labels: dict[str, str] | None


class Board(Protocol):
    async def list_runs(self) -> list[Run]: ...

    async def record_run(self, item: str, exit_status: int, output: list[str]) -> str: ...

    async def whose_token(self, token: str) -> TokenAnswer: ...

    async def factory_history(self, run: str, query: dict[str, Any]) -> dict[str, Any]: ...

    async def record_refusal(self, run: str, capability: str, reason: str, target: str) -> bool: ...

    async def record_grant(self, grant: Grant) -> str: ...

    async def list_revokes(self) -> Revokes: ...

    async def open_approver(self, request: str, run: str) -> Opened: ...

    async def withdraw_approver(self, item: str) -> None: ...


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

    async def whose_token(self, token: str) -> TokenAnswer:
        """Whose token this is. An answer that can't be read is a BoardError: the caller
        is then not served. No error raised here carries the token."""
        try:
            answer = await self._call("whose_token", {"token": token})
        except BoardRefused:
            # The board's own words may quote its input: keep the kind of failure only.
            raise BoardRefused("whose_token: the board refused the call") from None
        except BoardError as error:
            cause = type(error.__cause__).__name__ if error.__cause__ else "no readable answer"
            raise BoardError(f"whose_token: {cause}") from None
        return _token_answer(answer)

    async def factory_history(self, run: str, query: dict[str, Any]) -> dict[str, Any]:
        """The claims and closed items of a window, as the board answers them. The board
        checks the query, and that `run` holds a live assess claim; `run` always wins over
        anything in the query."""
        answer = await self._call("factory_history", query | {"run": run})
        if not isinstance(answer.get("claims"), list) or not isinstance(answer.get("items"), list):
            raise BoardError("factory_history answered with no claims or items list")
        return answer

    async def record_refusal(self, run: str, capability: str, reason: str, target: str) -> bool:
        """Keep a request of `run` that the gateway refused; `reason` is the run's own. False
        when the board has as many of that run's as it keeps, and stored nothing."""
        answer = await self._call(
            "record_refusal",
            {"run": run, "capability": capability, "reason": reason, "target": target},
        )
        status = answer.get("status")
        if status not in ("recorded", "full"):
            raise BoardError("record_refusal answered with no readable status")
        return status == "recorded"

    async def record_grant(self, grant: Grant) -> str:
        """Send the grant as it is now, with its end, its undo and the outcome once it has
        them, and answer with its state on the board: `revoked` once the operator took it away,
        whatever is sent. The same send again changes nothing there."""
        arguments = {
            "grant": grant.id,
            "run": grant.run,
            "capability": grant.capability,
            "target": grant.target,
            "justification": grant.justification,
            "granted_by": grant.granted_by,
            "expires": grant.expires.isoformat(),
        }
        if grant.ended is not None:
            arguments["ended"] = grant.ended
        if grant.undo is not None:
            arguments["undo"] = grant.undo
        if grant.outcome is not None:
            arguments["outcome"] = grant.outcome
        answer = await self._call("record_grant", arguments)
        state = answer.get("state")
        if state not in GRANT_STATES:
            raise BoardError("record_grant answered with no readable state")
        return str(state)

    async def list_revokes(self) -> Revokes:
        """The grants the operator revoked, and those whose run's item has closed."""
        answer = await self._call("list_revokes", {})
        return Revokes(_grant_ids(answer.get("grants")), _grant_ids(answer.get("closed")))

    async def open_approver(self, request: str, run: str) -> Opened:
        """Open the `approver` item of a request that `run` made. The same call again answers
        with the same item."""
        answer = await self._call("open_approver", {"request": request, "run": run})
        status, shown = answer.get("status"), answer.get("item")
        item = shown.get("id") if isinstance(shown, dict) else None  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
        if (
            status not in (OPENED, ALREADY_OPEN, ITEM_CLOSED)
            or not isinstance(item, str)
            or not ITEM_ID.match(item)
        ):
            raise BoardError("open_approver answered with no readable status or item")
        return Opened(item, status != ITEM_CLOSED, _alert_labels(answer.get("labels")))

    async def withdraw_approver(self, item: str) -> None:
        """Close an `approver` item, whether or not a run holds it. One that has closed stays as
        it is."""
        answer = await self._call("withdraw_approver", {"item_id": item})
        if answer.get("status") not in ("withdrawn", "already closed"):
            raise BoardError("withdraw_approver answered with no readable status")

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


def _grant_ids(listed: Any) -> list[str]:
    """One of list_revokes' two lists."""
    if not isinstance(listed, list):
        raise BoardError("list_revokes answered with no list of grants")
    grants: list[Any] = listed  # pyright: ignore[reportUnknownVariableType]
    if not all(isinstance(each, str) for each in grants):
        # One that can't be read could be the one that matters.
        raise BoardError("list_revokes answered with an unreadable grant ID")
    return grants


def _alert_labels(answered: Any) -> dict[str, str] | None:
    """The labels the gateway knows, each one line of text, and no other: whatever else came
    with them is left out. None when one of them, or the whole, can't be read."""
    if not isinstance(answered, dict):
        return None
    given: dict[str, Any] = answered  # pyright: ignore[reportUnknownVariableType]
    labels = {name: given[name] for name in ALERT_LABELS if name in given}
    if all(isinstance(text, str) and _LABEL.fullmatch(text) for text in labels.values()):
        return labels
    return None


def _token_answer(answer: dict[str, Any]) -> TokenAnswer:
    status = answer.get("status")
    if status == UNKNOWN:
        return TokenAnswer(UNKNOWN)
    audience = answer.get("audience")
    if not isinstance(audience, str) or not AUDIENCE.match(audience):
        raise BoardError("whose_token answered with no readable audience")
    if status == WRONG_AUDIENCE and audience != "gateway":
        return TokenAnswer(WRONG_AUDIENCE, audience)
    if status not in (CLAIMED, ENDED) or audience != "gateway":
        raise BoardError("whose_token answered with a status the gateway does not know")
    run, stage, item = answer.get("run"), answer.get("stage"), answer.get("item")
    if (
        not isinstance(run, str)
        or not RUN_ID.match(run)
        or not isinstance(stage, str)
        or not STAGE.match(stage)
        or not isinstance(item, str)
        or not ITEM_ID.match(item)
    ):
        raise BoardError("whose_token answered with no readable run, stage or item")
    return TokenAnswer(status, audience, run, stage, item)
