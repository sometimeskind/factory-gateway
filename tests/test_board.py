"""The MCP client against a FastMCP server in memory, with the board's two tools' shapes."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

import pytest
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError

from factory_gateway.board import (
    BoardError,
    BoardRefused,
    McpBoard,
    Opened,
    Revokes,
    Run,
    TokenAnswer,
)
from factory_gateway.store import Grant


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


# ---- whose_token ----

SECRET = "s3cret-token-that-must-not-be-quoted-anywhere"


def answering(answer: Any) -> McpBoard:
    server: FastMCP[Any] = FastMCP("board")

    @server.tool
    async def whose_token(token: str) -> Any:  # pyright: ignore[reportUnusedFunction]
        if isinstance(answer, Exception):
            raise answer
        return answer

    return mcp_board(server)


CLAIMED = {
    "status": "claimed",
    "audience": "gateway",
    "run": "20261222-work-01",
    "item": "abcdefgh",
    "stage": "work",
}


async def test_whose_token_reads_a_run_s_gateway_token() -> None:
    assert await answering(CLAIMED).whose_token(SECRET) == TokenAnswer(
        "claimed", "gateway", "20261222-work-01", "work", "abcdefgh"
    )
    assert await answering(CLAIMED | {"status": "ended"}).whose_token(SECRET) == TokenAnswer(
        "ended", "gateway", "20261222-work-01", "work", "abcdefgh"
    )


async def test_whose_token_reads_the_other_answers() -> None:
    assert await answering({"status": "unknown"}).whose_token(SECRET) == TokenAnswer("unknown")
    assert await answering({"status": "refused", "audience": "board"}).whose_token(
        SECRET
    ) == TokenAnswer("refused", "board")


@pytest.mark.parametrize(
    "answer",
    [
        {},
        {"status": "claimed"},
        {"status": "claimed", "audience": "gateway"},
        CLAIMED | {"audience": "board"},
        CLAIMED | {"run": "no spaces"},
        CLAIMED | {"item": "ABC"},
        CLAIMED | {"stage": 7},
        CLAIMED | {"status": "fine"},
        {"status": "refused", "audience": "gateway"},
        {"status": "refused", "audience": "Not A Name"},
        {"status": "refused"},
    ],
)
async def test_an_answer_the_gateway_can_t_read_serves_nobody(answer: dict[str, Any]) -> None:
    with pytest.raises(BoardError):
        await answering(answer).whose_token(SECRET)


@pytest.mark.parametrize(
    ("failure", "kind"),
    [
        (ToolError(f"1 validation error: input_value='{SECRET}'"), BoardRefused),
        (RuntimeError(f"could not send {SECRET}"), BoardError),
    ],
)
async def test_a_failed_whose_token_never_quotes_the_token(
    failure: Exception, kind: type[BoardError]
) -> None:
    with pytest.raises(kind) as raised:
        await answering(failure).whose_token(SECRET)
    assert SECRET not in str(raised.value)
    assert raised.value.__cause__ is None


# ---- factory_history ----


def with_history(answer: Any) -> tuple[McpBoard, list[dict[str, Any]]]:
    server: FastMCP[Any] = FastMCP("board")
    asked: list[dict[str, Any]] = []

    @server.tool
    async def factory_history(  # pyright: ignore[reportUnusedFunction]
        run: str, since: str, issue: int | None = None
    ) -> Any:
        asked.append({"run": run, "since": since, "issue": issue})
        if isinstance(answer, Exception):
            raise answer
        return answer

    return mcp_board(server), asked


async def test_the_history_is_asked_for_the_run_whatever_the_query_holds() -> None:
    answer: dict[str, Any] = {"claims": [], "claims_more": False, "items": [], "items_more": False}
    board, asked = with_history(answer)
    query = {"since": "2026-12-20T00:00:00+00:00", "issue": 101, "run": "20261222-assess-09"}
    assert await board.factory_history("20261222-assess-01", query) == answer
    assert asked == [{"run": "20261222-assess-01", "since": query["since"], "issue": 101}]


@pytest.mark.parametrize("answer", [{}, {"claims": []}, {"claims": {}, "items": []}])
async def test_a_history_the_gateway_can_t_read_is_an_error(answer: dict[str, Any]) -> None:
    board, _ = with_history(answer)
    with pytest.raises(BoardError, match="no claims or items list"):
        await board.factory_history("20261222-assess-01", {"since": "2026-12-20"})


async def test_the_board_s_refusal_of_a_query_keeps_its_words() -> None:
    board, _ = with_history(ToolError("the window is at most 30 days"))
    with pytest.raises(BoardRefused, match="at most 30 days"):
        await board.factory_history("20261222-assess-01", {"since": "2026-12-20"})


# ---- record_refusal ----


def keeping(answer: Any) -> tuple[McpBoard, list[dict[str, Any]]]:
    server: FastMCP[Any] = FastMCP("board")
    kept: list[dict[str, Any]] = []

    @server.tool
    async def record_refusal(  # pyright: ignore[reportUnusedFunction]
        run: str, capability: str, reason: str, target: str | None = None
    ) -> Any:
        if isinstance(answer, Exception):
            raise answer
        kept.append({"run": run, "capability": capability, "reason": reason, "target": target})
        return answer

    return mcp_board(server), kept


ASKED = ("20261222-work-01", "delete", "A stuck job.", "widgets/job/press")


async def test_a_refusal_is_sent_with_the_run_s_reason_and_target() -> None:
    board, kept = keeping({"status": "recorded", "run": "20261222-work-01"})
    assert await board.record_refusal(*ASKED) is True
    assert kept == [
        {
            "run": "20261222-work-01",
            "capability": "delete",
            "reason": "A stuck job.",
            "target": "widgets/job/press",
        }
    ]


async def test_a_run_with_its_twenty_refusals_has_no_more_kept() -> None:
    board, _ = keeping({"status": "full", "run": "20261222-work-01"})
    assert await board.record_refusal(*ASKED) is False


@pytest.mark.parametrize(
    ("answer", "kind"),
    [
        ({}, BoardError),
        ({"status": "fine"}, BoardError),
        (ToolError("no claim was made for the run"), BoardRefused),
    ],
)
async def test_any_other_answer_to_a_refusal_is_an_error(
    answer: Any, kind: type[BoardError]
) -> None:
    board, _ = keeping(answer)
    with pytest.raises(kind):
        await board.record_refusal(*ASKED)


# ---- record_grant and list_revokes ----

GRANT = Grant(
    id="0123456789abcdef",
    run="20261222-work-01",
    stage="work",
    item="abcdefgh",
    capability="rollout-restart",
    target="widgets/deployment/press",
    justification="The press holds a stale config.",
    granted_by="policy work.rollout-restart",
    granted_at=datetime(2026, 12, 22, 10, 0, 0, 500, tzinfo=UTC),
    minutes=10,
    expires=datetime(2026, 12, 22, 10, 10, 0, tzinfo=UTC),
)
SENT = {
    "grant": "0123456789abcdef",
    "run": "20261222-work-01",
    "capability": "rollout-restart",
    "target": "widgets/deployment/press",
    "justification": "The press holds a stale config.",
    "granted_by": "policy work.rollout-restart",
    "expires": "2026-12-22T10:10:00+00:00",
}


def holding(answer: Any) -> tuple[McpBoard, list[dict[str, Any]]]:
    server: FastMCP[Any] = FastMCP("board")
    sent: list[dict[str, Any]] = []

    # The board's own parameters: it refuses any other.
    @server.tool
    async def record_grant(  # pyright: ignore[reportUnusedFunction]
        grant: str,
        run: str,
        capability: str,
        target: str,
        justification: str,
        granted_by: str,
        expires: str,
        ended: str | None = None,
        undo: str | None = None,
        outcome: str | None = None,
    ) -> Any:
        if isinstance(answer, Exception):
            raise answer
        facts = (grant, run, capability, target, justification, granted_by, expires)
        kept: dict[str, Any] = dict(zip(SENT, facts, strict=True))
        later = {"ended": ended, "undo": undo, "outcome": outcome}
        sent.append(kept | {name: value for name, value in later.items() if value is not None})
        return answer

    @server.tool
    async def list_revokes() -> Any:  # pyright: ignore[reportUnusedFunction]
        if isinstance(answer, Exception):
            raise answer
        return answer

    return mcp_board(server), sent


async def test_a_grant_is_sent_with_its_facts_and_with_its_end_once_it_has_one() -> None:
    board, sent = holding({"status": "recorded", "grant": GRANT.id, "state": "live"})
    assert await board.record_grant(GRANT) == "live"
    await board.record_grant(GRANT.model_copy(update={"ended": "claim-ended"}))
    assert sent == [SENT, SENT | {"ended": "claim-ended"}]


async def test_a_change_s_undo_and_outcome_are_sent_once_the_grant_has_them() -> None:
    board, sent = holding({"status": "updated", "grant": GRANT.id, "state": "live"})
    changed = GRANT.model_copy(
        update={"before": {"replicas": 3}, "undo": "spec.replicas back to 3", "due": "closed"}
    )
    await board.record_grant(changed)
    for outcome in ("kept", "undone"):
        await board.record_grant(changed.model_copy(update={"outcome": outcome}))
    # What was there before stays in the gateway's store: the board gets the one line.
    undone = SENT | {"undo": "spec.replicas back to 3"}
    assert sent == [undone, undone | {"outcome": "kept"}, undone | {"outcome": "undone"}]


async def test_the_board_says_when_the_grant_was_revoked() -> None:
    board, _ = holding({"status": "unchanged", "grant": GRANT.id, "state": "revoked"})
    assert await board.record_grant(GRANT) == "revoked"


@pytest.mark.parametrize(
    ("answer", "kind"),
    [
        ({}, BoardError),
        ({"status": "recorded", "state": "fine"}, BoardError),
        (ToolError("no claim was made for the run"), BoardRefused),
    ],
)
async def test_an_answer_to_a_grant_that_can_t_be_read_is_an_error(
    answer: Any, kind: type[BoardError]
) -> None:
    board, _ = holding(answer)
    with pytest.raises(kind):
        await board.record_grant(GRANT)


async def test_the_revokes_are_read_as_grant_ids() -> None:
    none: dict[str, Any] = {"grants": [], "closed": []}
    assert await holding(none)[0].list_revokes() == Revokes([], [])
    both = {"grants": [GRANT.id, "other"], "closed": ["third"]}
    assert await holding(both)[0].list_revokes() == Revokes([GRANT.id, "other"], ["third"])


@pytest.mark.parametrize(
    "answer",
    [
        {},
        {"grants": "none", "closed": []},
        {"grants": [GRANT.id, 7], "closed": []},
        {"grants": []},
        {"grants": [], "closed": [7]},
        ToolError("no"),
    ],
)
async def test_revokes_the_gateway_can_t_read_are_an_error(answer: Any) -> None:
    with pytest.raises(BoardError):
        await holding(answer)[0].list_revokes()


# ---- open_approver and withdraw_approver ----

ITEM = {"id": "apprv001", "kind": "approver", "open": True}
LABELS = {"alertname": "PressStuck", "namespace": "widgets", "severity": "critical"}


def approving(answer: Any) -> tuple[McpBoard, list[tuple[str, ...]]]:
    server: FastMCP[Any] = FastMCP("board")
    asked: list[tuple[str, ...]] = []

    @server.tool
    async def open_approver(request: str, run: str) -> Any:  # pyright: ignore[reportUnusedFunction]
        asked.append((request, run))
        if isinstance(answer, Exception):
            raise answer
        return answer

    @server.tool
    async def withdraw_approver(item_id: str) -> Any:  # pyright: ignore[reportUnusedFunction]
        asked.append((item_id,))
        if isinstance(answer, Exception):
            raise answer
        return answer

    return mcp_board(server), asked


@pytest.mark.parametrize(
    ("status", "is_open"), [("opened", True), ("already open", True), ("closed", False)]
)
async def test_an_approver_item_is_opened_for_a_request(status: str, is_open: bool) -> None:
    board, asked = approving({"status": status, "item": ITEM, "labels": LABELS})
    assert await board.open_approver("r1", "20261222-work-01") == Opened(
        "apprv001", is_open, LABELS
    )
    assert asked == [("r1", "20261222-work-01")]


async def test_only_the_three_alert_labels_are_taken() -> None:
    more = LABELS | {"summary": "the press is stuck", "description": "a line of its log"}
    board, _ = approving({"status": "opened", "item": ITEM, "labels": more})
    assert (await board.open_approver("r1", "20261222-work-01")).labels == LABELS
    board, _ = approving({"status": "opened", "item": ITEM, "labels": {}})
    assert (await board.open_approver("r1", "20261222-work-01")).labels == {}


@pytest.mark.parametrize(
    "labels",
    [
        None,
        "critical",
        {"severity": 1},
        {"severity": ""},
        {"alertname": "a\nb"},
        {"alertname": "a" * 201},
    ],
)
async def test_labels_that_can_t_be_read_still_come_with_the_item(labels: Any) -> None:
    """The item is open, so the gateway has to know it to withdraw it."""
    board, _ = approving({"status": "opened", "item": ITEM, "labels": labels})
    assert await board.open_approver("r1", "20261222-work-01") == Opened("apprv001", True, None)


@pytest.mark.parametrize(
    ("answer", "kind"),
    [
        ({}, BoardError),
        ({"status": "fine", "item": ITEM, "labels": {}}, BoardError),
        ({"status": "opened", "item": {"id": "ABC"}, "labels": {}}, BoardError),
        ({"status": "opened", "item": "apprv001", "labels": {}}, BoardError),
        (ToolError("no claim was made for the run"), BoardRefused),
    ],
)
async def test_an_answer_about_an_approver_item_that_can_t_be_read_is_an_error(
    answer: Any, kind: type[BoardError]
) -> None:
    board, _ = approving(answer)
    with pytest.raises(kind):
        await board.open_approver("r1", "20261222-work-01")
    with pytest.raises(kind):
        await board.withdraw_approver("apprv001")


@pytest.mark.parametrize("status", ["withdrawn", "already closed"])
async def test_an_approver_item_is_withdrawn_by_its_id(status: str) -> None:
    board, asked = approving({"status": status, "item": ITEM})
    await board.withdraw_approver("apprv001")
    assert asked == [("apprv001",)]
