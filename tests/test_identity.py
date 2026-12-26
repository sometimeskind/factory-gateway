"""Whose token a caller sent, as the board says, and what is kept of the answer."""

from __future__ import annotations

import logging
from typing import Any

import pytest
from prometheus_client import CollectorRegistry

from factory_gateway.board import BoardError, Opened, Revokes, Run, TokenAnswer
from factory_gateway.identity import Identities, RunIdentity, TokenRefused
from factory_gateway.store import Grant

TOKEN = "gateway-token-of-a-run-0123456789abcdefghij"
BOARD_TOKEN = "board-token-of-a-run-0123456789abcdefghijkl"
CLAIMED = TokenAnswer("claimed", "gateway", "20261222-work-01", "work", "abcdefgh")
ENDED = TokenAnswer("ended", "gateway", "20261222-work-01", "work", "abcdefgh")
WHO = RunIdentity("20261222-work-01", "work", "abcdefgh")


class FakeBoard:
    def __init__(self) -> None:
        self.answers: dict[str, TokenAnswer | BoardError] = {}
        self.asked: list[str] = []
        self.history: dict[str, Any] | BoardError = {"claims": [], "items": []}
        self.history_asked: list[tuple[str, dict[str, Any]]] = []
        self.keeps: bool | BoardError = True
        self.refusals: list[tuple[str, str, str, str]] = []
        # What record_grant answers for a grant that has not ended, and what it was sent.
        self.state: str | BoardError = "live"
        self.grants: list[Grant] = []
        self.revoked: list[str] | BoardError = []
        self.closed: list[str] = []
        self.revokes_read = 0
        # The approver items: the ID of each request's, what was asked of the board about them,
        # and what it answers with.
        self.items: dict[str, str] = {}
        self.opened: list[tuple[str, str]] = []
        self.open_fails: BoardError | None = None
        self.labels: dict[str, str] | None = {}
        self.withdrawn: list[str] = []
        self.withdraw_fails: BoardError | None = None

    async def list_runs(self) -> list[Run]:
        return []

    async def record_run(self, item: str, exit_status: int, output: list[str]) -> str:
        return ""

    async def whose_token(self, token: str) -> TokenAnswer:
        self.asked.append(token)
        answer = self.answers.get(token, TokenAnswer("unknown"))
        if isinstance(answer, BoardError):
            raise answer
        return answer

    async def factory_history(self, run: str, query: dict[str, Any]) -> dict[str, Any]:
        self.history_asked.append((run, query))
        if isinstance(self.history, BoardError):
            raise self.history
        return self.history

    async def record_refusal(self, run: str, capability: str, reason: str, target: str) -> bool:
        self.refusals.append((run, capability, reason, target))
        if isinstance(self.keeps, BoardError):
            raise self.keeps
        return self.keeps

    async def record_grant(self, grant: Grant) -> str:
        self.grants.append(grant)
        if isinstance(self.state, BoardError):
            raise self.state
        return grant.ended or self.state

    async def list_revokes(self) -> Revokes:
        self.revokes_read += 1
        if isinstance(self.revoked, BoardError):
            raise self.revoked
        return Revokes(self.revoked, self.closed)

    async def open_approver(self, request: str, run: str) -> Opened:
        self.opened.append((request, run))
        if self.open_fails is not None:
            raise self.open_fails
        item = self.items.setdefault(request, f"apprv{len(self.items):03d}")
        return Opened(item, item not in self.withdrawn, self.labels)

    async def withdraw_approver(self, item: str) -> None:
        if self.withdraw_fails is not None:
            raise self.withdraw_fails
        self.withdrawn.append(item)


class Clock:
    def __init__(self) -> None:
        self.now = 100.0

    def __call__(self) -> float:
        return self.now


def made(keep: float = 5.0) -> tuple[Identities, FakeBoard, Clock, CollectorRegistry]:
    board, clock, registry = FakeBoard(), Clock(), CollectorRegistry()
    board.answers[TOKEN] = CLAIMED
    return Identities(board, registry, keep, clock), board, clock, registry


def refused(registry: CollectorRegistry, audience: str) -> float:
    return (
        registry.get_sample_value("factory_gateway_tokens_refused_total", {"audience": audience})
        or 0.0
    )


async def test_a_running_run_s_gateway_token_is_the_run() -> None:
    identities, board, _, _ = made()
    assert await identities.of(TOKEN, fresh=True) == WHO
    assert board.asked == [TOKEN]


@pytest.mark.parametrize(
    ("answer", "audience"),
    [
        (TokenAnswer("unknown"), "unknown"),
        (TokenAnswer("refused", "board"), "board"),
        (ENDED, "gateway-ended"),
        (BoardError("whose_token: ConnectError"), "unverified"),
        # Nothing but a whole `claimed` answer serves a caller.
        (TokenAnswer("claimed", "gateway", None, "work", "abcdefgh"), "unknown"),
        (TokenAnswer("surprise"), "unknown"),
    ],
)
async def test_any_other_token_is_refused_and_counted_by_audience(
    answer: TokenAnswer | BoardError, audience: str, caplog: pytest.LogCaptureFixture
) -> None:
    identities, board, _, registry = made()
    board.answers[BOARD_TOKEN] = answer
    with caplog.at_level(logging.WARNING), pytest.raises(TokenRefused) as raised:
        await identities.of(BOARD_TOKEN, fresh=True)
    assert raised.value.audience == audience
    assert refused(registry, audience) == 1.0
    assert f"token refused audience={audience}" in caplog.text
    # The audience is logged, never the token.
    assert BOARD_TOKEN not in caplog.text


async def test_an_empty_or_oversized_token_is_refused_without_asking() -> None:
    identities, board, _, registry = made()
    for token, audience in (("", "empty"), ("x" * 513, "unknown")):
        with pytest.raises(TokenRefused) as raised:
            await identities.of(token, fresh=False)
        assert raised.value.audience == audience
    assert board.asked == []
    assert (refused(registry, "empty"), refused(registry, "unknown")) == (1.0, 1.0)


async def test_the_http_layer_keeps_a_claimed_answer_for_a_few_seconds() -> None:
    identities, board, clock, _ = made(keep=5.0)
    assert await identities.of(TOKEN, fresh=False) == WHO
    assert await identities.of(TOKEN, fresh=False) == WHO
    assert board.asked == [TOKEN]
    clock.now += 5.0
    assert await identities.of(TOKEN, fresh=False) == WHO
    assert board.asked == [TOKEN, TOKEN]


async def test_a_tool_s_check_never_uses_a_kept_answer() -> None:
    identities, board, _, _ = made()
    assert await identities.of(TOKEN, fresh=False) == WHO
    # The item closed: the next tool call is refused at once, kept answer or not.
    board.answers[TOKEN] = ENDED
    with pytest.raises(TokenRefused):
        await identities.of(TOKEN, fresh=True)
    # And the refusal dropped what was kept.
    with pytest.raises(TokenRefused):
        await identities.of(TOKEN, fresh=False)
    assert board.asked == [TOKEN, TOKEN, TOKEN]


async def test_a_run_whose_claim_ended_is_told_of_and_no_other_token_is() -> None:
    told: list[str] = []
    board = FakeBoard()
    identities = Identities(board, CollectorRegistry(), claim_ended=told.append)
    for answer in (CLAIMED, TokenAnswer("unknown"), BoardError("no route"), ENDED):
        assert told == []
        board.answers[TOKEN] = answer
        if answer is CLAIMED:
            await identities.of(TOKEN, fresh=True)
            continue
        with pytest.raises(TokenRefused) as raised:
            await identities.of(TOKEN, fresh=True)
        assert raised.value.who == (WHO if answer is ENDED else None)
    assert told == [WHO.run]


async def test_only_a_claimed_answer_is_kept() -> None:
    identities, board, _, _ = made()
    board.answers[BOARD_TOKEN] = TokenAnswer("refused", "board")
    for _ in range(2):
        with pytest.raises(TokenRefused):
            await identities.of(BOARD_TOKEN, fresh=False)
    assert board.asked == [BOARD_TOKEN, BOARD_TOKEN]


async def test_keeping_can_be_turned_off() -> None:
    identities, board, _, _ = made(keep=0.0)
    for _ in range(2):
        assert await identities.of(TOKEN, fresh=False) == WHO
    assert board.asked == [TOKEN, TOKEN]


async def test_the_kept_answers_are_bounded() -> None:
    identities, board, _, _ = made()
    for n in range(300):
        token = f"gateway-token-{n:04d}"
        board.answers[token] = TokenAnswer("claimed", "gateway", f"run-{n:04d}", "work", "abcdefgh")
        await identities.of(token, fresh=False)
    assert len(identities._kept) <= 256  # pyright: ignore[reportPrivateUsage]
