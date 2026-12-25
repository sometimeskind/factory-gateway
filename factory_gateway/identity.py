"""Who is calling the gateway's MCP: a factory run, as the board says (homelab#3991).

A run sends the gateway token its claim returned. The gateway holds no list of tokens and
checks none itself: it asks the board (`whose_token`) and serves the caller only while the
board answers that the run's claim still runs. A token minted for the board, an unknown
one, and one whose claim ended are refused, and so is every token while the board can't be
asked.

Two ways to ask:

- `fresh=True`, for a tool's own check: the board is asked now. Nothing a tool does rests on
  an answer older than its own call.
- `fresh=False`, for the HTTP layer, which checks every request of an MCP session (the
  handshake, the listing, the call): a `claimed` answer is kept for a few seconds, so one
  call is not three questions. Only `claimed` is kept, under the token's SHA-256.

A refusal is logged and counted with the token's audience, never with the token.
"""

from __future__ import annotations

import hashlib
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass

from prometheus_client import CollectorRegistry, Counter

from factory_gateway.board import CLAIMED, ENDED, WRONG_AUDIENCE, Board, BoardError

log = logging.getLogger(__name__)

# A bearer token longer than this is no token of the board's: refused without asking.
MAX_TOKEN = 512
# Kept answers: one per running run, so a handful. Past this the oldest goes.
MAX_KEPT = 256

# The audiences a refusal is counted under. `board` (and any other service's name the board
# answers) is a token minted for that service; the rest are the gateway's own words.
EMPTY, UNKNOWN_TOKEN, CLAIM_ENDED, UNVERIFIED = "empty", "unknown", "gateway-ended", "unverified"


@dataclass(frozen=True)
class RunIdentity:
    run: str
    stage: str
    item: str


class TokenRefused(Exception):
    """The caller is not served. `audience` says why, and is safe to log. `who` is the run
    whose claim has ended; None for any other token."""

    def __init__(self, audience: str, who: RunIdentity | None = None) -> None:
        super().__init__(audience)
        self.audience = audience
        self.who = who


class Identities:
    def __init__(
        self,
        board: Board,
        registry: CollectorRegistry,
        keep_seconds: float = 5.0,
        clock: Callable[[], float] = time.monotonic,
        claim_ended: Callable[[str], None] = lambda run: None,
    ) -> None:
        """`claim_ended` is told the run each time the board answers that its claim ended."""
        self._claim_ended = claim_ended
        self._board = board
        self._keep_seconds = keep_seconds
        self._clock = clock
        self._kept: dict[str, tuple[float, RunIdentity]] = {}
        self._refused = Counter(
            "factory_gateway_tokens_refused",
            "Bearer tokens the gateway's MCP refused, by the token's audience.",
            ["audience"],
            registry=registry,
        )

    async def of(self, token: str, *, fresh: bool) -> RunIdentity:
        """The run whose gateway token this is, while its claim runs. Raises TokenRefused
        for anything else."""
        if not token:
            raise self._refuse(EMPTY)
        if len(token) > MAX_TOKEN:
            raise self._refuse(UNKNOWN_TOKEN)
        key = hashlib.sha256(token.encode()).hexdigest()
        if not fresh:
            kept = self._kept.get(key)
            if kept is not None and kept[0] > self._clock():
                return kept[1]
        self._kept.pop(key, None)
        try:
            answer = await self._board.whose_token(token)
        except BoardError as error:
            log.warning("[GATEWAY] the board could not be asked whose token it is: %s", error)
            raise self._refuse(UNVERIFIED) from None
        who = None
        if answer.run and answer.stage and answer.item:
            who = RunIdentity(answer.run, answer.stage, answer.item)
        if answer.status == CLAIMED and who is not None:
            self._keep(key, who)
            return who
        if answer.status == ENDED:
            if who is not None:
                self._claim_ended(who.run)
            raise self._refuse(CLAIM_ENDED, who)
        if answer.status == WRONG_AUDIENCE and answer.audience:
            raise self._refuse(answer.audience)
        raise self._refuse(UNKNOWN_TOKEN)

    def _keep(self, key: str, who: RunIdentity) -> None:
        if self._keep_seconds <= 0:
            return
        now = self._clock()
        for old in [k for k, (until, _) in self._kept.items() if until <= now]:
            del self._kept[old]
        while len(self._kept) >= MAX_KEPT:
            del self._kept[next(iter(self._kept))]
        self._kept[key] = (now + self._keep_seconds, who)

    def _refuse(self, audience: str, who: RunIdentity | None = None) -> TokenRefused:
        self._refused.labels(audience=audience).inc()
        if who is None:
            log.warning("[GATEWAY] token refused audience=%s", audience)
        else:
            log.warning("[GATEWAY] token refused audience=%s run=%s", audience, who.run)
        return TokenRefused(audience, who)
