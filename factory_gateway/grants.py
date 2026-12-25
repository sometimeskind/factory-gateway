"""The grants the gateway made to factory runs: how one is made, when it works, how it ends
(homelab#4504, chunk 5 of homelab#4421).

The gateway is the authority. The board holds a copy, so that the operator can see a grant and
revoke it, and a grant works only once the board has it.

What is held in memory is what the store took: a change the store did not take did not happen,
and the next tick tries it again. That is safe for an end too. A call reads the clock and the
board's revokes for itself, so it never rests on an end having been stored.

A grant ends once, for one of three reasons:

- `expired`: its time is over.
- `revoked`: the operator revoked it on the board.
- `claim-ended`: the board said that its run's claim has ended, when that run's token was next
  used. The gateway can't ask by run ID, so without such a call the grant ends at its expiry.
"""

from __future__ import annotations

import logging
import secrets
from collections.abc import Callable, Collection
from datetime import UTC, datetime, timedelta
from typing import Any

from factory_gateway.board import LIVE, Board, BoardError, BoardRefused
from factory_gateway.identity import RunIdentity
from factory_gateway.store import Grant, Store, StoreError

log = logging.getLogger(__name__)

EXPIRED, REVOKED, CLAIM_ENDED = "expired", "revoked", "claim-ended"
_WHY_ENDED = {
    EXPIRED: "the grant has expired",
    REVOKED: "the operator revoked the grant",
    CLAIM_ENDED: "the claim the grant was made under has ended",
}


class NotGranted(Exception):
    """No grant was made."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class Unusable(Exception):
    """No grant lets this call through. `grant` is the one that came closest, if any."""

    def __init__(self, reason: str, grant: Grant | None) -> None:
        super().__init__(reason)
        self.reason = reason
        self.grant = grant


class Grants:
    def __init__(
        self,
        store: Store,
        board: Board,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._store = store
        self._board = board
        self._now = now
        self._held = {grant.id: grant for grant in store.load()}

    async def make(
        self, who: RunIdentity, capability: str, target: str, justification: str, minutes: int
    ) -> Grant:
        """A new grant, stored and then sent to the board. The caller has checked the target
        and the policy table. If the board can't be reached, the grant comes back with
        `recorded` false: it does not work until a later tick has sent it. Raises NotGranted
        when the store or the board refuses it."""
        now = self._now()
        grant = Grant(
            id=secrets.token_hex(8),
            run=who.run,
            stage=who.stage,
            item=who.item,
            capability=capability,
            target=target,
            justification=justification,
            granted_by=f"policy {who.stage}.{capability}",
            granted_at=now,
            minutes=minutes,
            # Whole seconds, rounded down: never later than asked.
            expires=(now + timedelta(minutes=minutes)).replace(microsecond=0),
        )
        try:
            self._store.save(grant)
        except StoreError as error:
            log.error("[GATEWAY] run=%s a grant was not stored: %s", who.run, error)
            raise NotGranted("the gateway could not store the grant") from None
        self._held[grant.id] = grant
        await self._send(grant)
        grant = self._held[grant.id]
        if grant.settled or grant.ended is not None:
            raise NotGranted("the board did not take the grant")
        return grant

    async def usable(self, run: str, capability: str, target: str) -> Grant:
        """The grant that lets this run do this now, with the revokes read from the board
        now. Raises Unusable when there is none, or when the board can't be asked."""
        try:
            revoked = await self._board.list_revokes()
        except BoardError as error:
            log.warning("[GATEWAY] run=%s the revokes could not be read: %s", run, _kind(error))
            held = self._matching(run, capability, target)
            raise Unusable(
                "the board could not be asked for the revokes: try again",
                held[-1] if held else None,
            ) from None
        self._revoke(revoked)
        # Nothing is awaited from here on: what is checked is what is so when this returns.
        held = self._matching(run, capability, target)
        reason = "your run has no grant for this capability and target: ask with request_action"
        for grant in held:
            why_not = self._why_not(grant, revoked)
            if why_not is None:
                return grant
            reason = why_not
        raise Unusable(reason, held[-1] if held else None)

    def claim_ended(self, run: str) -> None:
        """The board said that this run's claim has ended: so do its grants."""
        for grant in self._live():
            if grant.run == run:
                self._end(grant, CLAIM_ENDED)

    async def tick(self) -> None:
        """Read the revokes, end what is over and send the board what it does not have. It
        asks the board nothing while there is no live grant and nothing to send."""
        reached = True
        if self._live():
            try:
                self._revoke(await self._board.list_revokes())
            except BoardError as error:
                log.warning("[GATEWAY] the revokes could not be read: %s", _kind(error))
                reached = False
        for grant in self._live():
            if self._now() >= grant.expires:
                self._end(grant, EXPIRED)
        # One failure is enough to know: the operator's runs wait for this tick.
        for grant in list(self._held.values()):
            if not reached:
                break
            if not grant.settled and (grant.ended is not None or not grant.recorded):
                reached = await self._send(self._held[grant.id])

    def keep_event(self, event: dict[str, Any]) -> None:
        """Keep a logged event in the store too. The log has it whatever happens here."""
        try:
            self._store.append({"at": self._now().isoformat()} | event)
        except StoreError as error:
            log.error("[GATEWAY] an event was logged and not stored: %s", error)

    def _live(self) -> list[Grant]:
        return [each for each in self._held.values() if each.ended is None and not each.settled]

    def _matching(self, run: str, capability: str, target: str) -> list[Grant]:
        """The run's grants for this, the oldest first."""
        asked = (run, capability, target)
        found = [g for g in self._held.values() if (g.run, g.capability, g.target) == asked]
        return sorted(found, key=lambda grant: grant.granted_at)

    def _why_not(self, grant: Grant, revoked: Collection[str]) -> str | None:
        """Why the grant does not work now; None when it does."""
        if grant.id in revoked:
            return _WHY_ENDED[REVOKED]
        if grant.ended is not None:
            return _WHY_ENDED[grant.ended]
        if self._now() >= grant.expires:
            return _WHY_ENDED[EXPIRED]
        if grant.settled:
            return "the board did not take the grant"
        if not grant.recorded:
            return "the board has not recorded the grant yet: try again in a few seconds"
        return None

    def _revoke(self, revoked: Collection[str]) -> None:
        for grant in self._live():
            if grant.id in revoked:
                self._end(grant, REVOKED)

    def _end(self, grant: Grant, why: str) -> None:
        """The next tick sends the end to the board."""
        if self._change(grant, ended=why):
            log.info("[GATEWAY] grant=%s run=%s ended: %s", grant.id, grant.run, why)

    async def _send(self, grant: Grant) -> bool:
        """Send the board the grant as it is. False when the board could not be reached, and
        the next tick sends it again."""
        try:
            state = await self._board.record_grant(grant)
        except BoardRefused as error:
            # It will refuse it again. A grant it never took stays unusable.
            log.error(
                "[GATEWAY] grant=%s record_grant refused, not sent again: %s",
                grant.id,
                _kind(error),
            )
            self._change(grant, settled=True)
            return True
        except BoardError as error:
            log.warning(
                "[GATEWAY] grant=%s record_grant failed, kept for the next tick: %s",
                grant.id,
                _kind(error),
            )
            return False
        if grant.ended is not None:
            self._change(grant, settled=True)
        elif state == LIVE:
            self._change(grant, recorded=True)
        elif self._held[grant.id].ended is None:
            # Revoked before this answer came, or past its expiry by the board's clock.
            self._end(grant, state)
        return True

    def _change(self, grant: Grant, **change: Any) -> bool:
        """Change the grant as it is held now, which a call may have ended while the board
        was asked. Whether the store took it."""
        changed = self._held[grant.id].model_copy(update=change)
        try:
            self._store.save(changed)
        except StoreError as error:
            log.error("[GATEWAY] grant=%s a change was not stored: %s", grant.id, error)
            return False
        self._held[grant.id] = changed
        return True


def _kind(error: BoardError) -> str:
    """The kind of failure only: the board's words may quote the justification."""
    return type(error.__cause__).__name__ if error.__cause__ else "no readable answer"
