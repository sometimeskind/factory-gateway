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
  used, or that the item its run held has closed. The gateway can't ask by run ID, so without
  either the grant ends at its expiry.

A change that has an undo (homelab#4545) outlives the call that makes it, and is undone at its
grant's expiry, at the operator's revoke, or when the run's item has closed. The claim's end
alone does not undo it: the item's next run may still need it.

- What was there before is read and stored before the change is made, so that a process which
  dies in between leaves enough behind to undo it.
- A target has one earlier value, the one that was there before the gateway's first change. A
  second grant that changes the same target takes that value over. The target is put back once
  every grant that changed it is due, or at once when the operator revokes one of them.
- An undo is tried again each tick until it is done. It needs neither the board nor the store,
  but the board is told of it, and both are caught up later.
"""

from __future__ import annotations

import asyncio
import json
import logging
import secrets
from collections.abc import Callable, Collection
from datetime import UTC, datetime, timedelta
from typing import Any

from factory_gateway.actions import Change, Refused, requested
from factory_gateway.board import LIVE, Board, BoardError, BoardRefused, Revokes
from factory_gateway.identity import RunIdentity
from factory_gateway.kube import ApiError, Kube, undo_line
from factory_gateway.store import Grant, Store, StoreError

log = logging.getLogger(__name__)
events = logging.getLogger("factory_gateway.events")

EXPIRED, REVOKED, CLAIM_ENDED = "expired", "revoked", "claim-ended"
# A change's own: its run's item has closed, and it was taken back.
CLOSED, UNDONE = "closed", "undone"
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
        kube: Kube,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._store = store
        self._board = board
        self._kube = kube
        self._now = now
        self._held = {grant.id: grant for grant in store.load()}
        # Held from the check of a grant until its change is made, and while changes are undone.
        # Without it an undo could run between a change's read and its write.
        self.changing = asyncio.Lock()

    async def make(
        self,
        who: RunIdentity,
        capability: str,
        target: str,
        justification: str,
        minutes: int,
        *,
        granted_by: str | None = None,
        grant_id: str | None = None,
    ) -> Grant:
        """A new grant, stored and then sent to the board. The caller has checked the target
        and the policy table. `granted_by` is the run's policy row unless an approver run
        allowed it, whose request has chosen the ID too. If the board can't be reached, the
        grant comes back with `recorded` false: it does not work until a later tick has sent
        it. Raises NotGranted when the store or the board refuses it."""
        now = self._now()
        grant = Grant(
            id=grant_id or secrets.token_hex(8),
            run=who.run,
            stage=who.stage,
            item=who.item,
            capability=capability,
            target=target,
            justification=justification,
            granted_by=granted_by or f"policy {who.stage}.{capability}",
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

    def find(self, grant_id: str) -> Grant | None:
        """The grant with this ID as it is now, ended or not; None when none was made."""
        return self._held.get(grant_id)

    async def usable(self, run: str, capability: str, target: str) -> Grant:
        """The grant that lets this run do this now, with the revokes read from the board
        now. Raises Unusable when there is none, or when the board can't be asked."""
        try:
            revokes = await self._board.list_revokes()
        except BoardError as error:
            log.warning("[GATEWAY] run=%s the revokes could not be read: %s", run, kind(error))
            held = self._matching(run, capability, target)
            raise Unusable(
                "the board could not be asked for the revokes: try again",
                held[-1] if held else None,
            ) from None
        self._settle(revokes)
        # Nothing is awaited from here on: what is checked is what is so when this returns.
        held = self._matching(run, capability, target)
        reason = "your run has no grant for this capability and target: ask with request_action"
        for grant in held:
            why_not = self._why_not(grant, revokes.revoked)
            if why_not is None:
                return grant
            reason = why_not
        raise Unusable(reason, held[-1] if held else None)

    async def hold(self, grant: Grant, change: Change) -> Grant:
        """Store what is there before a change under this usable grant, and answer with the
        grant that has it. The caller holds `changing` and then makes the change. Raises
        Unusable when the value could not be read or stored: then nothing may be changed."""
        if grant.undo is not None:
            return grant
        before = next(
            (
                other.before
                for other in self._standing()
                if (other.capability, other.target) == (grant.capability, grant.target)
            ),
            None,
        )
        if before is None:
            try:
                before = await self._kube.read(change)
            except ApiError as error:
                raise Unusable(
                    f"what is there now could not be read, so nothing was changed: {error.line}",
                    grant,
                ) from None
            except Exception as error:
                raise Unusable(
                    "what is there now could not be read, so nothing was changed "
                    f"({type(error).__name__})",
                    grant,
                ) from None
            # The grant may have ended while the API was asked.
            why_not = self._why_not(self._held[grant.id], ())
            if why_not is not None:
                raise Unusable(why_not, grant)
        if not self._change(grant, before=before, undo=undo_line(change, before)):
            raise Unusable(
                "what is there now could not be stored, so nothing was changed: try again", grant
            )
        return self._held[grant.id]

    async def change(self, grant: Grant, change: Change, *, first: bool) -> str:
        """Make the change, once. `first` says that `hold` stored the earlier value for this
        very call: if the API turns it down, the grant has changed nothing after all. The next
        tick sends the board the undo."""
        try:
            return await self._kube.change(change)
        except ApiError as error:
            if first and error.refused:
                self._change(grant, before=None, undo=None)
            raise

    def claim_ended(self, run: str) -> None:
        """The board said that this run's claim has ended: so do its grants."""
        for grant in self._live():
            if grant.run == run:
                self._end(grant, CLAIM_ENDED)

    async def tick(self) -> None:
        """Read the revokes, end what is over, undo the changes that are due and send the board
        what it does not have. It asks the board nothing while there is no live grant, no
        change that stands and nothing to send."""
        reached = True
        revokes = Revokes()
        if self._live() or self._standing():
            try:
                revokes = await self._board.list_revokes()
            except BoardError as error:
                log.warning("[GATEWAY] the revokes could not be read: %s", kind(error))
                reached = False
        self._settle(revokes)
        for grant in self._live():
            if self._now() >= grant.expires:
                self._end(grant, EXPIRED)
        await self._undo(revokes)
        # One failure is enough to know: the operator's runs wait for this tick.
        for grant_id in list(self._held):
            # While a change is being made its undo may still be taken back, and the board
            # keeps what it was sent for good: the next tick sends it.
            if not reached or self.changing.locked():
                break
            if _owed(self._held[grant_id]):
                reached = await self._send(self._held[grant_id])

    def write_event(self, event: dict[str, Any]) -> None:
        """One line in the log, and the same in the store. The log has it whatever happens to
        the store."""
        events.info(json.dumps(event))
        try:
            self._store.append({"at": self._now().isoformat()} | event)
        except StoreError as error:
            log.error("[GATEWAY] an event was logged and not stored: %s", error)

    def _live(self) -> list[Grant]:
        return [each for each in self._held.values() if each.ended is None and not each.settled]

    def _standing(self) -> list[Grant]:
        """The grants whose change stands, or may: stored, and not undone. Ended ones too."""
        return [g for g in self._held.values() if g.undo is not None and g.outcome != UNDONE]

    def _why_due(self, grant: Grant, revokes: Revokes) -> str | None:
        """Why the grant's change is to be undone; None while it may stand. A revoke counts
        above the others, since it does not wait for another grant's change."""
        if REVOKED in (grant.due, grant.ended) or grant.id in revokes.revoked:
            return REVOKED
        if grant.due is not None:
            return grant.due
        if grant.id in revokes.closed:
            return CLOSED
        return EXPIRED if self._now() >= grant.expires else None

    async def _undo(self, revokes: Revokes) -> None:
        """Put back each target whose change is due."""
        if not any(self._why_due(grant, revokes) for grant in self._standing()):
            return
        async with self.changing:
            targets: dict[tuple[str, str], dict[str, str | None]] = {}
            for grant in self._standing():
                why = self._why_due(grant, revokes)
                if why is not None and why != grant.due:
                    # For a later tick, which may not reach the board. If the store does not
                    # take it, this one goes on all the same.
                    self._change(grant, due=why)
                targets.setdefault((grant.capability, grant.target), {})[grant.id] = why
            for whys in targets.values():
                if REVOKED in whys.values() or None not in whys.values():
                    await self._put_back(whys)

    async def _put_back(self, whys: dict[str, str | None]) -> None:
        """Put one target back, for the grants that changed it, and why each is due: None for
        one that is not, whose change goes with another's revoke."""
        grants = [self._held[grant_id] for grant_id in whys]
        first = grants[0]
        try:
            change = requested(first.capability, first.target)
            if not isinstance(change, Change) or first.before is None:
                raise Refused("a change with no undo")
            wrote = await self._kube.restore(change, first.before)
        except Exception as error:
            status = error.status if isinstance(error, ApiError) else None
            log.warning(
                "[GATEWAY] grant=%s its change could not be undone, tried again at the next "
                "poll: %s",
                first.id,
                type(error).__name__ if status is None else f"the API answered {status}",
            )
            return
        for grant in grants:
            if not self._change(grant, outcome=UNDONE) and not wrote:
                # The next tick finds nothing to put back either, and marks it then.
                continue
            self.write_event(
                {
                    "event": "undo",
                    "run": grant.run,
                    "stage": grant.stage,
                    "item": grant.item,
                    "capability": grant.capability,
                    "target": grant.target,
                    "grant": grant.id,
                    "why": whys[grant.id] or REVOKED,
                    "outcome": "restored" if wrote else "not-needed",
                }
            )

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
        if grant.outcome == UNDONE:
            # The board keeps one undo and one outcome per grant: another change needs its own.
            return "the change made under the grant was undone: ask for a new grant"
        return None

    def _settle(self, revokes: Revokes) -> None:
        """End the live grants that the board says are over."""
        for grant in self._live():
            if grant.id in revokes.revoked:
                self._end(grant, REVOKED)
            elif grant.id in revokes.closed:
                self._end(grant, CLAIM_ENDED)

    def _end(self, grant: Grant, why: str) -> None:
        """The next tick sends the end to the board."""
        if self._change(grant, ended=why):
            log.info("[GATEWAY] grant=%s run=%s ended: %s", grant.id, grant.run, why)

    async def _send(self, grant: Grant) -> bool:
        """Send the board the grant as it is. False when the board could not be reached, and
        the next tick sends it again."""
        told: dict[str, str] = {} if grant.undo is None else {"told": grant.outcome or "undo"}
        try:
            state = await self._board.record_grant(grant)
        except BoardRefused as error:
            # It will refuse it again. A grant it never took stays unusable. Its change, if it
            # made one, is undone all the same.
            log.error(
                "[GATEWAY] grant=%s record_grant refused, not sent again: %s",
                grant.id,
                kind(error),
            )
            self._change(grant, settled=True, **told)
            return True
        except BoardError as error:
            log.warning(
                "[GATEWAY] grant=%s record_grant failed, kept for the next tick: %s",
                grant.id,
                kind(error),
            )
            return False
        if grant.ended is not None:
            self._change(grant, settled=True, **told)
        elif state == LIVE:
            self._change(grant, recorded=True, **told)
        else:
            if told:
                self._change(grant, **told)
            if self._held[grant.id].ended is None:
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


def _owed(grant: Grant) -> bool:
    """Whether the board does not have all of the grant as it is now."""
    if grant.undo is not None and grant.told != (grant.outcome or "undo"):
        return True
    return not grant.settled and (grant.ended is not None or not grant.recorded)


def kind(error: BoardError) -> str:
    """The kind of failure only: the board's words may quote the justification."""
    return type(error.__cause__).__name__ if error.__cause__ else "no readable answer"
