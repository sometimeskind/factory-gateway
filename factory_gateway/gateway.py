"""One tick: record what is owed, take the runs asked for, run each once, record each.

Exit statuses, as the board shows them on the item:
- 0: the call succeeded; the board closes the item as done.
- 1: the API refused the call, or it did not complete (a timeout may have taken effect).
- 2: the gateway refused the run on its own check; nothing was called.

A run is never tried again, whatever its status (homelab#3241: a second `create job`
duplicates the work, and the operator's `run` authorises one execution). Recording is
different: it changes nothing on the cluster, so a record the board didn't take is kept and
sent again on the next tick, for as long as the process lives. If the process dies first,
the run stays `running` on the board, the operator's to close.
"""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from prometheus_client import CollectorRegistry, Counter, Gauge

from factory_gateway.actions import VERBS, Action, Refused, parse
from factory_gateway.board import Board, BoardError, BoardRefused, Run
from factory_gateway.kube import ApiError, Kube

log = logging.getLogger(__name__)
events = logging.getLogger("factory_gateway.events")

OK, FAILED, REFUSED = 0, 1, 2
OUTCOMES = {OK: "succeeded", FAILED: "failed", REFUSED: "refused"}
# The board's limits on record_run's output (factory-board, RunOutputLine).
MAX_LINE = 300
_CONTROL = re.compile(r"[\x00-\x1f\x7f]")


class Metrics:
    def __init__(self, registry: CollectorRegistry) -> None:
        self.last_good_poll = Gauge(
            "factory_gateway_last_good_poll_timestamp_seconds",
            "When list_runs last answered.",
            registry=registry,
        )
        self.poll_failures = Counter(
            "factory_gateway_poll_failures",
            "list_runs calls that failed.",
            registry=registry,
        )
        self.runs = Counter(
            "factory_gateway_runs",
            "Runs taken from the board, by verb and outcome.",
            ["verb", "outcome"],
            registry=registry,
        )
        self.unrecorded = Gauge(
            "factory_gateway_unrecorded_runs",
            "Runs that ended and that the board has not taken a record of yet.",
            registry=registry,
        )


@dataclass(frozen=True)
class Record:
    item: str
    exit_status: int
    output: list[str]


class Gateway:
    def __init__(
        self,
        board: Board,
        kube: Kube,
        metrics: Metrics,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._board = board
        self._kube = kube
        self._metrics = metrics
        self._now = now
        self._owed: dict[str, Record] = {}

    async def tick(self) -> None:
        await self._send_owed()
        try:
            runs = await self._board.list_runs()
        except BoardError as error:
            self._metrics.poll_failures.inc()
            log.warning("[GATEWAY] list_runs failed: %s", error)
            return
        self._metrics.last_good_poll.set(self._now().timestamp())
        for run in runs:
            await self._run(run)

    async def _run(self, run: Run) -> None:
        verb, namespace, target = _raw_verb(run.fields), None, None
        try:
            action = parse(run.fields)
        except Refused as refused:
            status, lines = REFUSED, [refused.reason]
        else:
            verb, namespace, target = action.verb, action.namespace, action.target
            status, line = await execute(self._kube, action)
            lines = [line]
        self._metrics.runs.labels(verb=verb or "unknown", outcome=OUTCOMES[status]).inc()
        record = Record(run.item, status, [_line(each) for each in lines])
        recorded = await self._send(record)
        events.info(
            json.dumps(
                {
                    "event": "run",
                    "item": run.item,
                    "verb": verb,
                    "namespace": namespace,
                    "target": target,
                    "requested_by": _short(run.requested_by),
                    "requested_at": _short(run.requested_at),
                    "exit_status": status,
                    "outcome": OUTCOMES[status],
                    "recorded": recorded,
                }
            )
        )

    async def _send(self, record: Record) -> bool:
        try:
            await self._board.record_run(record.item, record.exit_status, record.output)
        except BoardRefused as error:
            # The board will refuse it again: the run stays as the board has it.
            log.error(
                "[GATEWAY] item=%s record_run refused, not sent again: %s", record.item, error
            )
            self._owed.pop(record.item, None)
            self._metrics.unrecorded.set(len(self._owed))
            return False
        except BoardError as error:
            log.warning(
                "[GATEWAY] item=%s record_run failed, kept for the next tick: %s",
                record.item,
                error,
            )
            self._owed[record.item] = record
            self._metrics.unrecorded.set(len(self._owed))
            return False
        self._owed.pop(record.item, None)
        self._metrics.unrecorded.set(len(self._owed))
        return True

    async def _send_owed(self) -> None:
        for record in list(self._owed.values()):
            if await self._send(record):
                events.info(json.dumps({"event": "recorded", "item": record.item}))


async def execute(kube: Kube, action: Action) -> tuple[int, str]:
    """Make the action's call, once: its exit status, and the one line that says how it went.
    A granted call of a run (server.py) is made here too."""
    return await attempt(kube.execute(action))


async def attempt(call: Awaitable[str]) -> tuple[int, str]:
    """The same for any one call on the cluster."""
    try:
        return OK, _line(await call)
    except ApiError as error:
        return FAILED, _line(error.line)
    except Exception as error:
        return FAILED, (
            f"the API call did not complete ({type(error).__name__}): "
            "it may have taken effect, so check before asking again"
        )


def _raw_verb(fields: Any) -> str | None:
    """The verb as the fields name it, when it is one the gateway knows; for a refused run's
    event and metric. Anything else the board sent is left out of both."""
    action = fields.get("action") if isinstance(fields, dict) else None  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
    verb = action.get("verb") if isinstance(action, dict) else None  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
    return verb if verb in VERBS or verb == "delete" else None


def _line(text: str) -> str:
    """One line the board takes: no control characters, at most 300 characters."""
    flat = _CONTROL.sub(" ", text)
    return flat if len(flat) <= MAX_LINE else flat[: MAX_LINE - 1] + "…"


def _short(text: str) -> str:
    return _line(text)[:64]
