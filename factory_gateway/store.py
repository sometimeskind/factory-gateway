"""What the gateway keeps on disk (homelab#4504): its grants, and a record of each request and
each action call, in the directory FACTORY_GATEWAY_STORE_DIR names.

- `grants/<ID>.json`: one file per grant. It is written whole, to a file beside it that then
  takes its name, so a crash leaves the old one or the new one. None is deleted.
- `events.jsonl`: the events, as they are logged, each with its time under `at`.

No token is written here. A grant names its run, never what the run signed in with.
"""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import Annotated, Any, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, StringConstraints

log = logging.getLogger(__name__)


class StoreError(Exception):
    """The store did not take a write. It names the kind of failure only."""


class Grant(BaseModel):
    """What one run may do, on what and until when. Its facts never change; the fields from
    `before` on say how far it has come."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    # As the board takes one (factory-board README, "What the gateway granted").
    id: Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")]
    run: str
    stage: str
    item: str
    capability: str
    target: str
    justification: str
    # The policy row that allowed it.
    granted_by: str
    granted_at: AwareDatetime
    # The time limit the run asked for, which the current table is asked about at each call.
    minutes: int
    expires: AwareDatetime

    # What was there before a change that has an undo (homelab#4545), as kube.py read it: whole,
    # and stored before the change is made. None while nothing was changed under the grant.
    before: dict[str, Any] | None = None
    # The same as the one line the board is sent. Set and taken back with `before`.
    undo: str | None = None
    # Why the change is to be undone, from when that is known. `asked`: its run asked for it.
    due: Literal["expired", "revoked", "closed", "asked"] | None = None
    # `kept` may still become `undone`, which is the last word.
    outcome: Literal["kept", "undone"] | None = None
    # How much of the change the board has been sent: its undo, then its latest outcome.
    told: Literal["undo", "kept", "undone"] | None = None

    # The board has it, so the operator can see it and revoke it.
    recorded: bool = False
    ended: Literal["expired", "revoked", "claim-ended"] | None = None
    # The board took its end, or refused it: only its change may be left to send.
    settled: bool = False


class Store:
    def __init__(self, directory: Path) -> None:
        self._grants = directory / "grants"
        self._events = directory / "events.jsonl"
        self._grants.mkdir(exist_ok=True)

    def load(self) -> list[Grant]:
        """Every grant that can be read. One that can't is not honoured."""
        found: list[Grant] = []
        for path in sorted(self._grants.glob("*.json")):
            try:
                found.append(Grant.model_validate_json(path.read_bytes()))
            except (OSError, ValueError) as error:
                log.error(
                    "[GATEWAY] the stored grant %s can't be read and is not honoured: %s",
                    path.name,
                    type(error).__name__,
                )
        return found

    def save(self, grant: Grant) -> None:
        path = self._grants / f"{grant.id}.json"
        partial = path.with_suffix(".partial")
        try:
            with partial.open("w", encoding="utf-8") as file:
                file.write(grant.model_dump_json())
                file.flush()
                os.fsync(file.fileno())
            partial.replace(path)
            # The new name is on disk only once its directory is.
            directory = os.open(self._grants, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        except OSError as error:
            raise StoreError(type(error).__name__) from None

    def append(self, event: dict[str, Any]) -> None:
        try:
            with self._events.open("a", encoding="utf-8") as file:
                file.write(json.dumps(event) + "\n")
                file.flush()
                os.fsync(file.fileno())
        except OSError as error:
            raise StoreError(type(error).__name__) from None
