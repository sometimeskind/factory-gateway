"""What the gateway keeps on disk (homelab#4504): its grants, the requests it left to an approver
(homelab#4558), and a record of each request and each action call, in the directory
FACTORY_GATEWAY_STORE_DIR names.

- `grants/<ID>.json`: one file per grant. It is written whole, to a file beside it that then
  takes its name, so a crash leaves the old one or the new one. None is deleted.
- `requests/<ID>.json`: the same, one file per request that waits, or waited, for an approver.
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

# As the board takes one, for a grant and for a request (factory-board README, "What the gateway
# granted" and "The approver stage").
_Id = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")]

# How `granted_by` starts for a grant that an approver run made; that run's ID follows.
APPROVED_BY = "approver "


class StoreError(Exception):
    """The store did not take a write. It names the kind of failure only."""


class Grant(BaseModel):
    """What one run may do, on what and until when. Its facts never change; the fields from
    `before` on say how far it has come."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    id: _Id
    run: str
    stage: str
    item: str
    capability: str
    target: str
    justification: str
    # The policy row that allowed it, or the approver run that did.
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

    @property
    def approved(self) -> bool:
        """An approver run allowed it, not a policy row by itself."""
        return self.granted_by.startswith(APPROVED_BY)


class Request(BaseModel):
    """One request that a policy row leaves to an approver run (approver.py). What was asked
    never changes; the fields from `approver_item` on say how far it has come."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    id: _Id
    run: str
    stage: str
    item: str
    capability: str
    target: str
    justification: str
    minutes: int
    asked_at: AwareDatetime
    # No verdict counts from then on.
    deadline: AwareDatetime

    # The board's `approver` item for it, and the alert labels of the asking run's incident as
    # the board answered them: empty for a run that holds none.
    approver_item: str | None = None
    labels: dict[str, str] = {}
    # The item may still be open on the board. True from before it is opened, since an answer of
    # the board's can get lost.
    item_open: bool = True

    # `approved` has no grant yet, and `granted` has one. Every state after them grants nothing.
    state: Literal[
        "pending",
        "approved",
        "granted",
        "refused",
        "expired",
        "unreadable",
        "failed",
        "claim-ended",
        "uncollected",
    ] = "pending"
    # Why it grants nothing, in the words the asking run gets.
    why: str | None = None
    # The approver run that answered, and when.
    approver: str | None = None
    decided_at: AwareDatetime | None = None
    # The grant's ID, chosen and stored before the grant is made, so that it is made once.
    grant: str | None = None
    # Whether the board has it as `wanted`; None while there is nothing to record.
    wanted: Literal["owed", "recorded", "not-recorded"] | None = None


class Store:
    def __init__(self, directory: Path) -> None:
        self._grants = directory / "grants"
        self._requests = directory / "requests"
        self._events = directory / "events.jsonl"
        self._grants.mkdir(exist_ok=True)
        self._requests.mkdir(exist_ok=True)

    def load(self) -> list[Grant]:
        """Every grant that can be read. One that can't is not honoured."""
        return _load(self._grants, Grant, "grant")

    def save(self, grant: Grant) -> None:
        _save(self._grants / f"{grant.id}.json", grant)

    def load_requests(self) -> list[Request]:
        """Every request that can be read. One that can't gets no grant."""
        return _load(self._requests, Request, "request")

    def save_request(self, request: Request) -> None:
        _save(self._requests / f"{request.id}.json", request)

    def append(self, event: dict[str, Any]) -> None:
        try:
            with self._events.open("a", encoding="utf-8") as file:
                file.write(json.dumps(event) + "\n")
                file.flush()
                os.fsync(file.fileno())
        except OSError as error:
            raise StoreError(type(error).__name__) from None


def _load[M: BaseModel](directory: Path, model: type[M], what: str) -> list[M]:
    found: list[M] = []
    for path in sorted(directory.glob("*.json")):
        try:
            found.append(model.model_validate_json(path.read_bytes()))
        except (OSError, ValueError) as error:
            log.error(
                "[GATEWAY] the stored %s %s can't be read and is not honoured: %s",
                what,
                path.name,
                type(error).__name__,
            )
    return found


def _save(path: Path, record: BaseModel) -> None:
    partial = path.with_suffix(".partial")
    try:
        with partial.open("w", encoding="utf-8") as file:
            file.write(record.model_dump_json())
            file.flush()
            os.fsync(file.fileno())
        partial.replace(path)
        # The new name is on disk only once its directory is.
        directory = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    except OSError as error:
        raise StoreError(type(error).__name__) from None
