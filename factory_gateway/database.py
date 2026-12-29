"""The metadata of one database for a factory run (homelab#4710, chunk 6 of homelab#4533): sizes,
row counts, bloat, locks, replication lag and long transactions, and no row and no query text.

homelab's `kubernetes/postgres/files/db-metadata-functions.sql` has a function for each reading, in
the schema `db_metadata` of each database. The gateway's login may execute them and nothing else, so
what a run can learn is decided there. Here:

- **The statements are the ones below and no other**: a select of one function, its columns by name.
  A run picks a statement by its reading's name. No text of a run's goes into one, and the one value
  a run gives, a number of seconds, is sent as a parameter.
- **A call has a connection of its own**, closed at its end, and at most two are open at a time.
- **Connecting and reading each have a time limit.** The client blocks, so it runs in a thread, and
  a call that is over its limit leaves its thread behind. The client's own limit on each wait for
  the server ends that thread, and the server ends the statement at the same limit.
- **A failure is told by its kind**, never in the server's words, which may quote what it holds.
"""

from __future__ import annotations

import asyncio
import logging
import re
import ssl
import threading
from collections.abc import Callable, Collection
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any, Protocol

import pg8000.native  # pyright: ignore[reportMissingTypeStubs]

from factory_gateway.actions import Refused

log = logging.getLogger(__name__)

# README.md, "The database metadata", names these limits, and so does the tool's description.
CONNECT_SECONDS = 5.0
READ_SECONDS = 15.0
MAX_CONNECTIONS = 2

# Each reading, which is the name of its function, and the columns of the function.
READINGS = {
    "database_sizes": ("database_name", "total_bytes"),
    "table_sizes": ("schema_name", "table_name", "total_bytes", "table_bytes", "index_bytes"),
    "table_row_counts": ("schema_name", "table_name", "live_rows", "planner_rows"),
    "table_bloat": (
        "schema_name",
        "table_name",
        "live_rows",
        "dead_rows",
        "dead_fraction",
        "last_vacuum",
        "last_analyze",
    ),
    "relation_locks": ("schema_name", "relation_name", "lock_mode", "granted", "lock_count"),
    "replication_lag": (
        "standby_name",
        "state",
        "sync_state",
        "replay_lag_bytes",
        "replay_lag_seconds",
    ),
    "long_transactions": (
        "pid",
        "database_name",
        "role_name",
        "state",
        "transaction_seconds",
        "state_seconds",
    ),
}
# The one reading with an argument, the function's own default for it and the most it may be: a day.
LONG_TRANSACTIONS = "long_transactions"
DEFAULT_MIN_SECONDS = 60
MAX_MIN_SECONDS = 86_400

# The server's code for a statement that it ended at the time limit.
_CANCELLED = "57014"
_CODE = re.compile(r"[0-9A-Z]{5}", re.ASCII)


class NotRead(Exception):
    """There is no reading. The reason holds nothing that the server wrote but its error code."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class Reading:
    """One statement, and the columns of its rows."""

    sql: str
    columns: tuple[str, ...]
    parameters: dict[str, int]


def reading_of(name: str, min_seconds: int | None) -> Reading:
    """The reading a call asks for, or Refused with the reason, which does not quote the call."""
    if name not in READINGS:
        raise Refused(f"the gateway has no such reading: only {', '.join(READINGS)}")
    columns = READINGS[name]
    argument, parameters = "", dict[str, int]()
    if name == LONG_TRANSACTIONS:
        seconds = DEFAULT_MIN_SECONDS if min_seconds is None else min_seconds
        if not 0 <= seconds <= MAX_MIN_SECONDS:
            raise Refused(f"min_seconds must be between 0 and {MAX_MIN_SECONDS}")
        argument, parameters = "CAST(:min_seconds AS integer)", {"min_seconds": seconds}
    elif min_seconds is not None:
        raise Refused(f"only {LONG_TRANSACTIONS} takes min_seconds")
    sql = f"SELECT {', '.join(columns)} FROM db_metadata.{name}({argument})"
    return Reading(sql, columns, parameters)


class Connection(Protocol):
    """What the gateway uses of the client's connection. Both calls block."""

    def run(self, sql: str, **parameters: Any) -> Any: ...

    def close(self) -> None: ...


# Any: the client has no types of its own.
_CLIENT: Any = pg8000.native.Connection  # pyright: ignore[reportUnknownMemberType]


def connector(host: str, port: int, user: str, password: str) -> Callable[[str], Connection]:
    """Opens a connection to a database of the one server. It is always encrypted. The server's
    certificate is not verified, as with `sslmode=require`: the cluster's Postgres signs its own."""
    tls = ssl.create_default_context()
    tls.check_hostname = False
    tls.verify_mode = ssl.CERT_NONE

    def connect(database: str) -> Connection:
        return _CLIENT(
            user,
            host=host,
            port=port,
            password=password,
            database=database,
            ssl_context=tls,
            # For each wait for the server.
            timeout=READ_SECONDS,
            application_name="factory-gateway",
            # In milliseconds. As a parameter of the connection, so that no statement sets it.
            startup_params={"statement_timeout": str(int(READ_SECONDS * 1000))},
        )

    return connect


class Databases:
    """The databases whose metadata the gateway reads."""

    def __init__(
        self,
        connect: Callable[[str], Connection],
        names: Collection[str],
        connect_seconds: float = CONNECT_SECONDS,
        read_seconds: float = READ_SECONDS,
    ) -> None:
        self._connect = connect
        self._names = tuple(names)
        self._connect_seconds = connect_seconds
        self._read_seconds = read_seconds
        # Held from the check of a call's grant until its reading is over, so that a call that had
        # to wait for its turn is checked after the wait.
        self.turns = asyncio.Semaphore(MAX_CONNECTIONS)

    def check(self, database: str) -> None:
        """Raises Refused for a database that is not one of them."""
        if database not in self._names:
            raise Refused(
                "the gateway reads no metadata of this database: "
                f"only of {', '.join(sorted(self._names))}"
            )

    async def read(self, database: str, reading: Reading) -> list[dict[str, Any]]:
        """The rows of one reading, by column. The caller has checked the database and the grant,
        and holds one of `turns`. Raises NotRead."""
        loop = asyncio.get_running_loop()
        # Set by the thread itself: what it asks of the loop may come after its own end.
        connected = threading.Event()
        limit = asyncio.timeout(self._connect_seconds)

        def now_reading() -> None:
            # It raises once the call is over, however it ended.
            with suppress(RuntimeError):
                limit.reschedule(loop.time() + self._read_seconds)

        def work() -> Any:
            connection = self._connect(database)
            try:
                if limit.expired():
                    return []
                connected.set()
                loop.call_soon_threadsafe(now_reading)
                return connection.run(reading.sql, **reading.parameters)
            finally:
                with suppress(Exception):
                    connection.close()

        try:
            async with limit:
                rows = await asyncio.to_thread(work)
            return [
                dict(zip(reading.columns, (_plain(value) for value in row), strict=True))
                for row in rows
            ]
        except Exception as error:
            code = _code(error)
            if isinstance(error, TimeoutError) or code == _CANCELLED:
                seconds = self._read_seconds if connected.is_set() else self._connect_seconds
                kind = f"no whole answer within {seconds:g} seconds"
            else:
                kind = type(error).__name__ if code is None else f"the server's error code {code}"
            reached = connected.is_set()
            what = "the reading failed" if reached else "the database could not be reached"
            log.warning("[GATEWAY] database metadata: %s (%s)", what, kind)
            raise NotRead(f"{what} ({kind})") from error


def _plain(value: Any) -> Any:
    """The value as JSON has it."""
    if isinstance(value, Decimal):
        return float(value)
    return value.isoformat() if isinstance(value, datetime) else value


def _code(error: Exception) -> str | None:
    """The SQLSTATE of an error that the server answered with: the client has the answer's fields,
    by their letter, as the error's argument."""
    said: Any = error.args[0] if error.args else None
    if not isinstance(said, dict):
        return None
    fields: dict[str, Any] = said  # pyright: ignore[reportUnknownVariableType]
    code = str(fields.get("C"))
    return code if _CODE.fullmatch(code) else None
