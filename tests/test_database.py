"""The database metadata: which calls open a connection, what each sends, and what comes back.

`Postgres` stands in for the connection, so what it did not see was not opened or sent. The tests
on the wire use the real client, with a server on this machine that speaks just enough of the
protocol. homelab tests the functions themselves against a real Postgres. Every name is invented."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import logging
import ssl
import struct
import threading
from base64 import b64encode
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from socket import create_server
from typing import Any, BinaryIO, cast

import pytest
from fastmcp import Client

from factory_gateway.actions import Refused
from factory_gateway.database import (
    CONNECT_SECONDS,
    DEFAULT_MIN_SECONDS,
    MAX_CONNECTIONS,
    MAX_MIN_SECONDS,
    READ_SECONDS,
    READINGS,
    Databases,
    NotRead,
    connector,
    reading_of,
)
from factory_gateway.policy import Policy, load, shipped
from tests.test_grants import OTHER_TOKEN, World, asked, events
from tests.test_identity import ENDED, TOKEN
from tests.test_server import RUN, WHY, every_log_line
from tests.test_web import certificate

TOOL = "database-metadata"
NAMES = ("widgets", "gears")
SIZES = {"database": "widgets", "reading": "table_sizes"}
SIZES_SQL = (
    "SELECT schema_name, table_name, total_bytes, table_bytes, index_bytes "
    "FROM db_metadata.table_sizes()"
)
SIZES_ROW = ["public", "press_log", 300, 200, 100]
NOON = datetime(2026, 12, 22, 12, 0, 0, tzinfo=UTC)

# Each reading: what is sent, a row as the client has it, and the row as the run gets it.
EACH: dict[str, tuple[str, dict[str, int], list[Any], dict[str, Any]]] = {
    "database_sizes": (
        "SELECT database_name, total_bytes FROM db_metadata.database_sizes()",
        {},
        ["widgets", 4096],
        {"database_name": "widgets", "total_bytes": 4096},
    ),
    "table_sizes": (
        SIZES_SQL,
        {},
        SIZES_ROW,
        {
            "schema_name": "public",
            "table_name": "press_log",
            "total_bytes": 300,
            "table_bytes": 200,
            "index_bytes": 100,
        },
    ),
    "table_row_counts": (
        "SELECT schema_name, table_name, live_rows, planner_rows "
        "FROM db_metadata.table_row_counts()",
        {},
        ["public", "press_log", 90, None],
        {
            "schema_name": "public",
            "table_name": "press_log",
            "live_rows": 90,
            "planner_rows": None,
        },
    ),
    "table_bloat": (
        "SELECT schema_name, table_name, live_rows, dead_rows, dead_fraction, last_vacuum, "
        "last_analyze FROM db_metadata.table_bloat()",
        {},
        ["public", "press_log", 90, 30, Decimal("0.2500"), None, NOON],
        {
            "schema_name": "public",
            "table_name": "press_log",
            "live_rows": 90,
            "dead_rows": 30,
            "dead_fraction": 0.25,
            "last_vacuum": None,
            "last_analyze": "2026-12-22T12:00:00+00:00",
        },
    ),
    "relation_locks": (
        "SELECT schema_name, relation_name, lock_mode, granted, lock_count "
        "FROM db_metadata.relation_locks()",
        {},
        ["public", "press_log", "AccessShareLock", True, 2],
        {
            "schema_name": "public",
            "relation_name": "press_log",
            "lock_mode": "AccessShareLock",
            "granted": True,
            "lock_count": 2,
        },
    ),
    "replication_lag": (
        "SELECT standby_name, state, sync_state, replay_lag_bytes, replay_lag_seconds "
        "FROM db_metadata.replication_lag()",
        {},
        ["press-2", "streaming", "async", 16, None],
        {
            "standby_name": "press-2",
            "state": "streaming",
            "sync_state": "async",
            "replay_lag_bytes": 16,
            "replay_lag_seconds": None,
        },
    ),
    "long_transactions": (
        "SELECT pid, database_name, role_name, state, transaction_seconds, state_seconds "
        "FROM db_metadata.long_transactions(CAST(:min_seconds AS integer))",
        {"min_seconds": 60},
        [42, "widgets", "press_app", "idle in transaction", 900, 30],
        {
            "pid": 42,
            "database_name": "widgets",
            "role_name": "press_app",
            "state": "idle in transaction",
            "transaction_seconds": 900,
            "state_seconds": 30,
        },
    ),
}


class Postgres:
    """The server, as a test has it. It is its own connection."""

    def __init__(self) -> None:
        self.rows: list[list[Any]] = [SIZES_ROW]
        self.opened: list[str] = []
        self.sent: list[tuple[str, dict[str, Any]]] = []
        self.closed = 0
        # What happens when the gateway connects, and when it reads.
        self.at_connect: Callable[[], object] = lambda: None
        self.at_read: Callable[[], object] = lambda: None

    def connect(self, database: str) -> Postgres:
        self.opened.append(database)
        self.at_connect()
        return self

    def run(self, sql: str, **parameters: Any) -> list[list[Any]]:
        self.sent.append((sql, parameters))
        self.at_read()
        return self.rows

    def close(self) -> None:
        self.closed += 1


def fails(error: Exception) -> Callable[[], object]:
    def fail() -> object:
        raise error

    return fail


@pytest.fixture
def postgres() -> Postgres:
    return Postgres()


@pytest.fixture
def world(tmp_path: Path, postgres: Postgres, caplog: pytest.LogCaptureFixture) -> World:
    caplog.set_level(logging.INFO)
    world = World(tmp_path)
    world.databases = Databases(postgres.connect, NAMES)
    world.start()
    return world


async def until(so: Callable[[], bool]) -> None:
    """Wait for a thread that the call has left behind."""
    async with asyncio.timeout(5):
        while not so():
            await asyncio.sleep(0.01)


# ---- under a grant ----


def test_the_readings_are_those_of_the_seven_functions() -> None:
    assert set(READINGS) == set(EACH)


@pytest.mark.parametrize("reading", list(EACH))
async def test_each_reading_sends_a_select_of_its_function_and_returns_its_columns(
    reading: str, world: World, postgres: Postgres
) -> None:
    sql, parameters, row, answered = EACH[reading]
    postgres.rows = [row, row]
    grant = (await world.ask(TOOL, "widgets"))["grant"]
    assert await world.call(TOOL, {"database": "widgets", "reading": reading}) == {
        "grant": grant,
        "outcome": "succeeded",
        "database": "widgets",
        "reading": reading,
        "rows": [answered, answered],
    }
    assert (postgres.opened, postgres.closed) == (["widgets"], 1)
    assert postgres.sent == [(sql, parameters)]
    assert world.calls == []


async def test_one_grant_covers_every_reading_and_has_no_undo(
    world: World, postgres: Postgres
) -> None:
    grant = (await world.ask(TOOL, "widgets"))["grant"]
    postgres.rows = []
    for reading in EACH:
        answer = await world.call(TOOL, {"database": "widgets", "reading": reading})
        assert (answer["grant"], answer["rows"]) == (grant, [])
    # A connection for each, and none is left open.
    assert (len(postgres.opened), postgres.closed) == (7, 7)
    assert (world.held().undo, world.held().before) == (None, None)
    assert "nothing that has an undo" in await world.refused("undo_change", {"grant": grant})


@pytest.mark.parametrize("seconds", [0, 300, MAX_MIN_SECONDS])
async def test_long_transactions_takes_its_seconds_as_a_parameter(
    seconds: int, world: World, postgres: Postgres
) -> None:
    postgres.rows = []
    await world.ask(TOOL, "widgets")
    long = {"database": "widgets", "reading": "long_transactions"}
    await world.call(TOOL, long | {"min_seconds": seconds})
    assert postgres.sent == [(EACH["long_transactions"][0], {"min_seconds": seconds})]


async def test_a_call_writes_its_event_without_any_row(
    world: World, postgres: Postgres, caplog: pytest.LogCaptureFixture
) -> None:
    postgres.rows = [SIZES_ROW] * 3
    with every_log_line(caplog):
        grant = (await world.ask(TOOL, "widgets"))["grant"]
        await world.call(TOOL, SIZES)
    request, event = events(caplog)
    assert (request["event"], request["target"]) == ("request_action", "widgets")
    assert event == {
        "event": "database_metadata",
        "call": event["call"],
        "run": RUN,
        "stage": "work",
        "item": "abcdefgh",
        "grant": grant,
        "granted_by": "policy work.database-metadata",
        "database": "widgets",
        "reading": "table_sizes",
        "rows": 3,
        "outcome": "succeeded",
    }
    stored = (world.directory / "events.jsonl").read_text()
    for kept in (caplog.text, stored):
        for never in ("press_log", "public", WHY):
            assert never not in kept


# ---- without one ----


async def refused_unopened(
    world: World, postgres: Postgres, caplog: pytest.LogCaptureFixture, **change: Any
) -> tuple[str, dict[str, Any]]:
    """What the run is told and the event, of a call that is refused with no connection opened."""
    told = await world.refused(TOOL, SIZES | change)
    assert told.startswith("refused: ")
    assert (postgres.opened, postgres.sent, world.calls) == ([], [], [])
    event = events(caplog)[-1]
    assert (event["event"], event["outcome"]) == ("database_metadata", "refused")
    assert event["rows"] is None
    return told, event


async def test_a_call_without_a_grant_is_refused(
    world: World, postgres: Postgres, caplog: pytest.LogCaptureFixture
) -> None:
    told, event = await refused_unopened(world, postgres, caplog)
    assert "no grant for this capability and target" in told
    assert (event["run"], event["grant"], event["granted_by"]) == (RUN, None, None)
    assert (event["database"], event["reading"]) == ("widgets", "table_sizes")


async def test_a_grant_is_for_its_own_database_only(
    world: World, postgres: Postgres, caplog: pytest.LogCaptureFixture
) -> None:
    await world.ask(TOOL, "gears")
    told, event = await refused_unopened(world, postgres, caplog)
    assert "no grant for this" in told
    assert event["grant"] is None


async def test_a_call_after_the_grant_expired_is_refused(
    world: World, postgres: Postgres, caplog: pytest.LogCaptureFixture
) -> None:
    grant = (await world.ask(TOOL, "widgets", minutes=10))["grant"]
    world.now += timedelta(minutes=10)
    told, event = await refused_unopened(world, postgres, caplog)
    assert "the grant has expired" in told
    assert event["grant"] == grant


async def test_a_revoke_another_run_and_an_ended_claim_stop_a_call(
    world: World, postgres: Postgres, caplog: pytest.LogCaptureFixture
) -> None:
    grant = (await world.ask(TOOL, "widgets"))["grant"]
    world.token = OTHER_TOKEN
    assert "no grant for this" in (await refused_unopened(world, postgres, caplog))[0]
    world.token = TOKEN
    world.board.revoked = [grant]
    assert "revoked the grant" in (await refused_unopened(world, postgres, caplog))[0]
    world.board.answers[TOKEN] = ENDED
    assert "claim may have ended" in (await refused_unopened(world, postgres, caplog))[0]


@pytest.mark.parametrize(
    ("policy", "says"),
    [
        (shipped(), "never allows database-metadata"),
        (
            load('[work]\ndatabase-metadata = { decision = "approver", max_minutes = 60 }'),
            "now leaves database-metadata to an approver",
        ),
        (
            load(
                '[work]\ndatabase-metadata = { decision = "auto", max_minutes = 60, '
                'arguments = { database = ["gears"] } }'
            ),
            "does not allow this database",
        ),
    ],
    ids=["shipped", "approver", "another-database"],
)
async def test_a_row_that_now_refuses_it_stops_a_grant_made_before(
    policy: Policy,
    says: str,
    world: World,
    postgres: Postgres,
    caplog: pytest.LogCaptureFixture,
) -> None:
    grant = (await world.ask(TOOL, "widgets"))["grant"]
    world.start(policy)
    told, event = await refused_unopened(world, postgres, caplog)
    assert says in told
    assert event["grant"] == grant


async def test_a_database_that_is_not_configured_is_refused(
    world: World, postgres: Postgres, caplog: pytest.LogCaptureFixture
) -> None:
    says = "no metadata of this database: only of gears, widgets"
    for database in ("springs", "postgres"):
        assert says in await world.refused("request_action", asked(TOOL, database))
        assert world.board.refusals[-1] == (RUN, TOOL, WHY, database)
        assert events(caplog)[-1]["target"] is None
        told, event = await refused_unopened(world, postgres, caplog, database=database)
        assert says in told
        assert event["database"] is None
    assert world.board.grants == []
    # One that was taken off the list stops the grant that was made for it.
    await world.ask(TOOL, "widgets")
    world.databases = Databases(postgres.connect, ["gears"])
    world.start()
    assert "only of gears" in (await refused_unopened(world, postgres, caplog))[0]


@pytest.mark.parametrize(
    ("change", "says"),
    [
        ({"reading": "table_rows"}, "no such reading: only database_sizes, "),
        ({"reading": "pg_stat_activity"}, "no such reading"),
        ({"reading": "table_sizes(); SELECT 1"}, "no such reading"),
        ({"reading": "TABLE_SIZES"}, "no such reading"),
        ({"reading": ""}, "no such reading"),
        ({"min_seconds": 60}, "only long_transactions takes min_seconds"),
        ({"reading": "long_transactions", "min_seconds": -1}, "between 0 and 86400"),
        ({"reading": "long_transactions", "min_seconds": 86401}, "between 0 and 86400"),
        ({"database": "widgets; SELECT 1"}, "fails the gateway's check"),
    ],
)
async def test_an_argument_off_the_rules_is_refused_under_a_grant_and_not_quoted(
    change: dict[str, Any],
    says: str,
    world: World,
    postgres: Postgres,
    caplog: pytest.LogCaptureFixture,
) -> None:
    await world.ask(TOOL, "widgets")
    told, event = await refused_unopened(world, postgres, caplog, **change)
    assert says in told
    assert event["reading"] is None
    assert "SELECT 1" not in told + caplog.text


async def test_a_call_that_waited_for_its_turn_is_checked_after_the_wait(
    world: World, postgres: Postgres
) -> None:
    await world.ask(TOOL, "widgets", minutes=10)
    turns = world.databases.turns
    for _ in range(MAX_CONNECTIONS):
        await turns.acquire()
    waiting = asyncio.create_task(world.refused(TOOL, SIZES))
    await asyncio.sleep(0.05)
    assert not waiting.done()
    world.now += timedelta(minutes=10)
    for _ in range(MAX_CONNECTIONS):
        turns.release()
    assert "the grant has expired" in await waiting
    assert postgres.opened == []


# ---- what goes wrong ----

SAID = "relation press_log does not exist"


@pytest.mark.parametrize(
    ("error", "kind"),
    [
        (OSError(SAID), "OSError"),
        (RuntimeError({"S": "ERROR", "C": "42501", "M": SAID}), "the server's error code 42501"),
        (RuntimeError({"C": SAID}), "RuntimeError"),
        (RuntimeError(), "RuntimeError"),
    ],
    ids=["client", "server", "no-code", "empty"],
)
async def test_a_failure_is_told_by_its_kind_and_the_next_call_works(
    error: Exception,
    kind: str,
    world: World,
    postgres: Postgres,
    caplog: pytest.LogCaptureFixture,
) -> None:
    await world.ask(TOOL, "widgets")
    with every_log_line(caplog):
        postgres.at_connect = fails(error)
        told = await world.refused(TOOL, SIZES)
        assert told == f"failed: the database could not be reached ({kind})"
        assert (postgres.sent, postgres.closed) == ([], 0)
        postgres.at_connect = lambda: None
        postgres.at_read = fails(error)
        told = await world.refused(TOOL, SIZES)
        assert told == f"failed: the reading failed ({kind})"
        assert (len(postgres.sent), postgres.closed) == (1, 1)
    for event in events(caplog)[-2:]:
        assert (event["outcome"], event["rows"]) == ("failed", None)
        assert (event["database"], event["reading"]) == ("widgets", "table_sizes")
    assert SAID not in caplog.text
    postgres.at_read = lambda: None
    assert len((await world.call(TOOL, SIZES))["rows"]) == 1


async def test_connecting_has_a_time_limit(postgres: Postgres) -> None:
    released = threading.Event()
    postgres.at_connect = lambda: released.wait(5)
    databases = Databases(postgres.connect, NAMES, connect_seconds=0.05)
    try:
        with pytest.raises(NotRead) as raised:
            await databases.read("widgets", reading_of("table_sizes", None))
        assert raised.value.reason == (
            "the database could not be reached (no whole answer within 0.05 seconds)"
        )
    finally:
        released.set()
    # A connection that comes too late is closed, and nothing is sent on it.
    await until(lambda: postgres.closed == 1)
    assert postgres.sent == []


async def test_reading_has_a_time_limit(postgres: Postgres) -> None:
    released = threading.Event()
    postgres.at_read = lambda: released.wait(5)
    databases = Databases(postgres.connect, NAMES, read_seconds=0.05)
    try:
        with pytest.raises(NotRead) as raised:
            await databases.read("widgets", reading_of("table_sizes", None))
        assert raised.value.reason == "the reading failed (no whole answer within 0.05 seconds)"
    finally:
        released.set()
    await until(lambda: postgres.closed == 1)


async def test_a_statement_that_the_server_ended_at_the_limit_is_told_as_that(
    postgres: Postgres,
) -> None:
    postgres.at_read = fails(RuntimeError({"C": "57014", "M": SAID}))
    with pytest.raises(NotRead, match=r"no whole answer within 15 seconds"):
        await Databases(postgres.connect, NAMES).read("widgets", reading_of("table_sizes", None))


async def test_the_limits_are_those_the_runs_are_told(world: World) -> None:
    assert (CONNECT_SECONDS, READ_SECONDS) == (5, 15)
    async with Client(world.server) as client:
        [tool] = [tool for tool in await client.list_tools() if tool.name == TOOL]
    described = tool.description or ""
    assert "Connecting may take 5 seconds and the reading 15" in described
    assert all(f"`{reading}`" in described for reading in READINGS)
    assert (DEFAULT_MIN_SECONDS, MAX_MIN_SECONDS) == (60, 86400)


def test_a_reading_that_is_not_one_is_no_statement() -> None:
    with pytest.raises(Refused, match="no such reading"):
        reading_of("table_sizes ", None)


# ---- on the wire, with the real client ----

# Postgres's type of each column that a test here sends: name, bigint, integer, text, numeric and
# timestamptz.
NAME, BIGINT, INTEGER, TEXT, NUMERIC, TIMESTAMPTZ = 19, 20, 23, 25, 1700, 1184
BLOAT_TYPES = [NAME, NAME, BIGINT, BIGINT, NUMERIC, TIMESTAMPTZ, TIMESTAMPTZ]
LONG_TYPES = [INTEGER, NAME, NAME, TEXT, BIGINT, BIGINT]


def message(kind: bytes, body: bytes = b"") -> bytes:
    return kind + struct.pack("!i", len(body) + 4) + body


PASSWORD, SALT, ROUNDS = "word", b"a salt of the server", 4096


def base64(raw: bytes) -> str:
    return b64encode(raw).decode()


def signed(key: bytes, text: bytes) -> bytes:
    return hmac.digest(key, text, "sha256")


class Server:
    """One connection's worth of a Postgres server: TLS, the login by SCRAM that the real one asks
    for, and one result, as text, for whatever is asked."""

    def __init__(self, pem: Path, columns: tuple[str, ...], types: list[int]) -> None:
        self.tls = True
        self.error: bytes | None = None
        self.row: list[str | None] = []
        self.settings: dict[str, str] = {}
        self.mechanism = ""
        self.statements: list[str] = []
        self.bound: list[bytes] = []
        # What came after TLS was refused.
        self.in_clear = b""
        self._context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
        self._context.load_cert_chain(pem)
        text = pem.read_text()
        self._certificate = ssl.PEM_cert_to_DER_cert(text[text.index("-----BEGIN CERTIFICATE") :])
        self._described = struct.pack("!h", len(columns)) + b"".join(
            name.encode() + b"\0" + struct.pack("!ihihih", 0, 0, oid, -1, -1, 0)
            for name, oid in zip(columns, types, strict=True)
        )
        self._listener = create_server(("127.0.0.1", 0))
        self.port: int = self._listener.getsockname()[1]
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    async def ended(self) -> None:
        """The client has closed the connection."""
        await until(lambda: not self._thread.is_alive())

    def _serve(self) -> None:
        with self._listener:
            connection, _ = self._listener.accept()
        connection.settimeout(5)
        with connection:
            assert connection.recv(8) == struct.pack("!ii", 8, 80877103)
            if not self.tls:
                connection.sendall(b"N")
                connection.settimeout(0.2)
                try:
                    self.in_clear = connection.recv(100)
                except TimeoutError:
                    self.in_clear = b""
                return
            connection.sendall(b"S")
            with self._context.wrap_socket(connection, server_side=True) as encrypted:
                self._talk(cast(BinaryIO, encrypted.makefile("rwb")))

    def _talk(self, stream: BinaryIO) -> None:
        def send(*messages: bytes) -> None:
            stream.write(b"".join(messages))
            stream.flush()

        def receive() -> bytes:
            return stream.read(struct.unpack("!i", stream.read(4))[0] - 4)

        def ask(step: int, body: bytes = b"") -> None:
            send(message(b"R", struct.pack("!i", step) + body))

        def answer() -> bytes:
            assert stream.read(1) == b"p"
            return receive()

        ready = message(b"Z", b"I")
        *pairs, _, _ = receive()[4:].decode().split("\0")
        self.settings = dict(zip(pairs[::2], pairs[1::2], strict=True))

        # RFC 5802, bound to the certificate (RFC 5929, tls-server-end-point).
        ask(10, b"SCRAM-SHA-256-PLUS\0SCRAM-SHA-256\0\0")
        mechanism, _, first = answer().partition(b"\0")
        self.mechanism = mechanism.decode()
        header, bare = first[4:].decode().split(",,", 1)
        nonce = bare.partition("r=")[2]
        challenge = f"r={nonce}server,s={base64(SALT)},i={ROUNDS}"
        ask(11, challenge.encode())
        final, _, proof = answer().decode().partition(",p=")
        salted = hashlib.pbkdf2_hmac("sha256", PASSWORD.encode(), SALT, ROUNDS)
        agreed = f"{bare},{challenge},{final}".encode()
        key = signed(salted, b"Client Key")
        signature = signed(hashlib.sha256(key).digest(), agreed)
        proven = bytes(a ^ b for a, b in zip(key, signature, strict=True))
        binding = f"{header},,".encode() + hashlib.sha256(self._certificate).digest()
        if final != f"c={base64(binding)},r={nonce}server" or proof != base64(proven):
            send(message(b"E", b"SFATAL\0C28P01\0Mno login for press_app\0\0"))
            return
        ask(12, b"v=" + base64(signed(signed(salted, b"Server Key"), agreed)).encode())
        ask(0)
        send(ready)
        described = message(b"T", self._described)
        values = struct.pack("!h", len(self.row))
        for value in self.row:
            size = -1 if value is None else len(value)
            values += struct.pack("!i", size) + (value or "").encode()
        result = message(b"D", values) + message(b"C", b"SELECT 1\0")
        if self.error is not None:
            described, result = b"", message(b"E", self.error)
        while (kind := stream.read(1)) not in (b"", b"X"):
            body = receive()
            match kind:
                case b"Q":
                    self.statements.append(body.rstrip(b"\0").decode())
                    send(described, result, ready)
                case b"P":
                    self.statements.append(body.split(b"\0")[1].decode())
                    send(message(b"1"))
                case b"D":
                    send(message(b"t", struct.pack("!hi", 1, INTEGER)), described)
                case b"B":
                    self.bound.append(body)
                    send(message(b"2"))
                case b"E":
                    send(result)
                case b"S":
                    send(ready)
                case _:
                    # Flush asks for no answer.
                    assert kind == b"H"


def connected_to(server: Server, password: str = PASSWORD) -> Databases:
    return Databases(connector("127.0.0.1", server.port, "reader", password), NAMES)


@pytest.fixture
def pem(tmp_path: Path) -> Path:
    return certificate("postgres.example", tmp_path)


async def test_the_real_client_sends_one_select_over_tls_and_reads_its_types(pem: Path) -> None:
    server = Server(pem, READINGS["table_bloat"], BLOAT_TYPES)
    server.row = ["public", "press_log", "90", "30", "0.2500", None, "2026-12-22 12:00:00+00"]
    rows = await connected_to(server).read("widgets", reading_of("table_bloat", None))
    assert rows == [EACH["table_bloat"][3]]
    await server.ended()
    assert server.statements == [EACH["table_bloat"][0]]
    assert (server.settings["user"], server.settings["database"]) == ("reader", "widgets")
    assert server.settings["statement_timeout"] == "15000"
    # The login is good for a connection to this certificate only.
    assert server.mechanism == "SCRAM-SHA-256-PLUS"


async def test_the_real_client_sends_the_seconds_apart_from_the_statement(pem: Path) -> None:
    server = Server(pem, READINGS["long_transactions"], LONG_TYPES)
    server.row = ["42", "widgets", "press_app", "idle in transaction", "900", "30"]
    rows = await connected_to(server).read("widgets", reading_of("long_transactions", 777))
    assert rows == [EACH["long_transactions"][3]]
    await server.ended()
    sql = EACH["long_transactions"][0].replace(":min_seconds", "$1")
    assert server.statements == [sql]
    [bound] = server.bound
    assert b"777" in bound


async def test_the_real_client_s_error_is_told_by_the_server_s_code(pem: Path) -> None:
    server = Server(pem, READINGS["table_bloat"], BLOAT_TYPES)
    server.error = b"SERROR\0C42501\0M" + SAID.encode() + b"\0\0"
    with pytest.raises(NotRead) as raised:
        await connected_to(server).read("widgets", reading_of("table_bloat", None))
    assert raised.value.reason == "the reading failed (the server's error code 42501)"
    await server.ended()


async def test_a_login_that_is_refused_is_told_by_the_server_s_code(pem: Path) -> None:
    server = Server(pem, READINGS["table_bloat"], BLOAT_TYPES)
    with pytest.raises(NotRead) as raised:
        await connected_to(server, "another").read("widgets", reading_of("table_bloat", None))
    assert raised.value.reason == (
        "the database could not be reached (the server's error code 28P01)"
    )
    await server.ended()
    assert server.statements == []


async def test_the_password_is_not_sent_to_a_server_without_tls(pem: Path) -> None:
    server = Server(pem, READINGS["table_bloat"], BLOAT_TYPES)
    server.tls = False
    with pytest.raises(NotRead, match="the database could not be reached"):
        await connected_to(server).read("widgets", reading_of("table_bloat", None))
    await server.ended()
    assert server.in_clear == b""


async def test_a_server_that_is_not_there_is_a_failure() -> None:
    with create_server(("127.0.0.1", 0)) as listener:
        port = listener.getsockname()[1]
    databases = Databases(connector("127.0.0.1", port, "reader", PASSWORD), NAMES)
    with pytest.raises(NotRead, match="the database could not be reached"):
        await databases.read("widgets", reading_of("table_sizes", None))
