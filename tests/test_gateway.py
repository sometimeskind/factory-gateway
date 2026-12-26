from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
from prometheus_client import CollectorRegistry

from factory_gateway.board import BoardError, BoardRefused, Opened, Revokes, Run, TokenAnswer
from factory_gateway.gateway import Gateway, Metrics
from factory_gateway.kube import Kube
from factory_gateway.store import Grant
from tests.test_actions import ANNOTATE, CREATE_JOB, RESTART, item
from tests.test_kube import CRONJOB

NOW = datetime(2026, 12, 10, 16, 0, 0, tzinfo=UTC)


class FakeBoard:
    def __init__(self) -> None:
        self.queue: list[Run] = []
        self.records: list[tuple[str, int, list[str]]] = []
        self.list_fails = False
        self.record_fails: list[BoardError] = []

    def ask(self, item_id: str, fields: Any) -> None:
        self.queue.append(Run(item_id, fields, "2026-12-10T15:59:00+00:00", "human:tom"))

    async def list_runs(self) -> list[Run]:
        if self.list_fails:
            raise BoardError("list_runs: ConnectError")
        taken, self.queue = self.queue, []
        return taken

    async def record_run(self, item: str, exit_status: int, output: list[str]) -> str:
        if self.record_fails:
            raise self.record_fails.pop(0)
        self.records.append((item, exit_status, output))
        return "closed" if exit_status == 0 else "failed"

    async def whose_token(self, token: str) -> TokenAnswer:
        return TokenAnswer("unknown")

    async def factory_history(self, run: str, query: dict[str, Any]) -> dict[str, Any]:
        raise AssertionError("the executor never reads the history")

    async def record_refusal(self, run: str, capability: str, reason: str, target: str) -> bool:
        raise AssertionError("the executor records a refused run with record_run")

    async def record_grant(self, grant: Grant) -> str:
        raise AssertionError("the executor makes no grant")

    async def list_revokes(self) -> Revokes:
        raise AssertionError("the operator's run needs no grant")

    async def open_approver(self, request: str, run: str) -> Opened:
        raise AssertionError("the operator's run needs no approver")

    async def withdraw_approver(self, item: str) -> None:
        raise AssertionError("the operator's run needs no approver")


class Setup:
    def __init__(self, *responses: httpx.Response | Exception) -> None:
        self.board = FakeBoard()
        self.requests: list[httpx.Request] = []
        self._responses = list(responses)
        self.registry = CollectorRegistry()
        client = httpx.AsyncClient(
            transport=httpx.MockTransport(self._handle), base_url="https://10.96.0.1:443"
        )
        self.gateway = Gateway(
            self.board,
            Kube(client, lambda: "token", now=lambda: NOW),
            Metrics(self.registry),
            lambda: NOW,
        )

    def _handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        answer = self._responses.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    def metric(self, name: str, **labels: str) -> float | None:
        return self.registry.get_sample_value(name, labels)


def events(caplog: pytest.LogCaptureFixture) -> list[dict[str, Any]]:
    return [
        json.loads(r.getMessage()) for r in caplog.records if r.name == "factory_gateway.events"
    ]


@pytest.fixture(autouse=True)
def _info(caplog: pytest.LogCaptureFixture) -> None:  # pyright: ignore[reportUnusedFunction]
    caplog.set_level("INFO")


@pytest.mark.parametrize(
    ("action", "responses", "line"),
    [
        (RESTART, [httpx.Response(200, json={})], "deployment.apps/press restarted"),
        (
            CREATE_JOB,
            [httpx.Response(200, json=CRONJOB), httpx.Response(201, json={})],
            "job.batch/nightly-manual-1 created",
        ),
        (ANNOTATE, [httpx.Response(200, json={})], "application.argoproj.io/widgets annotated"),
    ],
)
async def test_a_run_that_succeeds_is_recorded_with_status_0(
    action: dict[str, Any],
    responses: list[httpx.Response],
    line: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    setup = Setup(*responses)
    setup.board.ask("abcdefgh", item(action))
    await setup.gateway.tick()
    assert setup.board.records == [("abcdefgh", 0, [line])]
    [event] = events(caplog)
    assert event == {
        "event": "run",
        "item": "abcdefgh",
        "verb": action["verb"],
        "namespace": action["namespace"],
        "target": event["target"],
        "requested_by": "human:tom",
        "requested_at": "2026-12-10T15:59:00+00:00",
        "exit_status": 0,
        "outcome": "succeeded",
        "recorded": True,
    }
    assert setup.metric("factory_gateway_runs_total", verb=action["verb"], outcome="succeeded") == 1
    assert setup.metric("factory_gateway_last_good_poll_timestamp_seconds") == NOW.timestamp()


async def test_a_run_the_api_refuses_is_recorded_with_status_1_and_its_message(
    caplog: pytest.LogCaptureFixture,
) -> None:
    setup = Setup(
        httpx.Response(403, json={"kind": "Status", "message": "denied by gateway-guard"})
    )
    setup.board.ask("abcdefgh", item(RESTART))
    await setup.gateway.tick()
    assert setup.board.records == [("abcdefgh", 1, ["PATCH 403: denied by gateway-guard"])]
    assert events(caplog)[0]["outcome"] == "failed"


async def test_a_call_that_did_not_complete_says_it_may_have_taken_effect() -> None:
    setup = Setup(httpx.ReadTimeout("timed out"))
    setup.board.ask("abcdefgh", item(RESTART))
    await setup.gateway.tick()
    [(_, status, [line])] = setup.board.records
    assert status == 1
    assert "ReadTimeout" in line and "may have taken effect" in line


async def test_a_refused_run_calls_nothing_and_is_recorded_with_status_2(
    caplog: pytest.LogCaptureFixture,
) -> None:
    setup = Setup()
    setup.board.ask(
        "abcdefgh",
        item({"verb": "delete", "namespace": "widgets", "resource": "pvc", "name": "data"}),
    )
    await setup.gateway.tick()
    assert setup.requests == []
    [(_, status, [line])] = setup.board.records
    assert status == 2 and "only rollout restart" in line
    [event] = events(caplog)
    assert (event["verb"], event["namespace"], event["target"], event["outcome"]) == (
        "delete",
        None,
        None,
        "refused",
    )


async def test_a_refused_run_s_event_carries_no_unknown_verb(
    caplog: pytest.LogCaptureFixture,
) -> None:
    setup = Setup()
    setup.board.ask("abcdefgh", item({"verb": "curl http://example.test"}))
    await setup.gateway.tick()
    assert events(caplog)[0]["verb"] is None
    assert setup.metric("factory_gateway_runs_total", verb="unknown", outcome="refused") == 1


async def test_a_run_is_never_made_twice() -> None:
    setup = Setup(httpx.Response(500, json={"message": "boom"}))
    setup.board.ask("abcdefgh", item(RESTART))
    await setup.gateway.tick()
    await setup.gateway.tick()
    await setup.gateway.tick()
    assert len(setup.requests) == 1
    assert len(setup.board.records) == 1


async def test_a_record_the_board_did_not_take_is_sent_again_without_running_again(
    caplog: pytest.LogCaptureFixture,
) -> None:
    setup = Setup(httpx.Response(200, json={}))
    setup.board.record_fails = [BoardError("record_run: ConnectError"), BoardError("again")]
    setup.board.ask("abcdefgh", item(RESTART))
    await setup.gateway.tick()
    assert events(caplog)[0]["recorded"] is False
    assert setup.metric("factory_gateway_unrecorded_runs") == 1
    await setup.gateway.tick()
    assert setup.board.records == []
    await setup.gateway.tick()
    assert setup.board.records == [("abcdefgh", 0, ["deployment.apps/press restarted"])]
    assert setup.metric("factory_gateway_unrecorded_runs") == 0
    assert len(setup.requests) == 1
    assert events(caplog)[-1] == {"event": "recorded", "item": "abcdefgh"}


async def test_a_record_the_board_refused_is_not_sent_again() -> None:
    setup = Setup(httpx.Response(200, json={}))
    setup.board.record_fails = [BoardRefused("record_run: item has no run that the gateway took")]
    setup.board.ask("abcdefgh", item(RESTART))
    await setup.gateway.tick()
    await setup.gateway.tick()
    assert setup.board.records == []
    assert setup.metric("factory_gateway_unrecorded_runs") == 0


async def test_a_failed_poll_runs_nothing_and_leaves_the_last_good_poll() -> None:
    setup = Setup()
    setup.board.list_fails = True
    await setup.gateway.tick()
    assert setup.metric("factory_gateway_poll_failures_total") == 1
    assert setup.metric("factory_gateway_last_good_poll_timestamp_seconds") == 0


async def test_each_run_of_a_batch_runs_once_in_order() -> None:
    setup = Setup(httpx.Response(404, json={"message": "not found"}), httpx.Response(200, json={}))
    setup.board.ask("aaaaaaaa", item(RESTART))
    setup.board.ask("bbbbbbbb", item(ANNOTATE))
    await setup.gateway.tick()
    assert [(r[0], r[1]) for r in setup.board.records] == [("aaaaaaaa", 1), ("bbbbbbbb", 0)]


async def test_an_output_line_is_one_line_the_board_takes() -> None:
    message = "line one\nline two\x1b[31m" + "x" * 400
    setup = Setup(httpx.Response(422, json={"message": message}))
    setup.board.ask("abcdefgh", item(RESTART))
    await setup.gateway.tick()
    [(_, _, [line])] = setup.board.records
    assert len(line) <= 300
    assert not any(ord(c) < 0x20 or ord(c) == 0x7F for c in line)
