"""`python -m factory_gateway`: poll the board and run what the operator asked for, and
serve the factory's runs an MCP that knows which run is calling (homelab#3991)."""

from __future__ import annotations

import asyncio
import logging
import os
import signal
import sys
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, suppress
from typing import Any

import httpx
import uvicorn
from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport
from prometheus_client import REGISTRY, start_http_server

from factory_gateway.approver import Approvals
from factory_gateway.board import McpBoard
from factory_gateway.config import ConfigError, Settings, check_service_account, check_store
from factory_gateway.database import Databases, connector
from factory_gateway.gateway import Gateway, Metrics
from factory_gateway.grants import Grants
from factory_gateway.identity import Identities
from factory_gateway.kube import Kube
from factory_gateway.policy import Policy, shipped
from factory_gateway.prometheus import Prometheus
from factory_gateway.server import RunTokens, build_server
from factory_gateway.store import Store
from factory_gateway.web import Fetcher

log = logging.getLogger("factory_gateway")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stdout)
    # Before the settings, and not caught: a table that is bad or not in the image ends the
    # process with status 1, which CI's image check tells from the settings' status 2.
    policy = shipped()
    try:
        settings = Settings.from_env(os.environ)
        check_service_account(settings.service_account_dir)
        check_store(settings.store_dir)
    except ConfigError as error:
        log.error("[GATEWAY] %s", error)
        raise SystemExit(2) from None
    asyncio.run(serve(settings, policy))


async def serve(settings: Settings, policy: Policy) -> None:
    start_http_server(settings.metrics_port, registry=REGISTRY)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signum in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(signum, stop.set)

    @asynccontextmanager
    async def board_client() -> AsyncGenerator[Client[Any]]:
        transport = StreamableHttpTransport(settings.board_url, auth=settings.board_token)
        async with Client(transport, timeout=30) as client:
            yield client

    token_file = settings.service_account_dir / "token"
    async with (
        httpx.AsyncClient(
            base_url=settings.api_server,
            verify=str(settings.service_account_dir / "ca.crt"),
            timeout=30,
        ) as api,
        # An approver run waits for these reads, and a value that can't be read is unknown.
        httpx.AsyncClient(base_url=settings.prometheus_url, timeout=5) as metrics_api,
    ):
        board = McpBoard(board_client)
        kube = Kube(api, lambda: token_file.read_text().strip())
        gateway = Gateway(board, kube, Metrics(REGISTRY))
        store = Store(settings.store_dir)
        grants = Grants(store, board, kube)
        prometheus = Prometheus(metrics_api, REGISTRY)
        approvals = Approvals(store, board, grants, policy, prometheus)
        # It connects for a call only, so a Postgres that is down does not stop the gateway.
        databases = Databases(
            connector(
                settings.db_metadata_host,
                settings.db_metadata_port,
                settings.db_metadata_user,
                settings.db_metadata_password,
            ),
            settings.db_metadata_databases,
        )

        def claim_ended(run: str) -> None:
            grants.claim_ended(run)
            approvals.claim_ended(run)

        # The runs' MCP, on its own port: nothing but a run's gateway token gets past its
        # HTTP layer. uvicorn takes SIGTERM for itself while it serves and hands it on when
        # it has stopped, so its end, however it came, also ends the poll loop.
        identities = Identities(
            board, REGISTRY, settings.token_keep_seconds, claim_ended=claim_ended
        )
        mcp = build_server(
            identities,
            board,
            policy,
            grants,
            approvals,
            kube,
            Fetcher(),
            databases,
            auth=RunTokens(identities),
        )
        server = uvicorn.Server(
            uvicorn.Config(
                mcp.http_app(path="/mcp"),
                host=settings.mcp_host,
                port=settings.mcp_port,
                log_level="warning",
                # No access log: a request line is not needed, and nothing of a request
                # should reach the log but what identity.py and the tools write.
                access_log=False,
            )
        )
        serving = asyncio.create_task(server.serve())
        serving.add_done_callback(lambda _: stop.set())
        # Beside the poll loop, which a Prometheus that does not answer must not hold up.
        watching = asyncio.create_task(prometheus.watch())
        log.info(
            "[GATEWAY] polling %s every %gs; the runs' MCP on port %d",
            settings.board_url,
            settings.poll_seconds,
            settings.mcp_port,
        )
        try:
            # A tick is never cut short: a run that started is recorded before the process
            # stops. SIGTERM is waited on between ticks.
            while not stop.is_set():
                await gateway.tick()
                await grants.tick()
                await approvals.tick()
                with suppress(TimeoutError):
                    await asyncio.wait_for(stop.wait(), timeout=settings.poll_seconds)
        finally:
            watching.cancel()
            with suppress(asyncio.CancelledError):
                await watching
            server.should_exit = True
            await serving
    log.info("[GATEWAY] stopped")


if __name__ == "__main__":
    main()
