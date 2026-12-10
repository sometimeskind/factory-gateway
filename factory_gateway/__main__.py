"""`python -m factory_gateway`: poll the board and run what the operator asked for."""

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
from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport
from prometheus_client import REGISTRY, start_http_server

from factory_gateway.board import McpBoard
from factory_gateway.config import ConfigError, Settings, check_service_account
from factory_gateway.gateway import Gateway, Metrics
from factory_gateway.kube import Kube

log = logging.getLogger("factory_gateway")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stdout)
    try:
        settings = Settings.from_env(os.environ)
        check_service_account(settings.service_account_dir)
    except ConfigError as error:
        log.error("[GATEWAY] %s", error)
        raise SystemExit(2) from None
    asyncio.run(serve(settings))


async def serve(settings: Settings) -> None:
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
    async with httpx.AsyncClient(
        base_url=settings.api_server,
        verify=str(settings.service_account_dir / "ca.crt"),
        timeout=30,
    ) as api:
        gateway = Gateway(
            McpBoard(board_client),
            Kube(api, lambda: token_file.read_text().strip()),
            Metrics(REGISTRY),
        )
        log.info("[GATEWAY] polling %s every %gs", settings.board_url, settings.poll_seconds)
        # A tick is never cut short: a run that started is recorded before the process
        # stops. SIGTERM is waited on between ticks.
        while not stop.is_set():
            await gateway.tick()
            with suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=settings.poll_seconds)
    log.info("[GATEWAY] stopped")


if __name__ == "__main__":
    main()
