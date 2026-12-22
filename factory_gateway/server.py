"""The gateway's MCP, for factory runs (homelab#3991, chunk 2 of homelab#3699).

A run signs in with its gateway token as the bearer. The HTTP layer refuses any other
token (identity.py), and each tool asks the board again before it answers. One tool so far,
`whoami`: a run checks its identity end to end, and nothing on the cluster is touched.
Grants and actions are homelab#3699's later chunks.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from typing import Any

from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.auth.auth import AccessToken, TokenVerifier
from fastmcp.server.dependencies import get_access_token

from factory_gateway.identity import Identities, RunIdentity, TokenRefused

events = logging.getLogger("factory_gateway.events")

INSTRUCTIONS = """The homelab's tool gateway, for the factory's runs. You are signed in as \
your run, by the token your claim came with, until your item closes or your claim ends. \
whoami answers with your run, your stage and the item you hold. It has no other tool yet."""


class RunTokens(TokenVerifier):
    """A run's gateway token, checked with the board for every request."""

    def __init__(self, identities: Identities) -> None:
        super().__init__()
        self._identities = identities

    async def verify_token(self, token: str) -> AccessToken | None:
        try:
            who = await self._identities.of(token, fresh=False)
        except TokenRefused:
            return None
        return AccessToken(
            token=token,
            client_id="run",
            scopes=[],
            expires_at=None,
            claims={"sub": f"run:{who.run}"},
        )


def _bearer() -> str | None:
    token = get_access_token()
    return None if token is None else token.token


def build_server(
    identities: Identities,
    auth: Any | None = None,
    bearer: Callable[[], str | None] = _bearer,
) -> FastMCP[Any]:
    """The MCP server. `auth` is RunTokens(identities) in production; `bearer` reads the
    caller's token for a tool's own check, and a test passes its own."""
    mcp: FastMCP[Any] = FastMCP("factory-gateway", instructions=INSTRUCTIONS, auth=auth)

    async def caller() -> RunIdentity:
        """Asked of the board now, whatever the HTTP layer kept."""
        token = bearer()
        if token is None:
            raise ToolError("not signed in")
        try:
            return await identities.of(token, fresh=True)
        except TokenRefused:
            raise ToolError(
                "this token is not a running run's gateway token: the claim may have ended"
            ) from None

    @mcp.tool(annotations={"readOnlyHint": True})
    async def whoami() -> dict[str, str]:  # pyright: ignore[reportUnusedFunction]
        """Who the gateway takes you for: your run, its stage and the item it holds, as the
        board says while your claim runs."""
        who = await caller()
        events.info(
            json.dumps({"event": "whoami", "run": who.run, "stage": who.stage, "item": who.item})
        )
        return {"run": who.run, "stage": who.stage, "item": who.item}

    return mcp
