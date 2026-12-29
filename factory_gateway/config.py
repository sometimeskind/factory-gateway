"""Settings, from the environment. A bad or missing one stops the process before it polls."""

from __future__ import annotations

import re
import tempfile
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

from factory_gateway.actions import DATABASE_NAME

SERVICE_ACCOUNT_DIR = Path("/var/run/secrets/kubernetes.io/serviceaccount")


class ConfigError(Exception):
    pass


@dataclass(frozen=True)
class Settings:
    # The board's MCP endpoint on the private gateway, e.g. https://board-ext.prins.id/mcp.
    board_url: str
    # The raw static token; the board holds its SHA-256 (FACTORY_BOARD_GATEWAY_TOKEN_SHA256).
    board_token: str
    # The API server, from the variables the kubelet sets in every pod.
    api_server: str
    # Where the grants and the events are kept (store.py): a volume that outlives the pod.
    store_dir: Path
    # Where the metric values an approver sees are read (prometheus.py), without a path.
    prometheus_url: str
    # Where a run's database metadata is read (database.py), the login for it, and the databases
    # that have the functions.
    db_metadata_host: str
    db_metadata_port: int
    db_metadata_databases: tuple[str, ...]
    db_metadata_user: str
    db_metadata_password: str
    poll_seconds: float = 5.0
    metrics_port: int = 9090
    # The MCP for factory runs (homelab#3991). "" binds every address of both families
    # (uvicorn makes "::" IPv6-only).
    mcp_host: str = ""
    mcp_port: int = 8000
    # How long the HTTP layer keeps a `claimed` answer of the board's; 0 asks every time.
    # A tool's own check never uses a kept answer.
    token_keep_seconds: float = 5.0
    service_account_dir: Path = SERVICE_ACCOUNT_DIR

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> Settings:
        board_url = _required(env, "FACTORY_GATEWAY_BOARD_URL")
        parts = urlsplit(board_url)
        if parts.scheme != "https" or not parts.hostname:
            raise ConfigError("FACTORY_GATEWAY_BOARD_URL must be an https:// URL")
        token = _required(env, "FACTORY_GATEWAY_BOARD_TOKEN")
        if len(token) < 32:
            raise ConfigError("FACTORY_GATEWAY_BOARD_TOKEN is too short to be the gateway's token")
        host = _required(env, "KUBERNETES_SERVICE_HOST")
        port = _required(env, "KUBERNETES_SERVICE_PORT")
        if ":" in host:
            host = f"[{host}]"
        store_dir = Path(_required(env, "FACTORY_GATEWAY_STORE_DIR"))
        if not store_dir.is_absolute():
            raise ConfigError("FACTORY_GATEWAY_STORE_DIR must be an absolute path")
        prometheus_url = _required(env, "FACTORY_GATEWAY_PROMETHEUS_URL")
        parts = urlsplit(prometheus_url)
        if parts.scheme not in ("http", "https") or not parts.hostname:
            raise ConfigError("FACTORY_GATEWAY_PROMETHEUS_URL must be an http:// or https:// URL")
        db_host = _required(env, "FACTORY_GATEWAY_DB_METADATA_HOST")
        if not re.fullmatch(r"[A-Za-z0-9.:-]+", db_host):
            raise ConfigError("FACTORY_GATEWAY_DB_METADATA_HOST must be a host's name or address")
        _required(env, "FACTORY_GATEWAY_DB_METADATA_PORT")
        return cls(
            board_url=board_url,
            board_token=token,
            api_server=f"https://{host}:{port}",
            store_dir=store_dir,
            prometheus_url=prometheus_url,
            db_metadata_host=db_host,
            db_metadata_port=int(_number(env, "FACTORY_GATEWAY_DB_METADATA_PORT", 5432, 1, 65535)),
            db_metadata_databases=_databases(env, "FACTORY_GATEWAY_DB_METADATA_DATABASES"),
            db_metadata_user=_required(env, "FACTORY_GATEWAY_DB_METADATA_USER"),
            db_metadata_password=_required(env, "FACTORY_GATEWAY_DB_METADATA_PASSWORD"),
            poll_seconds=_number(env, "FACTORY_GATEWAY_POLL_SECONDS", 5.0, 1.0, 300.0),
            metrics_port=int(_number(env, "FACTORY_GATEWAY_METRICS_PORT", 9090, 1024, 65535)),
            mcp_host=env.get("FACTORY_GATEWAY_MCP_HOST", "").strip(),
            mcp_port=int(_number(env, "FACTORY_GATEWAY_MCP_PORT", 8000, 1024, 65535)),
            token_keep_seconds=_number(env, "FACTORY_GATEWAY_TOKEN_KEEP_SECONDS", 5.0, 0.0, 30.0),
        )


def check_service_account(directory: Path) -> None:
    """The pod's ServiceAccount token and CA: without them there is no API to call."""
    for name in ("token", "ca.crt"):
        if not (directory / name).is_file():
            raise ConfigError(f"{directory / name} is missing: the gateway runs in its pod only")


def check_store(directory: Path) -> None:
    """The store's directory is there and takes a file."""
    try:
        with tempfile.TemporaryFile(dir=directory):
            pass
    except OSError as error:
        raise ConfigError(
            f"FACTORY_GATEWAY_STORE_DIR: no file can be made in {directory}: {type(error).__name__}"
        ) from None


def _required(env: Mapping[str, str], name: str) -> str:
    value = env.get(name, "").strip()
    if not value:
        raise ConfigError(f"{name} is not set")
    return value


def _databases(env: Mapping[str, str], name: str) -> tuple[str, ...]:
    """The names between the commas."""
    names = tuple(each.strip() for each in _required(env, name).split(","))
    if not all(re.fullmatch(DATABASE_NAME, each) for each in names):
        raise ConfigError(f"{name} must be database names with a comma between them")
    return names


def _number(env: Mapping[str, str], name: str, default: float, low: float, high: float) -> float:
    raw = env.get(name, "").strip()
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError:
        raise ConfigError(f"{name} is not a number") from None
    if not low <= value <= high:
        raise ConfigError(f"{name} must be between {low:g} and {high:g}")
    return value
