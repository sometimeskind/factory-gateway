from __future__ import annotations

from pathlib import Path

import pytest

from factory_gateway.config import ConfigError, Settings, check_service_account, check_store

ENV = {
    "FACTORY_GATEWAY_BOARD_URL": "https://board-ext.prins.id/mcp",
    "FACTORY_GATEWAY_BOARD_TOKEN": "t" * 43,
    "KUBERNETES_SERVICE_HOST": "10.96.0.1",
    "KUBERNETES_SERVICE_PORT": "443",
    "FACTORY_GATEWAY_STORE_DIR": "/var/lib/factory-gateway",
    "FACTORY_GATEWAY_PROMETHEUS_URL": "http://prometheus.example:9090",
}


def test_the_settings_and_their_defaults() -> None:
    settings = Settings.from_env(ENV)
    assert settings.board_url == "https://board-ext.prins.id/mcp"
    assert settings.api_server == "https://10.96.0.1:443"
    assert settings.store_dir == Path("/var/lib/factory-gateway")
    assert settings.prometheus_url == "http://prometheus.example:9090"
    assert (settings.poll_seconds, settings.metrics_port) == (5.0, 9090)
    assert (settings.mcp_host, settings.mcp_port, settings.token_keep_seconds) == ("", 8000, 5.0)


def test_the_runs_mcp_can_be_set() -> None:
    settings = Settings.from_env(
        ENV
        | {
            "FACTORY_GATEWAY_MCP_HOST": "127.0.0.1",
            "FACTORY_GATEWAY_MCP_PORT": "8100",
            "FACTORY_GATEWAY_TOKEN_KEEP_SECONDS": "0",
        }
    )
    assert (settings.mcp_host, settings.mcp_port, settings.token_keep_seconds) == (
        "127.0.0.1",
        8100,
        0.0,
    )


@pytest.mark.parametrize("value", ["31", "-1", "soon"])
def test_a_kept_answer_is_short(value: str) -> None:
    with pytest.raises(ConfigError, match="TOKEN_KEEP_SECONDS"):
        Settings.from_env(ENV | {"FACTORY_GATEWAY_TOKEN_KEEP_SECONDS": value})


def test_an_ipv6_api_server_is_bracketed() -> None:
    settings = Settings.from_env(ENV | {"KUBERNETES_SERVICE_HOST": "fd00:10:96::1"})
    assert settings.api_server == "https://[fd00:10:96::1]:443"


def test_the_poll_and_port_can_be_set() -> None:
    settings = Settings.from_env(
        ENV | {"FACTORY_GATEWAY_POLL_SECONDS": "2.5", "FACTORY_GATEWAY_METRICS_PORT": "9100"}
    )
    assert (settings.poll_seconds, settings.metrics_port) == (2.5, 9100)


@pytest.mark.parametrize(
    ("change", "says"),
    [
        ({"FACTORY_GATEWAY_BOARD_URL": ""}, "BOARD_URL is not set"),
        ({"FACTORY_GATEWAY_BOARD_URL": "http://board-ext.prins.id/mcp"}, "https://"),
        ({"FACTORY_GATEWAY_BOARD_URL": "board-ext.prins.id"}, "https://"),
        ({"FACTORY_GATEWAY_BOARD_TOKEN": " "}, "TOKEN is not set"),
        ({"FACTORY_GATEWAY_BOARD_TOKEN": "short"}, "too short"),
        ({"KUBERNETES_SERVICE_HOST": ""}, "KUBERNETES_SERVICE_HOST"),
        ({"FACTORY_GATEWAY_STORE_DIR": ""}, "STORE_DIR is not set"),
        ({"FACTORY_GATEWAY_STORE_DIR": "store"}, "an absolute path"),
        ({"FACTORY_GATEWAY_PROMETHEUS_URL": ""}, "PROMETHEUS_URL is not set"),
        ({"FACTORY_GATEWAY_PROMETHEUS_URL": "prometheus:9090"}, "PROMETHEUS_URL must be an http"),
        ({"FACTORY_GATEWAY_PROMETHEUS_URL": "http://"}, "PROMETHEUS_URL must be an http"),
        ({"FACTORY_GATEWAY_POLL_SECONDS": "0"}, "between 1 and 300"),
        ({"FACTORY_GATEWAY_POLL_SECONDS": "soon"}, "not a number"),
        ({"FACTORY_GATEWAY_METRICS_PORT": "80"}, "between 1024 and 65535"),
    ],
)
def test_a_bad_setting_stops_the_gateway(change: dict[str, str], says: str) -> None:
    with pytest.raises(ConfigError, match=says):
        Settings.from_env(ENV | change)


def test_the_service_account_files_must_be_there(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="token is missing"):
        check_service_account(tmp_path)
    (tmp_path / "token").write_text("t")
    with pytest.raises(ConfigError, match=r"ca\.crt is missing"):
        check_service_account(tmp_path)
    (tmp_path / "ca.crt").write_text("c")
    check_service_account(tmp_path)


def test_the_store_must_be_a_directory_that_takes_a_file(tmp_path: Path) -> None:
    check_store(tmp_path)
    assert list(tmp_path.iterdir()) == []
    (tmp_path / "file").write_text("f")
    for unusable in ("missing", "file"):
        with pytest.raises(ConfigError, match="STORE_DIR: no file can be made"):
            check_store(tmp_path / unusable)
