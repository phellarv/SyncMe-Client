"""Regression tests for Issue #74: workspace validation, URL-encoding, meld '--', terminal sanitization, and SHA-256 checks."""
import hashlib
import os
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
from click.testing import CliRunner
from pydantic import ValidationError

import client.cli as cli_module
from client.api import APIClient
from client.config import (
    ClientConfig,
    ConfigError,
    DirectoryConfig,
    FileConfig,
    ServerConfig,
    warn_if_config_loose,
)
from client.conflicts import ConflictResolver, format_inline_diff
from client.notifications import handle_conflict_notification
from client.pathsafe import sha256_matches


# 1. Workspace name validation
@pytest.mark.parametrize("ws", ["default", "work", "a.b_c-1", "A", "0", "a" * 64])
def test_valid_workspace_names_accepted(tmp_path, ws):
    d = DirectoryConfig(name=ws, local_path=tmp_path / "d")
    assert d.name == ws
    f = FileConfig(local_path=tmp_path / "f.txt", workspace=ws)
    assert f.workspace == ws


@pytest.mark.parametrize(
    "ws",
    [
        "",
        "objects",
        "archive",
        "📁 Dokuménter",
        "my workspace",
        "a/b",
        "../escape",
        ".hidden",
        "-leading-dash",
        "_leading_underscore",
        "a" * 65,
        "ws?query=1",
        "ws#frag",
    ],
)
def test_invalid_or_reserved_workspace_names_rejected(tmp_path, ws):
    with pytest.raises(ValidationError):
        DirectoryConfig(name=ws, local_path=tmp_path / "d")
    with pytest.raises(ValidationError):
        FileConfig(local_path=tmp_path / "f.txt", workspace=ws)


# 2. APIClient URL-encodes workspace_id
@pytest.mark.asyncio
async def test_api_client_url_encodes_workspace_id(tmp_path):
    captured = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append((request.method, request.url.raw_path.decode("ascii")))
        if request.url.path.endswith("/events"):
            return httpx.Response(200, content=b'data: {"event": "ping"}\n\n')
        if request.url.path.endswith("/sync/state"):
            return httpx.Response(200, json={"files": [], "last_revision": 0})
        if "/history/" in request.url.path and not request.url.path.endswith("/restore"):
            return httpx.Response(200, json={"history": []})
        if "/revisions/" in request.url.path:
            return httpx.Response(200, content=b"rev-bytes")
        if request.method == "GET":
            return httpx.Response(200, content=b"hello")
        return httpx.Response(200, json={"revision": 1})

    raw_ws = "ws/sub#1?x"
    encoded_ws = "ws%2Fsub%231%3Fx"
    api = APIClient("http://localhost:8000", "test-token", "client-id", workspace_id=raw_ws)
    api.client = httpx.AsyncClient(transport=httpx.MockTransport(handler))

    await api.get_state(0)
    await api.download_file("a.txt")
    await api.download_file_to_path("a.txt", tmp_path / "a.txt", expected_sha256=hashlib.sha256(b"hello").hexdigest())
    await api.upload_file("a.txt", b"hello", expected_revision=0)
    await api.delete_file("a.txt", expected_revision=1)
    await api.get_history("a.txt")
    await api.get_history_revision("a.txt", 1)
    await api.restore_history("a.txt", 1)
    events = []
    async for ev in api.listen_events():
        events.append(ev)
    await api.close()

    assert len(captured) == 9
    for _, raw_path in captured:
        assert f"/api/v1/workspaces/{encoded_ws}/" in raw_path, f"Unencoded workspace_id in {raw_path}"


# 3. Loose config permissions strict/fail-closed opt-in
def test_warn_if_config_loose_strict_raises(tmp_path):
    cfg = tmp_path / "config.toml"
    cfg.write_text('[server]\napi_key = "secret"\n')
    os.chmod(cfg, 0o644)
    with pytest.raises(ConfigError, match="chmod 600"):
        warn_if_config_loose(cfg, strict=True)


def test_warn_if_config_loose_env_strict_fails_closed_in_cli(tmp_path, monkeypatch):
    cfg_file = tmp_path / "config.toml"
    cfg_file.write_text('[server]\napi_key = "k"\n')
    os.chmod(cfg_file, 0o644)
    monkeypatch.setenv("SYNCME_CONFIG_PATH", str(cfg_file))
    monkeypatch.setenv("SYNCME_STRICT_CONFIG_PERMS", "1")
    cfg = ClientConfig(server=ServerConfig(url="http://localhost:8000", api_key="validkey", client_id="c1"))
    cfg.directories[0].local_path = tmp_path / "sync"
    monkeypatch.setattr(cli_module, "settings", cfg)

    result = CliRunner().invoke(cli_module.cli, ["sync"])
    assert result.exit_code != 0
    assert "chmod 600" in result.output


# 4. Meld '--' separator
@pytest.mark.asyncio
async def test_conflict_resolver_meld_uses_double_dash(tmp_path):
    server_file = tmp_path / "-leading.txt"
    conflict_file = tmp_path / "-leading.conflict.1.txt"
    server_file.write_text("server")
    conflict_file.write_text("local")

    db = MagicMock()
    db.get_conflict.return_value = {
        "id": 1,
        "rel_path": "-leading.txt",
        "server_file": str(server_file),
        "conflict_file": str(conflict_file),
    }
    db.get_file.return_value = {"server_revision": 1}

    captured_cmds = []

    def runner(cmd):
        captured_cmds.append(list(cmd))
        server_file.write_text("merged")
        return 0

    resolver = ConflictResolver(db, api=None, runner=runner)
    ok = await resolver.resolve_conflict(1, "meld")
    assert ok is True
    assert captured_cmds == [["meld", "--", str(server_file), str(conflict_file)]]


@pytest.mark.asyncio
async def test_notification_meld_uses_double_dash(tmp_path):
    server_file = tmp_path / "-dash.txt"
    conflict_file = tmp_path / "-dash.conflict.1.txt"
    server_file.write_text("server")
    conflict_file.write_text("local")

    cmds = []

    def runner(cmd):
        cmds.append(list(cmd))
        if cmd[0] == "notify-send":
            return (0, "meld\n")
        return (0, "")

    await handle_conflict_notification(
        workspace="ws",
        rel_path="-dash.txt",
        server_file=server_file,
        conflict_file=conflict_file,
        runner=runner,
    )
    meld_cmds = [c for c in cmds if c[0] == "meld"]
    assert meld_cmds == [["meld", "--", str(server_file), str(conflict_file)]]


# 5. Terminal sanitization in format_inline_diff and cli history
def test_format_inline_diff_sanitizes_c1_and_bidi_controls(tmp_path):
    s = tmp_path / "server.txt"
    c = tmp_path / "conflict.txt"
    # C1 CSI (\x9b), bidi RLO (\u202e), DEL (\x7f), line separator (\u2028)
    s.write_text("a\x9b31mred\u202eevil\x7fend\n", encoding="utf-8")
    c.write_text("b\tkeep-tab\n", encoding="utf-8")

    diff = format_inline_diff(s, c)
    assert "\x9b" not in diff
    assert "\u202e" not in diff
    assert "\x7f" not in diff
    assert "a?31mred?evil?end" in diff
    assert "+b\tkeep-tab" in diff


def test_cli_history_sanitizes_server_strings(tmp_path):
    from client.engine import SyncEngine

    test_file = tmp_path / "test.txt"
    test_file.touch()

    d_conf = MagicMock()
    d_conf.local_path = tmp_path
    d_conf.name = "default"
    api = MagicMock()
    api.close = AsyncMock()
    api.get_history = AsyncMock(
        return_value={
            "history": [
                {
                    "revision": 2,
                    "created_at": 1700000000.0,
                    "size": 10,
                    "client_name": "evil\x1b[31m\x9b\u202eclient",
                    "is_deleted": False,
                }
            ]
        }
    )
    db = MagicMock()
    engine = SyncEngine(tmp_path, db, api)

    with patch("client.cli._get_engines", return_value=[(d_conf, engine)]), \
         patch("client.cli._require_server_config"):
        result = CliRunner().invoke(cli_module.cli, ["history", str(test_file)])

    assert result.exit_code == 0
    assert "\x1b" not in result.output
    assert "\x9b" not in result.output
    assert "\u202e" not in result.output
    assert "evil?[31m??client" in result.output


# 6. Empty/missing expected SHA-256 must fail verification
def test_sha256_matches_rejects_empty_or_none():
    data = b"hello"
    assert sha256_matches(data, hashlib.sha256(data).hexdigest()) is True
    assert sha256_matches(data, "") is False
    assert sha256_matches(data, None) is False


@pytest.mark.asyncio
async def test_download_file_to_path_rejects_empty_expected_sha256(tmp_path):
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"hello")

    api = APIClient("http://localhost:8000", "test-token", "client-id")
    api.client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    try:
        with pytest.raises(ValueError, match="Hash mismatch"):
            await api.download_file_to_path("a.txt", tmp_path / "a.txt", expected_sha256="")
    finally:
        await api.close()
