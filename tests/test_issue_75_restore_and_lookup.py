"""Regression tests for Issue #75: restore streaming, umask, symlink guard, lock, and workspace-relative paths."""
import hashlib
import os
import stat
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
from click.testing import CliRunner

import client.cli as cli_module
from client.api import APIClient
from client.base_engine import BaseEngine
from client.config import FileConfig
from client.db import LocalDB
from client.engine import SyncEngine
from client.file_engine import FileGroupEngine


def test_restore_streams_via_download_file_to_path_with_real_api_client(tmp_path):
    payload = b"x" * (128 * 1024)
    payload_sha = hashlib.sha256(payload).hexdigest()

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.endswith("/restore"):
            return httpx.Response(200, json={"revision": 4, "sha256": payload_sha, "size": len(payload)})
        if request.method == "GET" and "/files/" in request.url.path:
            return httpx.Response(200, content=payload)
        return httpx.Response(404)

    db = LocalDB(tmp_path / ".syncme" / "local_state.db")
    api = APIClient("http://localhost:8000", "test-token", "client-id", workspace_id="notes")
    api.client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    engine = SyncEngine(tmp_path, db, api)

    d_conf = MagicMock()
    d_conf.local_path = tmp_path
    d_conf.name = "notes"
    d_conf.replace_symlinks = False

    target = tmp_path / "big.bin"
    stream_called = False
    orig_download_to_path = APIClient.download_file_to_path

    async def spy_download_to_path(self, path, dest, expected_sha256=None):
        nonlocal stream_called
        stream_called = True
        return await orig_download_to_path(self, path, dest, expected_sha256=expected_sha256)

    async def fail_buffered_download(self, path):
        raise AssertionError("restore should stream instead of buffering via download_file")

    try:
        with patch("client.cli._get_engines", return_value=[(d_conf, engine)]), \
             patch("client.cli._require_server_config"), \
             patch.object(APIClient, "download_file_to_path", spy_download_to_path), \
             patch.object(APIClient, "download_file", fail_buffered_download):
            result = CliRunner().invoke(cli_module.cli, ["restore", str(target), "-r", "2"])

        assert result.exit_code == 0, result.output
        assert stream_called is True
        assert target.read_bytes() == payload
        check_db = LocalDB(tmp_path / ".syncme" / "local_state.db")
        try:
            row = check_db.get_file("big.bin")
            assert row is not None and row["server_revision"] == 4
        finally:
            check_db.close()
    finally:
        db.close()


def test_restore_deleted_file_respects_umask_not_0600(tmp_path):
    payload = b"restored deleted file"
    payload_sha = hashlib.sha256(payload).hexdigest()

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.endswith("/restore"):
            return httpx.Response(200, json={"revision": 3, "sha256": payload_sha, "size": len(payload)})
        if request.method == "GET" and "/files/" in request.url.path:
            return httpx.Response(200, content=payload)
        return httpx.Response(404)

    db = LocalDB(tmp_path / ".syncme" / "local_state.db")
    api = APIClient("http://localhost:8000", "test-token", "client-id", workspace_id="notes")
    api.client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    engine = SyncEngine(tmp_path, db, api)

    d_conf = MagicMock()
    d_conf.local_path = tmp_path
    d_conf.name = "notes"
    d_conf.replace_symlinks = False

    target = tmp_path / "deleted.txt"
    assert not target.exists()

    expected_mode = BaseEngine._default_file_mode()
    try:
        with patch("client.cli._get_engines", return_value=[(d_conf, engine)]), \
             patch("client.cli._require_server_config"):
            result = CliRunner().invoke(cli_module.cli, ["restore", str(target), "-r", "1"])

        assert result.exit_code == 0, result.output
        actual_mode = stat.S_IMODE(target.stat().st_mode)
        assert actual_mode == expected_mode
    finally:
        db.close()


def test_restore_refuses_symlink_when_replace_symlinks_false(tmp_path):
    outside = tmp_path / "outside.txt"
    outside.write_text("keep me")
    sync_dir = tmp_path / "sync"
    sync_dir.mkdir()
    link = sync_dir / "link.txt"
    link.symlink_to(outside)

    db = LocalDB(sync_dir / ".syncme" / "local_state.db")
    api = MagicMock()
    api.close = AsyncMock()
    api.restore_history = AsyncMock(return_value={"revision": 2, "sha256": hashlib.sha256(b"new").hexdigest()})
    api.download_file = AsyncMock(return_value=b"new")
    engine = SyncEngine(sync_dir, db, api, replace_symlinks=False)

    d_conf = MagicMock()
    d_conf.local_path = sync_dir
    d_conf.name = "notes"
    d_conf.replace_symlinks = False

    try:
        with patch("client.cli._get_engines", return_value=[(d_conf, engine)]), \
             patch("client.cli._require_server_config"):
            result = CliRunner().invoke(cli_module.cli, ["restore", str(link), "-r", "1"])

        assert result.exit_code != 0
        assert "symlink" in result.output.lower()
        assert link.is_symlink()
        assert outside.read_text() == "keep me"
        api.restore_history.assert_not_called()
    finally:
        db.close()


def test_restore_replaces_symlink_when_replace_symlinks_true(tmp_path):
    outside = tmp_path / "outside.txt"
    outside.write_text("keep me")
    sync_dir = tmp_path / "sync"
    sync_dir.mkdir()
    link = sync_dir / "link.txt"
    link.symlink_to(outside)

    db = LocalDB(sync_dir / ".syncme" / "local_state.db")
    api = MagicMock()
    api.close = AsyncMock()
    api.restore_history = AsyncMock(return_value={"revision": 2, "sha256": hashlib.sha256(b"restored").hexdigest()})
    api.download_file = AsyncMock(return_value=b"restored")
    engine = SyncEngine(sync_dir, db, api, replace_symlinks=True)

    d_conf = MagicMock()
    d_conf.local_path = sync_dir
    d_conf.name = "notes"
    d_conf.replace_symlinks = True

    try:
        with patch("client.cli._get_engines", return_value=[(d_conf, engine)]), \
             patch("client.cli._require_server_config"):
            result = CliRunner().invoke(cli_module.cli, ["restore", str(link), "-r", "1"])

        assert result.exit_code == 0, result.output
        assert not link.is_symlink()
        assert link.read_text() == "restored"
        assert outside.read_text() == "keep me"
    finally:
        db.close()


def test_restore_holds_engine_lock(tmp_path):
    db = LocalDB(tmp_path / ".syncme" / "local_state.db")
    api = MagicMock()
    api.close = AsyncMock()
    engine = SyncEngine(tmp_path, db, api)

    lock_was_held = False

    async def fake_restore(path, rev, expected_revision=None):
        nonlocal lock_was_held
        lock_was_held = engine._lock.locked()
        return {"revision": 2, "sha256": hashlib.sha256(b"ok").hexdigest()}

    api.restore_history = AsyncMock(side_effect=fake_restore)
    api.download_file = AsyncMock(return_value=b"ok")

    d_conf = MagicMock()
    d_conf.local_path = tmp_path
    d_conf.name = "notes"
    d_conf.replace_symlinks = False

    target = tmp_path / "doc.txt"
    try:
        with patch("client.cli._get_engines", return_value=[(d_conf, engine)]), \
             patch("client.cli._require_server_config"):
            result = CliRunner().invoke(cli_module.cli, ["restore", str(target), "-r", "1"])

        assert result.exit_code == 0, result.output
        assert lock_was_held is True
    finally:
        db.close()


def test_history_and_restore_support_workspace_relative_paths_with_directory_option(tmp_path, monkeypatch):
    workspace_dir = tmp_path / "notes"
    workspace_dir.mkdir()
    other_cwd = tmp_path / "elsewhere"
    other_cwd.mkdir()
    monkeypatch.chdir(other_cwd)

    api = MagicMock()
    api.close = AsyncMock()
    api.get_history = AsyncMock(return_value={"history": []})
    api.restore_history = AsyncMock(return_value={"revision": 2, "sha256": hashlib.sha256(b"from-server").hexdigest()})
    api.download_file = AsyncMock(return_value=b"from-server")

    def _make_engine():
        db = LocalDB(workspace_dir / ".syncme" / "local_state.db")
        return SyncEngine(workspace_dir, db, api)

    d_conf = MagicMock()
    d_conf.local_path = workspace_dir
    d_conf.name = "notes"
    d_conf.replace_symlinks = False

    with patch("client.cli._get_engines", side_effect=lambda d=None: [(d_conf, _make_engine())]), \
         patch("client.cli._require_server_config"):
        res_hist = CliRunner().invoke(cli_module.cli, ["history", "sub/todo.txt", "-d", "notes"])
        assert res_hist.exit_code == 0, res_hist.output
        api.get_history.assert_called_once_with("sub/todo.txt", limit=50)

        res_rest = CliRunner().invoke(cli_module.cli, ["restore", "sub/todo.txt", "-r", "1", "-d", "notes"])
        assert res_rest.exit_code == 0, res_rest.output
        assert (workspace_dir / "sub" / "todo.txt").read_bytes() == b"from-server"

        # Path traversal must be rejected
        res_bad = CliRunner().invoke(cli_module.cli, ["history", "../escape.txt", "-d", "notes"])
        assert res_bad.exit_code != 0


def test_history_supports_remote_path_for_standalone_files_with_directory_option(tmp_path, monkeypatch):
    other_cwd = tmp_path / "elsewhere"
    other_cwd.mkdir()
    monkeypatch.chdir(other_cwd)

    standalone_file = tmp_path / "cfg" / "config.fish"
    standalone_file.parent.mkdir(parents=True)
    standalone_file.write_text("set -x FOO bar")

    db = MagicMock()
    api = MagicMock()
    api.close = AsyncMock()
    api.get_history = AsyncMock(return_value={"history": []})
    engine = FileGroupEngine(
        "dotfiles",
        [FileConfig(local_path=standalone_file, workspace="dotfiles", remote_path="config.fish")],
        db,
        api,
        None,
    )
    d_conf = MagicMock()
    d_conf.local_path = tmp_path / "state"
    d_conf.name = "dotfiles"

    with patch("client.cli._get_engines", return_value=[(d_conf, engine)]), \
         patch("client.cli._require_server_config"):
        result = CliRunner().invoke(cli_module.cli, ["history", "config.fish", "-d", "dotfiles"])

    assert result.exit_code == 0, result.output
    api.get_history.assert_called_once_with("config.fish", limit=50)


# --- Plan 0001 step 6: _find_file_in_engines rejects the root and NFC-normalizes ----------------

def test_find_file_in_engines_rejects_the_sync_root_itself(tmp_path):
    d_conf = MagicMock()
    d_conf.local_path = tmp_path
    engine = MagicMock(spec=["db", "api"])
    assert cli_module._find_file_in_engines([(d_conf, engine)], str(tmp_path)) == (None, None, None)


def test_find_file_in_engines_nfc_normalizes_directory_match(tmp_path):
    import unicodedata
    d_conf = MagicMock()
    d_conf.local_path = tmp_path
    engine = MagicMock(spec=["db", "api"])
    nfd = unicodedata.normalize("NFD", "café.txt")
    (tmp_path / nfd).write_text("x")
    found_engine, rel, _ = cli_module._find_file_in_engines([(d_conf, engine)], str(tmp_path / nfd))
    assert found_engine is engine
    assert rel == "café.txt" and unicodedata.is_normalized("NFC", rel)
