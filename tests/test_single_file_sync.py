import hashlib
import pytest
from pathlib import Path
from client.config import load_config, FileConfig
from client.file_engine import FileGroupEngine
from client.db import LocalDB

@pytest.fixture
def mock_api():
    class MockAPI:
        def __init__(self):
            self.remote_state = {'last_revision': 0, 'files': []}
            self.files = {}
            self.events = []
            
        async def get_state(self, revision):
            return self.remote_state

        async def download_file(self, path):
            return self.files.get(path, b"")

        async def upload_file(self, path, content, expected_revision=0):
            self.files[path] = content
            return {'revision': expected_revision + 1}
            
        async def delete_file(self, path, expected_revision=0):
            if path in self.files:
                del self.files[path]

        async def listen_events(self):
            for e in self.events:
                yield e
                
        async def close(self):
            pass

    return MockAPI()

@pytest.fixture
def temp_workspace(tmp_path, monkeypatch):
    import os
    monkeypatch.setenv("HOME", str(tmp_path))
    return tmp_path

def test_parse_files_from_toml(temp_workspace, monkeypatch):
    from client.config import load_config
    config_path = temp_workspace / "config.toml"
    config_path.write_text("""
[[files]]
local_path = "~/test.txt"
workspace = "my_files"
    """)
    monkeypatch.setenv("SYNCME_CONFIG_PATH", str(config_path))
    config = load_config()
    assert len(config.files) == 1
    assert config.files[0].workspace == "my_files"
    assert config.files[0].local_path == temp_workspace / "test.txt"
    assert config.files[0].remote_path == "test.txt"

@pytest.mark.asyncio
async def test_initial_sync_upload(temp_workspace, mock_api):
    local_path = temp_workspace / "local.txt"
    local_path.write_text("hello")
    f_conf = FileConfig(local_path=local_path, remote_path="remote.txt")
    
    db_path = temp_workspace / "db.sqlite3"
    db = LocalDB(db_path)
    from client.config import ServerConfig
    
    engine = FileGroupEngine("test_ws", [f_conf], db, mock_api, ServerConfig())
    summary = await engine.initial_sync()
    
    assert summary["uploaded"] == 1
    assert mock_api.files["remote.txt"] == b"hello"
    assert db.is_initialized()

@pytest.mark.asyncio
async def test_initial_sync_download(temp_workspace, mock_api):
    local_path = temp_workspace / "local.txt"
    f_conf = FileConfig(local_path=local_path, remote_path="remote.txt")
    
    mock_api.remote_state['files'] = [{'path': 'remote.txt', 'revision': 1, 'sha256': hashlib.sha256(b"world").hexdigest()}]
    mock_api.files['remote.txt'] = b"world"
    
    db_path = temp_workspace / "db.sqlite3"
    db = LocalDB(db_path)
    from client.config import ServerConfig
    
    engine = FileGroupEngine("test_ws", [f_conf], db, mock_api, ServerConfig())
    summary = await engine.initial_sync()
    
    assert summary["downloaded"] == 1
    assert local_path.read_text() == "world"

@pytest.mark.asyncio
async def test_reconcile_upload_changes(temp_workspace, mock_api):
    local_path = temp_workspace / "local.txt"
    local_path.write_text("hello")
    f_conf = FileConfig(local_path=local_path, remote_path="remote.txt")
    
    db_path = temp_workspace / "db.sqlite3"
    db = LocalDB(db_path)
    from client.config import ServerConfig
    
    engine = FileGroupEngine("test_ws", [f_conf], db, mock_api, ServerConfig())
    await engine.initial_sync()
    
    # Change local
    local_path.write_text("hello world")
    await engine.reconcile()
    
    assert mock_api.files["remote.txt"] == b"hello world"


@pytest.mark.asyncio
async def test_file_engine_reconcile_conflict_spawns_notification_after_download_and_retains_task(temp_workspace, mock_api):
    import asyncio
    from unittest.mock import patch
    from client.config import ServerConfig

    local_path = temp_workspace / "single_conflict.txt"
    local_path.write_text("initial")
    f_conf = FileConfig(local_path=local_path, remote_path="remote_conflict.txt")

    db_path = temp_workspace / "db.sqlite3"
    db = LocalDB(db_path)
    engine = FileGroupEngine("test_ws", [f_conf], db, mock_api, ServerConfig())
    await engine.initial_sync()

    # Modify local file and simulate server revision advance
    local_path.write_text("local edits")
    mock_api.remote_state['files'] = [{'path': 'remote_conflict.txt', 'revision': 2, 'sha256': hashlib.sha256(b"server updated content").hexdigest()}]
    mock_api.remote_state['latest_revision'] = 2
    mock_api.files['remote_conflict.txt'] = b"server updated content"

    download_checked = False

    async def fake_handle_conflict(workspace, rel_path, server_file, conflict_file, on_resolve=None, runner=None):
        nonlocal download_checked
        assert server_file.read_text() == "server updated content"
        db_file = db.get_file(rel_path)
        assert db_file["server_revision"] == 2
        download_checked = True
        await asyncio.sleep(0.05)

    with patch("client.file_engine.handle_conflict_notification", side_effect=fake_handle_conflict):
        await engine.reconcile()
        assert len(engine._tasks) == 1
        await asyncio.gather(*engine._tasks)
        assert len(engine._tasks) == 0

    assert download_checked is True


@pytest.mark.asyncio
async def test_file_engine_reconcile_conflict_download_failure_no_notification(temp_workspace, mock_api):
    from unittest.mock import patch
    from client.config import ServerConfig

    local_path = temp_workspace / "fail_download.txt"
    local_path.write_text("initial")
    f_conf = FileConfig(local_path=local_path, remote_path="remote_fail.txt")

    db_path = temp_workspace / "db.sqlite3"
    db = LocalDB(db_path)
    engine = FileGroupEngine("test_ws", [f_conf], db, mock_api, ServerConfig())
    await engine.initial_sync()

    local_path.write_text("local edits")
    mock_api.remote_state['files'] = [{'path': 'remote_fail.txt', 'revision': 2, 'sha256': '999'}]
    mock_api.remote_state['latest_revision'] = 2

    async def failing_download(path):
        raise ConnectionError("Download error")

    mock_api.download_file = failing_download

    with patch("client.file_engine.handle_conflict_notification") as mock_notify:
        await engine.reconcile()
        mock_notify.assert_not_called()
        assert len(engine._tasks) == 0


@pytest.mark.asyncio
async def test_file_engine_reconcile_conflict_resolution_callback_holds_lock(temp_workspace, mock_api):
    import asyncio
    from unittest.mock import patch
    from client.config import ServerConfig

    local_path = temp_workspace / "lock_test.txt"
    local_path.write_text("initial")
    f_conf = FileConfig(local_path=local_path, remote_path="remote_lock.txt")

    db_path = temp_workspace / "db.sqlite3"
    db = LocalDB(db_path)
    engine = FileGroupEngine("test_ws", [f_conf], db, mock_api, ServerConfig())
    await engine.initial_sync()

    local_path.write_text("local edits")
    mock_api.remote_state['files'] = [{'path': 'remote_lock.txt', 'revision': 2, 'sha256': hashlib.sha256(b"server content").hexdigest()}]
    mock_api.remote_state['latest_revision'] = 2
    mock_api.files['remote_lock.txt'] = b"server content"

    captured_cb = None

    async def fake_handle_conflict(workspace, rel_path, server_file, conflict_file, on_resolve=None, runner=None):
        nonlocal captured_cb
        captured_cb = on_resolve

    with patch("client.file_engine.handle_conflict_notification", side_effect=fake_handle_conflict):
        await engine.reconcile()
        await asyncio.gather(*engine._tasks)

    assert captured_cb is not None

    lock_held_during_upload = False
    orig_upload = mock_api.upload_file

    async def fake_upload(path, file_path, **kwargs):
        nonlocal lock_held_during_upload
        lock_held_during_upload = engine._lock.locked()
        return await orig_upload(path, file_path, **kwargs)

    mock_api.upload_file = fake_upload
    await captured_cb("remote_lock.txt", "local")

    assert lock_held_during_upload is True
    db_file = db.get_file("remote_lock.txt")
    assert db_file["server_revision"] == 1


@pytest.mark.asyncio
async def test_file_engine_downloads_newly_added_file_from_earlier_revision(temp_workspace):
    from client.config import ServerConfig

    file1_local = temp_workspace / "file1.txt"
    file1_local.write_text("v1")
    file2_local = temp_workspace / "file2.txt"

    f1_conf = FileConfig(local_path=file1_local, remote_path="file1.txt")
    f2_conf = FileConfig(local_path=file2_local, remote_path="file2.txt")

    server_files = {
        "file1.txt": {"path": "file1.txt", "revision": 5, "sha256": hashlib.sha256(b"v1").hexdigest(), "is_deleted": False},
        "file2.txt": {"path": "file2.txt", "revision": 2, "sha256": hashlib.sha256(b"from_server").hexdigest(), "is_deleted": False},
    }
    server_blobs = {
        "file1.txt": b"v1",
        "file2.txt": b"from_server",
    }

    class RevisionFilteringAPI:
        def __init__(self):
            self.get_state_calls = []

        async def get_state(self, since_revision=0):
            self.get_state_calls.append(since_revision)
            return {
                "latest_revision": 5,
                "files": [f for f in server_files.values() if f["revision"] > since_revision],
            }

        async def download_file(self, path):
            return server_blobs[path]

        async def upload_file(self, path, content, expected_revision=0):
            server_blobs[path] = content
            return {"revision": 6}

    api = RevisionFilteringAPI()
    db = LocalDB(temp_workspace / "ws.db")
    db.set_initialized(True)
    db.set_last_server_revision(5)
    st1 = file1_local.stat()
    db.upsert_file("file1.txt", hashlib.sha256(b"v1").hexdigest(), st1.st_size, st1.st_mtime, 5, False)

    # file2.txt is newly added to config (not yet in DB) while last_server_revision is 5
    engine = FileGroupEngine("test_ws", [f1_conf, f2_conf], db, api, ServerConfig())
    await engine.reconcile()

    assert file2_local.exists()
    assert file2_local.read_text() == "from_server"
    assert db.get_file("file2.txt") is not None
    assert db.get_file("file2.txt")["server_revision"] == 2
    db.close()


@pytest.mark.asyncio
async def test_file_engine_watch_ignores_parent_smignore_and_suppresses_unrelated_logs(tmp_path, capsys):
    """Regression #71: FileGroupEngine watcher ignores parent .smignore and does not log unrelated files."""
    import asyncio
    from client.watcher import Watcher

    (tmp_path / ".smignore").write_text("*.conf\n")
    watcher = Watcher(
        tmp_path,
        debounce_seconds=0.1,
        recursive=False,
        use_ignore=False,
        watch_filenames={"my.conf"},
    )
    watcher.start()
    try:
        (tmp_path / "unrelated.txt").write_text("noise")
        (tmp_path / "my.conf").write_text("tracked")

        async def first_batch():
            async for batch in watcher.get_batches():
                return batch

        batch = await asyncio.wait_for(first_batch(), timeout=2.0)
        paths = {rel for rel, _ in batch}
        assert "my.conf" in paths
        assert "unrelated.txt" not in paths
    finally:
        watcher.stop()

    out = capsys.readouterr().out
    assert "unrelated.txt" not in out


@pytest.mark.asyncio
async def test_file_engine_watch_loop_handles_server_config_none(tmp_path, mock_api, monkeypatch):
    """Regression #71: _watch_loop must not crash when server_config is None."""
    import asyncio
    import client.file_engine as file_engine_module

    created = []

    class DummyWatcher:
        def __init__(self, *args, **kwargs):
            self.kwargs = kwargs
            created.append(self)

        def start(self, loop=None):
            pass

        def stop(self):
            pass

        async def get_batches(self):
            return
            yield

    monkeypatch.setattr(file_engine_module, "Watcher", DummyWatcher)
    f_conf = FileConfig(local_path=tmp_path / "a.txt", workspace="ws", remote_path="a.txt")
    db = LocalDB(tmp_path / "ws.db")
    engine = FileGroupEngine("ws", [f_conf], db, mock_api, server_config=None)

    await asyncio.wait_for(engine._watch_loop(), timeout=2.0)
    assert len(created) == 1
    assert created[0].kwargs.get("use_ignore") is False
    assert created[0].kwargs.get("watch_filenames") == {"a.txt"}
    db.close()


@pytest.mark.asyncio
async def test_file_engine_initial_sync_skips_malformed_server_entries(temp_workspace, mock_api):
    """Regression #71: initial_sync skips non-dict / missing-path server entries instead of crashing."""
    from client.config import ServerConfig

    local_path = temp_workspace / "good.txt"
    f_conf = FileConfig(local_path=local_path, remote_path="good.txt")
    mock_api.remote_state["files"] = [
        None,
        "bad-string",
        {"revision": 1},
        {"path": "good.txt", "revision": 2, "sha256": hashlib.sha256(b"ok").hexdigest()},
    ]
    mock_api.files["good.txt"] = b"ok"

    db = LocalDB(temp_workspace / "db.sqlite3")
    engine = FileGroupEngine("test_ws", [f_conf], db, mock_api, ServerConfig())
    summary = await engine.initial_sync()

    assert summary["downloaded"] == 1
    assert local_path.read_text() == "ok"
    db.close()


@pytest.mark.asyncio
async def test_file_engine_sync_local_changes_logs_upload(temp_workspace, mock_api, capsys):
    """Regression #71: _sync_local_changes logs uploaded files like SyncEngine."""
    from client.config import ServerConfig

    local_path = temp_workspace / "local.txt"
    local_path.write_text("v1")
    f_conf = FileConfig(local_path=local_path, remote_path="remote.txt")
    db = LocalDB(temp_workspace / "db.sqlite3")
    engine = FileGroupEngine("test_ws", [f_conf], db, mock_api, ServerConfig())
    await engine.initial_sync()
    capsys.readouterr()

    local_path.write_text("v2")
    await engine.reconcile()

    out = capsys.readouterr().out
    assert "Uploaded remote.txt" in out
    db.close()


def test_cli_init_honors_per_file_conflict_strategy(tmp_path, monkeypatch):
    """Regression #71: init uses each FileConfig's own conflict_strategy, not just files[0]."""
    from unittest.mock import patch, AsyncMock
    from click.testing import CliRunner
    from client.cli import cli
    from client.config import ServerConfig

    f1 = FileConfig(local_path=tmp_path / "f1.txt", workspace="dotfiles", remote_path="f1.txt", conflict_strategy="server")
    f2 = FileConfig(local_path=tmp_path / "f2.txt", workspace="dotfiles", remote_path="f2.txt", conflict_strategy="local")
    (tmp_path / "f1.txt").write_text("local1")
    (tmp_path / "f2.txt").write_text("local2")

    db = LocalDB(tmp_path / "dotfiles.db")
    api = AsyncMock()
    api.get_state.return_value = {
        "latest_revision": 1,
        "files": [
            {"path": "f1.txt", "revision": 1, "sha256": hashlib.sha256(b"server1").hexdigest()},
            {"path": "f2.txt", "revision": 1, "sha256": hashlib.sha256(b"server2").hexdigest()},
        ],
    }
    api.download_file.return_value = b"server1"
    api.upload_file.return_value = {"revision": 2}

    engine = FileGroupEngine("dotfiles", [f1, f2], db, api, ServerConfig())

    class DummyConf:
        name = "dotfiles"
        conflict_strategy = f1.conflict_strategy
        local_path = tmp_path

    runner = CliRunner()
    with patch("client.cli.save_default_config"), \
         patch("client.cli._require_server_config"), \
         patch("client.cli._get_engines", return_value=[(DummyConf(), engine)]):
        # Press Enter twice to accept the default choice for each file
        result = runner.invoke(cli, ["init"], input="\n\n")

    assert result.exit_code == 0, result.output
    # f1 had strategy='server' -> downloaded server1
    assert (tmp_path / "f1.txt").read_text() == "server1"
    # f2 had strategy='local' -> uploaded local2
    api.upload_file.assert_awaited_once_with("f2.txt", b"local2", expected_revision=1)
    db.close()




@pytest.mark.asyncio
async def test_file_engine_initial_sync_skips_unreadable_file(temp_workspace, mock_api, monkeypatch):
    """Plan 0001 step 5: an unreadable [[files]] entry must not crash initial_sync."""
    import client.file_engine as file_engine_mod
    from client.config import ServerConfig

    bad = temp_workspace / "bad.txt"
    bad.write_text("x")
    ok = temp_workspace / "ok.txt"
    ok.write_text("hello")
    real_sha = file_engine_mod.get_file_sha256

    def sha(path):
        if Path(path) == bad:
            raise PermissionError("unreadable")
        return real_sha(path)

    monkeypatch.setattr(file_engine_mod, "get_file_sha256", sha)
    confs = [FileConfig(local_path=bad, remote_path="bad.txt"), FileConfig(local_path=ok, remote_path="ok.txt")]
    engine = FileGroupEngine("test_ws", confs, LocalDB(temp_workspace / "db.sqlite3"), mock_api, ServerConfig())

    summary = await engine.initial_sync()

    assert mock_api.files["ok.txt"] == b"hello"
    assert summary["uploaded"] >= 1
