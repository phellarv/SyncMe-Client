"""Tests must never start a real notify-send (or Meld) from the engine.

A conflict makes the engine spawn handle_conflict_notification as a background task. Unmocked, it
starts a real notify-send that pops up on the developer's desktop, and pytest-asyncio cancels the
task while the process is still starting. On Python 3.12 that cancellation waits forever for the
pipes to connect (asyncio's _make_subprocess_transport -> transport._wait()), so the test run hangs.
tests/conftest.py replaces the function in the engine modules for every test.
"""
import asyncio
from unittest.mock import AsyncMock, patch

import pytest

import client.engine
import client.file_engine
import client.notifications
from client.db import LocalDB
from client.engine import SyncEngine


def test_engine_modules_never_reach_the_real_notification():
    real = client.notifications.handle_conflict_notification
    assert client.engine.handle_conflict_notification is not real
    assert client.file_engine.handle_conflict_notification is not real


@pytest.mark.asyncio
async def test_a_conflict_in_a_test_spawns_no_process(tmp_path):
    db = LocalDB(tmp_path / ".syncme" / "local_state.db")
    db.set_initialized(True)
    api = AsyncMock()
    engine = SyncEngine(tmp_path, db, api)

    test_file = tmp_path / "conflict.txt"
    test_file.write_text("local content")
    db.upsert_file("conflict.txt", "hash", 10, test_file.stat().st_mtime - 100, 1, False)
    import hashlib
    api.get_state.return_value = {"files": [{"path": "conflict.txt", "revision": 2, "is_deleted": False, "sha256": hashlib.sha256(b"remote content").hexdigest()}], "last_revision": 2}
    api.download_file.return_value = b"remote content"

    with patch("asyncio.create_subprocess_exec", new_callable=AsyncMock) as spawn:
        await engine.reconcile()
        assert list(tmp_path.glob("conflict.conflict.*.txt")), "the test setup must produce a conflict"
        await asyncio.gather(*list(engine._tasks), return_exceptions=True)

    spawn.assert_not_called()
