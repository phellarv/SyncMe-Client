import pytest

import client.engine
import client.file_engine


async def _no_notification(*args, **kwargs):
    return None


@pytest.fixture(autouse=True)
def _no_real_conflict_notification(monkeypatch):
    # The engine looks the function up in its own module. Unmocked, a conflict starts a real
    # notify-send, and cancelling that task during process start-up hangs on Python 3.12.
    # Tests that patch the function themselves still override this. See test_no_real_notifications.py.
    monkeypatch.setattr(client.engine, "handle_conflict_notification", _no_notification)
    monkeypatch.setattr(client.file_engine, "handle_conflict_notification", _no_notification)
