import httpx
import pytest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch
from click.testing import CliRunner

from client.cli import cli
from client.config import DirectoryConfig, settings
from client.errors import EXIT_AUTH


def _http_401():
    req = httpx.Request("GET", "https://sync.example.org/api")
    return httpx.HTTPStatusError("401 Unauthorized", request=req, response=httpx.Response(401, request=req))


@pytest.mark.parametrize(
    "args",
    [
        ["init", "-d", "nonexistent_ws"],
        ["run", "-d", "nonexistent_ws"],
        ["sync", "-d", "nonexistent_ws"],
        ["status", "-d", "nonexistent_ws"],
        ["archive", "list", "-d", "nonexistent_ws"],
        ["archive", "restore", "foo_1", "foo", "-d", "nonexistent_ws"],
        ["history", "foo.txt", "-d", "nonexistent_ws"],
        ["restore", "foo.txt", "-r", "1", "-d", "nonexistent_ws"],
    ],
)
def test_unknown_directory_exits_nonzero(args):
    """Regression #72: unknown -d <name> must exit non-zero, never 0."""
    runner = CliRunner()
    with patch("client.cli.save_default_config"), \
         patch("client.cli._require_server_config"), \
         patch("client.cli._get_engines", return_value=[]):
        result = runner.invoke(cli, args)
    assert result.exit_code != 0, f"Expected non-zero exit for {args}, got 0: {result.output}"


def test_history_and_restore_401_exit_78(tmp_path: Path):
    """Regression #72: HTTP 401 in history and restore must exit with EXIT_AUTH (78)."""
    f = tmp_path / "doc.txt"
    f.write_text("hi")

    d_conf = MagicMock()
    d_conf.local_path = tmp_path
    d_conf.name = "default"

    engine = MagicMock()
    engine.api = MagicMock()
    engine.api.close = AsyncMock()
    engine.api.get_history = AsyncMock(side_effect=_http_401())
    engine.api.restore_history = AsyncMock(side_effect=_http_401())
    engine.db = MagicMock()
    engine.db.get_file.return_value = {"server_revision": 1}

    runner = CliRunner()
    with patch("client.cli._require_server_config"), \
         patch("client.cli._get_engines", return_value=[(d_conf, engine)]):
        res_hist = runner.invoke(cli, ["history", str(f)])
        res_rest = runner.invoke(cli, ["restore", str(f), "-r", "1"])

    assert res_hist.exit_code == EXIT_AUTH, res_hist.output
    assert res_rest.exit_code == EXIT_AUTH, res_rest.output


def test_conflicts_resolve_401_exits_78():
    """Regression #72: HTTP 401 in conflicts resolve must exit with EXIT_AUTH (78)."""
    runner = CliRunner()
    mock_db = MagicMock()
    mock_db.get_pending_conflicts.return_value = [
        {"id": 1, "workspace": "default", "rel_path": "a.txt", "server_file": "/tmp/s", "conflict_file": "/tmp/c"}
    ]
    mock_resolver = MagicMock()
    mock_resolver.resolve_conflict = AsyncMock(side_effect=_http_401())
    mock_resolver.api = MagicMock()
    mock_resolver.api.close = AsyncMock()

    with patch("client.cli._require_server_config") as mock_req, \
         patch("client.cli.get_local_dbs", return_value=[("default", mock_db)]), \
         patch("client.cli.get_conflict_resolver", return_value=mock_resolver), \
         patch("client.cli.format_inline_diff", return_value="diff"):
        result = runner.invoke(cli, ["conflicts", "resolve"], input="l\n")

    mock_req.assert_called_once()
    assert result.exit_code == EXIT_AUTH, result.output
    mock_db.close.assert_called_once()
    mock_resolver.api.close.assert_awaited_once()


def test_status_and_archive_list_do_not_create_missing_dirs_or_dbs(tmp_path: Path, monkeypatch):
    """Regression #72: read-only status and archive list must not mkdir missing sync/archive dirs."""
    missing = tmp_path / "never_created"
    monkeypatch.setattr(settings, "directories", [DirectoryConfig(name="ws1", local_path=missing)])
    monkeypatch.setattr(settings, "files", [])

    runner = CliRunner()
    res_status = runner.invoke(cli, ["status"])
    assert res_status.exit_code == 0, res_status.output
    assert not missing.exists()

    res_arch = runner.invoke(cli, ["archive", "list"])
    assert res_arch.exit_code == 0, res_arch.output
    assert not missing.exists()


def test_archive_restore_missing_file_exits_1_cleanly(tmp_path: Path):
    """Regression #72: archive restore handles FileNotFoundError cleanly without raw traceback."""
    d_conf = MagicMock()
    d_conf.local_path = tmp_path
    d_conf.name = "default"
    engine = MagicMock()
    engine.files = None

    runner = CliRunner()
    with patch("client.cli._get_engines", return_value=[(d_conf, engine)]):
        result = runner.invoke(cli, ["archive", "restore", "missing_123", "out.txt"])

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)
    assert "not found" in result.output.lower()


def test_history_closes_all_engines_including_non_matching(tmp_path: Path):
    """Regression #72: history closes db and api on all opened engines, not just the matched one."""
    dir1 = tmp_path / "dir1"
    dir2 = tmp_path / "dir2"
    dir1.mkdir()
    dir2.mkdir()
    target = dir2 / "doc.txt"
    target.write_text("x")

    d1 = MagicMock(name="d1")
    d1.local_path = dir1
    d1.name = "dir1"
    e1 = MagicMock()
    e1.files = None
    e1.db = MagicMock()
    e1.api = MagicMock()
    e1.api.close = AsyncMock()

    d2 = MagicMock(name="d2")
    d2.local_path = dir2
    d2.name = "dir2"
    e2 = MagicMock()
    e2.files = None
    e2.db = MagicMock()
    e2.api = MagicMock()
    e2.api.close = AsyncMock()
    e2.api.get_history = AsyncMock(return_value={"history": []})

    runner = CliRunner()
    with patch("client.cli._require_server_config"), \
         patch("client.cli._get_engines", return_value=[(d1, e1), (d2, e2)]):
        result = runner.invoke(cli, ["history", str(target)])

    assert result.exit_code == 0, result.output
    e1.db.close.assert_called_once()
    e1.api.close.assert_awaited_once()
    e2.db.close.assert_called_once()
    e2.api.close.assert_awaited_once()


# --- Plan 0001 step 4: siblings are cancelled and every APIClient is closed ---------------------


def _engine(initialized=True):
    engine = MagicMock()
    engine.db = MagicMock()
    engine.db.is_initialized.return_value = initialized
    engine.api = MagicMock()
    engine.api.close = AsyncMock()
    engine.reconcile = AsyncMock()
    return engine


def _conf(name):
    d_conf = MagicMock()
    d_conf.name = name
    d_conf.conflict_strategy = "ask"
    return d_conf


def test_run_cancels_other_engines_when_one_fails():
    import asyncio

    cancelled = []

    async def hang():
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.append("b")
            raise

    a, b = _engine(), _engine()
    a.run = AsyncMock(side_effect=RuntimeError("engine a died"))
    b.run = hang
    # The engines must be stopped before their clients are closed under them.
    closed_while_running = []
    b.api.close = AsyncMock(side_effect=lambda: closed_while_running.append(not cancelled))
    with patch("client.cli._require_server_config"), \
         patch("client.cli._get_engines", return_value=[(_conf("a"), a), (_conf("b"), b)]):
        result = CliRunner().invoke(cli, ["run"])

    assert result.exit_code != 0
    assert cancelled == ["b"]
    assert closed_while_running == [False]
    a.api.close.assert_awaited()
    b.api.close.assert_awaited()


def test_sync_checks_every_engine_is_initialized_before_syncing_and_closes_all():
    a, b, c = _engine(), _engine(initialized=False), _engine()
    with patch("client.cli._require_server_config"), \
         patch("client.cli._get_engines", return_value=[(_conf("a"), a), (_conf("b"), b), (_conf("c"), c)]):
        result = CliRunner().invoke(cli, ["sync"])

    assert result.exit_code == 1
    a.reconcile.assert_not_awaited()
    for engine in (a, b, c):
        engine.api.close.assert_awaited()
        engine.db.close.assert_called()


def test_sync_closes_remaining_api_clients_when_an_engine_fails():
    a, b = _engine(), _engine()
    a.reconcile.side_effect = _http_401()
    with patch("client.cli._require_server_config"), \
         patch("client.cli._get_engines", return_value=[(_conf("a"), a), (_conf("b"), b)]):
        result = CliRunner().invoke(cli, ["sync"])

    assert result.exit_code == EXIT_AUTH
    b.reconcile.assert_not_awaited()
    b.api.close.assert_awaited()
    b.db.close.assert_called()


def test_init_closes_remaining_api_clients_when_an_engine_fails():
    a, b = _engine(initialized=False), _engine(initialized=False)
    a.initial_sync = AsyncMock(side_effect=_http_401())
    b.initial_sync = AsyncMock(return_value={"uploaded": 0, "downloaded": 0, "conflicts": 0, "unchanged": 0})
    with patch("client.cli.save_default_config"), \
         patch("client.cli._require_server_config"), \
         patch("client.cli._get_engines", return_value=[(_conf("a"), a), (_conf("b"), b)]):
        result = CliRunner().invoke(cli, ["init"])

    assert result.exit_code == EXIT_AUTH
    b.initial_sync.assert_not_awaited()
    b.api.close.assert_awaited()
    b.db.close.assert_called()
