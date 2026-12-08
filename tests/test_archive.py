from pathlib import Path

import pytest

from client.archive import archive_file, list_archive, restore_file
from client.pathsafe import UnsafePathError

def test_archive_restore(tmp_path: Path):
    test_file = tmp_path / "test.txt"
    test_file.write_text("hello")
    
    archive_name = archive_file(tmp_path, "test.txt")
    assert archive_name is not None
    assert archive_name.startswith("test.txt_")
    
    archives = list_archive(tmp_path)
    assert len(archives) == 1
    assert archives[0]['name'] == archive_name
    
    restore_file(tmp_path, archive_name, "restored.txt")
    restored = tmp_path / "restored.txt"
    assert restored.exists()
    assert restored.read_text() == "hello"

def test_archive_restore_cli_with_underscores(tmp_path: Path):
    from unittest.mock import patch, MagicMock
    from click.testing import CliRunner
    from client.cli import cli

    test_file = tmp_path / "my_cool_script.py"
    test_file.write_text("print('hello')")
    archive_name = archive_file(tmp_path, "my_cool_script.py")
    test_file.unlink()

    d_conf = MagicMock()
    d_conf.local_path = tmp_path
    d_conf.name = "default"
    engine = MagicMock()

    with patch("client.cli._get_engines", return_value=[(d_conf, engine)]):
        runner = CliRunner()
        result = runner.invoke(cli, ["archive", "restore", archive_name, "my_cool_script.py"])
        assert result.exit_code == 0
        restored = tmp_path / "my_cool_script.py"
        assert restored.exists(), f"Expected my_cool_script.py to exist, but found {[p.name for p in tmp_path.iterdir()]}"
        assert restored.read_text() == "print('hello')"


def test_archive_restore_cli_requires_target_path(tmp_path: Path):
    from unittest.mock import patch, MagicMock
    from click.testing import CliRunner
    from client.cli import cli

    test_file = tmp_path / "__init__.py"
    test_file.write_text("# init")
    archive_name = archive_file(tmp_path, "__init__.py")
    test_file.unlink()

    d_conf = MagicMock()
    d_conf.local_path = tmp_path
    d_conf.name = "default"
    engine = MagicMock()

    with patch("client.cli._get_engines", return_value=[(d_conf, engine)]):
        runner = CliRunner()
        missing_target = runner.invoke(cli, ["archive", "restore", archive_name])
        assert missing_target.exit_code == 2
        assert "TARGET_PATH" in missing_target.output
        assert not (tmp_path / "init" / ".py").exists()

        with_target = runner.invoke(cli, ["archive", "restore", archive_name, "__init__.py"])
        assert with_target.exit_code == 0
        assert (tmp_path / "__init__.py").read_text() == "# init"


def test_restore_file_rejects_archive_name_traversal(tmp_path: Path):
    import pytest
    from client.pathsafe import UnsafePathError

    secret = tmp_path / ".syncme" / "secret.txt"
    secret.parent.mkdir(parents=True, exist_ok=True)
    secret.write_text("top secret")

    with pytest.raises(UnsafePathError):
        restore_file(tmp_path, "../secret.txt", "leaked.txt")
    assert not (tmp_path / "leaked.txt").exists()


def test_archive_file_same_second_collision_adds_suffix(tmp_path: Path, monkeypatch):
    monkeypatch.setattr("client.archive.time.time", lambda: 1700000000)
    f = tmp_path / "notes.txt"
    f.write_text("v1")
    name1 = archive_file(tmp_path, "notes.txt")
    f.write_text("v2")
    name2 = archive_file(tmp_path, "notes.txt")

    assert name1 == "notes.txt_1700000000"
    assert name2 == "notes.txt_1700000000-1"
    archive_dir = tmp_path / ".syncme" / "archive"
    assert (archive_dir / name1).read_text() == "v1"
    assert (archive_dir / name2).read_text() == "v2"


def test_archive_cli_standalone_files(tmp_path: Path):
    from unittest.mock import patch, MagicMock
    from click.testing import CliRunner
    from client.cli import cli
    from client.config import FileConfig

    state_dir = tmp_path / "state"
    state_dir.mkdir()
    conf_dir = tmp_path / "config_dir"
    conf_dir.mkdir()
    standalone = conf_dir / "rc.conf"
    standalone.write_text("archived standalone")

    archive_name = archive_file(conf_dir, "rc.conf")
    standalone.unlink()

    d_conf = MagicMock()
    d_conf.local_path = state_dir
    d_conf.name = "files"
    engine = MagicMock()
    engine.files = [FileConfig(local_path=standalone, workspace="files", remote_path="rc.conf")]

    with patch("client.cli._get_engines", return_value=[(d_conf, engine)]):
        runner = CliRunner()
        res_list = runner.invoke(cli, ["archive", "list"])
        assert res_list.exit_code == 0
        assert archive_name in res_list.output

        res_restore = runner.invoke(cli, ["archive", "restore", archive_name, "rc.conf"])
        assert res_restore.exit_code == 0
        assert standalone.exists()
        assert standalone.read_text() == "archived standalone"


def test_archive_long_nested_path_and_long_filename_no_enametoolong(tmp_path: Path):
    nested_rel = "/".join(["d" * 60 for _ in range(5)]) + "/document_title.txt"
    assert len(nested_rel.encode("utf-8")) > 255
    nested_file = tmp_path / nested_rel
    nested_file.parent.mkdir(parents=True, exist_ok=True)
    nested_file.write_text("deep content")

    archive_name = archive_file(tmp_path, nested_rel)
    assert archive_name is not None

    archives = list_archive(tmp_path)
    names = [a["name"] for a in archives]
    assert archive_name in names

    nested_file.unlink()
    restore_file(tmp_path, archive_name, nested_rel)
    assert nested_file.read_text() == "deep content"

    # Single component near 230 bytes also succeeds
    long_leaf = "x" * 226 + ".txt"
    long_file = tmp_path / long_leaf
    long_file.write_text("long leaf content")
    long_archive_name = archive_file(tmp_path, long_leaf)
    assert long_archive_name is not None
    long_file.unlink()
    restore_file(tmp_path, long_archive_name, long_leaf)
    assert long_file.read_text() == "long leaf content"


def test_archive_no_collision_between_double_underscore_and_subdir(tmp_path: Path, monkeypatch):
    monkeypatch.setattr("client.archive.time.time", lambda: 1700000000)
    root_file = tmp_path / "a__b.txt"
    root_file.write_text("root version")
    sub_file = tmp_path / "a" / "b.txt"
    sub_file.parent.mkdir(parents=True, exist_ok=True)
    sub_file.write_text("sub version")

    name_root = archive_file(tmp_path, "a__b.txt")
    name_sub = archive_file(tmp_path, "a/b.txt")

    assert name_root != name_sub
    assert not name_sub.endswith("-1")
    restore_file(tmp_path, name_root, "restored_root.txt")
    restore_file(tmp_path, name_sub, "restored_sub.txt")
    assert (tmp_path / "restored_root.txt").read_text() == "root version"
    assert (tmp_path / "restored_sub.txt").read_text() == "sub version"


# --- Plan 0001 step 6: restore_file hardening and sanitized CLI output ----------------------------

def _archived(tmp_path: Path, name="doc.txt", content="archived"):
    (tmp_path / name).write_text(content)
    archive_name = archive_file(tmp_path, name)
    (tmp_path / name).unlink()
    return archive_name


@pytest.mark.parametrize("target", ["/doc.txt", "\\doc.txt", "//doc.txt"])
def test_restore_file_rejects_leading_separator(tmp_path: Path, target):
    archive_name = _archived(tmp_path)
    with pytest.raises(UnsafePathError):
        restore_file(tmp_path, archive_name, target)
    assert not (tmp_path / "doc.txt").exists()


def test_restore_file_refuses_symlinked_target(tmp_path: Path):
    archive_name = _archived(tmp_path)
    outside = tmp_path.parent / f"{tmp_path.name}-outside.txt"
    outside.write_text("do not touch")
    (tmp_path / "doc.txt").symlink_to(outside)
    with pytest.raises(UnsafePathError):
        restore_file(tmp_path, archive_name, "doc.txt")
    assert outside.read_text() == "do not touch"
    assert (tmp_path / "doc.txt").is_symlink()


def test_restore_file_refuses_symlinked_archive_entry(tmp_path: Path):
    secret = tmp_path.parent / f"{tmp_path.name}-secret.txt"
    secret.write_text("secret")
    archive_dir = tmp_path / ".syncme" / "archive"
    archive_dir.mkdir(parents=True)
    (archive_dir / "evil_1").symlink_to(secret)
    with pytest.raises(UnsafePathError):
        restore_file(tmp_path, "evil_1", "leak.txt")
    assert not (tmp_path / "leak.txt").exists()


def test_restore_file_refuses_directory_archive_entry(tmp_path: Path):
    (tmp_path / ".syncme" / "archive" / "adir_1").mkdir(parents=True)
    with pytest.raises(FileNotFoundError):
        restore_file(tmp_path, "adir_1", "x.txt")
    assert not (tmp_path / "x.txt").exists()


def test_restore_file_replaces_atomically_and_leaves_no_temp(tmp_path: Path):
    archive_name = _archived(tmp_path, content="old version")
    (tmp_path / "doc.txt").write_text("current")
    restore_file(tmp_path, archive_name, "doc.txt")
    assert (tmp_path / "doc.txt").read_text() == "old version"
    assert not [p for p in tmp_path.iterdir() if p.name.startswith(".syncme-tmp-")]


def test_archive_list_and_restore_cli_sanitize_terminal_output(tmp_path: Path):
    from unittest.mock import patch, MagicMock
    from click.testing import CliRunner
    from client.cli import cli

    evil = "x\x1b[31mred\u202e.txt_1"
    archive_dir = tmp_path / ".syncme" / "archive"
    archive_dir.mkdir(parents=True)
    (archive_dir / evil).write_text("archived")  # e.g. left by an older client version
    d_conf = MagicMock()
    d_conf.local_path = tmp_path
    d_conf.name = "default"
    with patch("client.cli._get_engines", return_value=[(d_conf, MagicMock())]):
        listed = CliRunner().invoke(cli, ["archive", "list"])
        restored = CliRunner().invoke(cli, ["archive", "restore", evil, "ok.txt"])
    assert listed.exit_code == 0, listed.output
    for out in (listed.output, restored.output):
        assert "\x1b" not in out and "\u202e" not in out
