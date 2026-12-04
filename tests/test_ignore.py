from pathlib import Path
from client.ignore import is_ignored, IgnoreParser

def test_ignore_defaults(tmp_path: Path):
    assert is_ignored(tmp_path, ".smignore") is True
    assert is_ignored(tmp_path, ".syncme/local_state.db") is True
    assert is_ignored(tmp_path, ".git/config") is True
    assert is_ignored(tmp_path, "file.conflict.123.txt") is True
    assert is_ignored(tmp_path, "normal_file.txt") is False

def test_ignore_custom(tmp_path: Path):
    ignore_file = tmp_path / ".smignore"
    ignore_file.write_text("*.log\n// comment\n# another comment\n(?i)test.TXT\n!important.log\n")
    
    assert is_ignored(tmp_path, "app.log") is True
    assert is_ignored(tmp_path, "important.log") is False
    assert is_ignored(tmp_path, "test.TXT") is True

def test_ignore_advanced(tmp_path: Path):
    ignore_file = tmp_path / ".smignore"
    ignore_file.write_text(
        "plugins/cache/\n"
        "foo/bar # comment\n"
        "(?d)(?i)somedir/\n"
        "(?i)plugins/cache/\n"
    )
    
    assert is_ignored(tmp_path, "plugins/cache/file.txt") is True
    assert is_ignored(tmp_path, "plugins/cache/sub/nested.txt") is True
    assert is_ignored(tmp_path, "sub/plugins/cache/file.txt") is True
    assert is_ignored(tmp_path, "plugins/cache/") is True
    assert is_ignored(tmp_path, "plugins/cache") is False
    
    assert is_ignored(tmp_path, "foo/bar") is True
    assert is_ignored(tmp_path, "foo/bar/baz") is True
    
    assert is_ignored(tmp_path, "somedir/file.txt") is True
    assert is_ignored(tmp_path, "Somedir/file.txt") is True
    
    assert is_ignored(tmp_path, "Plugins/Cache/file.txt") is True

def test_ignore_extra_patterns(tmp_path: Path):
    assert is_ignored(tmp_path, "fil1", extra_patterns=["fil1", "fil2"]) is True
    assert is_ignored(tmp_path, "fil2", extra_patterns=["fil1", "fil2"]) is True
    assert is_ignored(tmp_path, "fil3", extra_patterns=["fil1", "fil2"]) is False
    assert is_ignored(tmp_path, "sub/fil1", extra_patterns=["fil1", "fil2"]) is True
    # Filenames containing # or starting with # are not treated as comments in extra_patterns
    assert is_ignored(tmp_path, "rapport #1.txt", extra_patterns=["rapport #1.txt"]) is True
    assert is_ignored(tmp_path, "#notes", extra_patterns=["#notes"]) is True
    # Default ignores remain ignored regardless
    assert is_ignored(tmp_path, ".git/config", extra_patterns=["fil1"]) is True
    assert is_ignored(tmp_path, ".syncme/local_state.db", extra_patterns=["fil1"]) is True


def test_smignore_invalid_utf8_fails_closed(tmp_path: Path):
    import os
    import pytest

    # 1. Corrupt .smignore on initial load raises instead of silently dropping rules
    bad_dir = tmp_path / "bad_initial"
    bad_dir.mkdir()
    (bad_dir / ".smignore").write_bytes(b"\xff\xfe\x00invalid utf-8")
    with pytest.raises((UnicodeDecodeError, OSError)):
        is_ignored(bad_dir, "secret.db")

    # 2. Valid .smignore later corrupted preserves the last valid rules (fails closed)
    good_dir = tmp_path / "good_then_bad"
    good_dir.mkdir()
    sm = good_dir / ".smignore"
    sm.write_text("*.secret\n")
    assert is_ignored(good_dir, "creds.secret") is True

    sm.write_bytes(b"\xff\xfe\x00corrupted")
    st = sm.stat()
    os.utime(sm, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000_000))
    assert is_ignored(good_dir, "creds.secret") is True


def test_smignore_negation_in_subdirectories(tmp_path: Path):
    (tmp_path / ".smignore").write_text("*.log\n!important.log\n!nested/keep.log\n")
    assert is_ignored(tmp_path, "app.log") is True
    assert is_ignored(tmp_path, "sub/app.log") is True
    assert is_ignored(tmp_path, "important.log") is False
    assert is_ignored(tmp_path, "sub/important.log") is False
    assert is_ignored(tmp_path, "nested/keep.log") is False
    assert is_ignored(tmp_path, "a/nested/keep.log") is False
    assert is_ignored(tmp_path, "sub/!important.txt") is False


def test_smignore_dir_only_pattern_does_not_match_regular_file(tmp_path: Path):
    (tmp_path / ".smignore").write_text("build/\n")
    (tmp_path / "build").write_text("a regular file named build")

    assert is_ignored(tmp_path, "build") is False
    assert is_ignored(tmp_path, "build/") is True
    assert is_ignored(tmp_path, "build/output.o") is True
