import hashlib

import pytest

from client.pathsafe import UnsafePathError, atomic_copy_file, safe_join, sha256_matches


def test_safe_join_ok(tmp_path):
    assert safe_join(tmp_path, "a/b.txt") == tmp_path / "a" / "b.txt"


@pytest.mark.parametrize(
    "rel",
    ["", "/etc/passwd", "..", "../x", "a/../b", "a\\b", "a\x00b", "a//b", "a/./b", "./a", "a/"],
)
def test_safe_join_rejects(tmp_path, rel):
    with pytest.raises(UnsafePathError):
        safe_join(tmp_path, rel)


@pytest.mark.parametrize("rel", [42, b"a/b", b"", None, 1.5, ["a", "b"]])
def test_safe_join_rejects_non_str(tmp_path, rel):
    with pytest.raises(UnsafePathError):
        safe_join(tmp_path, rel)


def test_safe_join_rejects_symlinked_parent(tmp_path):
    root = tmp_path / "sync"
    outside = tmp_path / "outside"
    root.mkdir()
    outside.mkdir()
    (root / "link").symlink_to(outside)
    with pytest.raises(UnsafePathError):
        safe_join(root, "link/pwn.txt")


def test_safe_join_allows_symlink_inside_root(tmp_path):
    root = tmp_path / "sync"
    (root / "real").mkdir(parents=True)
    (root / "alias").symlink_to(root / "real")
    assert safe_join(root, "alias/x.txt") == root / "alias" / "x.txt"


def test_sha256_matches():
    data = b"hello"
    assert sha256_matches(data, hashlib.sha256(data).hexdigest())
    assert not sha256_matches(data, "0" * 64)
    assert not sha256_matches(data, None)
    assert not sha256_matches(data, "")


def test_atomic_copy_file_replaces_content_and_mode(tmp_path):
    src = tmp_path / "src.txt"
    dest = tmp_path / "dest.txt"
    src.write_bytes(b"new")
    src.chmod(0o640)
    dest.write_bytes(b"old")
    atomic_copy_file(src, dest)
    assert dest.read_bytes() == b"new"
    assert dest.stat().st_mode & 0o777 == 0o640
    assert sorted(p.name for p in tmp_path.iterdir()) == ["dest.txt", "src.txt"]


def test_atomic_copy_file_refuses_symlink_dest(tmp_path):
    src = tmp_path / "src.txt"
    src.write_bytes(b"new")
    outside = tmp_path / "outside.txt"
    outside.write_bytes(b"keep")
    dest = tmp_path / "dest.txt"
    dest.symlink_to(outside)
    with pytest.raises(UnsafePathError):
        atomic_copy_file(src, dest)
    assert outside.read_bytes() == b"keep"
    assert dest.is_symlink()


def test_atomic_copy_file_leaves_no_temp_on_failure(tmp_path):
    dest = tmp_path / "dest.txt"
    dest.write_bytes(b"old")
    with pytest.raises(OSError):
        atomic_copy_file(tmp_path / "missing.txt", dest)
    assert dest.read_bytes() == b"old"
    assert [p.name for p in tmp_path.iterdir()] == ["dest.txt"]


@pytest.mark.parametrize("rel", ["a\x1b[31m.txt", "a\x7fb", "a\x85b", "a\u202eb.txt", "a\u200bb", "dir\u2066/x", "a\nb", "a\tb"])
def test_safe_join_rejects_control_and_format_characters(tmp_path, rel):
    with pytest.raises(UnsafePathError):
        safe_join(tmp_path, rel)


def test_safe_join_still_accepts_unicode_text(tmp_path):
    assert safe_join(tmp_path, "café/naïve résumé.txt") == tmp_path / "café" / "naïve résumé.txt"
