import hashlib
import os
import shutil
import tempfile
import unicodedata
from pathlib import Path


class UnsafePathError(ValueError):
    pass


def safe_join(root: Path, rel: str) -> Path:
    """Join a server-supplied relative path onto root, or raise UnsafePathError.

    Only canonical paths are accepted (no empty, "." or ".." parts, no leading
    or doubled "/", no control or format/bidi characters), and the real location
    of the parent directory must stay inside the real location of root, which
    also rejects symlinked parents.
    """
    if not isinstance(rel, str) or not rel or "\x00" in rel or "\\" in rel or rel.startswith("/"):
        raise UnsafePathError(f"unsafe path: {rel!r}")
    if any(unicodedata.category(ch) in ("Cc", "Cf") for ch in rel):
        raise UnsafePathError(f"unsafe path: {rel!r}")
    parts = rel.split("/")
    if any(p in ("", ".", "..") for p in parts):
        raise UnsafePathError(f"unsafe path: {rel!r}")
    full = Path(root).joinpath(*parts)
    real_root = Path(os.path.realpath(root))
    real_parent = Path(os.path.realpath(full.parent))
    if not real_parent.is_relative_to(real_root):
        raise UnsafePathError(f"path escapes sync root: {rel!r}")
    return full


def sha256_matches(content: bytes, expected: str | None) -> bool:
    if not expected or not isinstance(expected, str):
        return False
    return hashlib.sha256(content).hexdigest() == expected


def atomic_copy_file(src: Path, dest: Path) -> None:
    """Copy `src` over `dest` atomically, like shutil.copy2 but symlink-safe.

    Refuses to write when `dest` is a symlink (raises UnsafePathError), so a link
    planted at the target can never redirect the write outside the sync root.
    The data goes to a temp file in dest's directory, is fsynced, gets src's
    mode and timestamps, and then replaces dest with os.replace.
    """
    src = Path(src)
    dest = Path(dest)
    if dest.is_symlink():
        raise UnsafePathError(f"refusing to overwrite symlink: {dest}")
    fd, tmp_name = tempfile.mkstemp(dir=dest.parent, prefix=".syncme-tmp-")
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as out, open(src, "rb") as inp:
            shutil.copyfileobj(inp, out)
            out.flush()
            os.fsync(out.fileno())
        shutil.copystat(src, tmp)
        os.replace(tmp, dest)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
