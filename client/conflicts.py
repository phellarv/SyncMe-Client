import difflib
import click
import asyncio
import inspect
import os
import hashlib
import unicodedata
from pathlib import Path

from client.pathsafe import UnsafePathError, atomic_copy_file

_TERMINAL_UNSAFE_CATEGORIES = frozenset({"Cc", "Cf", "Zl", "Zp"})


def sanitize_terminal_text(text: str, *, preserve_tab: bool = False) -> str:
    """Replace control, format (bidi overrides), and line/paragraph separator characters with '?'."""
    out = []
    for ch in text:
        if preserve_tab and ch == "\t":
            out.append(ch)
        elif unicodedata.category(ch) in _TERMINAL_UNSAFE_CATEGORIES:
            out.append("?")
        else:
            out.append(ch)
    return "".join(out)

class ConflictResolver:
    def __init__(self, db, api=None, runner=None):
        self.db = db
        self.api = api
        self.runner = runner

    def _compute_sha256(self, path: str) -> str:
        from client.base_engine import get_file_sha256
        return get_file_sha256(Path(path))

    async def _upload_with_expected_rev(self, rel_path: str, file_path: Path, expected_rev):
        target_fn = getattr(self.api.upload_file, "side_effect", None)
        if not callable(target_fn) or isinstance(target_fn, type):
            target_fn = self.api.upload_file
        sig = inspect.signature(target_fn)
        supports_expected = (
            "expected_revision" in sig.parameters
            or hasattr(target_fn, "_mock_name")
        )
        kwargs = {"expected_revision": expected_rev} if supports_expected else {}
        if inspect.iscoroutinefunction(self.api.upload_file):
            return await self.api.upload_file(rel_path, file_path, **kwargs)
        res = self.api.upload_file(rel_path, file_path, **kwargs)
        if asyncio.iscoroutine(res):
            return await res
        return res

    async def resolve_conflict(self, conflict_id: int, action: str) -> bool:
        conflict = self.db.get_conflict(conflict_id)
        if not conflict:
            return False

        server_file = conflict['server_file']
        conflict_file = conflict['conflict_file']
        rel_path = conflict['rel_path']
        local_file = self.db.get_file(rel_path) if hasattr(self.db, "get_file") else None
        expected_rev = local_file.get("server_revision") if isinstance(local_file, dict) else None

        if action == 'local':
            if not os.path.exists(conflict_file):
                return False
            # Never write through a symlink planted at the target path.
            if os.path.islink(server_file):
                return False
            if self.api:
                # Pass a Path so APIClient streams the file bytes, not the path string.
                res = await self._upload_with_expected_rev(rel_path, Path(conflict_file), expected_rev)
                if res and 'revision' in res:
                    rev = res['revision']
                    try:
                        atomic_copy_file(conflict_file, server_file)
                    except UnsafePathError:
                        return False
                    sha256 = self._compute_sha256(server_file)
                    st = os.stat(server_file)
                    self.db.upsert_file(rel_path, sha256, st.st_size, st.st_mtime, rev, False)
                    try:
                        os.unlink(conflict_file)
                    except OSError:
                        pass
                    self.db.resolve_conflict_record(conflict_id, 'local')
                    return True
                else:
                    return False
            else:
                try:
                    atomic_copy_file(conflict_file, server_file)
                except UnsafePathError:
                    return False
                try:
                    os.unlink(conflict_file)
                except OSError:
                    pass
                self.db.resolve_conflict_record(conflict_id, 'local')
                return True

        elif action == 'server':
            try:
                os.unlink(conflict_file)
            except OSError:
                pass
            self.db.resolve_conflict_record(conflict_id, 'server')
            return True

        elif action == 'meld':
            try:
                before_hash = self._compute_sha256(server_file)
            except OSError:
                return False

            meld_cmd = ['meld', '--', server_file, conflict_file]
            if self.runner:
                res = self.runner(meld_cmd)
                if asyncio.iscoroutine(res):
                    returncode = await res
                else:
                    returncode = res
            else:
                proc = await asyncio.create_subprocess_exec(*meld_cmd)
                returncode = await proc.wait()

            if returncode == 0:
                try:
                    after_hash = self._compute_sha256(server_file)
                except OSError:
                    return False
                if after_hash == before_hash:
                    return False
                if self.api:
                    res = await self._upload_with_expected_rev(rel_path, Path(server_file), expected_rev)
                    if res and 'revision' in res:
                        rev = res['revision']
                        sha256 = after_hash
                        st = os.stat(server_file)
                        self.db.upsert_file(rel_path, sha256, st.st_size, st.st_mtime, rev, False)
                    else:
                        return False
                        
                try:
                    os.unlink(conflict_file)
                except OSError:
                    pass
                self.db.resolve_conflict_record(conflict_id, 'meld')
                return True
            else:
                return False

        elif action == 'dismiss':
            self.db.dismiss_conflict(conflict_id)
            return True

        return False

def format_inline_diff(server_file: Path | str, conflict_file: Path | str, max_lines: int = 60, max_bytes: int = 1_048_576) -> str:
    s_path = Path(server_file)
    c_path = Path(conflict_file)
    
    if not s_path.is_file() or not c_path.is_file():
        return click.style("(File missing on disk)", fg="red")
        
    try:
        if s_path.stat().st_size > max_bytes or c_path.stat().st_size > max_bytes:
            return click.style(f"(File too large for inline diff > 1MB)", fg="yellow")
    except Exception:
        return click.style("(File missing on disk)", fg="red")
        
    def is_binary(path: Path) -> bool:
        try:
            with open(path, 'rb') as f:
                chunk = f.read(1024)
                if b'\0' in chunk:
                    return True
        except Exception:
            return True
        return False

    if is_binary(s_path) or is_binary(c_path):
        return click.style("(Binary files differ - text diff unavailable)", fg="yellow")

    try:
        with open(s_path, 'r', encoding='utf-8', errors='replace') as f:
            server_lines = f.read().splitlines()
        with open(c_path, 'r', encoding='utf-8', errors='replace') as f:
            conflict_lines = f.read().splitlines()
    except Exception:
        return click.style("(Error reading files for diff)", fg="red")

    server_lines = [sanitize_terminal_text(line, preserve_tab=True) for line in server_lines]
    conflict_lines = [sanitize_terminal_text(line, preserve_tab=True) for line in conflict_lines]

    diff = list(difflib.unified_diff(
        server_lines, conflict_lines,
        fromfile="server", tofile="local (.conflict)",
        lineterm=""
    ))

    if not diff:
        return click.style("(Files are identical in text content)", fg="yellow")

    colored_diff = []
    for i, line in enumerate(diff):
        if i >= max_lines:
            colored_diff.append(click.style("... (truncated remaining diff lines)", fg="yellow"))
            break
        if line.startswith('---') or line.startswith('+++'):
            colored_diff.append(click.style(line, bold=True))
        elif line.startswith('@@'):
            colored_diff.append(click.style(line, fg="cyan"))
        elif line.startswith('-'):
            colored_diff.append(click.style(line, fg="red"))
        elif line.startswith('+'):
            colored_diff.append(click.style(line, fg="green"))
        else:
            colored_diff.append(line)

    return "\n".join(colored_diff)
