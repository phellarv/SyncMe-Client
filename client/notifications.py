import asyncio
import inspect
import shutil
import unicodedata
from html import escape
from pathlib import Path
from typing import Any, Callable, Optional

from client.pathsafe import UnsafePathError


# Control, format (bidi overrides, zero-width characters), line and paragraph separator characters.
_REPLACED_CATEGORIES = frozenset({"Cc", "Cf", "Zl", "Zp"})
NOTIFY_TIMEOUT_SECONDS = 30.0


async def _kill_and_wait(proc: Any) -> None:
    if not proc:
        return
    try:
        proc.kill()
    except ProcessLookupError:
        pass
    except Exception:
        pass
    wait = getattr(proc, "wait", None)
    if callable(wait):
        try:
            res = wait()
            if asyncio.iscoroutine(res):
                await res
        except Exception:
            pass


def _safe(text: str, limit: int = 120) -> str:
    """Notification text comes from the server (paths) and may hold markup or control characters.

    Each run of control, format and separator characters (newlines, ESC and OSC sequences, bidi
    overrides, zero-width characters) becomes one space, then the text is truncated, then the
    markup characters are escaped.
    """
    chars = []
    in_run = False
    for ch in text:
        if unicodedata.category(ch) in _REPLACED_CATEGORIES:
            if not in_run:
                chars.append(" ")
            in_run = True
        else:
            chars.append(ch)
            in_run = False
    text = "".join(chars)
    text = text if len(text) <= limit else text[:limit] + "…"
    return escape(text, quote=False)


async def _run_command(
    cmd: list[str],
    runner: Optional[Callable[..., Any]],
    capture_stdout: bool = False,
    timeout: Optional[float] = None,
) -> tuple[int, str]:
    proc = None
    stdout_data = ""
    returncode = 0
    try:
        if runner:
            res = runner(cmd) if inspect.isfunction(runner) or callable(runner) else runner(*cmd)
            if asyncio.iscoroutine(res):
                res = await (asyncio.wait_for(res, timeout=timeout) if timeout is not None else res)
            if hasattr(res, "communicate") or hasattr(res, "kill") or hasattr(res, "wait"):
                proc = res
            if capture_stdout and hasattr(res, "communicate"):
                comm = res.communicate()
                stdout_bytes, _ = await (asyncio.wait_for(comm, timeout=timeout) if timeout is not None else comm)
                stdout_data = stdout_bytes.decode() if isinstance(stdout_bytes, bytes) else str(stdout_bytes)
            elif hasattr(res, "wait"):
                wait_coro = res.wait()
                returncode = await (asyncio.wait_for(wait_coro, timeout=timeout) if timeout is not None else wait_coro)
            elif hasattr(res, "stdout") or hasattr(res, "returncode"):
                stdout_data = getattr(res, "stdout", "")
                returncode = getattr(res, "returncode", 0)
            elif isinstance(res, (tuple, list)):
                if len(res) >= 1:
                    returncode = res[0]
                if len(res) >= 2:
                    stdout_data = res[1]
            elif isinstance(res, str):
                stdout_data = res
        else:
            if not cmd or not shutil.which(cmd[0]):
                return 1, ""
            if capture_stdout:
                proc = await asyncio.create_subprocess_exec(
                    *cmd,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                comm = proc.communicate()
                stdout_bytes, _ = await (asyncio.wait_for(comm, timeout=timeout) if timeout is not None else comm)
                stdout_data = stdout_bytes.decode()
                returncode = proc.returncode or 0
            else:
                proc = await asyncio.create_subprocess_exec(*cmd)
                wait_coro = proc.wait()
                returncode = await (asyncio.wait_for(wait_coro, timeout=timeout) if timeout is not None else wait_coro)
    except asyncio.TimeoutError:
        await _kill_and_wait(proc)
        return 1, ""
    except asyncio.CancelledError:
        await _kill_and_wait(proc)
        raise
    except OSError:
        return 1, ""
    return returncode, str(stdout_data)


async def _invoke_on_resolve(
    on_resolve: Optional[Callable[[str, str], Any]],
    rel_path: str,
    action: str,
) -> None:
    if not on_resolve:
        return
    if inspect.iscoroutinefunction(on_resolve):
        await on_resolve(rel_path, action)
    else:
        cb_res = on_resolve(rel_path, action)
        if asyncio.iscoroutine(cb_res):
            await cb_res


async def handle_conflict_notification(
    workspace: str,
    rel_path: str,
    server_file: Path,
    conflict_file: Path,
    on_resolve: Optional[Callable[[str, str], Any]] = None,
    runner: Optional[Callable[..., Any]] = None,
    timeout: Optional[float] = NOTIFY_TIMEOUT_SECONDS,
) -> None:
    """
    Triggers an interactive desktop notification via notify-send for a detected file conflict.
    Allows user to choose between launching Meld, keeping the local conflict version, or keeping the server version.
    """
    if runner is None and not shutil.which("notify-send"):
        return

    cmd = [
        "notify-send",
        "-u", "critical",
        "-a", "SyncMe",
        "-i", "dialog-warning",
        f"SyncMe Conflict: {_safe(server_file.name)}",
        f"Conflict in workspace '{_safe(workspace)}': {_safe(rel_path)}\nServer and local copies have diverged.",
        "-A", "meld=🔍 Resolve with Meld",
        "-A", "local=💾 Keep my local version",
        "-A", "server=☁️ Keep server version",
    ]

    try:
        _, stdout_data = await _run_command(cmd, runner, capture_stdout=True, timeout=timeout)
        action = stdout_data.strip()

        if action == "meld":
            from client.base_engine import get_file_sha256
            try:
                before_hash = await asyncio.to_thread(get_file_sha256, server_file)
            except OSError:
                before_hash = None
            meld_cmd = ["meld", "--", str(server_file), str(conflict_file)]
            returncode, _ = await _run_command(meld_cmd, runner, capture_stdout=False)
            if returncode == 0:
                try:
                    after_hash = await asyncio.to_thread(get_file_sha256, server_file)
                except OSError:
                    return
                if after_hash == before_hash:
                    return
                await _invoke_on_resolve(on_resolve, rel_path, "meld")
                await asyncio.to_thread(conflict_file.unlink, missing_ok=True)

        elif action == "local":
            await _invoke_on_resolve(on_resolve, rel_path, "local")
            # With on_resolve, the engine callback already copied the file under its lock;
            # a second, unlocked copy here could overwrite a newer download.
            if on_resolve is None and conflict_file.exists():
                if server_file.is_symlink():
                    raise UnsafePathError(f"refusing to overwrite symlink: {server_file}")
                await asyncio.to_thread(shutil.copy2, conflict_file, server_file)
            await asyncio.to_thread(conflict_file.unlink, missing_ok=True)

        elif action == "server":
            await _invoke_on_resolve(on_resolve, rel_path, "server")
            await asyncio.to_thread(conflict_file.unlink, missing_ok=True)

    except asyncio.CancelledError:
        raise
    except Exception as e:
        print(f"[Notifications] Conflict notification error on {rel_path}: {e}", flush=True)
