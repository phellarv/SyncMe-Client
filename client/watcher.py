import time
import asyncio
import threading
import unicodedata
from pathlib import Path
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler
from typing import Callable, Optional, Set, Tuple, Sequence
import os

from client.ignore import is_ignored

class SyncEventHandler(FileSystemEventHandler):
    def __init__(
        self,
        sync_dir: Path,
        callback: Callable[[str, str], None],
        replace_symlinks: bool = False,
        exceptions: Sequence[str] = (),
        use_ignore: bool = True,
        watch_filenames: Optional[Sequence[str]] = None,
    ):
        self.sync_dir = sync_dir
        self.watch_dir = self.sync_dir.resolve()
        self.callback = callback
        self.replace_symlinks = replace_symlinks
        self.exceptions = tuple(exceptions or ())
        self.use_ignore = use_ignore
        # NFC, like the relative paths from _get_rel_path, so both sides compare equal.
        self.watch_filenames = (
            frozenset(unicodedata.normalize("NFC", n) for n in watch_filenames) if watch_filenames is not None else None
        )

    def _is_path_allowed(self, rel_path: str, is_dir: bool = False) -> bool:
        if not rel_path:
            return False
        if self.watch_filenames is not None:
            if is_dir:
                return False
            if Path(rel_path).name not in self.watch_filenames:
                return False
        if self.use_ignore and is_ignored(self.sync_dir, rel_path, self.exceptions, is_dir=is_dir):
            return False
        return True

    def _get_rel_path(self, path: str) -> str:
        """Path relative to the watched directory, NFC-normalized and "/"-separated ("" if outside)."""
        p = Path(path)
        try:
            rel = p.relative_to(self.watch_dir)
        except ValueError:
            try:
                rel = p.relative_to(self.sync_dir)
            except ValueError:
                return ""
        return unicodedata.normalize("NFC", str(rel).replace(os.sep, "/"))

    def _walk_dir_files(self, dir_path: Path):
        if not dir_path.is_dir():
            return
        for root, dirs, files in os.walk(dir_path):
            pruned = []
            for d in dirs:
                if d == ".syncme":
                    continue
                d_rel = self._get_rel_path(str(Path(root) / d))
                if d_rel and self._is_path_allowed(d_rel, is_dir=True):
                    pruned.append(d)
            dirs[:] = pruned
            for f in files:
                f_path = Path(root) / f
                if not self.replace_symlinks and os.path.islink(f_path):
                    continue
                f_rel = self._get_rel_path(str(f_path))
                if self._is_path_allowed(f_rel):
                    self.callback(f_rel.replace(os.sep, "/"), "modified")

    def _handle_event(self, event):
        event_type = event.event_type
        if event.is_directory:
            if event_type == "moved":
                src_rel = self._get_rel_path(event.src_path)
                dest_rel = self._get_rel_path(event.dest_path)
                if self._is_path_allowed(src_rel, is_dir=True):
                    self.callback(src_rel.replace(os.sep, "/"), "deleted")
                if self._is_path_allowed(dest_rel, is_dir=True):
                    self._walk_dir_files(Path(event.dest_path))
            elif event_type == "created":
                rel_path = self._get_rel_path(event.src_path)
                if self._is_path_allowed(rel_path, is_dir=True):
                    self._walk_dir_files(Path(event.src_path))
            elif event_type == "deleted":
                rel_path = self._get_rel_path(event.src_path)
                if self._is_path_allowed(rel_path, is_dir=True):
                    self.callback(rel_path.replace(os.sep, "/"), "deleted")
            return

        if event_type == "moved":
            if Path(event.src_path).name.startswith(".syncme-tmp-"):
                return
            src_rel = self._get_rel_path(event.src_path)
            dest_rel = self._get_rel_path(event.dest_path)

            src_valid = bool(self._is_path_allowed(src_rel) and (self.replace_symlinks or not os.path.islink(event.src_path)))
            dest_valid = bool(self._is_path_allowed(dest_rel) and (self.replace_symlinks or not os.path.islink(event.dest_path)))

            if src_valid and dest_valid:
                self.callback(src_rel, "deleted")
                self.callback(dest_rel, "modified")
            elif src_valid and not dest_valid:
                self.callback(src_rel, "deleted")
            elif not src_valid and dest_valid:
                self.callback(dest_rel, "modified")
            return

        if not self.replace_symlinks and os.path.islink(event.src_path):
            return
        rel_path = self._get_rel_path(event.src_path)
        if not self._is_path_allowed(rel_path):
            return

        if event_type in ("modified", "created"):
            self.callback(rel_path, "modified")
        elif event_type == "deleted":
            self.callback(rel_path, "deleted")

    def on_created(self, event):
        self._handle_event(event)
    def on_modified(self, event):
        self._handle_event(event)
    def on_deleted(self, event):
        self._handle_event(event)
    def on_moved(self, event):
        self._handle_event(event)

class Watcher:
    def __init__(
        self,
        sync_dir: Path,
        debounce_seconds: float = 1.0,
        replace_symlinks: bool = False,
        recursive: bool = True,
        exceptions: Sequence[str] = (),
        use_ignore: bool = True,
        watch_filenames: Optional[Sequence[str]] = None,
    ):
        self.sync_dir = sync_dir
        self.watch_dir = self.sync_dir.resolve()
        self.debounce_seconds = debounce_seconds
        self.replace_symlinks = replace_symlinks
        self.recursive = recursive
        self.exceptions = tuple(exceptions or ())
        self.use_ignore = use_ignore
        self.watch_filenames = frozenset(watch_filenames) if watch_filenames is not None else None
        self.observer = Observer()
        self.events: Set[Tuple[str, str]] = set()
        self._lock = threading.Lock()
        self._loop = None
        self._event_queue = asyncio.Queue()

    def _on_event(self, rel_path: str, event_type: str):
        print(f"[Watcher] Event detected: {event_type} on {rel_path}", flush=True)
        with self._lock:
            loop = self._loop
            if loop is None or loop.is_closed():
                self.events.add((rel_path, event_type))
                return
        try:
            loop.call_soon_threadsafe(self._event_queue.put_nowait, (rel_path, event_type))
        except RuntimeError:
            with self._lock:
                self.events.add((rel_path, event_type))

    def start(self, loop=None):
        if loop is not None:
            self._loop = loop
        else:
            try:
                self._loop = asyncio.get_running_loop()
            except RuntimeError:
                self._loop = None
        handler = SyncEventHandler(
            self.sync_dir,
            self._on_event,
            self.replace_symlinks,
            exceptions=self.exceptions,
            use_ignore=self.use_ignore,
            watch_filenames=self.watch_filenames,
        )
        self.observer.schedule(handler, str(self.watch_dir), recursive=self.recursive)
        self.observer.start()

    def stop(self):
        self.observer.stop()
        # Avoid blocking the event loop thread synchronously with an unbounded join:
        # self.observer.join(timeout=1.0)

    async def get_batches(self):
        with self._lock:
            if self._loop is None or self._loop.is_closed():
                try:
                    self._loop = asyncio.get_running_loop()
                except RuntimeError:
                    pass
            if self.events:
                for item in self.events:
                    self._event_queue.put_nowait(item)
                self.events.clear()
        while True:
            # Wait until at least one event arrives (zero idle CPU usage)
            first = await self._event_queue.get()
            batch = {first}
            start_time = time.monotonic()
            max_wait = max(self.debounce_seconds * 5, 2.0)
            while True:
                elapsed = time.monotonic() - start_time
                if elapsed >= max_wait:
                    break
                remaining = min(self.debounce_seconds, max_wait - elapsed)
                try:
                    item = await asyncio.wait_for(self._event_queue.get(), timeout=remaining)
                    batch.add(item)
                except asyncio.TimeoutError:
                    break
            yield batch

    async def get_events(self):
        async for batch in self.get_batches():
            for item in batch:
                yield item
