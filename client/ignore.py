import re
import os
import threading
from pathlib import Path
from typing import Sequence
from pathspec import PathSpec


DEFAULT_IGNORES = [
    ".smignore",
    ".syncme/",
    ".git/",
    "*.conflict.*",
    ".syncme-tmp-*",
    ".syncme-upload-*"
]
DEFAULT_SPEC = PathSpec.from_lines("gitignore", DEFAULT_IGNORES)

class IgnoreParser:
    def __init__(self, sync_dir: Path, extra_patterns: Sequence[str] = ()):
        self.sync_dir = sync_dir
        self.extra_patterns = tuple(extra_patterns or ())
        self.patterns = []
        self.spec = None
        self.case_spec = None
        self.load()

    def _process_line(self, line: str, standard_lines: list, case_lines: list, strip_comments: bool = True):
        line = line.strip()
        if not line:
            return
        if strip_comments:
            if line.startswith("//") or line.startswith("#"):
                return
            clean_line = re.split(r"(?<!\\)\s+(?:#|//)", line, maxsplit=1)[0].strip()
            if not clean_line:
                return
        else:
            clean_line = line

        case_insensitive = False
        while True:
            if clean_line.startswith("(?d)"):
                clean_line = clean_line[4:]
            elif clean_line.startswith("(?i)"):
                clean_line = clean_line[4:]
                case_insensitive = True
            else:
                break
                
        if clean_line:
            if case_insensitive:
                clean_line = clean_line.lower()
            negated = clean_line.startswith("!")
            pattern = clean_line[1:] if negated else clean_line
            if not pattern:
                return
            prefix = "!" if negated else ""
            lines_list = case_lines if case_insensitive else standard_lines
            if not pattern.startswith("/") and not pattern.startswith("**/"):
                lines_list.append(f"{prefix}{pattern}")
                lines_list.append(f"{prefix}**/{pattern.lstrip('/')}")
            else:
                lines_list.append(f"{prefix}{pattern}")

    def load(self):
        standard_lines = list(DEFAULT_IGNORES)
        case_lines = []
        ignore_file = self.sync_dir / ".smignore"
        if ignore_file.is_file():
            with open(ignore_file, "r", encoding="utf-8") as f:
                for line in f:
                    self._process_line(line, standard_lines, case_lines, strip_comments=True)
        
        for pat in self.extra_patterns:
            self._process_line(pat, standard_lines, case_lines, strip_comments=False)

        self.spec = PathSpec.from_lines("gitignore", standard_lines)
        if case_lines:
            self.case_spec = PathSpec.from_lines("gitignore", case_lines)

    def is_ignored(self, rel_path: str, is_dir: bool = False) -> bool:
        # Normalize path to use forward slashes
        rel_path = rel_path.replace(os.sep, "/")
        if rel_path.endswith("/"):
            is_dir = True
            rel_path = rel_path.rstrip("/")

        check_paths = (rel_path, rel_path + "/") if is_dir else (rel_path,)

        if any(DEFAULT_SPEC.match_file(p) for p in check_paths):
            return True

        if not self.spec:
            return False
        
        if any(self.spec.match_file(p) for p in check_paths):
            return True
            
        if self.case_spec:
            lower_rel = rel_path.lower()
            lower_paths = (lower_rel, lower_rel + "/") if is_dir else (lower_rel,)
            if any(self.case_spec.match_file(p) for p in lower_paths):
                return True
                
        return False

# One parser per (sync directory, extra_patterns), rebuilt only when .smignore changes. Compiling the patterns on every
# call made a reconcile pass of a few thousand files cost seconds of CPU.
_parsers: dict[tuple[str, tuple], tuple[tuple | None, IgnoreParser]] = {}
_parsers_lock = threading.Lock()

def _smignore_signature(sync_dir: Path) -> tuple | None:
    try:
        st = (sync_dir / ".smignore").stat()
    except OSError:
        return None
    return (st.st_mtime_ns, st.st_size, st.st_ino)

def is_ignored(sync_dir: Path, rel_path: str, extra_patterns: Sequence[str] = (), is_dir: bool = False) -> bool:
    # The signature is read before the parser is built: a change in between only costs one extra rebuild.
    signature = _smignore_signature(sync_dir)
    cache_key = (str(sync_dir), tuple(extra_patterns or ()))
    with _parsers_lock:
        cached = _parsers.get(cache_key)
        if cached is None or cached[0] != signature:
            try:
                parser = IgnoreParser(sync_dir, extra_patterns=extra_patterns)
            except (OSError, UnicodeDecodeError) as e:
                if cached is not None:
                    print(f"[{sync_dir.name}] Warning: failed to reload .smignore ({e}), keeping previous rules", flush=True)
                    parser = cached[1]
                    _parsers[cache_key] = (signature, parser)
                else:
                    raise
            else:
                _parsers[cache_key] = (signature, parser)
        else:
            parser = cached[1]
    return parser.is_ignored(rel_path, is_dir=is_dir)
