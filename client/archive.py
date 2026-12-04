import hashlib
import os
import shutil
import time
from pathlib import Path
from typing import List, Dict

MAX_ARCHIVE_COMPONENT_BYTES = 210


def _truncate_utf8(text: str, max_bytes: int) -> str:
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text
    return encoded[:max_bytes].decode("utf-8", errors="ignore")


def get_archive_dir(sync_dir: Path) -> Path:
    archive_dir = sync_dir / ".syncme" / "archive"
    archive_dir.mkdir(parents=True, exist_ok=True)
    return archive_dir

def archive_file(sync_dir: Path, rel_path: str):
    from client.pathsafe import safe_join

    full_path = safe_join(sync_dir, rel_path)
    if not full_path.exists() or not full_path.is_file():
        return None

    timestamp = str(int(time.time()))
    rel_posix = Path(rel_path.replace("\\", "/"))
    parent_rel = rel_posix.parent
    leaf_name = rel_posix.name
    if len(leaf_name.encode("utf-8")) > MAX_ARCHIVE_COMPONENT_BYTES:
        digest = hashlib.sha256(leaf_name.encode("utf-8")).hexdigest()[:8]
        safe_leaf = f"{_truncate_utf8(leaf_name, MAX_ARCHIVE_COMPONENT_BYTES - 9)}_{digest}"
    else:
        safe_leaf = leaf_name

    archive_dir = get_archive_dir(sync_dir)
    n = 0
    while True:
        cand = f"{safe_leaf}_{timestamp}" if n == 0 else f"{safe_leaf}_{timestamp}-{n}"
        archive_name = (parent_rel / cand).as_posix() if parent_rel != Path(".") else cand
        archive_path = safe_join(archive_dir, archive_name)
        if not archive_path.exists():
            break
        n += 1

    archive_path.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(full_path, archive_path)
    return archive_name

def list_archive(sync_dir: Path) -> List[Dict[str, str]]:
    archive_dir = sync_dir / ".syncme" / "archive"
    results = []
    if not archive_dir.exists():
        return results
        
    for item in sorted(archive_dir.rglob("*")):
        if item.is_file():
            results.append({
                "name": item.relative_to(archive_dir).as_posix(),
                "size": str(item.stat().st_size),
                "mtime": str(item.stat().st_mtime)
            })
    return results

def restore_file(sync_dir: Path, archive_name: str, target_rel_path: str):
    from client.pathsafe import safe_join
    archive_dir = get_archive_dir(sync_dir)
    archive_path = safe_join(archive_dir, archive_name)
    
    if not archive_path.exists():
        raise FileNotFoundError(f"Archive {archive_name} not found")
        
    clean_target = target_rel_path.lstrip("/\\")
    target_path = safe_join(sync_dir, clean_target)
    target_path.parent.mkdir(parents=True, exist_ok=True)
    
    shutil.copy2(archive_path, target_path)
