from pathlib import Path
from client.db import LocalDB

def test_db_operations(tmp_path: Path):
    db = LocalDB(tmp_path / ".syncme" / "local_state.db")
    
    # Test last server revision
    assert db.get_last_server_revision() == 0
    db.set_last_server_revision(5)
    assert db.get_last_server_revision() == 5
    
    # Test file operations
    db.upsert_file("test.txt", "hash123", 100, 1234.0, 1, False)
    
    f = db.get_file("test.txt")
    assert f is not None
    assert f['path'] == "test.txt"
    assert f['sha256'] == "hash123"
    assert f['size'] == 100
    assert f['server_revision'] == 1
    
    files = db.get_all_files()
    assert len(files) == 1
    
    db.delete_file("test.txt")
    assert db.get_file("test.txt") is None
    
    db.close()


def test_localdb_context_manager(tmp_path: Path):
    db_path = tmp_path / "test_cm.db"
    with LocalDB(db_path) as db:
        assert not db.is_initialized()
        db.set_initialized(True)
        assert db.is_initialized()
        assert db.get_last_server_revision() == 0
    # After exiting, connection should be closed
    import sqlite3
    import pytest
    with pytest.raises(sqlite3.ProgrammingError):
        db.conn.execute("SELECT 1")


def test_record_conflict_archives_under_workspace_root_outside_tx(tmp_path: Path, monkeypatch):
    import client.archive as archive_mod
    from client.archive import list_archive

    sync_dir = tmp_path / "Notes"
    sub_dir = sync_dir / "work"
    sub_dir.mkdir(parents=True)
    db = LocalDB(sync_dir / ".syncme" / "local_state.db")

    server_f = sub_dir / "todo.txt"
    server_f.write_text("server")
    c1 = sub_dir / "todo.conflict.1000.txt"
    c1.write_text("first local conflict")
    c2 = sub_dir / "todo.conflict.2000.txt"
    c2.write_text("second local conflict")

    real_archive = archive_mod.archive_file
    tx_state_during_archive = []

    def spy_archive(base_dir, rel_path):
        tx_state_during_archive.append(db.conn.in_transaction)
        return real_archive(base_dir, rel_path)

    monkeypatch.setattr(archive_mod, "archive_file", spy_archive)

    cid1 = db.record_conflict("Notes", "work/todo.txt", str(server_f), str(c1), archive_root=sync_dir)
    cid2 = db.record_conflict("Notes", "work/todo.txt", str(server_f), str(c2), archive_root=sync_dir)
    assert cid1 == cid2

    # 1. Archiving must not happen inside an open SQLite transaction
    assert tx_state_during_archive == [False]
    # 2. Must NOT create a stray .syncme directory inside the subdirectory
    assert not (sub_dir / ".syncme").exists()
    # 3. Archived copy must be under workspace archive root and discoverable by list_archive()
    archives = list_archive(sync_dir)
    assert len(archives) == 1
    assert archives[0]["name"].startswith("work/todo.conflict.1000.txt_")
    # 4. Old conflict file must be removed (not orphaned)
    assert not c1.exists()
    assert c2.exists()
    db.close()
