"""Package B1 regression tests. All archive data lives under tmp_path."""

import csv
import shutil
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event

import pytest
from fastapi.testclient import TestClient

from app import migrate
from app.archiver_core import (
    StagedBundle, _upsert_archive_set_row, clean_orphan_temp_dirs, reserve_bundle_dir, save_local_bundles,
)
from app.crypto import CryptoManager
from app.db import Database, SCHEMA_SQL
from app.providers.upload import owned_upload_dir
from app.server import create_app
from tests.test_db_migration import _make_settings
from tests.test_phase3_worker_ws import _FakeTgManager


def test_legacy_identity_preserves_related_rows_and_telegram_upsert(tmp_path):
    db = Database(tmp_path / "old.db")
    legacy = SCHEMA_SQL.replace(
        "    updated_at TEXT NOT NULL DEFAULT '',\n    created_at TEXT NOT NULL\n);",
        "    updated_at TEXT NOT NULL DEFAULT '',\n    created_at TEXT NOT NULL,\n"
        "    UNIQUE(source_site, source_channel_id, first_msg_id, last_msg_id, folder_name)\n);",
        1,
    )
    assert legacy != SCHEMA_SQL
    with db.connect() as conn:
        conn.executescript(legacy)
        conn.execute("INSERT INTO batches(batch_code,created_at) VALUES ('a','now'), ('b','now')")
        conn.execute("""
            INSERT INTO archive_sets(id,batch_id,source_site,folder_name,is_favorite,caption,created_at)
            VALUES (8,1,'mega','same',1,'original','now'),(45,1,'mega','deleted',0,'','now')
        """)
        conn.execute("DELETE FROM archive_sets WHERE id=45")
        conn.execute("INSERT INTO archive_set_thumbs(set_id,seq_index,relpath,created_at) VALUES(8,1,'x','now')")
    # A failed reference check must roll back the table swap and restore FK enforcement.
    with db.connect() as conn:
        conn.execute("PRAGMA foreign_keys=OFF")
        conn.execute("INSERT INTO archive_set_thumbs(set_id,seq_index,relpath,created_at) VALUES(99,1,'bad','now')")
        conn.commit()
        with pytest.raises(sqlite3.IntegrityError, match="thumbnail reference"):
            db._ensure_archive_identity(conn)
        assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1
        assert "UNIQUE(" in conn.execute("SELECT sql FROM sqlite_master WHERE name='archive_sets'").fetchone()[0]
        conn.execute("DELETE FROM archive_set_thumbs WHERE set_id=99")
    db.init_schema()
    db.init_schema()
    with db.connect() as conn:
        def store(site, batch):
            return _upsert_archive_set_row(
                conn, batch_id=batch,
                bundle=StagedBundle("same", tmp_path, site, caption="another"),
                local_path="", archive_files_raw="", now="now",
            )

        second = store("mega", 2)
        assert second > 45
        assert store("telegram", 1) == store("telegram", 1)
        assert [tuple(r) for r in conn.execute(
            "SELECT id,batch_id,is_favorite FROM archive_sets WHERE source_site='mega' ORDER BY id"
        )] == [(8, 1, 1), (second, 2, 0)]
        assert conn.execute("SELECT set_id FROM archive_set_thumbs").fetchone()[0] == 8
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []
        assert conn.execute("SELECT rowid FROM archive_sets_fts WHERE archive_sets_fts MATCH 'original'").fetchone()[0] == 8
        assert conn.execute("SELECT count(*) FROM archive_sets_fts WHERE archive_sets_fts MATCH 'another'").fetchone()[0] == 2


def test_local_collision_preserves_old_and_new_content(tmp_path):
    settings = _make_settings(tmp_path)
    db = Database(settings.db_path)
    db.init_schema()
    parent = tmp_path / "local_downloads" / "mega"
    old = reserve_bundle_dir(parent, "name")
    (old / "keep").write_text("original")
    bundles = []
    for n in range(2):
        src = reserve_bundle_dir(settings.staging_dir, "name")
        (src / "file.bin").write_text(str(n))
        bundles.append(StagedBundle("name", src, "mega", file_count=1))
    saved = save_local_bundles(settings=settings, db=db, bundles=bundles)
    assert (old / "keep").read_text() == "original"
    assert [(Path(item["local_path"]) / "file.bin").read_text() for item in saved] == ["0", "1"]
    with db.connect() as conn:
        assert conn.execute("SELECT count(DISTINCT local_path) FROM archive_sets").fetchone()[0] == 2
    with settings.index_csv_path.open(encoding="utf-8-sig") as stream:
        assert [row["folder_name"] for row in csv.DictReader(stream)] == ["name (2)", "name (3)"]


def test_file_drop_retries_after_staging_deleted(tmp_path, monkeypatch):
    settings = _make_settings(tmp_path)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    app = create_app(settings=settings, db=db, tg_manager=_FakeTgManager(settings.staging_dir), start_worker=False)
    worker = app.state.worker
    seen = []

    async def pack(**kwargs):
        stage = kwargs["bundles"][0].staging_path
        seen.append(((stage / "info (1).txt").read_bytes(), (stage / "info.txt").read_text()))
        shutil.rmtree(kwargs["staging_dir"])
        if len(seen) == 1:
            raise OSError("simulated transfer failure")
        return {"batch_num": 1, "volumes": [{"volume_name": "v", "web_link": "link"}]}

    monkeypatch.setattr("app.worker.pack_upload_and_record", pack)
    with TestClient(app) as client:
        uid = client.post("/api/uploads/init", json={"upload_mode": "telegram", "total_bytes": 4}).json()["upload_id"]
        url = f"/api/uploads/{uid}"
        assert client.put(url + "/chunk?relpath=info.txt", content=b"abc").is_success
        assert client.post(url + "/complete").status_code == 409
        assert client.put(url + "/chunk?relpath=info.txt&offset=4", content=b"d").status_code == 409
        assert client.put(url + "/chunk?relpath=info.txt&offset=3", content=b"d").is_success
        with monkeypatch.context() as patch:
            async def unavailable(**kwargs):
                raise ValueError("queue unavailable")

            patch.setattr(worker, "enqueue_job", unavailable)
            with pytest.raises(ValueError, match="queue unavailable"):
                client.post(url + "/complete")
        job = client.post(url + "/complete").json()["job"]
        jid = job["id"]
        inbox = Path(db.get_job(jid)["params"]["cleanup_parent_dir"])
        assert client.delete(url).json() == {"cancelled": False}
        assert client.post(url + "/complete").status_code == 404
        assert client.post(f"/api/jobs/{jid}/cancel").is_success
        clean_orphan_temp_dirs(settings, db)
        assert (inbox / "files/info.txt").read_bytes() == b"abcd"
        assert client.post(f"/api/jobs/{jid}/retry").is_success
        client.portal.call(worker._execute_job, jid, "external")
        assert db.get_job(jid)["status"] == "failed"
        assert (inbox / "files/info.txt").read_bytes() == b"abcd"
        assert client.post(f"/api/jobs/{jid}/retry").is_success
        client.portal.call(worker._execute_job, jid, "external")
        assert db.get_job(jid)["status"] == "completed"
        assert not inbox.exists()
        assert len(seen) == 2
        assert all(data == b"abcd" and "Source Site: upload" in info for data, info in seen)


def test_cleanup_only_for_owned_inboxes(tmp_path):
    settings = _make_settings(tmp_path)
    for root in (settings.hosted_media_dir, settings.staging_dir, tmp_path / "upload_inbox"):
        parent = root / "upload_0123456789abcdef"
        parent.mkdir(parents=True)
        params = dict(source_dir=str(parent / "files"), move_source=True, cleanup_parent_dir=str(parent))
        if root == settings.hosted_media_dir:
            assert owned_upload_dir(settings, params) is None
        else:
            assert owned_upload_dir(settings, params) == parent
        assert owned_upload_dir(settings, dict(params, move_source=False)) is None
        assert owned_upload_dir(settings, dict(params, source_dir=str(tmp_path))) is None
        if root == settings.staging_dir:
            (parent / ".manifest.json").touch()
            assert owned_upload_dir(settings, params) is None


def test_csv_serializes_snapshots_and_preserves_last_good_export(tmp_path, monkeypatch):
    db = Database(tmp_path / "index.db")
    db.init_schema()
    path = tmp_path / "master_index.csv"
    started, release, attempted = Event(), Event(), Event()
    original = csv.DictWriter.writerow

    def hold_first(writer, row):
        if row["folder_name"] == "first" and not started.is_set():
            started.set()
            assert release.wait(5)
        return original(writer, row)

    def second_export():
        attempted.set()
        return migrate.export_master_index_csv(db, path)

    monkeypatch.setattr(csv.DictWriter, "writerow", hold_first)
    with db.connect() as conn:
        conn.execute("INSERT INTO archive_sets(folder_name,created_at) VALUES('first','now')")
    with ThreadPoolExecutor(2) as pool:
        first = pool.submit(migrate.export_master_index_csv, db, path)
        assert started.wait(5)
        with db.connect() as conn:
            conn.execute("INSERT INTO archive_sets(folder_name,created_at) VALUES('second','now')")
        second = pool.submit(second_export)
        assert attempted.wait(5)
        try:
            with pytest.raises(TimeoutError):
                second.result(timeout=0.1)
        finally:
            release.set()
        assert first.result() == 1 and second.result() == 2
    good = path.read_bytes()
    assert b"second" in good

    def fail(*args):
        raise OSError("simulated write failure")

    monkeypatch.setattr(csv.DictWriter, "writerow", fail)
    with pytest.raises(OSError, match="simulated write failure"):
        migrate.export_master_index_csv(db, path)
    assert path.read_bytes() == good
    assert not list(tmp_path.glob("*.tmp"))
