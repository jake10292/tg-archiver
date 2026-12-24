"""Comprehensive tests for Pass 1 backend, SQLite, API, maintenance, and provider upgrades."""

from __future__ import annotations

import asyncio
import dataclasses
import sqlite3
import subprocess
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import httpx
import pytest
from fastapi.testclient import TestClient

import app.providers.mediafire as mediafire_mod
from app.archiver_core import find_7zip_exe
from app.config import Settings, load_settings
from app.crypto import CryptoManager
from app.db import Database, tokenize_for_fts
from app.server import create_app


def _make_settings(tmp_path: Path, **overrides: Any) -> Settings:
    kw: dict[str, Any] = {
        "base_dir": tmp_path,
        "db_path": tmp_path / "archiver.db",
        "session_path": tmp_path / "archiver_session",
        "staging_dir": tmp_path / "temp_staging",
        "archive_dir": tmp_path / "temp_archives",
        "thumbnails_dir": tmp_path / "thumbnails",
        "hosted_media_dir": tmp_path / "temp_hosted_media",
        "index_csv_path": tmp_path / "master_index.csv",
        "progress_json_path": tmp_path / "progress.json",
        "parent_cache_json_path": tmp_path / "parent_cache.json",
        "api_id": 12345,
        "api_hash": "0123456789abcdef",
        "backup_channel": -1001000000007,
        "zip_password": "TestStrongPassword!",
        "app_encryption_key": "test-master-secret",
        "disk_guard_min_free_gb": 0.01,
        "dashboard_user": "",
        "dashboard_password_hash": "",
        "session_secret": "",
    }
    kw.update(overrides)
    return dataclasses.replace(load_settings(tmp_path / "nonexistent.env"), **kw)


class _DummyTgClient:
    def __init__(self, *, fail_send: bool = False):
        self.fail_send = fail_send
        self.sent_files: list[dict[str, Any]] = []
        self._next_msg_id = 500

    async def get_input_entity(self, target: Any) -> Any:
        return target

    async def get_dialogs(self) -> list[Any]:
        return []

    async def send_file(self, channel: Any, file: Any = None, **kwargs: Any) -> Any:
        if self.fail_send:
            raise RuntimeError("Simulated Telegram network error")
        self._next_msg_id += 1
        data = b""
        if isinstance(file, (str, Path)) and Path(file).exists():
            data = Path(file).read_bytes()
        self.sent_files.append(
            {
                "channel": channel,
                "name": Path(file).name if isinstance(file, (str, Path)) else getattr(file, "name", "vol.7z"),
                "caption": kwargs.get("caption", ""),
                "data": data,
                "msg_id": self._next_msg_id,
            }
        )
        return SimpleNamespace(id=self._next_msg_id)


class _DummyTgManager:
    def __init__(self, client: Any | None = None):
        self.client = client or _DummyTgClient()

    @asynccontextmanager
    async def acquire(self, **_kw: Any):
        yield self.client

    async def close(self) -> None:
        return None


def _seed_grouped_archive(
    db: Database,
    settings: Settings,
    *,
    group_key: str,
    creator: str,
    caption: str,
    tags: str,
    source_site: str = "telegram",
    source_channel_id: int = -100111222333,
    batch_specs: list[tuple[int, int, int]] | None = None,
    thumb_types: list[str] | None = None,
    created_at: str = "2026-12-10T10:00:00+00:00",
    post_date: str = "2026-12-10 10:00:00",
) -> list[int]:
    """Seed one grouped archive card with optional multiple parts/batches and thumbnails."""
    specs = batch_specs or [(1, 1000, 5)]
    set_ids: list[int] = []
    with db.connect() as conn:
        for idx, (bnum, size_bytes, file_cnt) in enumerate(specs, start=1):
            b_id = db.get_or_create_batch(
                conn,
                bnum,
                f"backup_{bnum:04d}",
                source_site=source_site,
                source_channel_id=source_channel_id or None,
                destination="telegram",
                created_at=created_at,
            )
            vol_name = f"backup_{bnum:04d}.7z.001"
            conn.execute(
                """
                INSERT INTO archive_volumes(
                    batch_id, volume_name, volume_index, size_bytes,
                    backup_channel_id, telegram_msg_id, web_link, tg_link, uploaded_at
                ) VALUES (?, ?, 1, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(volume_name) DO UPDATE SET size_bytes = excluded.size_bytes
                """,
                (
                    b_id,
                    vol_name,
                    size_bytes,
                    settings.backup_channel,
                    900 + bnum,
                    f"https://t.me/c/1000000007/{900 + bnum}",
                    f"tg://privatepost?channel=1000000007&post={900 + bnum}",
                    created_at,
                ),
            )
            folder = f"{group_key.replace(':', '_')}_part{idx}"
            tokens = tokenize_for_fts(creator, tags, folder, caption, "", "", source_site)
            cur = conn.execute(
                """
                INSERT INTO archive_sets(
                    batch_id, source_site, source_channel_id, post_date,
                    first_msg_id, last_msg_id, file_count, folder_name,
                    caption, creator_name, all_tags, set_group_key,
                    search_tokens, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    b_id,
                    source_site,
                    source_channel_id,
                    post_date,
                    idx * 10,
                    idx * 10,
                    file_cnt,
                    folder,
                    caption,
                    creator,
                    tags,
                    group_key,
                    tokens,
                    created_at,
                ),
            )
            set_ids.append(int(cur.lastrowid))

    settings.thumbnails_dir.mkdir(parents=True, exist_ok=True)
    for t_idx, mtype in enumerate(thumb_types or [], start=1):
        sid = set_ids[0]
        set_dir = settings.thumbnails_dir / f"set_{sid}"
        set_dir.mkdir(parents=True, exist_ok=True)
        rel = f"set_{sid}/{t_idx:04d}.webp"
        (settings.thumbnails_dir / rel).write_bytes(b"RIFFxxxxWEBP" + f"{sid}-{t_idx}".encode())
        db.add_set_thumb(
            set_id=sid,
            seq_index=t_idx,
            relpath=rel,
            media_type=mtype,
            filename=f"item_{t_idx}.{'mp4' if mtype == 'video' else 'jpg'}",
            size_bytes=120,
        )
    return set_ids


def test_db_pragmas_migration_and_indexes(tmp_path: Path) -> None:
    """Legacy schema migrates idempotently, pragmas hold per connection, and indexes exist."""
    db_path = tmp_path / "legacy.db"
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        """
        CREATE TABLE archive_sets (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            batch_id INTEGER,
            source_site TEXT NOT NULL DEFAULT 'telegram',
            source_channel_id INTEGER NOT NULL DEFAULT 0,
            source_url TEXT NOT NULL DEFAULT '',
            post_date TEXT NOT NULL DEFAULT '',
            first_msg_id INTEGER NOT NULL DEFAULT 0,
            last_msg_id INTEGER NOT NULL DEFAULT 0,
            file_count INTEGER NOT NULL DEFAULT 0,
            folder_name TEXT NOT NULL,
            caption TEXT NOT NULL DEFAULT '',
            creator_name TEXT NOT NULL DEFAULT '',
            all_tags TEXT NOT NULL DEFAULT '',
            catalog_caption TEXT NOT NULL DEFAULT '',
            refcode_code TEXT NOT NULL DEFAULT '',
            set_group_key TEXT NOT NULL DEFAULT '',
            parent_msg_id INTEGER,
            is_comment INTEGER NOT NULL DEFAULT 0,
            local_path TEXT NOT NULL DEFAULT '',
            archive_files_raw TEXT NOT NULL DEFAULT '',
            search_tokens TEXT NOT NULL DEFAULT '',
            created_at TEXT NOT NULL
        )
        """
    )
    conn.execute(
        "INSERT INTO archive_sets(folder_name, creator_name, set_group_key, created_at) VALUES ('old_f', '#Old', 'k1', '2026-01-01')"
    )
    conn.commit()
    conn.close()

    db = Database(db_path, crypto=CryptoManager("secret"))
    db.init_schema()
    db.init_schema()  # Second run must be 100% idempotent

    with db.connect() as c2:
        jm = str(c2.execute("PRAGMA journal_mode;").fetchone()[0]).lower()
        sync = int(c2.execute("PRAGMA synchronous;").fetchone()[0])
        bt = int(c2.execute("PRAGMA busy_timeout;").fetchone()[0])
        ts = int(c2.execute("PRAGMA temp_store;").fetchone()[0])
        assert jm == "wal"
        assert sync == 1  # NORMAL
        assert bt == 30000
        assert ts == 2  # MEMORY

        cols = {r["name"] for r in c2.execute("PRAGMA table_info(archive_sets)").fetchall()}
        assert {"is_favorite", "updated_at"}.issubset(cols)

        indexes = {
            r["name"]
            for r in c2.execute("SELECT name FROM sqlite_master WHERE type = 'index'").fetchall()
        }
        assert {
            "idx_archive_sets_source_site",
            "idx_archive_sets_source_channel",
            "idx_archive_sets_site_ch_created",
            "idx_archive_sets_favorite",
            "idx_archive_set_thumbs_media_set",
            "idx_jobs_status_site_id",
        }.issubset(indexes)

        preserved = c2.execute("SELECT folder_name, creator_name, is_favorite FROM archive_sets").fetchone()
        assert preserved["folder_name"] == "old_f"
        assert preserved["is_favorite"] == 0

    assert db.optimize_db()["optimized"] is True


def test_grouping_safe_favorites_metadata_and_bulk_update(tmp_path: Path) -> None:
    """Favorites, inline edits, and bulk updates apply to all rows of grouped sets & sync FTS5."""
    settings = _make_settings(tmp_path)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    db.init_schema()

    multi_ids = _seed_grouped_archive(
        db,
        settings,
        group_key="mega:SHARE_MULTI",
        creator="",
        caption="Uncategorized part",
        tags="#mega",
        source_site="mega",
        source_channel_id=0,
        batch_specs=[(1, 5000, 10), (2, 7000, 15)],
        thumb_types=["image"],
    )
    single_ids = _seed_grouped_archive(
        db,
        settings,
        group_key="telegram:-100111:msg:50",
        creator="#Alice",
        caption="Alice dance clip",
        tags="#Alice #video",
        source_site="telegram",
        batch_specs=[(3, 3000, 2)],
        thumb_types=["video"],
    )

    client = TestClient(create_app(settings=settings, db=db, tg_manager=_DummyTgManager()))

    # Favorite multi-part card via /api/sets/favorite
    r_fav = client.post("/api/sets/favorite", json={"set_group_key": "mega:SHARE_MULTI", "is_favorite": True})
    assert r_fav.status_code == 200
    assert r_fav.json()["updated_rows"] == 2
    assert r_fav.json()["is_favorite"] is True

    # Verify BOTH constituent rows in SQLite reflect is_favorite=1
    with db.connect() as conn:
        fav_vals = [
            int(r["is_favorite"])
            for r in conn.execute("SELECT is_favorite FROM archive_sets WHERE id IN (?, ?)", multi_ids).fetchall()
        ]
        assert fav_vals == [1, 1]

    # Edit metadata by numeric set_id (must propagate to whole group and refresh FTS5)
    r_meta = client.patch(
        f"/api/sets/{multi_ids[1]}/metadata",
        json={
            "creator_name": "Alexbrook",
            "caption": "Final Fantasy VII Remake Set",
            "all_tags": "Alexbrook, art, mega",
        },
    )
    assert r_meta.status_code == 200
    assert r_meta.json()["updated_rows"] == 2
    assert r_meta.json()["creator_name"] == "#Alexbrook"
    assert r_meta.json()["all_tags"] == "#Alexbrook #art #mega"
    assert settings.index_csv_path.exists()

    # FTS search & favorites_only must now find it cleanly
    r_search = client.get("/api/sets", params={"q": "Remake", "favorites_only": "true"})
    assert r_search.status_code == 200
    data = r_search.json()
    assert data["total"] == 1
    assert data["items"][0]["set_group_key"] == "mega:SHARE_MULTI"
    assert data["items"][0]["creator_name"] == "#Alexbrook"
    assert data["items"][0]["is_favorite"] is True
    assert data["items"][0]["total_size_bytes"] == 12000

    # Bulk update both groups atomically
    r_bulk = client.post(
        "/api/sets/bulk-update",
        json={
            "set_group_keys": ["mega:SHARE_MULTI", single_ids[0], "nonexistent:key"],
            "is_favorite": True,
            "add_tags": "#verified",
        },
    )
    assert r_bulk.status_code == 200
    bulk_data = r_bulk.json()
    assert bulk_data["updated_groups"] == 2
    assert bulk_data["updated_rows"] == 3
    assert bulk_data["not_found"] == ["nonexistent:key"]

    r_facets = client.get("/api/facets")
    assert r_facets.status_code == 200
    f_data = r_facets.json()
    assert f_data["favorites_count"] == 2
    assert {m["media_type"] for m in f_data["media_types"]} == {"image", "video"}


def test_search_filters_sorts_and_seeded_shuffle(tmp_path: Path) -> None:
    """Verify media_type filter, file_count/size sorts, and pagination-safe deterministic shuffle."""
    settings = _make_settings(tmp_path)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    db.init_schema()

    for idx in range(7):
        _seed_grouped_archive(
            db,
            settings,
            group_key=f"site:group_{idx}",
            creator=f"#creator_tag{idx}",
            caption=f"Set {idx}",
            tags=f"#creator_tag{idx}",
            source_site="mediafire" if idx % 2 == 0 else "telegram",
            batch_specs=[(idx + 1, (7 - idx) * 1000, idx + 1)],
            thumb_types=["video"] if idx in {1, 4} else ["image"],
            created_at=f"2026-12-1{idx}T10:00:00+00:00",
            post_date=f"2026-12-1{idx} 10:00:00",
        )

    client = TestClient(create_app(settings=settings, db=db, tg_manager=_DummyTgManager()))

    # media_type=video
    r_vid = client.get("/api/sets", params={"media_type": "video"})
    assert r_vid.status_code == 200
    assert r_vid.json()["total"] == 2
    assert {it["set_group_key"] for it in r_vid.json()["items"]} == {"site:group_1", "site:group_4"}

    # most_files
    r_files = client.get("/api/sets", params={"sort": "most_files"})
    assert r_files.status_code == 200
    keys_by_files = [it["set_group_key"] for it in r_files.json()["items"]]
    assert keys_by_files[0] == "site:group_6"
    assert keys_by_files[-1] == "site:group_0"

    # largest_size
    r_sz = client.get("/api/sets", params={"sort": "largest_size"})
    assert r_sz.status_code == 200
    keys_by_sz = [it["set_group_key"] for it in r_sz.json()["items"]]
    assert keys_by_sz[0] == "site:group_0"
    assert keys_by_sz[-1] == "site:group_6"

    # Deterministic seeded shuffle across pages
    p1 = client.get("/api/sets", params={"sort": "random", "seed": "alpha42", "limit": 3, "offset": 0}).json()
    p2 = client.get("/api/sets", params={"sort": "random", "seed": "alpha42", "limit": 3, "offset": 3}).json()
    p3 = client.get("/api/sets", params={"sort": "random", "seed": "alpha42", "limit": 3, "offset": 6}).json()
    combined = [it["set_group_key"] for page in (p1, p2, p3) for it in page["items"]]
    assert len(combined) == 7
    assert len(set(combined)) == 7  # zero duplicates or skips across pages
    assert p1["seed"] == "alpha42"

    # Same seed gives identical page 1; different seed produces different order
    p1_repeat = client.get("/api/sets", params={"sort": "random", "seed": "alpha42", "limit": 3, "offset": 0}).json()
    assert [it["set_group_key"] for it in p1_repeat["items"]] == [it["set_group_key"] for it in p1["items"]]

    other = client.get("/api/sets", params={"sort": "shuffle", "seed": "beta99", "limit": 7, "offset": 0}).json()
    assert [it["set_group_key"] for it in other["items"]] != combined


def test_thumbnail_etag_304_caching(tmp_path: Path) -> None:
    """Both /api/thumbs/{id} and /api/sets/{id}/thumb emit ETag and respond 304 on If-None-Match."""
    settings = _make_settings(tmp_path)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    db.init_schema()

    set_ids = _seed_grouped_archive(
        db,
        settings,
        group_key="thumb:test",
        creator="#T",
        caption="Thumb test",
        tags="#T",
        thumb_types=["image"],
    )
    thumbs = db.list_set_thumbs(set_ids[0])
    thumb_id = thumbs[0]["id"]

    client = TestClient(create_app(settings=settings, db=db, tg_manager=_DummyTgManager()))

    r1 = client.get(f"/api/thumbs/{thumb_id}")
    assert r1.status_code == 200
    etag = r1.headers.get("etag")
    assert etag
    assert "max-age=604800" in (r1.headers.get("cache-control") or "")

    r_304 = client.get(f"/api/thumbs/{thumb_id}", headers={"If-None-Match": etag})
    assert r_304.status_code == 304

    r2 = client.get(f"/api/sets/{set_ids[0]}/thumb")
    assert r2.status_code == 200
    etag2 = r2.headers.get("etag")
    assert etag2
    r2_304 = client.get(f"/api/sets/{set_ids[0]}/thumb", headers={"If-None-Match": f"W/{etag2}"})
    assert r2_304.status_code == 304


def test_job_retry_preserving_and_resetting_checkpoint(tmp_path: Path) -> None:
    """POST /api/jobs/{id}/retry re-queues failed/cancelled jobs while honoring reset_checkpoint."""
    settings = _make_settings(tmp_path)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    db.init_schema()

    j_fail = db.create_job(site_key="mega", job_type="standard", destination="telegram", params={"urls": "https://mega.nz/s/AAA"})
    db.update_job_checkpoint(j_fail["id"], {"completed_file_ids": ["f1", "f2"]})
    db.update_job(j_fail["id"], status="failed", error_text="Network error", finished_at="2026-12-10T00:00:00Z")

    j_cancel = db.create_job(site_key="mediafire", job_type="standard", destination="telegram", params={"urls": "https://www.mediafire.com/file/abc/x/file"})
    db.update_job_checkpoint(j_cancel["id"], {"completed_units": ["u1"]})
    db.update_job(j_cancel["id"], status="cancelled", finished_at="2026-12-10T00:00:00Z")

    j_run = db.create_job(site_key="mega", job_type="standard", destination="telegram", params={"urls": "https://mega.nz/file/abc#123"})
    db.update_job(j_run["id"], status="running")

    client = TestClient(create_app(settings=settings, db=db, tg_manager=_DummyTgManager(), start_worker=False))

    # Preserve checkpoint by default
    r1 = client.post(f"/api/jobs/{j_fail['id']}/retry")
    assert r1.status_code == 200
    d1 = r1.json()["job"]
    assert d1["status"] == "queued"
    assert d1["error_text"] == ""
    assert d1["checkpoint"]["completed_file_ids"] == ["f1", "f2"]

    # Explicit reset_checkpoint=True clears checkpoint
    r2 = client.post(f"/api/jobs/{j_cancel['id']}/retry", json={"reset_checkpoint": True})
    assert r2.status_code == 200
    d2 = r2.json()["job"]
    assert d2["status"] == "queued"
    assert d2["checkpoint"] == {}

    # Reject retrying active job
    r3 = client.post(f"/api/jobs/{j_run['id']}/retry")
    assert r3.status_code == 409


def test_storage_inspector_and_safe_orphan_cleanup(tmp_path: Path) -> None:
    """Inspector distinguishes live/paused dirs from orphaned dirs, and cleanup deletes only orphans."""
    settings = _make_settings(tmp_path)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    db.init_schema()

    statuses = ["running", "queued", "paused", "paused_for_restart", "failed", "cancelled"]
    job_ids: dict[str, int] = {}
    for st in statuses:
        j = db.create_job(site_key="mega", params={"urls": f"https://mega.nz/file/{st}#k"})
        db.update_job(j["id"], status=st)
        job_ids[st] = j["id"]
        sdir = settings.staging_dir / f"job_{j['id']}"
        sdir.mkdir(parents=True, exist_ok=True)
        (sdir / f"{st}.bin").write_bytes(b"X" * 1024)
    # Also seed an extra archive orphan dir
    adir = settings.archive_dir / f"job_{job_ids['cancelled']}"
    adir.mkdir(parents=True, exist_ok=True)
    (adir / "leftover.7z").write_bytes(b"Y" * 2048)

    client = TestClient(create_app(settings=settings, db=db, tg_manager=_DummyTgManager(), start_worker=False))

    ins = client.get("/api/maintenance/storage")
    assert ins.status_code == 200
    report = ins.json()
    assert report["database"]["journal_mode"].lower() == "wal"
    assert report["temp"]["orphan_count"] == 3  # failed staging + cancelled staging + cancelled archive
    assert report["temp"]["orphan_bytes"] == 4096
    assert len(report["temp"]["live_temp_dirs"]) == 4

    clean = client.post("/api/maintenance/cleanup-orphans")
    assert clean.status_code == 200
    cres = clean.json()
    assert cres["removed_count"] == 3
    assert cres["reclaimed_bytes"] == 4096
    assert cres["optimized"] is True

    # Live/queued/paused/paused_for_restart folders MUST be untouched
    for st in ("running", "queued", "paused", "paused_for_restart"):
        assert (settings.staging_dir / f"job_{job_ids[st]}" / f"{st}.bin").exists()
    # Terminal failed/cancelled folders MUST be gone
    assert not (settings.staging_dir / f"job_{job_ids['failed']}").exists()
    assert not (settings.staging_dir / f"job_{job_ids['cancelled']}").exists()
    assert not (settings.archive_dir / f"job_{job_ids['cancelled']}").exists()


def test_backup_database_to_telegram_and_error_cleanup(tmp_path: Path) -> None:
    """POST /api/maintenance/backup-db encrypts verified snapshot, uploads to TG, and cleans temp on error."""
    settings = _make_settings(tmp_path)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    db.init_schema()
    _seed_grouped_archive(
        db,
        settings,
        group_key="backup:check",
        creator="#Verifier",
        caption="Ensure DB snapshot preserves this row",
        tags="#check",
    )

    ok_tg = _DummyTgClient(fail_send=False)
    client_ok = TestClient(create_app(settings=settings, db=db, tg_manager=_DummyTgManager(ok_tg), start_worker=False))

    resp = client_ok.post("/api/maintenance/backup-db")
    assert resp.status_code == 200
    payload = resp.json()
    assert payload["ok"] is True
    assert payload["quick_check"] == "ok"
    assert payload["encrypted"] is True
    assert len(payload["volumes"]) == 1
    assert len(ok_tg.sent_files) == 1
    assert "Index DB Backup" in ok_tg.sent_files[0]["caption"]
    # Ensure backup did NOT pollute archive tables
    assert db.stats()["grouped_sets"] == 1
    assert db.stats()["batches"] == 1
    # Temp db_backup_* directory cleaned up
    assert list(settings.staging_dir.glob("db_backup_*")) == []

    # Verify uploaded volume is real password-protected AES-256 .7z containing intact DB snapshot
    arc_path = tmp_path / ok_tg.sent_files[0]["name"]
    arc_path.write_bytes(ok_tg.sent_files[0]["data"])
    extract_dir = tmp_path / "extracted_db"
    extract_dir.mkdir()
    seven_zip = find_7zip_exe()
    sub = subprocess.run(
        [seven_zip, "x", f"-p{settings.zip_password}", f"-o{extract_dir}", "-y", str(arc_path)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert sub.returncode == 0, sub.stderr
    snap_conn = sqlite3.connect(str(extract_dir / "archiver.db"))
    try:
        assert snap_conn.execute("PRAGMA quick_check;").fetchone()[0] == "ok"
        assert snap_conn.execute("SELECT COUNT(*) FROM archive_sets WHERE creator_name = '#Verifier'").fetchone()[0] == 1
    finally:
        snap_conn.close()

    # Error cleanup path
    bad_tg = _DummyTgClient(fail_send=True)
    client_bad = TestClient(create_app(settings=settings, db=db, tg_manager=_DummyTgManager(bad_tg), start_worker=False))
    resp_err = client_bad.post("/api/maintenance/backup-db")
    assert resp_err.status_code >= 500
    assert list(settings.staging_dir.glob("db_backup_*")) == []






def test_mediafire_proxy_html_only_mode(tmp_path: Path) -> None:
    """When MEDIAFIRE_PROXY_HTML_ONLY=true, HTML resolution uses proxy while file download bypasses proxy."""
    s_html_only = _make_settings(
        tmp_path,
        mediafire_proxy_url="http://127.0.0.1:8888",
        mediafire_proxy_html_only=True,
    )
    created_proxies: list[str] = []

    class _FakeSession:
        def __init__(self, *, proxy_url: str = "", **_kw: Any):
            self.proxy_url = proxy_url
            created_proxies.append(proxy_url)

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return None

    async def _exercise(settings_obj: Settings) -> list[str]:
        seen_stream_proxies: list[str] = []

        async def _fake_resolve(url, *, client, **_kw):
            return "https://download123.mediafire.com/tok/pic.jpg", "pic.jpg", 100

        async def _fake_stream(client, url, dest_path, **_kw):
            seen_stream_proxies.append(getattr(client, "proxy_url", ""))
            dest_path.parent.mkdir(parents=True, exist_ok=True)
            dest_path.write_bytes(b"IMG")
            return 3

        async def _fake_none(*_a, **_kw):
            return None

        with (
            patch.object(mediafire_mod, "create_mediafire_session", side_effect=lambda s, force_no_proxy=False: _FakeSession(proxy_url="" if force_no_proxy else s.mediafire_proxy_url)),
            patch.object(mediafire_mod, "fetch_mediafire_file_info", side_effect=_fake_none),
            patch.object(mediafire_mod, "resolve_mediafire_file", side_effect=_fake_resolve),
            patch.object(mediafire_mod, "stream_http_download", side_effect=_fake_stream),
        ):
            await mediafire_mod.download_mediafire_urls_to_dir(
                ["https://www.mediafire.com/file/abc1234567/pic.jpg/file"],
                dest_dir=tmp_path / "out",
                settings=settings_obj,
                resolve_delay_range=(0.0, 0.0),
            )
        return seen_stream_proxies

    proxies_used = asyncio.run(_exercise(s_html_only))
    assert created_proxies == ["http://127.0.0.1:8888", ""]
    assert proxies_used == [""]

    created_proxies.clear()
    s_all_proxy = _make_settings(
        tmp_path,
        mediafire_proxy_url="http://127.0.0.1:8888",
        mediafire_proxy_html_only=False,
    )
    proxies_used_all = asyncio.run(_exercise(s_all_proxy))
    assert created_proxies == ["http://127.0.0.1:8888"]
    assert proxies_used_all == ["http://127.0.0.1:8888"]
