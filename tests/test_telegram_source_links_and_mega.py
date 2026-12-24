"""Tests for Part A (Telegram Original Post jump links & backfill) and Part B (MEGA support)."""

from __future__ import annotations

import asyncio
import os
import sqlite3
import stat
import time
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi.testclient import TestClient

from app.archiver_core import StagedBundle, pack_upload_and_record
from app.auth import hash_password_scrypt
from app.crypto import CryptoManager
from app.db import Database
from app.providers.base import JobContext
from app.providers.mega import (
    MegaProvider,
    MegaQuotaError,
    classify_megatools_error,
    parse_mega_url,
    run_megatools_dl,
)
from app.providers.telegram import TelegramProvider
from app.server import create_app
from app.telegram_links import build_source_post_links
from tests.test_auth_sessions import _make_auth_app
from tests.test_db_migration import _make_settings
from tests.test_phase3_worker_ws import _FakeTgManager


# ---------- Part A: Telegram Source Post Deep Links & Backfill ----------


def test_build_source_post_links_variants() -> None:
    # Private supergroup numeric ID (-100 stripped)
    web, app = build_source_post_links("telegram", -1001000000006, 412, None)
    assert web == "https://t.me/c/1000000006/412"
    assert app == "tg://privatepost?channel=1000000006&post=412"

    # Public channel username (strips leading @)
    web_pub, app_pub = build_source_post_links("telegram", -1001000000006, 412, "@SampleChannel")
    assert web_pub == "https://t.me/SampleChannel/412"
    assert app_pub == "tg://resolve?domain=SampleChannel&post=412"

    # Missing IDs or non-Telegram sources return (None, None)
    assert build_source_post_links("mega", -1001000000006, 412, "chan") == (None, None)
    assert build_source_post_links("twitter", 0, 0, None) == (None, None)
    assert build_source_post_links("telegram", 0, 412, "") == (None, None)
    assert build_source_post_links("telegram", -1001000000006, 0, "SampleChannel") == (None, None)


def test_db_schema_migration_backfill_and_search_links(tmp_path: Path) -> None:
    db_path = tmp_path / "legacy.db"
    # Create legacy archive_sets table missing source_channel_username
    legacy_conn = sqlite3.connect(str(db_path))
    legacy_conn.executescript(
        """
        CREATE TABLE app_settings (key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL);
        CREATE TABLE sources (id INTEGER PRIMARY KEY, site_key TEXT UNIQUE NOT NULL, display_name TEXT NOT NULL, provider_type TEXT NOT NULL DEFAULT 'builtin', base_url TEXT NOT NULL DEFAULT '', is_builtin INTEGER NOT NULL DEFAULT 1, enabled INTEGER NOT NULL DEFAULT 1, config_json TEXT NOT NULL DEFAULT '{}', created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
        CREATE TABLE telegram_channels (id INTEGER PRIMARY KEY, channel_id INTEGER UNIQUE NOT NULL, title TEXT NOT NULL DEFAULT '', role TEXT NOT NULL DEFAULT 'source', last_msg_id INTEGER NOT NULL DEFAULT 0, caption_at_end INTEGER NOT NULL DEFAULT 1, fetch_comments INTEGER NOT NULL DEFAULT 1, concurrent_downloads INTEGER NOT NULL DEFAULT 4, catalog_channel_id INTEGER, enabled INTEGER NOT NULL DEFAULT 1, updated_at TEXT NOT NULL);
        CREATE TABLE batches (id INTEGER PRIMARY KEY, batch_num INTEGER UNIQUE, batch_code TEXT NOT NULL, source_site TEXT NOT NULL DEFAULT 'telegram', source_channel_id INTEGER, destination TEXT NOT NULL DEFAULT 'telegram', status TEXT NOT NULL DEFAULT 'archived', total_files INTEGER NOT NULL DEFAULT 0, total_bytes INTEGER, created_at TEXT NOT NULL);
        CREATE TABLE archive_volumes (id INTEGER PRIMARY KEY, batch_id INTEGER NOT NULL, volume_name TEXT UNIQUE NOT NULL, volume_index INTEGER NOT NULL DEFAULT 1, size_bytes INTEGER, backup_channel_id INTEGER, telegram_msg_id INTEGER, web_link TEXT NOT NULL DEFAULT '', tg_link TEXT NOT NULL DEFAULT '', uploaded_at TEXT);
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
        );
        CREATE TABLE jobs (id INTEGER PRIMARY KEY AUTOINCREMENT, site_key TEXT NOT NULL, job_type TEXT NOT NULL DEFAULT 'standard', destination TEXT NOT NULL DEFAULT 'telegram', status TEXT NOT NULL DEFAULT 'queued', params_json TEXT NOT NULL DEFAULT '{}', progress_json TEXT NOT NULL DEFAULT '{}', error_text TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL, started_at TEXT, finished_at TEXT);
        CREATE TABLE telegram_dialogs (channel_id INTEGER PRIMARY KEY, title TEXT NOT NULL DEFAULT '', username TEXT NOT NULL DEFAULT '', entity_type TEXT NOT NULL DEFAULT 'channel', participants_count INTEGER, refreshed_at TEXT NOT NULL);
        INSERT INTO batches(id, batch_num, batch_code, source_site, source_channel_id, created_at)
        VALUES (1, 1, 'backup_0001', 'telegram', -1001000000005, '2026-12-01T10:00:00+00:00'),
               (2, 2, 'backup_0002', 'telegram', -1001000000006, '2026-12-02T10:00:00+00:00');
        INSERT INTO telegram_dialogs(channel_id, title, username, refreshed_at)
        VALUES (-1001000000006, 'Public Channel', 'PublicPhotography', '2026-12-03T00:00:00+00:00');
        -- Row 1: legacy private row missing source_channel_id (reconstructed from batch 1)
        INSERT INTO archive_sets(batch_id, source_site, source_channel_id, post_date, first_msg_id, last_msg_id, file_count, folder_name, caption, creator_name, set_group_key, created_at)
        VALUES (1, 'telegram', 0, '2026-12-01 10:00:00', 101, 105, 5, '2026-12-01_priv_id101', 'Private set', '#PrivAuthor', 'tg:priv:101', '2026-12-01T10:00:00+00:00');
        -- Row 2: public channel multi-part set (main + comment), backfilled username from telegram_dialogs
        INSERT INTO archive_sets(batch_id, source_site, source_channel_id, post_date, first_msg_id, last_msg_id, file_count, folder_name, caption, creator_name, set_group_key, is_comment, created_at)
        VALUES (2, 'telegram', -1001000000006, '2026-12-02 10:00:00', 200, 204, 4, '2026-12-02_pub_id200', 'Public set', '#PubAuthor', 'tg:pub:200', 0, '2026-12-02T10:00:00+00:00'),
               (2, 'telegram', -1001000000006, '2026-12-02 10:05:00', 210, 212, 2, '2026-12-02_pub_cmt200_id210', 'Public comment', '#PubAuthor', 'tg:pub:200', 1, '2026-12-02T10:05:00+00:00');
        -- Row 3: non-Telegram source row
        INSERT INTO archive_sets(batch_id, source_site, source_channel_id, source_url, post_date, first_msg_id, last_msg_id, file_count, folder_name, caption, creator_name, set_group_key, created_at)
        VALUES (NULL, 'mega', 0, 'https://mega.nz/folder/AB12CD34#KeySecret123456', '2026-12-03 12:00:00', 0, 0, 3, '2026-12-03_mega_set', 'Mega Set', '#MegaAuthor', 'mega:AB12CD34', '2026-12-03T12:00:00+00:00');
        """
    )
    legacy_conn.commit()
    legacy_conn.close()

    db = Database(db_path)
    db.init_schema()

    res = db.search_sets(limit=20)
    by_gk = {item["set_group_key"]: item for item in res["items"]}

    priv = by_gk["tg:priv:101"]
    assert priv["source_channel_id"] == -1001000000005
    assert priv["source_post_url"] == "https://t.me/c/1000000005/101"
    assert priv["source_post_app_url"] == "tg://privatepost?channel=1000000005&post=101"
    assert priv["parts"][0]["source_post_url"] == "https://t.me/c/1000000005/101"

    pub = by_gk["tg:pub:200"]
    assert pub["source_channel_username"] == "PublicPhotography"
    assert pub["source_post_url"] == "https://t.me/PublicPhotography/200"
    assert pub["source_post_app_url"] == "tg://resolve?domain=PublicPhotography&post=200"
    assert len(pub["parts"]) == 2
    assert pub["parts"][0]["source_post_url"] == "https://t.me/PublicPhotography/200"
    assert pub["parts"][1]["source_post_url"] == "https://t.me/PublicPhotography/210"
    assert pub["parts"][1]["source_post_app_url"] == "tg://resolve?domain=PublicPhotography&post=210"

    mega_item = by_gk["mega:AB12CD34"]
    assert mega_item["source_post_url"] is None
    assert mega_item["source_post_app_url"] is None
    assert mega_item["source_url"] == "https://mega.nz/folder/AB12CD34#KeySecret123456"
    assert mega_item["parts"][0]["source_post_url"] is None


def test_sync_channel_stores_source_username_and_channel_id(tmp_path: Path) -> None:
    class _FakeSyncClient:
        def __init__(self) -> None:
            self.sent: list[Any] = []

        async def get_input_entity(self, ch: int) -> int:
            return ch

        async def get_entity(self, ch: int) -> SimpleNamespace:
            return SimpleNamespace(id=ch, title="My Public Source", username="MyPublicChan")

        async def get_dialogs(self) -> list:
            return []

        async def iter_messages(self, entity: Any, min_id: int = 0, reverse: bool = True):
            yield SimpleNamespace(
                id=55,
                date=datetime(2026, 12, 7, 12, 0, tzinfo=timezone.utc),
                raw_text="#SampleAuthor Set 55",
                grouped_id=None,
                photo=object(),
                video=None,
                document=None,
                replies=None,
                reply_to=None,
                file=SimpleNamespace(size=100, name="001.jpg", mime_type="image/jpeg"),
            )

        async def download_media(self, msg: Any, file: str, progress_callback=None) -> str:
            Path(file).write_bytes(b"imgdata")
            return file

        async def send_file(self, ch: int, file: str, caption: str = "", **kwargs) -> SimpleNamespace:
            self.sent.append(file)
            return SimpleNamespace(id=999)

    class _FakeSyncMgr:
        def __init__(self, client: _FakeSyncClient) -> None:
            self.client = client

        async def __aenter__(self):
            return self.client

        async def __aexit__(self, *args):
            return None

    class _MgrWrapper:
        def __init__(self) -> None:
            self._c = _FakeSyncClient()

        def acquire(self):
            return _FakeSyncMgr(self._c)

    async def _noop_async(*_a, **_kw) -> None:
        return None

    async def _run() -> None:
        settings = _make_settings(tmp_path)
        db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
        db.init_schema()
        mgr = _MgrWrapper()
        staging = settings.staging_dir / "job_1"
        archive = settings.archive_dir / "job_1"
        staging.mkdir(parents=True)
        archive.mkdir(parents=True)

        ctx = JobContext(
            job_id=1,
            settings=settings,
            db=db,
            tg_manager=mgr,  # type: ignore[arg-type]
            staging_dir=staging,
            archive_dir=archive,
            destination="local",
            mode="standard",
            log=_noop_async,
            emit_progress=_noop_async,
            check_control=_noop_async,
        )
        await TelegramProvider().run_job(
            ctx,
            {"action": "sync_channel", "channel_id": -100888777666},
            None,
        )
        res = db.search_sets(limit=10)
        assert res["total"] == 1
        item = res["items"][0]
        with db.connect() as conn:
            assert conn.execute("SELECT file_count FROM archive_sets").fetchone()[0] == 1
        assert item["source_channel_id"] == -100888777666
        assert item["source_channel_username"] == "MyPublicChan"
        assert item["source_post_url"] == "https://t.me/MyPublicChan/55"
        assert item["source_post_app_url"] == "tg://resolve?domain=MyPublicChan&post=55"

    asyncio.run(_run())


# ---------- Part B: MEGA Support ----------


def test_parse_and_normalize_mega_urls() -> None:
    f1 = parse_mega_url("https://mega.nz/file/AbCd1234#SecretFileKey987654")
    assert f1.kind == "file"
    assert f1.node_id == "AbCd1234"
    assert f1.normalized_url == "https://mega.nz/file/AbCd1234#SecretFileKey987654"

    d1 = parse_mega_url("https://mega.co.nz/folder/Fold5678#FolderKey123456")
    assert d1.kind == "folder"
    assert d1.normalized_url == "https://mega.nz/folder/Fold5678#FolderKey123456"

    sub = parse_mega_url("https://mega.app/folder/Root9999#RootKey123456/folder/Sub1111")
    assert sub.kind == "folder"
    assert sub.sub_kind == "folder"
    assert sub.sub_id == "Sub1111"
    assert sub.normalized_url == "https://mega.nz/folder/Root9999#RootKey123456/folder/Sub1111"

    leg_file = parse_mega_url("https://mega.nz/#!LegFile1!LegKey123456")
    assert leg_file.kind == "file"
    assert leg_file.normalized_url == "https://mega.nz/file/LegFile1#LegKey123456"

    leg_folder = parse_mega_url("https://mega.nz/#F!LegFold1!LegFoldKey123456")
    assert leg_folder.kind == "folder"
    assert leg_folder.normalized_url == "https://mega.nz/folder/LegFold1#LegFoldKey123456"

    for bad in [
        "https://mega.nz/file/AbCd1234",
        "https://mega.nz/folder/AbCd1234#",
        "https://mega.nz/#!AbCd1234",
        "https://example.com/file/AbCd1234#Key123456",
        "not-a-url",
    ]:
        with pytest.raises(ValueError):
            parse_mega_url(bad)


def test_mega_quota_and_dead_link_error_classification() -> None:
    q_err = classify_megatools_error(
        ["WARNING: Download failed", "ERROR: Server returned 509 Bandwidth Limit Exceeded"], 1
    )
    assert isinstance(q_err, MegaQuotaError)
    assert "Bandwidth Limit Exceeded" in str(q_err)

    over_q = classify_megatools_error(["Transfer Over quota for this IP"], 1)
    assert isinstance(over_q, MegaQuotaError)

    dead_err = classify_megatools_error(
        ["ERROR: API call 'g' failed: Server returned error ENOENT"], 1
    )
    assert not isinstance(dead_err, MegaQuotaError)
    assert "ENOENT" in str(dead_err) or "unavailable" in str(dead_err)


def test_run_megatools_dl_cancels_subprocess_and_cleans_dir(tmp_path: Path) -> None:
    pid_file = tmp_path / "mega.pid"
    dest_dir = tmp_path / "staging" / "mega_work"
    fake_mega = tmp_path / "megatools"
    fake_mega.write_text(
        f"#!/bin/bash\necho $$ > {pid_file}\ntouch \"{dest_dir}/partial.part\"\nexec sleep 30\n",
        encoding="utf-8",
    )
    fake_mega.chmod(fake_mega.stat().st_mode | stat.S_IXUSR)

    settings = replace(_make_settings(tmp_path), megatools_path=str(fake_mega))
    logs: list[str] = []

    async def _log(m: str) -> None:
        logs.append(m)

    async def _run() -> None:
        task = asyncio.create_task(
            run_megatools_dl(
                url="https://mega.nz/file/TestNode1#ValidKey123456",
                dest_dir=dest_dir,
                settings=settings,
                log_cb=_log,
            )
        )
        deadline = time.monotonic() + 2.0
        while not pid_file.exists() and time.monotonic() < deadline:
            await asyncio.sleep(0.02)
        assert pid_file.exists()
        child_pid = int(pid_file.read_text().strip())

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        await asyncio.sleep(0.1)
        with pytest.raises(ProcessLookupError):
            os.kill(child_pid, 0)
        assert not dest_dir.exists()

    asyncio.run(_run())


def test_mega_api_job_submission_validation_and_local_archive(tmp_path: Path, monkeypatch) -> None:
    fake_mega = tmp_path / "megatools"
    fake_mega.write_text(
        """#!/bin/bash
set -e
DEST=""
for arg in "$@"; do
  if [[ "$prev" == "--path" ]]; then DEST="$arg"; fi
  prev="$arg"
done
mkdir -p "$DEST/PhotographyRoot/SubAlbum"
echo "img1" > "$DEST/PhotographyRoot/cover.jpg"
echo "img2" > "$DEST/PhotographyRoot/SubAlbum/pic01.png"
echo "PhotographyRoot/cover.jpg: 100.0% - 5 bytes of 5 bytes (5.0 KiB/s)"
""",
        encoding="utf-8",
    )
    fake_mega.chmod(fake_mega.stat().st_mode | stat.S_IXUSR)

    pw_hash = hash_password_scrypt("fixture-password")
    settings = replace(
        _make_settings(tmp_path),
        dashboard_user="fixture-user",
        dashboard_password_hash=pw_hash,
        session_secret="super-secret-signing-key-for-tests-123456",
        megatools_path=str(fake_mega),
    )
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    db.init_schema()
    app = create_app(
        settings=settings,
        db=db,
        tg_manager=_FakeTgManager(settings.staging_dir),
        start_worker=True,
    )

    with TestClient(app, base_url="https://app.example.test") as client:
        # Unauthenticated job submission rejected
        assert (
            client.post(
                "/api/jobs",
                json={
                    "site_key": "mega",
                    "mode": "standard",
                    "destination": "local",
                    "params": {"urls": "https://mega.nz/folder/TestFold1#KeySecret123456"},
                },
            ).status_code
            == 401
        )

        # Log in
        r_login = client.post(
            "/login",
            data={"username": "fixture-user", "password": "fixture-password"},
            follow_redirects=False,
        )
        assert r_login.status_code in {302, 303}

        # Malformed / missing-key MEGA link rejected early with HTTP 400
        r_bad = client.post(
            "/api/jobs",
            json={
                "site_key": "mega",
                "mode": "standard",
                "destination": "telegram",
                "params": {"urls": "https://mega.nz/file/MissingKeyId"},
            },
        )
        assert r_bad.status_code == 400
        assert "decryption key" in r_bad.json()["detail"].lower()

        # AI Importer recognize mega.nz cleanly without LLM
        r_ai = client.post(
            "/api/ai/analyze",
            json={"urls": "https://mega.co.nz/#F!FoldAbc1!FoldKey123456", "site_key": "auto"},
        )
        assert r_ai.status_code == 200
        ai_res = r_ai.json()["results"][0]
        assert ai_res["direct_provider"] == "mega"
        assert ai_res["normalized_url"] == "https://mega.nz/folder/FoldAbc1#FoldKey123456"

        # Valid MEGA folder download (local destination preserves nested subfolder structure)
        r_ok = client.post(
            "/api/jobs",
            json={
                "site_key": "mega",
                "mode": "standard",
                "destination": "local",
                "params": {
                    "urls": "https://mega.nz/folder/FoldAbc1#FoldKey123456",
                    "creator_override": "#MegaTester",
                    "tags": "#summer",
                },
            },
        )
        assert r_ok.status_code == 200
        job_id = r_ok.json()["job"]["id"]

        deadline = time.monotonic() + 5.0
        job_row = None
        while time.monotonic() < deadline:
            job_row = client.get("/api/jobs").json()["jobs"]
            cur = next((j for j in job_row if j["id"] == job_id), None)
            if cur and cur["status"] in {"completed", "failed"}:
                job_row = cur
                break
            time.sleep(0.05)

        assert job_row is not None and job_row["status"] == "completed"

        sets = client.get("/api/sets?source_site=mega").json()["items"]
        assert len(sets) == 1
        s0 = sets[0]
        assert s0["source_site"] == "mega"
        assert s0["creator_name"] == "#MegaTester"
        assert s0["source_url"] == "https://mega.nz/folder/FoldAbc1#FoldKey123456"
        assert s0["source_post_url"] is None
        assert s0["total_files"] == 2
        local_dir = Path(s0["parts"][0]["local_path"])
        assert (local_dir / "PhotographyRoot" / "SubAlbum" / "pic01.png").exists()


def test_archive_sorting_backfill_default_channel_and_cache_busting(tmp_path: Path) -> None:
    settings = replace(_make_settings(tmp_path), source_channel=-1001000000005)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    db.init_schema()

    with db.connect() as conn:
        b1 = db.get_or_create_batch(
            conn, 1, "backup_0001", source_site="telegram", source_channel_id=-1001000000005
        )
        # Batch 60 has NULL source_channel_id in batches and 0 in archive_sets -> default_source_channel_id fallback
        b60 = db.get_or_create_batch(
            conn, 60, "backup_0060", source_site="telegram", source_channel_id=None
        )
        b124 = db.get_or_create_batch(
            conn, 124, "backup_0124", source_site="telegram", source_channel_id=-1001000000006
        )
        conn.execute(
            "INSERT INTO telegram_dialogs(channel_id, title, username, refreshed_at) VALUES (?, ?, ?, ?)",
            (-1001000000006, "Public Gallery", "SampleChannel", "2026-12-08T00:00:00+00:00"),
        )
        conn.execute(
            """
            INSERT INTO archive_sets(
                batch_id, source_site, source_channel_id, post_date, first_msg_id, last_msg_id,
                file_count, folder_name, caption, creator_name, set_group_key, created_at
            ) VALUES (?, 'telegram', -1001000000005, '2026-09-08 15:19:31', 25, 34, 4, 'f_b1', 'B1', '#A', 'k:b1', '2026-09-08T15:19:31+00:00'),
                     (?, 'telegram', 0, '2026-12-06 00:00:00', 38483, 38483, 2, 'f_b60', 'B60', '#B', 'k:b60', '2026-12-06T01:00:00+00:00'),
                     (?, 'telegram', -1001000000006, '2026-11-21 09:15:07', 938, 938, 3, 'f_b124', 'B124', '#C', 'k:b124', '2026-12-08T01:30:00+00:00'),
                     (NULL, 'mega', 0, '2026-10-01 00:00:00', 0, 0, 5, 'f_mega', 'Mega', '#M', 'k:mega', '2026-12-08T02:00:00+00:00')
            """,
            (b1, b60, b124),
        )

    app = create_app(
        settings=settings,
        db=db,
        tg_manager=_FakeTgManager(settings.staging_dir),
        start_worker=False,
    )
    boot_id = app.state.boot_id

    # Verify DB-level sort options
    assert [i["set_group_key"] for i in db.search_sets()["items"]] == ["k:mega", "k:b124", "k:b60", "k:b1"]
    assert [i["set_group_key"] for i in db.search_sets(sort="recently_added")["items"]] == ["k:mega", "k:b124", "k:b60", "k:b1"]
    assert [i["set_group_key"] for i in db.search_sets(sort="post_date_desc")["items"]] == ["k:b60", "k:b124", "k:mega", "k:b1"]
    assert [i["set_group_key"] for i in db.search_sets(sort="post_date_asc")["items"]] == ["k:b1", "k:mega", "k:b124", "k:b60"]
    assert [i["set_group_key"] for i in db.search_sets(sort="batch_desc")["items"]] == ["k:b124", "k:b60", "k:b1", "k:mega"]

    with TestClient(app) as client:
        # Static asset cache-busting & no-store header on index HTML
        r_idx = client.get("/")
        assert r_idx.status_code == 200
        assert f"/static/app.js?v={boot_id}" in r_idx.text
        assert f"/static/styles.css?v={boot_id}" in r_idx.text
        assert "no-store" in r_idx.headers.get("cache-control", "")
        assert "archiveSortSelect" in r_idx.text

        # Pagination preserves sort order cleanly
        p1 = client.get("/api/sets", params={"sort": "post_date_desc", "limit": 2, "offset": 0}).json()
        p2 = client.get("/api/sets", params={"sort": "post_date_desc", "limit": 2, "offset": 2}).json()
        assert [i["set_group_key"] for i in p1["items"]] == ["k:b60", "k:b124"]
        assert [i["set_group_key"] for i in p2["items"]] == ["k:mega", "k:b1"]

        # Backfilled #0060 and public #0124 expose valid source_post_url & source_post_app_url
        by_gk = {i["set_group_key"]: i for i in p1["items"] + p2["items"]}
        assert by_gk["k:b60"]["source_post_url"] == "https://t.me/c/1000000005/38483"
        assert by_gk["k:b60"]["source_post_app_url"] == "tg://privatepost?channel=1000000005&post=38483"
        assert by_gk["k:b124"]["source_post_url"] == "https://t.me/SampleChannel/938"
        assert by_gk["k:b124"]["source_post_app_url"] == "tg://resolve?domain=SampleChannel&post=938"
        assert by_gk["k:mega"]["source_post_url"] is None

        # Reject bogus sort key
        assert client.get("/api/sets", params={"sort": "invalid_sort"}).status_code == 400
