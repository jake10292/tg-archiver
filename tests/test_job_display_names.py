"""Tests for job display_name resolution across DB, API, WebSocket, and provider metadata updates."""

from __future__ import annotations

import dataclasses
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from app.config import load_settings
from app.crypto import CryptoManager
from app.db import Database, derive_job_display_name
from app.server import create_app


def _make_settings(tmp_path: Path) -> Any:
    return dataclasses.replace(
        load_settings(tmp_path / "none.env"),
        base_dir=tmp_path,
        db_path=tmp_path / "archiver.db",
        session_path=tmp_path / "archiver_session",
        staging_dir=tmp_path / "temp_staging",
        archive_dir=tmp_path / "temp_archives",
        thumbnails_dir=tmp_path / "thumbnails",
        hosted_media_dir=tmp_path / "temp_hosted_media",
        index_csv_path=tmp_path / "master_index.csv",
        progress_json_path=tmp_path / "progress.json",
        parent_cache_json_path=tmp_path / "parent_cache.json",
        api_id=12345,
        api_hash="0123456789abcdef",
        zip_password="pw",
        app_encryption_key="test-master-secret",
        discord_webhook_url="",
        disk_guard_min_free_gb=0.01,
        dashboard_user="",
        dashboard_password_hash="",
        session_secret="",
    )


def test_derive_display_name_across_all_providers_and_maintenance() -> None:
    meta = {-1001000000004: ("Street Photography Channel", "gallery_feed"), -100111222: ("", "onlyuname")}

    assert (
        derive_job_display_name(
            {"site_key": "telegram", "job_type": "standard", "params": {"action": "sync_channel", "channel_id": -1001000000004}},
            meta,
        )
        == "Street Photography Channel (-1001000000004)"
    )
    assert (
        derive_job_display_name(
            {"site_key": "telegram", "job_type": "standard", "params": {"action": "sync_channel", "channel_id": -100111222}},
            meta,
        )
        == "@onlyuname (-100111222)"
    )
    assert (
        derive_job_display_name(
            {"site_key": "telegram", "job_type": "standard", "params": {"action": "sync_channel", "channel_id": -100999888}},
            meta,
        )
        == "Channel -100999888"
    )
    assert derive_job_display_name({"site_key": "telegram", "params": {"action": "backfill_thumbs"}}) == "Backfill Thumbnails"
    assert derive_job_display_name({"site_key": "telegram", "params": {"action": "mirror_backfill"}}) == "Mirror Existing Archives"

    assert (
        derive_job_display_name(
            {
                "site_key": "mega",
                "params": {"urls": "https://mega.nz/folder/DemoId01#DemoKey01", "resolved_title": "SampleSet"},
            }
        )
        == "SampleSet • mega.nz/folder/DemoId01"
    )
    assert (
        derive_job_display_name(
            {
                "site_key": "mega",
                "params": {
                    "urls": "https://mega.nz/file/A#1\nhttps://mega.nz/file/B#2\nhttps://mega.nz/file/C#3",
                    "creator_override": "TrailStudio",
                },
            }
        )
        == "TrailStudio (3 links)"
    )
    assert (
        derive_job_display_name(
            {
                "site_key": "mediafire",
                "params": {"urls": "https://www.mediafire.com/file/demo12345678901/MySet_01.rar/file"},
            }
        )
        == "MySet_01.rar • mediafire.com/file/demo12345678901"
    )
    assert (
        derive_job_display_name(
            {"site_key": "custom", "params": {"urls": "https://example.org/?s=Alpine%20Caf%C3%A9"}}
        )
        == "Search: Alpine Café"
    )
    assert (
        derive_job_display_name(
            {"site_key": "twitter", "params": {"targets": "https://x.com/author_a\n@author_b"}}
        )
        == "@author_a (+1 more)"
    )
    assert (
        derive_job_display_name(
            {"site_key": "reddit", "params": {"targets": "https://www.reddit.com/r/photography/\nlandscapes"}}
        )
        == "r/photography (+1 more)"
    )
    assert (
        derive_job_display_name(
            {
                "site_key": "ai_importer",
                "job_type": "ai",
                "params": {
                    "set_title": "Jinricp Album",
                    "direct_media_urls": ["https://a/1.jpg", "https://a/2.jpg"],
                },
            }
        )
        == "Jinricp Album (2 links)"
    )


def test_db_sqlite_channel_lookup_live_update_and_jobs_api_endpoints(tmp_path: Path) -> None:
    cfg = _make_settings(tmp_path)
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()

    # Known channel saved in telegram_dialogs (even without params.channel_title)
    db.replace_telegram_dialogs(
        [{"channel_id": -1001000000001, "title": "Saved Dialog Channel", "username": "dlguser", "entity_type": "channel"}]
    )

    j_known = db.create_job(
        site_key="telegram",
        destination="telegram",
        params={"action": "sync_channel", "channel_id": -1001000000001},
    )
    assert j_known["display_name"] == "Saved Dialog Channel (-1001000000001)"

    # Unknown channel queued initially -> resolves live via update_job_params
    j_raw = db.create_job(
        site_key="telegram",
        destination="telegram",
        params={"action": "sync_channel", "channel_id": -100777666555},
    )
    assert j_raw["display_name"] == "Channel -100777666555"

    j_upd = db.update_job_params(
        j_raw["id"],
        {"channel_title": "Resolved Telethon Title", "channel_username": "telethonch"},
    )
    assert j_upd is not None
    assert j_upd["display_name"] == "Resolved Telethon Title (-100777666555)"

    app = create_app(settings=cfg, db=db, start_worker=False)
    with TestClient(app) as client:
        r_list = client.get("/api/jobs")
        assert r_list.status_code == 200
        jobs_map = {j["id"]: j for j in r_list.json()["jobs"]}
        assert jobs_map[j_known["id"]]["display_name"] == "Saved Dialog Channel (-1001000000001)"
        assert jobs_map[j_raw["id"]]["display_name"] == "Resolved Telethon Title (-100777666555)"

        r_one = client.get(f"/api/jobs/{j_raw['id']}")
        assert r_one.status_code == 200
        assert r_one.json()["job"]["display_name"] == "Resolved Telethon Title (-100777666555)"

        with client.websocket_connect("/ws/jobs") as ws:
            init_msg = ws.receive_json()
            assert init_msg["type"] == "init"
            ws_map = {j["id"]: j for j in init_msg["jobs"]}
            assert ws_map[j_raw["id"]]["display_name"] == "Resolved Telethon Title (-100777666555)"
