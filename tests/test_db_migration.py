"""Tests for idempotent migration, FTS5 prefix and hashtag search, grouped batches, and CSV backup."""

from __future__ import annotations

import csv
import json
from pathlib import Path

from app.config import Settings
from app.crypto import CryptoManager
from app.db import Database
from app.migrate import export_master_index_csv, run_migration


def _make_settings(tmp_path: Path) -> Settings:
    return Settings(
        base_dir=tmp_path,
        db_path=tmp_path / "archiver.db",
        session_path=tmp_path / "archiver_session",
        staging_dir=tmp_path / "temp_staging",
        archive_dir=tmp_path / "temp_archives",
        hosted_media_dir=tmp_path / "temp_hosted_media",
        thumbnails_dir=tmp_path / "thumbnails",
        index_csv_path=tmp_path / "master_index.csv",
        progress_json_path=tmp_path / "progress.json",
        parent_cache_json_path=tmp_path / "parent_cache.json",
        api_id=12345,
        api_hash="hash",
        source_channel=-1001000000005,
        backup_channel=-1001000000007,
        catalog_channel=-1001000000002,
        zip_password="TestPassword!",
        app_encryption_key="test-key",
        discord_webhook_url="",
        disk_guard_min_free_gb=15.0,
        max_bundle_mb=11000,
        max_batch_mb=1750,
        split_volume_mb=1000,
        wave_target_mb=250,
        wave_max_files=120,
        bundle_window_sec=120,
        max_bundle_msgs=120,
        concurrent_downloads=4,
        stall_timeout_sec=60,
        caption_at_end=True,
        fetch_channel_comments=True,
        host="127.0.0.1",
        port=8000,
        share_host="127.0.0.1",
        share_port=8001,
        public_share_base_url="",
        hosted_media_max_gb=15.0,
        discord_embed_max_mb=80.0,
    )


def _seed_legacy_files(tmp_path: Path) -> None:
    (tmp_path / "progress.json").write_text(
        json.dumps({"last_msg_id": 38894, "batch_num": 61}), encoding="utf-8"
    )
    (tmp_path / "parent_cache.json").write_text(
        json.dumps({"25": "Code: refcodeDEMO123", "38674": "#OakStudio #BlueHarbor Coastal Walk"}),
        encoding="utf-8",
    )

    rows = [
        {
            "archive_files": "backup_0001.7z.001",
            "post_date": "2026-09-08 15:19:31",
            "first_msg_id": "25",
            "last_msg_id": "34",
            "file_count": "10",
            "folder_name": "2026-09-08_15-19-31_refcodeDEMO123_id25",
            "caption": "#archive #Z | 36 photos and 8 videos | Harbor panorama | --- | refcodeDEMO123",
            "creator_name": "#Z",
            "all_tags": "#archive #Z",
            "catalog_caption": "#archive #Z | 36 photos and 8 videos | Code: refcodeDEMO123",
        },
        {
            "archive_files": "backup_0001.7z.001",
            "post_date": "2026-09-08 15:19:32",
            "first_msg_id": "35",
            "last_msg_id": "44",
            "file_count": "10",
            "folder_name": "2026-09-08_15-19-32_refcodeDEMO123_id35",
            "caption": "#archive #Z | 36 photos and 8 videos | refcodeDEMO123",
            "creator_name": "#Z",
            "all_tags": "#archive #Z",
            "catalog_caption": "#archive #Z | 36 photos and 8 videos | Code: refcodeDEMO123",
        },
        {
            "archive_files": "backup_0047.7z.001, backup_0047.7z.002",
            "post_date": "2026-11-20 10:00:00",
            "first_msg_id": "30001",
            "last_msg_id": "30030",
            "file_count": "30",
            "folder_name": "2026-11-20_10-00-00_#CloudStudio_id30001",
            "caption": "#CloudStudio | City photo walk | Tags: #city #night",
            "creator_name": "",
            "all_tags": "",
            "catalog_caption": "",
        },
        {
            "archive_files": "backup_0048.7z.001, backup_0048.7z.002",
            "post_date": "2026-11-20 10:02:00",
            "first_msg_id": "30031",
            "last_msg_id": "30063",
            "file_count": "33",
            "folder_name": "2026-11-20_10-02-00_#CloudStudio_re30001_id30031",
            "caption": "[Reply#30001: #CloudStudio | City photo walk | Tags: #city #night]",
            "creator_name": "",
            "all_tags": "",
            "catalog_caption": "",
        },
        {
            "archive_files": "backup_0060.7z.001",
            "post_date": "2026-12-05 13:44:43",
            "first_msg_id": "38674",
            "last_msg_id": "38797",
            "file_count": "124",
            "folder_name": "2026-12-05_13-44-43_#OakStudio_id38674",
            "caption": "#OakStudio #BlueHarbor | Coastal Walk (129 photos) | Tags: #sports #gallery",
            "creator_name": "",
            "all_tags": "",
            "catalog_caption": "",
        },
    ]
    with (tmp_path / "master_index.csv").open("w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def test_idempotent_migration_and_fts5_search(tmp_path: Path) -> None:
    _seed_legacy_files(tmp_path)
    settings = _make_settings(tmp_path)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))

    rep1 = run_migration(settings, db)
    assert rep1.csv_rows_read == 5
    assert rep1.sets_inserted == 5
    assert rep1.batches_created == 4
    assert rep1.volumes_created == 6
    assert rep1.parent_cache_inserted == 2

    # Second run must be completely idempotent
    rep2 = run_migration(settings, db)
    assert rep2.sets_inserted == 0
    assert rep2.batches_created == 0
    assert rep2.volumes_created == 0
    assert rep2.parent_cache_inserted == 0

    stats = db.stats()
    assert stats["archive_sets"] == 5
    assert stats["grouped_sets"] == 3  # refcodeDEMO123 (2 rows), CloudStudio (2 rows), OakStudio (1 row)

    # Search single-letter creator (#Z and Z)
    for q in ("#Z", "Z", "refcodeDEMO123"):
        res = db.search_sets(query=q)
        assert res["total"] == 1
        item = res["items"][0]
        assert item["creator_name"] == "#Z"
        assert item["total_files"] == 20
        assert item["part_count"] == 2

    # Search name prefixes and grouped split batches (#CloudStudio across 47 & 48)
    for q in ("Cloud", "CloudStudio", "#CloudStudio"):
        res = db.search_sets(query=q)
        assert res["total"] == 1
        item = res["items"][0]
        assert item["creator_name"] == "#CloudStudio"
        assert item["batch_nums"] == [47, 48]
        assert item["total_files"] == 63
        assert len(item["volumes"]) == 4

    # Search both collection tags
    assert db.search_sets(query="OakStudio")["total"] == 1
    assert db.search_sets(query="BlueHarbor")["total"] == 1

    # Filter by batch_num and date range
    assert db.search_sets(batch_num=48)["total"] == 1
    assert db.search_sets(date_from="2026-12-01", date_to="2026-12-31")["total"] == 1

    # Special FTS5 characters must not crash
    safe_res = db.search_sets(query='foo-bar:baz* OR "unclosed')
    assert safe_res["total"] == 0


def test_csv_backup_export(tmp_path: Path) -> None:
    _seed_legacy_files(tmp_path)
    settings = _make_settings(tmp_path)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    run_migration(settings, db)

    out_csv = tmp_path / "exported.csv"
    count = export_master_index_csv(db, out_csv)
    assert count == 5
    with out_csv.open("r", newline="", encoding="utf-8-sig") as f:
        exported_rows = list(csv.DictReader(f))
    assert len(exported_rows) == 5
    assert exported_rows[0]["creator_name"] == "#Z"
    assert exported_rows[2]["creator_name"] == "#CloudStudio"
