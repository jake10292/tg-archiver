"""Tests for per-message WebP archive thumbnails, video 1s extraction, fast Telegram backfill, and serving."""

from __future__ import annotations

import asyncio
import io
import subprocess
import time
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from fastapi.testclient import TestClient
from PIL import Image

from app.archiver_core import StagedBundle, pack_upload_and_record, save_local_bundles
from app.crypto import CryptoManager
from app.db import Database
from app.media_host import find_ffmpeg_exe
from app.server import create_app
from app.thumb_backfill import backfill_telegram_thumbnails
from app.thumbnails import (
    THUMB_MAX_SIDE,
    create_webp_thumbnail_from_bytes,
    create_webp_thumbnail_from_image,
    extract_video_frame_webp,
    generate_bundle_thumbnail,
)
from tests.test_auth_sessions import _make_auth_app
from tests.test_db_migration import _make_settings
from tests.test_phase3_worker_ws import _FakeTgManager


def _make_solid_image_bytes(color: tuple[int, int, int], size: tuple[int, int] = (800, 600), fmt: str = "PNG") -> bytes:
    buf = io.BytesIO()
    Image.new("RGB", size, color=color).save(buf, format=fmt)
    return buf.getvalue()


def test_image_and_video_1s_thumbnail_generation(tmp_path: Path) -> None:
    # 1. Image downscaling + WebP conversion
    large_png = tmp_path / "large.png"
    large_png.write_bytes(_make_solid_image_bytes((220, 40, 60), size=(1200, 900)))
    img_webp = tmp_path / "out_img.webp"
    assert create_webp_thumbnail_from_image(large_png, img_webp) is True
    assert img_webp.exists() and img_webp.stat().st_size > 0
    with Image.open(img_webp) as im:
        assert im.format == "WEBP"
        assert max(im.size) <= THUMB_MAX_SIDE

    # 2. Corrupt file skipped cleanly without crashing
    bad_jpg = tmp_path / "corrupt.jpg"
    bad_jpg.write_bytes(b"not-an-image-at-all")
    assert create_webp_thumbnail_from_image(bad_jpg, tmp_path / "bad.webp") is False

    # 3. Video thumbnail extraction (~1s frame for 2s video + 0s fallback for 0.4s video)
    ffmpeg = find_ffmpeg_exe()
    assert ffmpeg is not None

    # First 0.6s black, 0.6..2.0s bright green -> seeking to 1s captures green!
    vid_2s = tmp_path / "two_sec.mp4"
    subprocess.run(
        [
            ffmpeg,
            "-y",
            "-f",
            "lavfi",
            "-i",
            "color=c=black:s=320x240:d=0.6",
            "-f",
            "lavfi",
            "-i",
            "color=c=0x00ff00:s=320x240:d=1.4",
            "-filter_complex",
            "[0:v][1:v]concat=n=2:v=1:a=0",
            "-c:v",
            "libx264",
            "-pix_fmt",
            "yuv420p",
            str(vid_2s),
        ],
        check=True,
        capture_output=True,
    )
    vid_webp = tmp_path / "out_vid.webp"
    assert extract_video_frame_webp(vid_2s, vid_webp) is True
    with Image.open(vid_webp) as vim:
        assert vim.format == "WEBP"
        r, g, b = vim.convert("RGB").getpixel((vim.width // 2, vim.height // 2))
        assert g > 150 and r < 80 and b < 80

    # Short <1s video falls back cleanly to 0s
    vid_short = tmp_path / "short.mp4"
    subprocess.run(
        [
            ffmpeg,
            "-y",
            "-f",
            "lavfi",
            "-i",
            "color=c=0x2266ee:s=320x240:d=0.4",
            "-c:v",
            "libx264",
            "-pix_fmt",
            "yuv420p",
            str(vid_short),
        ],
        check=True,
        capture_output=True,
    )
    short_webp = tmp_path / "out_short.webp"
    assert extract_video_frame_webp(vid_short, short_webp) is True
    assert short_webp.exists() and short_webp.stat().st_size > 0


def test_per_message_thumbnail_separation_in_shared_batch(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    db.init_schema()
    tg_mgr = _FakeTgManager(settings.staging_dir)

    ffmpeg = find_ffmpeg_exe()
    assert ffmpeg is not None

    staging_job = settings.staging_dir / "job_77"
    archive_job = settings.archive_dir / "job_77"
    folder_a = staging_job / "msg_10_red"
    folder_b = staging_job / "msg_20_blue_vid"
    folder_c = staging_job / "msg_30_text_only"
    folder_a.mkdir(parents=True)
    folder_b.mkdir(parents=True)
    folder_c.mkdir(parents=True)

    # Distinct media in folder A (red image) and folder B (blue video) in ONE shared batch
    (folder_a / "001.png").write_bytes(_make_solid_image_bytes((240, 20, 20), size=(640, 480)))
    subprocess.run(
        [
            ffmpeg,
            "-y",
            "-f",
            "lavfi",
            "-i",
            "color=c=0x1040ee:s=320x240:d=1.5",
            "-c:v",
            "libx264",
            "-pix_fmt",
            "yuv420p",
            str(folder_b / "clip1.mp4"),
        ],
        check=True,
        capture_output=True,
    )
    (folder_c / "info.txt").write_text("Text only message\n", encoding="utf-8")

    # Separate grouped cards + a multi-part card share one batch cleanly
    bundles = [
        StagedBundle(
            folder_name="msg_10_red",
            staging_path=folder_a,
            source_site="telegram",
            source_channel_id=-1001000000005,
            first_msg_id=10,
            last_msg_id=12,
            file_count=1,
            caption="Message A red photos",
            creator_name="#MsgA",
            set_group_key="tg:msg_a",
        ),
        StagedBundle(
            folder_name="msg_20_blue_vid",
            staging_path=folder_b,
            source_site="telegram",
            source_channel_id=-1001000000005,
            first_msg_id=20,
            last_msg_id=22,
            file_count=1,
            caption="Message B blue video",
            creator_name="#MsgB",
            set_group_key="tg:msg_b",
        ),
        StagedBundle(
            folder_name="msg_30_text_only",
            staging_path=folder_c,
            source_site="telegram",
            source_channel_id=-1001000000005,
            first_msg_id=30,
            last_msg_id=30,
            file_count=0,
            caption="Text only post",
            creator_name="#TextOnly",
            set_group_key="tg:msg_text",
        ),
    ]

    asyncio.run(
        pack_upload_and_record(
            settings=settings,
            db=db,
            tg_manager=tg_mgr,  # type: ignore[arg-type]
            staging_dir=staging_job,
            archive_dir=archive_job,
            bundles=bundles,
        )
    )

    assert tg_mgr.client.staging_was_empty_before_upload is True
    res = db.search_sets(limit=20)
    by_gk = {item["set_group_key"]: item for item in res["items"]}

    item_a = by_gk["tg:msg_a"]
    item_b = by_gk["tg:msg_b"]
    item_c = by_gk["tg:msg_text"]

    assert item_a["thumb_url"] and item_a["thumb_url"] != item_b["thumb_url"]
    assert len(item_a["thumbs"]) == 1 and len(item_b["thumbs"]) == 1
    assert item_c["thumb_url"] is None and item_c["thumbs"] == []

    # Check actual pixel colors prove message A and message B got independent thumbnails!
    path_a = settings.thumbnails_dir / item_a["parts"][0]["thumb_relpath"]
    path_b = settings.thumbnails_dir / item_b["parts"][0]["thumb_relpath"]
    assert path_a != path_b and path_a.exists() and path_b.exists()
    with Image.open(path_a) as ia, Image.open(path_b) as ib:
        ra, ga, ba = ia.convert("RGB").getpixel((ia.width // 2, ia.height // 2))
        rb, gb, bb = ib.convert("RGB").getpixel((ib.width // 2, ib.height // 2))
        assert ra > 180 and ba < 60
        assert bb > 160 and rb < 60


def test_fast_path_telegram_backfill_thumbs_only_and_idempotency(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    db.init_schema()

    with db.connect() as conn:
        b1 = db.get_or_create_batch(conn, 1, "backup_0001", source_site="telegram", source_channel_id=-1001000000005)
        rows = [
            # 1: Photo at first_msg_id=100
            (b1, "telegram", -1001000000005, 100, 100, 1, "f_photo", "k:photo", "2026-12-01T00:00:00Z"),
            # 2: Video document with thumbnail at first_msg_id=101
            (b1, "telegram", -1001000000005, 101, 101, 1, "f_video", "k:video", "2026-12-01T00:01:00Z"),
            # 3: Caption-first post (msg 200 text, msg 201 photo)
            (b1, "telegram", -1001000000005, 200, 201, 1, "f_capfirst", "k:capfirst", "2026-12-01T00:02:00Z"),
            # 4: Deleted post (msg 300 -> None)
            (b1, "telegram", -1001000000005, 300, 300, 1, "f_deleted", "k:deleted", "2026-12-01T00:03:00Z"),
            # 5: Text-only post (msg 400 has no media)
            (b1, "telegram", -1001000000005, 400, 400, 0, "f_text", "k:text", "2026-12-01T00:04:00Z"),
            # 6: Inaccessible channel (-100999)
            (b1, "telegram", -100999, 500, 500, 1, "f_priv", "k:priv", "2026-12-01T00:05:00Z"),
        ]
        conn.executemany(
            """
            INSERT INTO archive_sets(
                batch_id, source_site, source_channel_id, first_msg_id, last_msg_id,
                file_count, folder_name, set_group_key, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            rows,
        )

    photo_bytes = _make_solid_image_bytes((30, 200, 90), size=(600, 400), fmt="JPEG")
    video_thumb_bytes = _make_solid_image_bytes((200, 140, 20), size=(320, 240), fmt="JPEG")

    messages_by_id = {
        100: SimpleNamespace(id=100, photo=SimpleNamespace(sizes=[SimpleNamespace(type="m", w=320)]), document=None),
        101: SimpleNamespace(
            id=101,
            photo=None,
            document=SimpleNamespace(mime_type="video/mp4", thumbs=[SimpleNamespace(type="m", w=320)]),
        ),
        200: SimpleNamespace(id=200, photo=None, document=None, video=None),
        201: SimpleNamespace(id=201, photo=object(), document=None),
        300: None,
        400: SimpleNamespace(id=400, photo=None, document=None, video=None),
    }

    class _FakeBackfillClient:
        def __init__(self) -> None:
            self.get_messages_calls: list[list[int]] = []
            self.download_calls: list[tuple[int, Any, Any]] = []

        async def get_input_entity(self, ch: int) -> int:
            if ch == -100999:
                raise ValueError("Channel not accessible")
            return ch

        async def get_dialogs(self) -> list:
            return []

        async def get_messages(self, entity: Any, ids: list[int]) -> list[Any]:
            self.get_messages_calls.append(list(ids))
            return [messages_by_id.get(i) for i in ids]

        async def download_media(self, msg: Any, file: Any = None, thumb: Any = None) -> bytes:
            # Hard requirement: backfill must ONLY download thumbnails into bytes, never full videos!
            assert file is bytes
            assert thumb is not None
            self.download_calls.append((msg.id, file, thumb))
            if msg.id == 101:
                return video_thumb_bytes
            return photo_bytes

    fake_client = _FakeBackfillClient()
    rep1 = asyncio.run(backfill_telegram_thumbnails(fake_client, settings, db))
    assert rep1.total_candidates == 6
    assert rep1.scanned == 6
    assert rep1.generated == 3
    assert rep1.skipped == 3
    assert rep1.channels_processed == 1
    assert len(fake_client.download_calls) == 3

    by_gk = {item["set_group_key"]: item for item in db.search_sets(limit=20)["items"]}
    assert by_gk["k:photo"]["thumb_url"] is not None
    assert by_gk["k:video"]["thumb_url"] is not None
    assert by_gk["k:capfirst"]["thumb_url"] is not None
    assert by_gk["k:deleted"]["thumb_url"] is None
    assert by_gk["k:text"]["thumb_url"] is None
    assert by_gk["k:priv"]["thumb_url"] is None

    # Idempotency check: running again performs 0 fetches/downloads
    prev_gm = len(fake_client.get_messages_calls)
    rep2 = asyncio.run(backfill_telegram_thumbnails(fake_client, settings, db))
    assert rep2.total_candidates == 0
    assert len(fake_client.get_messages_calls) == prev_gm


def test_thumb_endpoint_auth_cache_missing_fallback_and_delete_cleanup(tmp_path: Path) -> None:
    settings, app = _make_auth_app(tmp_path)
    db: Database = app.state.db

    folder_ok = settings.staging_dir / "local_ok"
    folder_none = settings.staging_dir / "local_none"
    folder_ok.mkdir(parents=True)
    folder_none.mkdir(parents=True)
    (folder_ok / "pic.jpg").write_bytes(_make_solid_image_bytes((50, 120, 220), fmt="JPEG"))
    (folder_none / "note.txt").write_text("just text", encoding="utf-8")

    save_local_bundles(
        settings=settings,
        db=db,
        bundles=[
            StagedBundle(
                folder_name="local_ok",
                staging_path=folder_ok,
                source_site="mega",
                file_count=1,
                caption="With thumb",
                set_group_key="mega:with_thumb",
            ),
            StagedBundle(
                folder_name="local_none",
                staging_path=folder_none,
                source_site="twitter",
                file_count=0,
                caption="Without thumb",
                set_group_key="ct:no_thumb",
            ),
        ],
    )

    by_gk = {item["set_group_key"]: item for item in db.search_sets(limit=10)["items"]}
    id_ok = by_gk["mega:with_thumb"]["parts"][0]["id"]
    rel_ok = by_gk["mega:with_thumb"]["parts"][0]["thumb_relpath"]
    id_none = by_gk["ct:no_thumb"]["parts"][0]["id"]
    assert (settings.thumbnails_dir / rel_ok).exists()

    with TestClient(app, base_url="https://app.example.test") as client:
        # Auth gates
        assert client.get(f"/api/sets/{id_ok}/thumb").status_code == 401
        assert client.post("/api/backfill-thumbs").status_code == 401

        # Log in
        r_login = client.post(
            "/login",
            data={"username": "fixture-user", "password": "fixture-password"},
            follow_redirects=False,
        )
        assert r_login.status_code in {302, 303}

        # Valid WebP response + private cache headers + HEAD support
        r_thumb = client.get(f"/api/sets/{id_ok}/thumb")
        assert r_thumb.status_code == 200
        assert r_thumb.headers["content-type"] == "image/webp"
        assert "max-age=86400" in r_thumb.headers.get("cache-control", "")
        assert client.head(f"/api/sets/{id_ok}/thumb").status_code == 200

        # Row without thumbnail has null thumb_url and 404 on endpoint
        assert by_gk["ct:no_thumb"]["thumb_url"] is None
        assert by_gk["ct:no_thumb"]["thumbs"] == []
        assert client.get(f"/api/sets/{id_none}/thumb").status_code == 404

        # Maintenance endpoint enqueues queue-managed backfill job
        r_bf = client.post("/api/backfill-thumbs")
        assert r_bf.status_code == 200
        job = r_bf.json()["job"]
        assert job["site_key"] == "telegram"
        assert job["params"]["action"] == "backfill_thumbs"

        # Delete removes row & cleans up orphaned .webp file
        r_del = client.delete(f"/api/sets/{id_ok}")
        assert r_del.status_code == 200
        assert not (settings.thumbnails_dir / rel_ok).exists()
        assert db.get_archive_set(id_ok) is None


def test_aspect_ratio_preservation_and_untruncated_multi_thumbs(tmp_path: Path) -> None:
    # Portrait 9:16 and landscape 16:9 image preservation (no center cropping)
    portrait = tmp_path / "portrait_9_16.png"
    landscape = tmp_path / "landscape_16_9.png"
    portrait.write_bytes(_make_solid_image_bytes((180, 90, 220), size=(450, 800)))
    landscape.write_bytes(_make_solid_image_bytes((90, 210, 140), size=(800, 450)))

    p_webp = tmp_path / "portrait.webp"
    l_webp = tmp_path / "landscape.webp"
    assert create_webp_thumbnail_from_image(portrait, p_webp) is True
    assert create_webp_thumbnail_from_image(landscape, l_webp) is True

    with Image.open(p_webp) as ip:
        assert ip.height == THUMB_MAX_SIDE
        assert abs((ip.width / ip.height) - (9 / 16)) < 0.02

    with Image.open(l_webp) as il:
        assert il.width == THUMB_MAX_SIDE
        assert abs((il.width / il.height) - (16 / 9)) < 0.02

    # Portrait 9:16 video preserves aspect ratio
    ffmpeg = find_ffmpeg_exe()
    assert ffmpeg is not None
    p_vid = tmp_path / "portrait_vid.mp4"
    subprocess.run(
        [
            ffmpeg,
            "-y",
            "-f",
            "lavfi",
            "-i",
            "color=c=0xff4499:s=360x640:d=1.2",
            "-c:v",
            "libx264",
            "-pix_fmt",
            "yuv420p",
            str(p_vid),
        ],
        check=True,
        capture_output=True,
    )
    pv_webp = tmp_path / "pv.webp"
    assert extract_video_frame_webp(p_vid, pv_webp) is True
    with Image.open(pv_webp) as ipv:
        assert ipv.height > ipv.width
        assert abs((ipv.width / ipv.height) - (9 / 16)) < 0.02

    # Multi-part grouped card with 7 thumbnails returns all 7 (no cap at 4)
    settings = _make_settings(tmp_path)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    db.init_schema()
    settings.thumbnails_dir.mkdir(parents=True, exist_ok=True)
    with db.connect() as conn:
        b1 = db.get_or_create_batch(conn, 1, "backup_0001", source_site="telegram", source_channel_id=-1001000000005)
        for idx in range(1, 8):
            rel = f"part_{idx}.webp"
            (settings.thumbnails_dir / rel).write_bytes(p_webp.read_bytes())
            conn.execute(
                """
                INSERT INTO archive_sets(
                    batch_id, source_site, source_channel_id, post_date, first_msg_id, last_msg_id,
                    file_count, folder_name, set_group_key, thumb_relpath, thumb_status, created_at
                ) VALUES (?, 'telegram', -1001000000005, ?, ?, ?, 1, ?, 'group:7parts', ?, 'ok', ?)
                """,
                (
                    b1,
                    f"2026-12-01 00:0{idx}:00",
                    100 + idx,
                    100 + idx,
                    f"folder_{idx}",
                    rel,
                    f"2026-12-01T00:0{idx}:00+00:00",
                ),
            )

    res = db.search_sets(limit=10)
    assert res["total"] == 1
    card = res["items"][0]
    assert len(card["thumbs"]) == 7
    assert [t["label"] for t in card["thumbs"]] == [f"msg {100 + i}" for i in range(1, 8)]


def test_deduplicated_storage_stats_and_channel_filtering_api(tmp_path: Path) -> None:
    settings, app = _make_auth_app(tmp_path)
    db: Database = app.state.db

    db.upsert_telegram_channel(
        channel_id=-1001000000005, title="Field Notes", role="source", username=""
    )
    db.upsert_telegram_channel(
        channel_id=-1001000000006, title="Live Stream | Screening Room", role="source", username="SampleChannel"
    )

    with db.connect() as conn:
        # Channel A: 1 batch with 2 volumes totaling 150,000,000 bytes, shared across 3 archive_sets
        b1 = db.get_or_create_batch(conn, 1, "backup_0001", source_site="telegram", source_channel_id=-1001000000005)
        db.ensure_volume(conn, b1, "backup_0001.7z.001", backup_channel_id=-1001000000007)
        db.ensure_volume(conn, b1, "backup_0001.7z.002", backup_channel_id=-1001000000007)

        # Channel B: 1 batch with 1 volume of 200,000,000 bytes, shared across 2 sets
        b2 = db.get_or_create_batch(conn, 2, "backup_0002", source_site="telegram", source_channel_id=-1001000000006)
        db.ensure_volume(conn, b2, "backup_0002.7z.001", backup_channel_id=-1001000000007)

        conn.execute(
            """
            INSERT INTO archive_sets(
                batch_id, source_site, source_channel_id, post_date, first_msg_id, last_msg_id,
                file_count, folder_name, caption, creator_name, set_group_key, created_at
            ) VALUES (?, 'telegram', -1001000000005, '2026-12-01 00:00:00', 10, 12, 3, 'a1', 'Set A1', '#AuthorA', 'chA:1', '2026-12-01T00:00:00Z'),
                     (?, 'telegram', -1001000000005, '2026-12-02 00:00:00', 20, 22, 2, 'a2', 'Set A2', '#AuthorA', 'chA:2', '2026-12-02T00:00:00Z'),
                     (?, 'telegram', -1001000000005, '2026-12-03 00:00:00', 30, 32, 1, 'a3', 'Set A3 matchword', '#AuthorA', 'chA:3', '2026-12-03T00:00:00Z'),
                     (?, 'telegram', -1001000000006, '2026-12-04 00:00:00', 40, 41, 4, 'b1', 'Set B1 matchword', '#AuthorB', 'chB:1', '2026-12-04T00:00:00Z'),
                     (?, 'telegram', -1001000000006, '2026-12-05 00:00:00', 50, 51, 2, 'b2', 'Set B2', '#AuthorB', 'chB:2', '2026-12-05T00:00:00Z'),
                     (NULL, 'mega', 0, '2026-12-06 00:00:00', 0, 0, 1, 'local_m', 'Local Mega', '#Mega', 'mega:1', '2026-12-06T00:00:00Z')
            """,
            (b1, b1, b1, b2, b2),
        )

    db.update_volume_telegram_link("backup_0001.7z.001", -1001000000007, 10, size_bytes=100_000_000)
    db.update_volume_telegram_link("backup_0001.7z.002", -1001000000007, 11, size_bytes=50_000_000)
    db.update_volume_telegram_link("backup_0002.7z.001", -1001000000007, 12, size_bytes=200_000_000)

    with TestClient(app, base_url="https://app.example.test") as client:
        assert client.get("/api/stats").status_code == 401
        r_login = client.post(
            "/login",
            data={"username": "fixture-user", "password": "fixture-password"},
            follow_redirects=False,
        )
        assert r_login.status_code in {302, 303}

        # HTML contains TG Stored pill, Channel dropdown, and Lightbox modal
        r_idx = client.get("/")
        assert r_idx.status_code == 200
        assert "statTgStored" in r_idx.text
        assert "archiveChannelSelect" in r_idx.text
        assert "thumbLightboxModal" in r_idx.text

        # Deduplicated totals across /api/stats and /api/telegram/channels
        stats = client.get("/api/stats").json()
        assert stats["tg_stored_bytes"] == 350_000_000
        assert stats["tg_volumes_count"] == 3
        assert stats["tg_volumes_missing_size"] == 0
        assert stats["local_sets_count"] == 1

        by_ch = {c["channel_id"]: c for c in stats["archive_channels"]}
        assert by_ch[-1001000000005]["total_bytes"] == 150_000_000
        assert by_ch[-1001000000005]["grouped_count"] == 3
        assert by_ch[-1001000000005]["title"] == "Field Notes"
        assert by_ch[-1001000000006]["total_bytes"] == 200_000_000
        assert by_ch[-1001000000006]["grouped_count"] == 2

        tg_chs = {c["channel_id"]: c for c in client.get("/api/telegram/channels").json()["channels"]}
        assert tg_chs[-1001000000005]["archived_bytes"] == 150_000_000
        assert tg_chs[-1001000000006]["archived_bytes"] == 200_000_000

        facets = client.get("/api/facets").json()
        assert len(facets["source_channels"]) == 2

        # Filter /api/sets by source_channel_id + sort + pagination + keyword search composition
        r_ch_a = client.get(
            "/api/sets",
            params={"source_channel_id": "-1001000000005", "sort": "post_date_asc", "limit": 2, "offset": 0},
        ).json()
        assert r_ch_a["total"] == 3
        assert [i["set_group_key"] for i in r_ch_a["items"]] == ["chA:1", "chA:2"]
        assert r_ch_a["items"][0]["source_channel_title"] == "Field Notes"

        r_ch_a_p2 = client.get(
            "/api/sets",
            params={"source_channel_id": "-1001000000005", "sort": "post_date_asc", "limit": 2, "offset": 2},
        ).json()
        assert [i["set_group_key"] for i in r_ch_a_p2["items"]] == ["chA:3"]

        r_composed = client.get(
            "/api/sets",
            params={"source_channel_id": "-1001000000006", "q": "matchword"},
        ).json()
        assert r_composed["total"] == 1
        assert r_composed["items"][0]["set_group_key"] == "chB:1"

        assert client.get("/api/sets", params={"source_channel_id": "not_an_int"}).status_code == 400


def test_per_media_multi_file_extraction_natural_order_subfolder_and_cascade_delete(tmp_path: Path) -> None:
    settings, app = _make_auth_app(tmp_path)
    db: Database = app.state.db
    tg_mgr = _FakeTgManager(settings.staging_dir)

    ffmpeg = find_ffmpeg_exe()
    assert ffmpeg is not None

    # Create a single bundle with 1.png, 2.png, 10.png, bad.jpg (corrupt), and clip1.mp4
    staging_job = settings.staging_dir / "job_multi"
    archive_job = settings.archive_dir / "job_multi"
    folder = staging_job / "multi_media_post"
    folder.mkdir(parents=True)
    (folder / "1.png").write_bytes(_make_solid_image_bytes((220, 20, 20), size=(400, 700)))
    (folder / "10.png").write_bytes(_make_solid_image_bytes((20, 220, 20), size=(700, 400)))
    (folder / "2.png").write_bytes(_make_solid_image_bytes((220, 220, 20), size=(500, 500)))
    (folder / "bad.jpg").write_bytes(b"corrupt-truncated-jpeg")
    subprocess.run(
        [
            ffmpeg,
            "-y",
            "-f",
            "lavfi",
            "-i",
            "color=c=0x1155ff:s=360x640:d=1.2",
            "-c:v",
            "libx264",
            "-pix_fmt",
            "yuv420p",
            str(folder / "clip1.mp4"),
        ],
        check=True,
        capture_output=True,
    )

    bundle = StagedBundle(
        folder_name="multi_media_post",
        staging_path=folder,
        source_site="telegram",
        source_channel_id=-1001000000005,
        source_channel_username="testchan",
        first_msg_id=500,
        last_msg_id=504,
        file_count=5,
        caption="Multi media album #AuthorMulti",
        creator_name="#AuthorMulti",
        set_group_key="tg:multi_media_post",
    )

    asyncio.run(
        pack_upload_and_record(
            settings=settings,
            db=db,
            tg_manager=tg_mgr,  # type: ignore[arg-type]
            staging_dir=staging_job,
            archive_dir=archive_job,
            bundles=[bundle],
        )
    )
    assert tg_mgr.client.staging_was_empty_before_upload is True
    assert not any(p.name.startswith("_pending_") for p in settings.thumbnails_dir.iterdir())

    res = db.search_sets(limit=10)
    assert res["total"] == 1
    card = res["items"][0]
    set_id = card["parts"][0]["id"]
    assert card["parts"][0]["thumb_status"] == "complete_all"

    # Natural sorted order: 1.png, 2.png, 10.png (all image), clip1.mp4 (video) — corrupt bad.jpg skipped!
    thumbs = card["thumbs"]
    assert len(thumbs) == 4
    assert [t["filename"] for t in thumbs] == ["1.png", "2.png", "10.png", "clip1.mp4"]
    assert [t["media_type"] for t in thumbs] == ["image", "image", "image", "video"]
    assert all(t["url"].startswith("/api/thumbs/") for t in thumbs)

    set_dir = settings.thumbnails_dir / f"set_{set_id}"
    assert set_dir.is_dir()
    assert sorted(p.name for p in set_dir.iterdir()) == ["0001.webp", "0002.webp", "0003.webp", "0004.webp"]

    # Auth, WebP serving, max-age=604800 caching, /api/stats totals, and cascading directory cleanup on DELETE
    first_thumb_url = thumbs[0]["url"]
    with TestClient(app, base_url="https://app.example.test") as client:
        assert client.get(first_thumb_url).status_code == 401
        r_login = client.post(
            "/login",
            data={"username": "fixture-user", "password": "fixture-password"},
            follow_redirects=False,
        )
        assert r_login.status_code in {302, 303}

        for t in thumbs:
            r_t = client.get(t["url"])
            assert r_t.status_code == 200
            assert r_t.headers["content-type"] == "image/webp"
            assert "max-age=604800" in r_t.headers.get("cache-control", "")
            assert client.head(t["url"]).status_code == 200

        # Backward compatibility fallback endpoint also serves first media thumb
        assert client.get(f"/api/sets/{set_id}/thumb").status_code == 200

        stats = client.get("/api/stats").json()
        assert stats["thumb_count"] == 4
        assert stats["thumb_image_count"] == 3
        assert stats["thumb_video_count"] == 1
        assert stats["thumb_bytes"] > 0

        r_del = client.delete(f"/api/sets/{set_id}")
        assert r_del.status_code == 200
        assert not set_dir.exists()
        assert db.list_set_thumbs(set_id) == []
        assert client.get(first_thumb_url).status_code == 404


def test_resumable_per_media_telegram_backfill_upgrade_and_skip_existing(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    db.init_schema()
    settings.thumbnails_dir.mkdir(parents=True, exist_ok=True)

    with db.connect() as conn:
        b1 = db.get_or_create_batch(conn, 1, "backup_0001", source_site="telegram", source_channel_id=-1001000000005)
        conn.execute(
            """
            INSERT INTO archive_sets(
                batch_id, source_site, source_channel_id, source_channel_username,
                first_msg_id, last_msg_id, file_count, folder_name, set_group_key,
                thumb_relpath, thumb_status, created_at
            ) VALUES (?, 'telegram', -1001000000005, 'mychan', 100, 103, 3, 'legacy_album', 'k:upgrade', 's_1.webp', 'ok', '2026-12-01T00:00:00Z'),
                     (?, 'telegram', -1001000000005, 'mychan', 300, 301, 2, 'deleted_album', 'k:deleted', '', 'skipped', '2026-12-01T00:01:00Z')
            """,
            (b1, b1),
        )
        set_upgrade_id = int(
            conn.execute("SELECT id FROM archive_sets WHERE set_group_key = 'k:upgrade'").fetchone()["id"]
        )
        # Re-simulate upgrading DB that already ran init_schema: mark legacy file on disk and clear skipped
        legacy_file = settings.thumbnails_dir / f"s_{set_upgrade_id}.webp"
        legacy_file.write_bytes(b"WEBP_PLACEHOLDER_LEGACY")
        conn.execute("UPDATE archive_sets SET thumb_relpath = ? WHERE id = ?", (legacy_file.name, set_upgrade_id))

    # Simulate partial interrupted backfill: msg 100 was ALREADY saved into archive_set_thumbs!
    partial_dir = settings.thumbnails_dir / f"set_{set_upgrade_id}"
    partial_dir.mkdir(parents=True, exist_ok=True)
    existing_webp = partial_dir / "0001.webp"
    existing_webp.write_bytes(_make_solid_image_bytes((200, 50, 50), size=(300, 300), fmt="WEBP"))
    db.add_set_thumb(
        set_id=set_upgrade_id,
        seq_index=1,
        relpath=f"set_{set_upgrade_id}/0001.webp",
        media_type="image",
        source_msg_id=100,
        filename="p100.jpg",
        size_bytes=existing_webp.stat().st_size,
    )

    img_bytes = _make_solid_image_bytes((40, 180, 90), size=(640, 480), fmt="JPEG")
    vid_bytes = _make_solid_image_bytes((90, 90, 230), size=(480, 640), fmt="JPEG")

    messages_by_id = {
        100: SimpleNamespace(id=100, photo=object(), document=None),  # Should NOT be fetched/downloaded again
        101: SimpleNamespace(
            id=101,
            photo=None,
            document=SimpleNamespace(
                mime_type="video/mp4",
                thumbs=[SimpleNamespace(type="m", w=320)],
                attributes=[SimpleNamespace(file_name="clip_101.mp4")],
            ),
        ),
        102: None,  # deleted / empty
        103: SimpleNamespace(
            id=103,
            photo=None,
            document=SimpleNamespace(
                mime_type="image/png",
                thumbs=[SimpleNamespace(type="m", w=320)],
                attributes=[SimpleNamespace(file_name="photo_103.png")],
            ),
        ),
    }

    class _FakeResumeClient:
        def __init__(self) -> None:
            self.fetched_ids: list[int] = []
            self.downloaded_ids: list[int] = []

        async def get_input_entity(self, ch: int) -> int:
            return ch

        async def get_dialogs(self) -> list:
            return []

        async def get_messages(self, entity: Any, ids: list[int]) -> list[Any]:
            self.fetched_ids.extend(ids)
            return [messages_by_id.get(i) for i in ids]

        async def download_media(self, msg: Any, file: Any = None, thumb: Any = None) -> bytes:
            assert file is bytes
            assert thumb is not None
            self.downloaded_ids.append(msg.id)
            return vid_bytes if msg.id == 101 else img_bytes

    fake = _FakeResumeClient()
    progress_events: list[dict[str, Any]] = []

    async def _cap_prog(ev: dict[str, Any]) -> None:
        progress_events.append(ev)

    rep1 = asyncio.run(
        backfill_telegram_thumbnails(fake, settings, db, pace_sec=0.0, progress_cb=_cap_prog)
    )
    assert rep1.total_candidates == 1
    assert rep1.sets_completed == 1
    assert rep1.media_extracted == 2
    assert rep1.media_skipped_existing == 1
    assert 100 not in fake.fetched_ids
    assert fake.fetched_ids == [101, 102, 103]
    assert fake.downloaded_ids == [101, 103]
    assert not legacy_file.exists()

    by_gk = {it["set_group_key"]: it for it in db.search_sets(limit=10)["items"]}
    assert by_gk["k:deleted"]["thumbs"] == []
    item = by_gk["k:upgrade"]
    thumbs = item["thumbs"]
    assert len(thumbs) == 3
    assert [t["source_msg_id"] for t in thumbs] == [100, 101, 103]
    assert [t["media_type"] for t in thumbs] == ["image", "video", "image"]
    assert thumbs[1]["source_post_url"] == "https://t.me/mychan/101"
    assert thumbs[2]["source_post_url"] == "https://t.me/mychan/103"
    assert progress_events[-1]["thumb_count"] == 3
    assert progress_events[-1]["thumb_mb"] >= 0

    # Strictly idempotent after completion
    fake.fetched_ids.clear()
    fake.downloaded_ids.clear()
    rep2 = asyncio.run(backfill_telegram_thumbnails(fake, settings, db, pace_sec=0.0))
    assert rep2.total_candidates == 0
    assert fake.fetched_ids == []
    assert fake.downloaded_ids == []
